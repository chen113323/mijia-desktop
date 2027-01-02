//! RTSP/1.0 request handling, SDP generation and per-connection session state.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;

use super::rtp::{
    AudioCodec, AudioFrame, AudioParams, Codec, CodecParameters, Frame, RtpSender,
    L16_PAYLOAD_TYPE, OPUS_PAYLOAD_TYPE, PCMA_PAYLOAD_TYPE, PCMU_PAYLOAD_TYPE, RTP_PAYLOAD_TYPE,
};
use super::{
    elog, elog_throttled, io_error, next_id, Hub, Stream, AUDIO_DESCRIBE_WAIT, DESCRIBE_WAIT,
    MAX_LINE, PLAYING_IDLE, SESSION_IDLE, WRITE_TIMEOUT,
};
use crate::error::Result;

/// UDP mode: send an RTCP Sender Report this often while playing. It provides
/// A/V sync information and keeps NAT/firewall UDP mappings alive.
const RTCP_INTERVAL: Duration = Duration::from_secs(5);

struct Request {
    method: String,
    uri: String,
    cseq: u32,
    headers: HashMap<String, String>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
}

enum SessionTransport {
    /// RTP over the RTSP TCP connection with `$` interleaved framing.
    Tcp,
    /// RTP as UDP datagrams to the client's `client_port`; RTCP Sender Reports
    /// go to the paired `client_rtcp` port.
    Udp {
        socket: Arc<UdpSocket>,
        peer: SocketAddr,
        peer_rtcp: SocketAddr,
    },
}

/// Per-track state. One RTSP session can carry a video track (`trackID=0`) and
/// an audio track (`trackID=1`), each with its own transport, RTP sequence
/// space and connection guard.
struct Track {
    guard: ConnectionGuard,
    rtp: RtpSender,
    transport: SessionTransport,
    playing: bool,
    /// New clients (and clients that lagged behind) start at a keyframe so the
    /// decoder never receives frames with missing references.
    need_keyframe: bool,
}

struct ClientSession {
    session_id: String,
    stream: Arc<Stream>,
    video: Option<Track>,
    audio: Option<Track>,
    video_rx: Option<broadcast::Receiver<Arc<Frame>>>,
    audio_rx: Option<broadcast::Receiver<Arc<AudioFrame>>>,
}

/// Owns the stream's SETUP/PLAY counters so every exit path (error, early
/// return, TEARDOWN, server shutdown) releases them exactly once.
struct ConnectionGuard {
    stream: Arc<Stream>,
    subscribed: bool,
}

impl ConnectionGuard {
    fn new(stream: Arc<Stream>) -> Self {
        stream.add_connection();
        Self {
            stream,
            subscribed: false,
        }
    }

    fn subscribe(&mut self) {
        if !self.subscribed {
            self.stream.attach();
            self.subscribed = true;
        }
    }

    fn unsubscribe(&mut self) {
        if self.subscribed {
            self.stream.detach();
            self.subscribed = false;
        }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        if self.subscribed {
            self.stream.detach();
        }
        self.stream.remove_connection();
    }
}

/// Cancels the per-connection token on every exit path (including `?` errors)
/// so the reader task releases the read half promptly.
struct CancelGuard(CancellationToken);

impl Drop for CancelGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Read one line with a hard length limit so a client cannot grow memory by
/// sending a header line without a newline.
async fn read_line_limited(
    reader: &mut BufReader<OwnedReadHalf>,
    line: &mut String,
    max: usize,
) -> std::io::Result<usize> {
    line.clear();
    let mut total = 0usize;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(total);
        }
        let (consume, done) = match available.iter().position(|&byte| byte == b'\n') {
            Some(index) => (index + 1, true),
            None => (available.len(), false),
        };
        total += consume;
        if total > max {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "rtsp line too long",
            ));
        }
        line.push_str(&String::from_utf8_lossy(&available[..consume]));
        reader.consume(consume);
        if done {
            return Ok(total);
        }
    }
}

/// Consume a client-to-server interleaved frame (`$` + channel + 2-byte length
/// + payload, used for RTCP RR/SDES when RTP runs over the RTSP TCP socket).
/// Returns `true` when one frame was skipped. Without this the binary data
/// would be parsed as RTSP text, producing bogus 501 replies or a "line too
/// long" error that closes a healthy player connection.
async fn skip_interleaved(reader: &mut BufReader<OwnedReadHalf>) -> std::io::Result<bool> {
    let available = reader.fill_buf().await?;
    if available.first() != Some(&b'$') {
        return Ok(false);
    }
    reader.consume(1);
    let mut header = [0u8; 3];
    reader.read_exact(&mut header).await?;
    let length = u16::from_be_bytes([header[1], header[2]]) as usize;
    let mut remaining = length;
    let mut scratch = [0u8; 512];
    while remaining > 0 {
        let take = remaining.min(scratch.len());
        reader.read_exact(&mut scratch[..take]).await?;
        remaining -= take;
    }
    Ok(true)
}

async fn read_request(reader: &mut BufReader<OwnedReadHalf>) -> std::io::Result<Option<Request>> {
    let mut line = String::new();
    loop {
        while skip_interleaved(reader).await? {}
        if read_line_limited(reader, &mut line, MAX_LINE).await? == 0 {
            return Ok(None);
        }
        if !line.trim().is_empty() {
            break;
        }
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let uri = parts.next().unwrap_or("").to_string();
    if method.is_empty() {
        return Ok(None);
    }
    let mut headers = HashMap::new();
    loop {
        if read_line_limited(reader, &mut line, MAX_LINE).await? == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((key, value)) = trimmed.split_once(':') {
            headers.insert(key.trim().to_ascii_lowercase(), value.trim().to_string());
        }
        if headers.len() > 64 {
            return Ok(None);
        }
    }
    let content_length: usize = headers
        .get("content-length")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    if content_length > 0 {
        if content_length > 64 * 1024 {
            return Ok(None);
        }
        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body).await?;
    }
    let cseq = headers
        .get("cseq")
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    Ok(Some(Request {
        method,
        uri,
        cseq,
        headers,
    }))
}

async fn respond(
    writer: &mut OwnedWriteHalf,
    status: u16,
    reason: &str,
    cseq: u32,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<()> {
    let mut text = format!("RTSP/1.0 {status} {reason}\r\nCSeq: {cseq}\r\n");
    for (key, value) in headers {
        text.push_str(key);
        text.push_str(": ");
        text.push_str(value);
        text.push_str("\r\n");
    }
    text.push_str("\r\n");
    write_with_timeout(writer, text.as_bytes()).await?;
    if !body.is_empty() {
        write_with_timeout(writer, body).await?;
    }
    tokio::time::timeout(WRITE_TIMEOUT, writer.flush())
        .await
        .map_err(|_| io_error("rtsp flush", "timeout"))?
        .map_err(|e| io_error("rtsp flush", e))
}

async fn write_with_timeout(writer: &mut OwnedWriteHalf, data: &[u8]) -> Result<()> {
    tokio::time::timeout(WRITE_TIMEOUT, writer.write_all(data))
        .await
        .map_err(|_| io_error("rtsp write", "timeout"))?
        .map_err(|e| io_error("rtsp write", e))
}

/// Await a video frame; stays pending forever when the track is not playing.
async fn recv_video(
    rx: &mut Option<broadcast::Receiver<Arc<Frame>>>,
) -> std::result::Result<Arc<Frame>, broadcast::error::RecvError> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// Await an audio frame; stays pending forever when there is no audio track or
/// it is not playing.
async fn recv_audio(
    rx: &mut Option<broadcast::Receiver<Arc<AudioFrame>>>,
) -> std::result::Result<Arc<AudioFrame>, broadcast::error::RecvError> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

async fn send_rtcp_report(transport: &SessionTransport, rtp: &RtpSender, rtptime: u32) {
    if let SessionTransport::Udp {
        socket, peer_rtcp, ..
    } = transport
    {
        let report = rtp.sender_report(rtptime);
        if let Err(error) = socket.send_to(&report, *peer_rtcp).await {
            elog_throttled("rtcp-send", Duration::from_secs(5), || {
                format!("rtcp send to {peer_rtcp} failed: {error}")
            });
        }
    }
}

async fn send_video(
    writer: &mut OwnedWriteHalf,
    transport: &SessionTransport,
    rtp: &mut RtpSender,
    frame: &Frame,
    params: Option<&CodecParameters>,
) -> Result<()> {
    match transport {
        SessionTransport::Tcp => {
            let mut buffer = Vec::with_capacity(frame.data.len() + 256);
            rtp.packetize_frame(frame, params, &mut buffer);
            write_with_timeout(writer, &buffer).await?;
        }
        SessionTransport::Udp { socket, peer, .. } => {
            let mut packets = Vec::new();
            rtp.packetize_frame_packets(frame, params, &mut packets);
            for packet in &packets {
                if let Err(error) = socket.send_to(packet, *peer).await {
                    elog_throttled("udp-send", Duration::from_secs(5), || {
                        format!("udp send to {peer} failed: {error}")
                    });
                    break;
                }
            }
        }
    }
    Ok(())
}

async fn send_audio(
    writer: &mut OwnedWriteHalf,
    transport: &SessionTransport,
    rtp: &mut RtpSender,
    frame: &AudioFrame,
) -> Result<()> {
    match transport {
        SessionTransport::Tcp => {
            let mut buffer = Vec::with_capacity(frame.data.len() + 64);
            rtp.packetize_audio(frame, &mut buffer);
            write_with_timeout(writer, &buffer).await?;
        }
        SessionTransport::Udp { socket, peer, .. } => {
            let mut packets = Vec::new();
            rtp.packetize_audio_packets(frame, &mut packets);
            for packet in &packets {
                if let Err(error) = socket.send_to(packet, *peer).await {
                    elog_throttled("udp-send", Duration::from_secs(5), || {
                        format!("udp send to {peer} failed: {error}")
                    });
                    break;
                }
            }
        }
    }
    Ok(())
}

/// Consume client RTCP (Receiver Reports / BYE) so the paired UDP port stays
/// alive and does not answer with ICMP port-unreachable.
fn spawn_rtcp_reader(rtcp_socket: Arc<UdpSocket>, cancel: CancellationToken) {
    tokio::spawn(async move {
        let mut buffer = [0u8; 2048];
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                received = rtcp_socket.recv_from(&mut buffer) => {
                    if received.is_err() {
                        break;
                    }
                }
            }
        }
    });
}

pub(super) async fn handle_connection(
    socket: TcpStream,
    hub: Arc<Hub>,
    cancel: CancellationToken,
) -> Result<()> {
    let local_ip = socket.local_addr().ok().map(|addr| addr.ip());
    let peer_ip = socket.peer_addr().ok().map(|addr| addr.ip());
    let (read_half, mut writer) = socket.into_split();
    let (request_tx, mut request_rx) = mpsc::channel::<Option<Request>>(8);
    let connection_cancel = cancel.child_token();
    let _cancel_guard = CancelGuard(connection_cancel.clone());
    let reader_cancel = connection_cancel.clone();
    tokio::spawn(async move {
        let mut reader = BufReader::new(read_half);
        loop {
            tokio::select! {
                _ = reader_cancel.cancelled() => break,
                result = read_request(&mut reader) => {
                    match result {
                        Ok(Some(request)) => {
                            if request_tx.send(Some(request)).await.is_err() {
                                break;
                            }
                        }
                        _ => {
                            let _ = request_tx.send(None).await;
                            break;
                        }
                    }
                }
            }
        }
    });

    let mut session: Option<ClientSession> = None;
    let mut last_request = Instant::now();
    let mut next_rtcp = tokio::time::Instant::now() + RTCP_INTERVAL;
    loop {
        let any_playing = session.as_ref().is_some_and(|s| {
            s.video.as_ref().is_some_and(|track| track.playing)
                || s.audio.as_ref().is_some_and(|track| track.playing)
        });
        let idle = if any_playing { PLAYING_IDLE } else { SESSION_IDLE };
        let idle_deadline = tokio::time::Instant::from_std(last_request + idle);
        let incoming = if any_playing {
            let active = session.as_mut().expect("playing session");
            let stream = active.stream.clone();
            let stream_cancel = stream.cancel.clone();
            let video_rx = &mut active.video_rx;
            let audio_rx = &mut active.audio_rx;
            let (mut video_rtp, video_transport, mut video_need) = match active.video.as_mut() {
                Some(track) => (
                    Some(&mut track.rtp),
                    Some(&track.transport),
                    Some(&mut track.need_keyframe),
                ),
                None => (None, None, None),
            };
            let (mut audio_rtp, audio_transport) = match active.audio.as_mut() {
                Some(track) => (Some(&mut track.rtp), Some(&track.transport)),
                None => (None, None),
            };
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = stream_cancel.cancelled() => break,
                _ = tokio::time::sleep_until(idle_deadline) => break,
                _ = tokio::time::sleep_until(next_rtcp) => {
                    if let (Some(rtp), Some(transport)) = (video_rtp.as_deref(), video_transport) {
                        send_rtcp_report(transport, rtp, stream.last_pts.load(Ordering::Relaxed)).await;
                    }
                    if let (Some(rtp), Some(transport)) = (audio_rtp.as_deref(), audio_transport) {
                        send_rtcp_report(
                            transport,
                            rtp,
                            stream.audio_last_pts.load(Ordering::Relaxed),
                        )
                        .await;
                    }
                    next_rtcp = tokio::time::Instant::now() + RTCP_INTERVAL;
                    continue;
                }
                incoming = request_rx.recv() => incoming,
                frame = recv_video(video_rx) => {
                    match frame {
                        Ok(frame) => {
                            let (Some(rtp), Some(transport), Some(need)) = (
                                video_rtp.as_deref_mut(),
                                video_transport,
                                video_need.as_deref_mut(),
                            ) else {
                                continue;
                            };
                            if *need {
                                if !frame.keyframe { continue; }
                                *need = false;
                            }
                            let params = if frame.keyframe { stream.current_params() } else { None };
                            send_video(&mut writer, transport, rtp, frame.as_ref(), params.as_ref()).await?;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            if let Some(need) = video_need.as_deref_mut() {
                                *need = true;
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                    continue;
                }
                frame = recv_audio(audio_rx) => {
                    match frame {
                        Ok(frame) => {
                            let (Some(rtp), Some(transport)) = (audio_rtp.as_deref_mut(), audio_transport) else {
                                continue;
                            };
                            send_audio(&mut writer, transport, rtp, frame.as_ref()).await?;
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(broadcast::error::RecvError::Closed) => {}
                    }
                    continue;
                }
            }
        } else {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep_until(idle_deadline) => break,
                incoming = request_rx.recv() => incoming,
            }
        };
        let Some(Some(request)) = incoming else {
            break;
        };
        last_request = Instant::now();
        let cseq = request.cseq;
        match request.method.as_str() {
            "OPTIONS" => {
                respond(
                    &mut writer,
                    200,
                    "OK",
                    cseq,
                    &[("Public", "OPTIONS, DESCRIBE, SETUP, PLAY, PAUSE, TEARDOWN, GET_PARAMETER, SET_PARAMETER")],
                    &[],
                )
                .await?;
            }
            "DESCRIBE" => {
                let Some(did) = did_from_uri(&request.uri) else {
                    respond(&mut writer, 404, "Not Found", cseq, &[], &[]).await?;
                    continue;
                };
                let Some(stream) = hub.stream(&did) else {
                    let message = "too many concurrent streams";
                    respond(
                        &mut writer,
                        503,
                        "Service Unavailable",
                        cseq,
                        &[
                            ("Content-Type", "text/plain"),
                            ("Content-Length", &message.len().to_string()),
                        ],
                        message.as_bytes(),
                    )
                    .await?;
                    continue;
                };
                match stream.wait_params(DESCRIBE_WAIT).await {
                    Some(params) => {
                        // The camera only reveals its audio codec in the first
                        // audio packet; wait briefly so the SDP can advertise the
                        // audio track (trackID=1). Without audio (or in mirror
                        // mode) the SDP stays video-only.
                        let audio = if stream.audio_requested() {
                            stream.wait_audio_params(AUDIO_DESCRIBE_WAIT).await
                        } else {
                            None
                        };
                        let sdp = sdp(&did, &params, audio.as_ref(), local_ip);
                        let content_base = format!("{}/", request.uri.trim_end_matches('/'));
                        let length = sdp.len().to_string();
                        respond(
                            &mut writer,
                            200,
                            "OK",
                            cseq,
                            &[
                                ("Content-Type", "application/sdp"),
                                ("Content-Base", &content_base),
                                ("Content-Length", &length),
                            ],
                            sdp.as_bytes(),
                        )
                        .await?;
                    }
                    None => {
                        let message = "camera stream not ready";
                        respond(
                            &mut writer,
                            503,
                            "Service Unavailable",
                            cseq,
                            &[
                                ("Content-Type", "text/plain"),
                                ("Content-Length", &message.len().to_string()),
                            ],
                            message.as_bytes(),
                        )
                        .await?;
                    }
                }
            }
            "SETUP" => {
                let Some(did) = did_from_uri(&request.uri) else {
                    respond(&mut writer, 404, "Not Found", cseq, &[], &[]).await?;
                    continue;
                };
                let track_id = track_id_from_uri(&request.uri).unwrap_or(0);
                if track_id > 1 {
                    respond(&mut writer, 404, "Not Found", cseq, &[], &[]).await?;
                    continue;
                }
                if let Some(active) = session.as_ref() {
                    if request.header("session").is_some()
                        && !session_header_matches(active, &request)
                    {
                        respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                        continue;
                    }
                    if active.stream.did != did {
                        respond(
                            &mut writer,
                            455,
                            "Method Not Valid in This State",
                            cseq,
                            &[],
                            &[],
                        )
                        .await?;
                        continue;
                    }
                    let duplicate = if track_id == 0 {
                        active.video.is_some()
                    } else {
                        active.audio.is_some()
                    };
                    if duplicate {
                        respond(
                            &mut writer,
                            455,
                            "Method Not Valid in This State",
                            cseq,
                            &[],
                            &[],
                        )
                        .await?;
                        continue;
                    }
                }
                let Some(transport) = request.header("transport") else {
                    respond(&mut writer, 400, "Bad Request", cseq, &[], &[]).await?;
                    continue;
                };
                let Some(parsed) = parse_setup_transport(transport) else {
                    respond(
                        &mut writer,
                        461,
                        "Unsupported Transport",
                        cseq,
                        &[("Transport", transport)],
                        &[],
                    )
                    .await?;
                    continue;
                };
                let Some(stream) = hub.stream(&did) else {
                    let message = "too many concurrent streams";
                    respond(
                        &mut writer,
                        503,
                        "Service Unavailable",
                        cseq,
                        &[
                            ("Content-Type", "text/plain"),
                            ("Content-Length", &message.len().to_string()),
                        ],
                        message.as_bytes(),
                    )
                    .await?;
                    continue;
                };
                if track_id == 1 && stream.current_audio_params().is_none() {
                    respond(&mut writer, 404, "Not Found", cseq, &[], &[]).await?;
                    continue;
                }
                let guard = ConnectionGuard::new(stream.clone());
                let session_id = match session.as_ref() {
                    Some(active) => active.session_id.clone(),
                    None => format!("{:08X}", next_id()),
                };
                let ssrc = next_id();
                // Audio defaults to interleaved channels 2-3 when the client
                // omits `interleaved`, so it never collides with video 0-1.
                let parsed = match parsed {
                    SetupTransport::Tcp(_)
                        if track_id == 1 && parse_interleaved(transport).is_none() =>
                    {
                        SetupTransport::Tcp(2)
                    }
                    other => other,
                };
                let payload_type = if track_id == 1 {
                    stream
                        .current_audio_params()
                        .map(|params| params.codec.payload_type())
                        .unwrap_or(OPUS_PAYLOAD_TYPE)
                } else {
                    RTP_PAYLOAD_TYPE
                };
                let (rtp, session_transport, reply_transport) = match parsed {
                    SetupTransport::Tcp(channel) => {
                        let reply = format!(
                            "RTP/AVP/TCP;unicast;interleaved={}-{};ssrc={:08X}",
                            channel,
                            channel.wrapping_add(1),
                            ssrc
                        );
                        let sender = if track_id == 0 {
                            RtpSender::new(channel, ssrc)
                        } else {
                            RtpSender::new_audio(channel, ssrc, payload_type)
                        };
                        (sender, SessionTransport::Tcp, reply)
                    }
                    SetupTransport::Udp {
                        client_rtp,
                        client_rtcp,
                    } => {
                        let bind_ip = local_ip
                            .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
                        let (socket, rtcp_socket, server_port) =
                            match bind_udp_pair(bind_ip).await {
                                Ok(pair) => pair,
                                Err(error) => {
                                    elog(format!("udp bind on {bind_ip} failed: {error}"));
                                    respond(
                                        &mut writer,
                                        500,
                                        "Internal Server Error",
                                        cseq,
                                        &[],
                                        &[],
                                    )
                                    .await?;
                                    continue;
                                }
                            };
                        let socket = Arc::new(socket);
                        let rtcp_socket = Arc::new(rtcp_socket);
                        // Consume client RTCP (Receiver Reports / BYE) so the
                        // paired port is alive and does not answer with ICMP
                        // port-unreachable. The task ends with the connection.
                        spawn_rtcp_reader(rtcp_socket, connection_cancel.clone());
                        let Some(peer_ip) = peer_ip else {
                            respond(&mut writer, 500, "Internal Server Error", cseq, &[], &[])
                                .await?;
                            continue;
                        };
                        let peer = SocketAddr::new(peer_ip, client_rtp);
                        let peer_rtcp = SocketAddr::new(peer_ip, client_rtcp);
                        let reply = format!(
                            "RTP/AVP;unicast;client_port={}-{};server_port={}-{};ssrc={:08X}",
                            client_rtp,
                            client_rtcp,
                            server_port,
                            server_port.wrapping_add(1),
                            ssrc
                        );
                        let sender = if track_id == 0 {
                            RtpSender::new(0, ssrc)
                        } else {
                            RtpSender::new_audio(0, ssrc, payload_type)
                        };
                        (
                            sender,
                            SessionTransport::Udp {
                                socket,
                                peer,
                                peer_rtcp,
                            },
                            reply,
                        )
                    }
                };
                let session_header = format!("{session_id};timeout=60");
                respond(
                    &mut writer,
                    200,
                    "OK",
                    cseq,
                    &[("Transport", &reply_transport), ("Session", &session_header)],
                    &[],
                )
                .await?;
                let track = Track {
                    guard,
                    rtp,
                    transport: session_transport,
                    playing: false,
                    need_keyframe: true,
                };
                match session.as_mut() {
                    Some(active) => {
                        if track_id == 0 {
                            active.video = Some(track);
                        } else {
                            active.audio = Some(track);
                        }
                    }
                    None => {
                        let (video, audio) = if track_id == 0 {
                            (Some(track), None)
                        } else {
                            (None, Some(track))
                        };
                        session = Some(ClientSession {
                            session_id,
                            stream,
                            video,
                            audio,
                            video_rx: None,
                            audio_rx: None,
                        });
                    }
                }
            }
            "PLAY" => {
                let Some(active) = session.as_mut() else {
                    respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                    continue;
                };
                if !session_header_matches(active, &request) {
                    respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                    continue;
                }
                let stream = active.stream.clone();
                if let Some(track) = active.video.as_mut() {
                    if !track.playing {
                        active.video_rx = Some(stream.tx.subscribe());
                        track.guard.subscribe();
                        track.playing = true;
                    }
                    // Always resume at a keyframe so the decoder never starts (or
                    // resumes) from a P-frame with missing references.
                    track.need_keyframe = true;
                }
                if let Some(track) = active.audio.as_mut() {
                    if !track.playing {
                        active.audio_rx = Some(stream.audio_tx.subscribe());
                        track.guard.subscribe();
                        track.playing = true;
                    }
                }
                let base = base_uri(&request.uri);
                let mut infos = Vec::new();
                if let Some(track) = active.video.as_ref() {
                    infos.push(format!(
                        "url={base}/trackID=0;seq={};rtptime={}",
                        track.rtp.seq,
                        stream.last_pts.load(Ordering::Relaxed)
                    ));
                }
                if let Some(track) = active.audio.as_ref() {
                    infos.push(format!(
                        "url={base}/trackID=1;seq={};rtptime={}",
                        track.rtp.seq,
                        stream.audio_last_pts.load(Ordering::Relaxed)
                    ));
                }
                let rtp_info = infos.join(",");
                let session_header = format!("{};timeout=60", active.session_id);
                respond(
                    &mut writer,
                    200,
                    "OK",
                    cseq,
                    &[("Session", &session_header), ("RTP-Info", &rtp_info)],
                    &[],
                )
                .await?;
                // UDP: send immediate Sender Reports so the client gets sync
                // info right away and the NAT mappings are established, then
                // keep sending them every RTCP_INTERVAL while playing.
                if let Some(track) = active.video.as_ref() {
                    send_rtcp_report(
                        &track.transport,
                        &track.rtp,
                        stream.last_pts.load(Ordering::Relaxed),
                    )
                    .await;
                }
                if let Some(track) = active.audio.as_ref() {
                    send_rtcp_report(
                        &track.transport,
                        &track.rtp,
                        stream.audio_last_pts.load(Ordering::Relaxed),
                    )
                    .await;
                }
                next_rtcp = tokio::time::Instant::now() + RTCP_INTERVAL;
            }
            "PAUSE" => {
                let Some(active) = session.as_mut() else {
                    respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                    continue;
                };
                if !session_header_matches(active, &request) {
                    respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                    continue;
                }
                active.video_rx = None;
                active.audio_rx = None;
                if let Some(track) = active.video.as_mut() {
                    track.playing = false;
                    track.need_keyframe = true;
                    track.guard.unsubscribe();
                }
                if let Some(track) = active.audio.as_mut() {
                    track.playing = false;
                    track.guard.unsubscribe();
                }
                let session_header = format!("{};timeout=60", active.session_id);
                respond(
                    &mut writer,
                    200,
                    "OK",
                    cseq,
                    &[("Session", &session_header)],
                    &[],
                )
                .await?;
            }
            "TEARDOWN" => {
                if let Some(active) = session.as_ref() {
                    if !session_header_matches(active, &request) {
                        respond(&mut writer, 454, "Session Not Found", cseq, &[], &[]).await?;
                        continue;
                    }
                    let session_header = active.session_id.clone();
                    respond(
                        &mut writer,
                        200,
                        "OK",
                        cseq,
                        &[("Session", &session_header)],
                        &[],
                    )
                    .await?;
                } else {
                    respond(&mut writer, 200, "OK", cseq, &[], &[]).await?;
                }
                break;
            }
            "GET_PARAMETER" | "SET_PARAMETER" => {
                let headers: Vec<(&str, &str)> = session
                    .as_ref()
                    .map(|active| vec![("Session", active.session_id.as_str())])
                    .unwrap_or_default();
                respond(&mut writer, 200, "OK", cseq, &headers, &[]).await?;
            }
            _ => {
                respond(&mut writer, 501, "Not Implemented", cseq, &[], &[]).await?;
            }
        }
    }
    Ok(())
}

pub(super) fn did_from_uri(uri: &str) -> Option<String> {
    let path = if let Some(rest) = uri.strip_prefix("rtsp://") {
        rest.find('/').map(|index| &rest[index + 1..])?
    } else {
        uri.strip_prefix('/')?
    };
    let did = path.split(['/', '?']).next().unwrap_or("");
    if (4..=32).contains(&did.len())
        && did
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        Some(did.to_string())
    } else {
        None
    }
}

/// Track id from a control URL suffix (`.../trackID=0`), defaulting to video
/// (`0`) when the client uses the bare session URL.
pub(super) fn track_id_from_uri(uri: &str) -> Option<u8> {
    let tail = uri.trim_end_matches('/').rsplit('/').next()?;
    let rest = tail
        .strip_prefix("trackID=")
        .or_else(|| tail.strip_prefix("trackid="))?;
    rest.parse().ok()
}

/// Session URL without a trailing `/trackID=N`, used to build RTP-Info URLs.
pub(super) fn base_uri(uri: &str) -> String {
    let trimmed = uri.trim_end_matches('/');
    match trimmed.rsplit_once('/') {
        Some((head, tail))
            if tail.to_ascii_lowercase().starts_with("trackid=") =>
        {
            head.to_string()
        }
        _ => trimmed.to_string(),
    }
}

pub(super) fn parse_interleaved(transport: &str) -> Option<(u8, u8)> {
    for part in transport.split(';') {
        let Some((key, value)) = part.trim().split_once('=') else {
            continue;
        };
        if !key.trim().eq_ignore_ascii_case("interleaved") {
            continue;
        }
        let mut parts = value.trim().split('-');
        let first: u8 = parts.next()?.trim().parse().ok()?;
        let second: u8 = match parts.next() {
            Some(item) => item.trim().parse().ok()?,
            None => first.checked_add(1)?,
        };
        return Some((first, second));
    }
    None
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum SetupTransport {
    Tcp(u8),
    Udp {
        client_rtp: u16,
        client_rtcp: u16,
    },
}

/// Parse the client's `Transport` header for SETUP. The protocol token (the
/// part before the first `;`) decides TCP vs UDP, so a host name such as
/// `destination=tcp.example` cannot accidentally select interleaved mode.
pub(super) fn parse_setup_transport(transport: &str) -> Option<SetupTransport> {
    let lower = transport.to_ascii_lowercase();
    let protocol = transport.split(';').next().unwrap_or("").trim();
    if protocol.eq_ignore_ascii_case("RTP/AVP/TCP") || lower.contains("interleaved=") {
        return Some(SetupTransport::Tcp(
            parse_interleaved(transport).map(|channels| channels.0).unwrap_or(0),
        ));
    }
    if protocol.eq_ignore_ascii_case("RTP/AVP") || protocol.eq_ignore_ascii_case("RTP/AVP/UDP") {
        return parse_client_port(transport).map(|(client_rtp, client_rtcp)| SetupTransport::Udp {
            client_rtp,
            client_rtcp,
        });
    }
    None
}

fn parse_client_port(transport: &str) -> Option<(u16, u16)> {
    for part in transport.split(';') {
        let Some((key, value)) = part.trim().split_once('=') else {
            continue;
        };
        if !key.trim().eq_ignore_ascii_case("client_port") {
            continue;
        }
        let mut parts = value.trim().split('-');
        let first: u16 = parts.next()?.trim().parse().ok()?;
        let second: u16 = match parts.next() {
            Some(item) => item.trim().parse().ok()?,
            None => first.checked_add(1)?,
        };
        return Some((first, second));
    }
    None
}

/// Bind an even/odd UDP port pair (RTP, RTCP) for one session, retrying when
/// the OS picks a port whose successor is already in use.
pub(super) async fn bind_udp_pair(bind_ip: IpAddr) -> std::io::Result<(UdpSocket, UdpSocket, u16)> {
    let mut last_error = None;
    for _ in 0..32 {
        let rtp = UdpSocket::bind(SocketAddr::new(bind_ip, 0)).await?;
        let port = rtp.local_addr()?.port();
        if port == 0 || port == u16::MAX || port % 2 != 0 {
            continue;
        }
        match UdpSocket::bind(SocketAddr::new(bind_ip, port + 1)).await {
            Ok(rtcp) => return Ok((rtp, rtcp, port)),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::AddrNotAvailable,
            "no free UDP port pair",
        )
    }))
}

fn session_header_matches(active: &ClientSession, request: &Request) -> bool {
    let Some(value) = request.header("session") else {
        return false;
    };
    let requested = value.split(';').next().unwrap_or("").trim();
    !requested.is_empty() && requested == active.session_id
}

/// Remove H.264/H.265 emulation prevention bytes (`00 00 03` → `00 00`).
fn unescape_nal(nal: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(nal.len());
    let mut zeros = 0usize;
    for &byte in nal {
        if zeros >= 2 && byte == 0x03 {
            zeros = 0;
            continue;
        }
        out.push(byte);
        if byte == 0 {
            zeros += 1;
        } else {
            zeros = 0;
        }
    }
    out
}

pub(super) fn sdp(
    did: &str,
    params: &CodecParameters,
    audio: Option<&AudioParams>,
    local_ip: Option<IpAddr>,
) -> String {
    let origin = local_ip.map(|ip| ip.to_string()).unwrap_or_else(|| "0.0.0.0".to_string());
    let header = format!(
        "v=0\r\n\
         o=- 0 0 IN IP4 {origin}\r\n\
         s=mijia-desktop {did}\r\n\
         c=IN IP4 {origin}\r\n\
         t=0 0\r\n\
         a=control:*\r\n\
         m=video 0 RTP/AVP {RTP_PAYLOAD_TYPE}\r\n"
    );
    let media = match params.codec {
        Codec::H264 => {
            let sps = STANDARD.encode(&params.sps);
            let pps = STANDARD.encode(&params.pps);
            let profile = if params.sps.len() >= 4 {
                format!("{:02X}{:02X}{:02X}", params.sps[1], params.sps[2], params.sps[3])
            } else {
                "42001F".to_string()
            };
            format!(
                "a=rtpmap:{RTP_PAYLOAD_TYPE} H264/90000\r\n\
                 a=fmtp:{RTP_PAYLOAD_TYPE} packetization-mode=1;profile-level-id={profile};sprop-parameter-sets={sps},{pps}\r\n\
                 a=control:trackID=0\r\n"
            )
        }
        Codec::Hevc => {
            let vps = STANDARD.encode(params.vps.as_deref().unwrap_or(&[]));
            let sps = STANDARD.encode(&params.sps);
            let pps = STANDARD.encode(&params.pps);
            // RFC 7798 fmtp: profile/tier/level from the HEVC SPS
            // profile_tier_level (after removing emulation prevention bytes).
            let unescaped = unescape_nal(&params.sps);
            let extra = if unescaped.len() >= 15 {
                format!(
                    ";profile-id={};tier-flag={};level-id={}",
                    unescaped[3] & 0x1f,
                    (unescaped[3] >> 5) & 1,
                    unescaped[14]
                )
            } else {
                String::new()
            };
            format!(
                "a=rtpmap:{RTP_PAYLOAD_TYPE} H265/90000\r\n\
                 a=fmtp:{RTP_PAYLOAD_TYPE} sprop-vps={vps};sprop-sps={sps};sprop-pps={pps}{extra}\r\n\
                 a=control:trackID=0\r\n"
            )
        }
    };
    let audio_track = audio.map(audio_sdp).unwrap_or_default();
    format!("{header}{media}{audio_track}")
}

/// Audio media description for the passthrough audio track (`trackID=1`).
/// Payload formats follow RFC 7587 (Opus), RFC 3551 (PCMA/PCMU/L16).
fn audio_sdp(audio: &AudioParams) -> String {
    match audio.codec {
        AudioCodec::Pcma => format!(
            "m=audio 0 RTP/AVP {PCMA_PAYLOAD_TYPE}\r\n\
             a=rtpmap:{PCMA_PAYLOAD_TYPE} PCMA/8000\r\n\
             a=control:trackID=1\r\n"
        ),
        AudioCodec::Pcmu => format!(
            "m=audio 0 RTP/AVP {PCMU_PAYLOAD_TYPE}\r\n\
             a=rtpmap:{PCMU_PAYLOAD_TYPE} PCMU/8000\r\n\
             a=control:trackID=1\r\n"
        ),
        AudioCodec::Opus => format!(
            "m=audio 0 RTP/AVP {OPUS_PAYLOAD_TYPE}\r\n\
             a=rtpmap:{OPUS_PAYLOAD_TYPE} opus/48000/2\r\n\
             a=fmtp:{OPUS_PAYLOAD_TYPE} minptime=10;useinbandfec=1\r\n\
             a=control:trackID=1\r\n"
        ),
        AudioCodec::Pcm => format!(
            "m=audio 0 RTP/AVP {L16_PAYLOAD_TYPE}\r\n\
             a=rtpmap:{L16_PAYLOAD_TYPE} L16/{}/1\r\n\
             a=control:trackID=1\r\n",
            audio.codec.rtp_clock(audio.sample_rate)
        ),
    }
}

// ---------------------------------------------------------------------------
// RTP / H.264 + H.265 packetization
// ---------------------------------------------------------------------------
