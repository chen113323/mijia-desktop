//! Built-in RTSP server (RTP-over-TCP and RTP-over-UDP, H.264 and H.265).
//!
//! Exposes logged-in cameras as `rtsp://<bind>:<port>/<did>`. Streams are
//! created on demand when a client asks for a DID and shut down after an idle
//! period, so enabling the server does not keep every camera connected. Each
//! camera uses the desktop app's shared `camera::Connections` registry: when the
//! app already previews a camera the RTSP worker attaches as a shared-live
//! mirror, and when RTSP owns the camera the app can attach as a mirror too.
//! The TS chunks emitted as `media` events are demuxed back into Annex-B frames
//! and packetized into RTP (RFC 6184 FU-A / RFC 7798) over the RTSP TCP
//! connection (interleaved channels) or as UDP datagrams. When the camera
//! provides audio, the session enables listening and forwards the camera's
//! audio packets as a second RTP track (`trackID=1`, Opus / G.711 / L16
//! passthrough). No transcoding: the camera's own streams are forwarded as-is,
//! so CPU cost stays low.
//!
//! Module layout:
//! - `protocol`: RTSP/1.0 request handling, SDP, per-connection session state
//! - `rtp`: Annex-B splitting and H.264/H.265 + audio RTP packetization
//! - `ts`: MPEG-TS demuxing of camera `media` chunks
//!
//! Logs go to stderr and `rtsp.log` with a `[rtsp]` prefix and never contain
//! credentials.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;

use tokio::net::TcpListener;
use tokio::sync::{broadcast, Notify};
use tokio_util::sync::CancellationToken;

use crate::auth;
use crate::camera;
use crate::camera::power;
use crate::cloud::Cloud;
use crate::error::{AppError, Result};
use crate::models::{Device, Home};
use crate::spec::SpecRepository;

mod protocol;
mod rtp;
pub mod settings;
mod ts;

#[cfg(feature = "desktop")]
pub mod desktop;

#[cfg(test)]
mod tests;

use protocol::handle_connection;
use rtp::{split_annexb, AudioCodec, AudioFrame, AudioParams, Codec, CodecParameters, Frame};
use settings::{RtspSettings, RtspStore};
use ts::Demux;

const DESCRIBE_WAIT: Duration = Duration::from_secs(15);
/// How long DESCRIBE waits for the camera's audio parameters (codec/rate) after
/// the video parameters are ready. If nothing arrives the SDP stays video-only.
const AUDIO_DESCRIBE_WAIT: Duration = Duration::from_secs(2);
/// On-demand streaming: a camera session is closed after this long without any
/// RTSP client attached.
const IDLE_TTL: Duration = Duration::from_secs(60);
const REAP_INTERVAL: Duration = Duration::from_secs(5);
/// Hard limits so a LAN client (or a port scanner) cannot spawn unbounded
/// connections or camera workers.
const MAX_CONNECTIONS: usize = 32;
const MAX_STREAMS: usize = 16;
/// A connection that has not issued PLAY is closed after this long.
const SESSION_IDLE: Duration = Duration::from_secs(60);
/// A playing connection without any RTSP request for this long is reclaimed.
const PLAYING_IDLE: Duration = Duration::from_secs(600);
/// Maximum size of a single RTSP request line or header line.
const MAX_LINE: usize = 4096;
/// A client that stops reading must not block the connection task forever.
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Log file cap before rotating to `rtsp.log.1`.
const LOG_MAX_BYTES: u64 = 2 * 1024 * 1024;

fn log_path() -> Option<PathBuf> {
    static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
    PATH.get_or_init(|| {
        Some(
            dirs::data_local_dir()?
                .join("io.mijiadesktop.client")
                .join("rtsp.log"),
        )
    })
    .clone()
}

/// Append a diagnostic line to `rtsp.log` as well as stderr: release builds use
/// the Windows GUI subsystem, so stderr is not visible anywhere. The log file
/// handle is kept open for the process lifetime (rotated at `LOG_MAX_BYTES`)
/// and all writes/rotations are serialized by a mutex.
fn elog(msg: impl AsRef<str>) {
    let line = format!(
        "{} [rtsp] {}\n",
        chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
        msg.as_ref()
    );
    use std::io::Write;
    let _ = std::io::stderr().write_all(line.as_bytes());
    let Some(path) = log_path() else { return };
    static FILE: OnceLock<Mutex<Option<std::fs::File>>> = OnceLock::new();
    let mut guard = FILE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let open = |path: &std::path::Path| {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        std::fs::OpenOptions::new().create(true).append(true).open(path).ok()
    };
    if guard.is_none() {
        *guard = open(&path);
    }
    if std::fs::metadata(&path).is_ok_and(|meta| meta.len() > LOG_MAX_BYTES) {
        *guard = None;
        let _ = std::fs::rename(&path, path.with_extension("log.1"));
        *guard = open(&path);
    }
    if let Some(file) = guard.as_mut() {
        let _ = file.write_all(line.as_bytes());
    }
}

/// Rate-limited logging for noisy per-frame/per-client error paths: at most one
/// line per key per interval.
pub(super) fn elog_throttled(
    key: &'static str,
    interval: Duration,
    msg: impl FnOnce() -> String,
) {
    static LAST: OnceLock<Mutex<HashMap<&'static str, Instant>>> = OnceLock::new();
    let mut map = LAST
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let now = Instant::now();
    if map.get(key).is_some_and(|last| now.duration_since(*last) < interval) {
        return;
    }
    map.insert(key, now);
    drop(map);
    elog(msg());
}

fn mask(did: &str) -> String {
    let chars: Vec<char> = did.chars().collect();
    if chars.len() <= 6 {
        "***".to_string()
    } else {
        let head: String = chars[..4].iter().collect();
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("{head}****{tail}")
    }
}

fn next_id() -> u32 {
    static BASE: OnceLock<u32> = OnceLock::new();
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    // Unpredictable per-process base so session ids / SSRCs cannot be guessed.
    let base = *BASE.get_or_init(rand::random::<u32>);
    base.wrapping_add(COUNTER.fetch_add(0x9e37_79b9, Ordering::Relaxed))
}

/// Best-effort primary IPv4 address of this machine (no packet is sent; the
/// UDP connect only asks the OS which interface would route outbound traffic).
fn local_ipv4() -> Option<IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("8.8.8.8:80").ok()?;
    let ip = socket.local_addr().ok()?.ip();
    (!ip.is_unspecified()).then_some(ip)
}

fn io_error(context: &str, error: impl std::fmt::Display) -> AppError {
    AppError::new("rtspIo", format!("{context}: {error}"), false)
}

// ---------------------------------------------------------------------------
// Settings -> running server
// ---------------------------------------------------------------------------



pub struct Manager {
    settings: Arc<RtspStore>,
    connections: Arc<camera::Connections>,
    state: Mutex<Option<Running>>,
    last_error: Mutex<Option<String>>,
    /// Serializes `apply`/`stop` so concurrent settings changes cannot race on
    /// the listening socket.
    operation: tokio::sync::Mutex<()>,
}

struct Running {
    addr: SocketAddr,
    settings: Mutex<RtspSettings>,
    hub: Arc<Hub>,
    cancel: CancellationToken,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Manager {
    pub fn new(settings: Arc<RtspStore>) -> Self {
        Self::with_connections(settings, Arc::new(camera::Connections::default()))
    }

    /// Share the desktop app's camera connection registry so RTSP and the
    /// preview windows coordinate instead of opening competing sessions.
    pub(crate) fn with_connections(
        settings: Arc<RtspStore>,
        connections: Arc<camera::Connections>,
    ) -> Self {
        Self {
            settings,
            connections,
            state: Mutex::new(None),
            last_error: Mutex::new(None),
            operation: tokio::sync::Mutex::new(()),
        }
    }

    pub fn settings_snapshot(&self) -> RtspSettings {
        self.settings.get()
    }

    pub fn save_settings(&self, value: RtspSettings) -> Result<()> {
        self.settings.save(value)
    }

    pub fn port(&self) -> u16 {
        self.settings.get().port
    }

    pub fn status(&self) -> serde_json::Value {
        let settings = self.settings.get();
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let error = self.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(run) = guard.as_ref() {
            let bind = run.addr.ip();
            let host = if bind.is_unspecified() {
                local_ipv4().map(|ip| ip.to_string()).unwrap_or_else(|| "0.0.0.0".to_string())
            } else {
                bind.to_string()
            };
            return serde_json::json!({
                "state": "running",
                "port": run.addr.port(),
                "bind": bind.to_string(),
                "host": host,
                "error": error,
                "streams": run.hub.status(&host, run.addr.port()),
            });
        }
        let state = if !settings.enabled {
            "stopped"
        } else if error.is_some() {
            "error"
        } else {
            "starting"
        };
        serde_json::json!({
            "state": state,
            "port": settings.port,
            "bind": settings.bind,
            "error": error,
            "streams": [],
        })
    }

    /// Apply the current settings: stop the old server (if any) and start a new
    /// one when enabled. When only the quality changed the listener is kept and
    /// camera streams are restarted instead of rebinding the port.
    pub async fn apply(&self) {
        let _operation = self.operation.lock().await;
        let settings = self.settings.get();
        if !settings.enabled {
            self.stop_locked().await;
            *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            return;
        }
        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(run) = guard.as_ref() {
                if run.addr.port() == settings.port && run.addr.ip().to_string() == settings.bind {
                    let mut current = run.settings.lock().unwrap_or_else(|e| e.into_inner());
                    if current.quality != settings.quality {
                        run.hub.change_quality(&settings.quality);
                        *current = settings.clone();
                    }
                    *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
                    return;
                }
            }
        }
        let previous = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|run| run.settings.lock().unwrap_or_else(|e| e.into_inner()).clone());
        self.stop_locked().await;
        match start(&settings, self.connections.clone()).await {
            Ok(run) => {
                elog(format!("listening on rtsp://{}:{}", run.addr.ip(), run.addr.port()));
                *self.state.lock().unwrap_or_else(|e| e.into_inner()) = Some(run);
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            }
            Err(error) => {
                elog(format!("start failed: {}", error.message));
                let mut rolled_back = false;
                if let Some(old) = previous.clone().filter(|old| old.enabled) {
                    match start(&old, self.connections.clone()).await {
                        Ok(run) => {
                            elog(format!(
                                "rolled back to rtsp://{}:{}",
                                run.addr.ip(),
                                run.addr.port()
                            ));
                            *self.state.lock().unwrap_or_else(|e| e.into_inner()) = Some(run);
                            rolled_back = true;
                        }
                        Err(rollback) => {
                            elog(format!("rollback failed: {}", rollback.message));
                        }
                    }
                }
                // Keep the persisted settings in sync with the running server:
                // otherwise the UI would show the failed port/bind while the
                // old configuration is actually serving.
                if rolled_back {
                    if let Some(old) = previous.as_ref() {
                        if self.settings.get() != *old {
                            if let Err(error) = self.settings.save(old.clone()) {
                                elog(format!(
                                    "failed to persist rolled-back rtsp settings: {}",
                                    error.message
                                ));
                            }
                        }
                    }
                }
                let message = if rolled_back {
                    format!("新设置启动失败，已恢复原配置: {}", error.message)
                } else {
                    error.message
                };
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(message);
            }
        }
    }

    pub async fn stop(&self) {
        let _operation = self.operation.lock().await;
        self.stop_locked().await;
    }

    async fn stop_locked(&self) {
        let old = self.state.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(run) = old {
            run.cancel.cancel();
            run.hub.shutdown();
            // Wait until the listener and reaper have actually exited so a
            // following start() can rebind the same port without a race.
            for task in run.tasks {
                let _ = task.await;
            }
        }
    }

    /// Cancel every active camera stream while keeping the listener alive.
    /// Used when the account logs out or changes so streams from the previous
    /// account stop immediately.
    pub fn drop_streams(&self) {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(run) = guard.as_ref() {
            run.hub.shutdown();
        }
    }
}

async fn start(settings: &RtspSettings, connections: Arc<camera::Connections>) -> Result<Running> {
    let ip: IpAddr = settings
        .bind
        .parse()
        .map_err(|_| AppError::new("rtspBind", format!("无效的绑定地址: {}", settings.bind), false))?;
    let addr = SocketAddr::new(ip, settings.port);
    let listener = TcpListener::bind(addr).await.map_err(|e| {
        AppError::new(
            "rtspBind",
            format!("无法监听 RTSP 端口 {}（可能被占用或被防火墙拦截）: {e}", settings.port),
            false,
        )
    })?;
    let cancel = CancellationToken::new();
    let hub = Arc::new(Hub::new(settings.quality.clone(), connections));
    let reaper = hub.spawn_reaper(cancel.clone());
    let accept = {
        let hub = hub.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move { accept_loop(listener, hub, cancel).await })
    };
    Ok(Running {
        addr,
        settings: Mutex::new(settings.clone()),
        hub,
        cancel,
        tasks: vec![reaper, accept],
    })
}

// ---------------------------------------------------------------------------

struct Stream {
    did: String,
    quality: String,
    params: RwLock<Option<CodecParameters>>,
    params_ready: Notify,
    tx: broadcast::Sender<Arc<Frame>>,
    /// Passthrough audio frames from the camera (trackID=1), when the camera
    /// sends audio after the session enables listening.
    audio_tx: broadcast::Sender<Arc<AudioFrame>>,
    audio_params: RwLock<Option<AudioParams>>,
    audio_params_ready: Notify,
    /// Timestamp of the most recent audio frame, used for RTP-Info / RTCP SR.
    audio_last_pts: AtomicU32,
    /// (last camera timestamp in ms, last audio RTP timestamp) for clocking.
    audio_clock: Mutex<Option<(u64, u32)>>,
    /// Set by the session worker when it asks the camera to send audio.
    audio_requested: AtomicBool,
    cancel: CancellationToken,
    subscribers: AtomicUsize,
    /// RTSP connections that currently hold a SETUP session on this stream.
    connections: AtomicUsize,
    /// Last time this stream had a client attached (or any RTSP activity).
    last_active: Mutex<Instant>,
    state: Mutex<&'static str>,
    last_error: Mutex<Option<String>>,
    last_frame: Mutex<Option<Instant>>,
    /// Timestamp of the most recent published frame, used for RTP-Info.
    last_pts: AtomicU32,
}

impl Stream {
    fn new(did: &str, quality: &str) -> Self {
        let (tx, _) = broadcast::channel(64);
        let (audio_tx, _) = broadcast::channel(64);
        Self {
            did: did.to_string(),
            quality: quality.to_string(),
            params: RwLock::new(None),
            params_ready: Notify::new(),
            tx,
            audio_tx,
            audio_params: RwLock::new(None),
            audio_params_ready: Notify::new(),
            audio_last_pts: AtomicU32::new(0),
            audio_clock: Mutex::new(None),
            audio_requested: AtomicBool::new(false),
            cancel: CancellationToken::new(),
            subscribers: AtomicUsize::new(0),
            connections: AtomicUsize::new(0),
            last_active: Mutex::new(Instant::now()),
            state: Mutex::new("connecting"),
            last_error: Mutex::new(None),
            last_frame: Mutex::new(None),
            last_pts: AtomicU32::new(0),
        }
    }

    fn touch(&self) {
        *self.last_active.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
    }

    fn attach(&self) {
        self.subscribers.fetch_add(1, Ordering::AcqRel);
        self.touch();
    }

    fn detach(&self) {
        let _ = self.subscribers.fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
            Some(value.saturating_sub(1))
        });
        self.touch();
    }

    fn add_connection(&self) {
        self.connections.fetch_add(1, Ordering::AcqRel);
        self.touch();
    }

    fn remove_connection(&self) {
        let _ = self.connections.fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
            Some(value.saturating_sub(1))
        });
        self.touch();
    }

    fn is_idle(&self, ttl: Duration) -> bool {
        self.subscribers.load(Ordering::Acquire) == 0
            && self.connections.load(Ordering::Acquire) == 0
            && self
                .last_active
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .elapsed()
                >= ttl
    }

    fn set_state(&self, state: &'static str, error: Option<String>) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = state;
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = error;
    }

    fn publish(&self, pts: u32, annexb: Vec<u8>, codec: Codec) {
        let nals = split_annexb(&annexb);
        if nals.is_empty() {
            return;
        }
        let mut keyframe = false;
        let mut vps: Option<Vec<u8>> = None;
        let mut sps: Option<Vec<u8>> = None;
        let mut pps: Option<Vec<u8>> = None;
        for nal in &nals {
            match codec {
                Codec::H264 => match nal[0] & 0x1f {
                    5 => keyframe = true,
                    7 => sps = Some(nal.to_vec()),
                    8 => pps = Some(nal.to_vec()),
                    _ => {}
                },
                Codec::Hevc => match (nal[0] >> 1) & 0x3f {
                    16..=21 => keyframe = true,
                    32 => vps = Some(nal.to_vec()),
                    33 => sps = Some(nal.to_vec()),
                    34 => pps = Some(nal.to_vec()),
                    _ => {}
                },
            }
        }
        let previous = self.current_params().filter(|p| p.codec == codec);
        let next = match codec {
            Codec::H264 => match (sps, pps) {
                (Some(sps), Some(pps)) => Some(CodecParameters {
                    codec,
                    vps: None,
                    sps,
                    pps,
                }),
                _ => None,
            },
            Codec::Hevc => {
                let vps = vps.or_else(|| previous.as_ref().and_then(|p| p.vps.clone()));
                let sps = sps.or_else(|| previous.as_ref().map(|p| p.sps.clone()));
                let pps = pps.or_else(|| previous.as_ref().map(|p| p.pps.clone()));
                match (vps, sps, pps) {
                    (Some(vps), Some(sps), Some(pps)) => Some(CodecParameters {
                        codec,
                        vps: Some(vps),
                        sps,
                        pps,
                    }),
                    _ => None,
                }
            }
        };
        if let Some(next) = next {
            let mut guard = self.params.write().unwrap_or_else(|e| e.into_inner());
            if guard.as_ref() != Some(&next) {
                *guard = Some(next);
                drop(guard);
                self.params_ready.notify_waiters();
            }
        }
        *self.last_frame.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        self.last_pts.store(pts, Ordering::Relaxed);
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = "streaming";
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let ranges: Vec<(usize, usize)> = nals
            .iter()
            .map(|nal| {
                let start = nal.as_ptr() as usize - annexb.as_ptr() as usize;
                (start, start + nal.len())
            })
            .collect();
        let _ = self.tx.send(Arc::new(Frame {
            pts,
            data: annexb,
            keyframe,
            codec,
            nals: ranges,
        }));
    }

    fn current_params(&self) -> Option<CodecParameters> {
        self.params.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Forward one camera audio packet as-is (no transcoding). `timestamp_ms`
    /// is the camera's millisecond timestamp; the RTP timestamp advances on the
    /// codec's sample clock (48 kHz Opus, 8 kHz G.711, sample rate for L16).
    fn publish_audio(&self, codec: AudioCodec, sample_rate: u32, timestamp_ms: u64, data: Vec<u8>) {
        if data.is_empty() {
            return;
        }
        let clock = codec.rtp_clock(sample_rate);
        let pts = {
            let mut guard = self.audio_clock.lock().unwrap_or_else(|e| e.into_inner());
            let pts = match *guard {
                Some((last_ms, last_pts)) => {
                    let step = match codec.frame_samples(&data) {
                        Some(samples) if samples > 0 => u64::from(samples),
                        _ => {
                            let delta = timestamp_ms.saturating_sub(last_ms);
                            if (1..=500).contains(&delta) {
                                delta * u64::from(clock) / 1000
                            } else {
                                u64::from(clock / 50)
                            }
                        }
                    };
                    last_pts.wrapping_add(step as u32)
                }
                None => 0,
            };
            *guard = Some((timestamp_ms, pts));
            pts
        };
        let params = AudioParams {
            codec,
            sample_rate,
        };
        {
            let mut guard = self.audio_params.write().unwrap_or_else(|e| e.into_inner());
            if *guard != Some(params) {
                *guard = Some(params);
                drop(guard);
                self.audio_params_ready.notify_waiters();
            }
        }
        *self.last_frame.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        self.audio_last_pts.store(pts, Ordering::Relaxed);
        let _ = self.audio_tx.send(Arc::new(AudioFrame {
            pts,
            data,
            codec,
        }));
    }

    fn current_audio_params(&self) -> Option<AudioParams> {
        *self.audio_params.read().unwrap_or_else(|e| e.into_inner())
    }

    fn audio_requested(&self) -> bool {
        self.audio_requested.load(Ordering::Acquire)
    }

    /// Wait until the first audio frame reveals the codec and sample rate.
    async fn wait_audio_params(&self, timeout: Duration) -> Option<AudioParams> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(params) = self.current_audio_params() {
                return Some(params);
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return self.current_audio_params();
            };
            let notified = self.audio_params_ready.notified();
            tokio::pin!(notified);
            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep(remaining.min(Duration::from_millis(50))) => {}
            }
        }
    }

    /// Wait until VPS/SPS/PPS (or SPS/PPS for H.264) are known from the first keyframe.
    async fn wait_params(&self, timeout: Duration) -> Option<CodecParameters> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(params) = self.current_params() {
                return Some(params);
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return self.current_params();
            };
            let notified = self.params_ready.notified();
            tokio::pin!(notified);
            // Poll as a fallback so a notification fired between the check
            // above and the first poll cannot be lost.
            tokio::select! {
                _ = &mut notified => {}
                _ = tokio::time::sleep(remaining.min(Duration::from_millis(50))) => {}
            }
        }
    }
}

struct Hub {
    quality: RwLock<String>,
    connections: Arc<camera::Connections>,
    streams: Mutex<HashMap<String, Arc<Stream>>>,
    active_connections: AtomicUsize,
}

impl Hub {
    fn new(quality: String, connections: Arc<camera::Connections>) -> Self {
        Self {
            quality: RwLock::new(quality),
            connections,
            streams: Mutex::new(HashMap::new()),
            active_connections: AtomicUsize::new(0),
        }
    }

    /// Get or lazily create the stream for a DID and make sure its worker runs.
    /// Returns `None` once `MAX_STREAMS` distinct cameras are active.
    fn stream(self: &Arc<Self>, did: &str) -> Option<Arc<Stream>> {
        let mut map = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        map.retain(|_, stream| !stream.cancel.is_cancelled());
        if let Some(stream) = map.get(did) {
            stream.touch();
            return Some(stream.clone());
        }
        if map.len() >= MAX_STREAMS {
            return None;
        }
        let quality = self.quality.read().unwrap_or_else(|e| e.into_inner()).clone();
        let stream = Arc::new(Stream::new(did, &quality));
        map.insert(did.to_string(), stream.clone());
        drop(map);
        let worker_stream = stream.clone();
        let connections = self.connections.clone();
        let hub = self.clone();
        tokio::spawn(async move { worker(hub, worker_stream, connections).await });
        Some(stream)
    }

    fn remove_stream(&self, did: &str, stream: &Arc<Stream>) {
        let mut map = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        if map.get(did).is_some_and(|current| Arc::ptr_eq(current, stream)) {
            map.remove(did);
        }
    }

    /// Change the preferred quality: update the setting and restart all camera
    /// streams at the new quality without rebinding the RTSP listener.
    /// Change the preferred quality for new streams. Streams that are already
    /// running keep their current quality (and their connected clients) until
    /// they go idle and are stopped by the reaper; the next DESCRIBE/SETUP
    /// creates a stream with the new quality.
    fn change_quality(&self, quality: &str) {
        *self.quality.write().unwrap_or_else(|e| e.into_inner()) = quality.to_string();
        elog(format!(
            "quality changed to {quality}; applies to new streams (existing streams keep their current quality until idle)"
        ));
    }

    /// On-demand: stop camera sessions that have had no RTSP client for IDLE_TTL.
    fn spawn_reaper(self: &Arc<Self>, cancel: CancellationToken) -> tokio::task::JoinHandle<()> {
        let hub = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(REAP_INTERVAL) => {}
                }
                let expired: Vec<(String, Arc<Stream>)> = {
                    let mut map = hub.streams.lock().unwrap_or_else(|e| e.into_inner());
                    let stale: Vec<String> = map
                        .iter()
                        .filter(|(_, stream)| stream.is_idle(IDLE_TTL))
                        .map(|(did, _)| did.clone())
                        .collect();
                    stale
                        .into_iter()
                        .filter_map(|did| map.remove(&did).map(|stream| (did, stream)))
                        .collect()
                };
                for (did, stream) in expired {
                    elog(format!(
                        "idle stop did={} (no client for {}s)",
                        mask(&did),
                        IDLE_TTL.as_secs()
                    ));
                    stream.cancel.cancel();
                }
            }
        })
    }

    fn shutdown(&self) {
        let streams: Vec<Arc<Stream>> = self
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, s)| s)
            .collect();
        for stream in streams {
            stream.cancel.cancel();
        }
    }

    fn status(&self, host: &str, port: u16) -> serde_json::Value {
        let map = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        let mut rows: Vec<serde_json::Value> = map
            .values()
            .map(|s| {
                serde_json::json!({
                    "did": s.did,
                    "url": format!("rtsp://{}:{}/{}", host, port, s.did),
                    "state": *s.state.lock().unwrap_or_else(|e| e.into_inner()),
                    "clients": s.subscribers.load(Ordering::Relaxed),
                    "error": s.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone(),
                })
            })
            .collect();
        rows.sort_by(|a, b| a["did"].as_str().cmp(&b["did"].as_str()));
        serde_json::Value::Array(rows)
    }
}

async fn camera_dids() -> Result<Vec<String>> {
    let creds = auth::load()?
        .ok_or_else(|| AppError::new("notLoggedIn", "尚未登录小米账号", false))?;
    let cloud = Cloud::new(creds)?;
    let homes = cloud.homes().await?;
    let mut out: Vec<String> = Vec::new();
    for home in &homes {
        match cloud.devices(home, false).await {
            Ok(devices) => {
                for device in devices {
                    if camera::category_supported(&device) && !out.contains(&device.did) {
                        out.push(device.did.clone());
                    }
                }
            }
            Err(error) => elog(format!(
                "devices({}) failed: [{}] {}",
                mask(&home.id), error.kind, error.message
            )),
        }
    }
    Ok(out)
}

/// List DIDs of cameras visible to the logged-in account (diagnostics).
pub async fn discover_cameras() -> Result<Vec<String>> {
    tokio::time::timeout(Duration::from_secs(30), camera_dids())
        .await
        .map_err(|_| AppError::new("deviceLookupTimeout", "查询摄像头超时", true))?
}

async fn find_device(cloud: &Arc<Cloud>, did: &str) -> Result<(Home, Device)> {
    let homes = cloud.homes().await?;
    for home in &homes {
        if let Ok(devices) = cloud.devices(home, false).await {
            if let Some(device) = devices.into_iter().find(|d| d.did == did) {
                return Ok((home.clone(), device));
            }
        }
    }
    Err(AppError::new(
        "deviceNotFound",
        format!("设备 {} 不在当前账号的任何家庭中", mask(did)),
        false,
    ))
}

/// Errors that reconnecting cannot fix (logged out, unknown device, not a
/// camera): the worker stops instead of retrying forever.
fn is_permanent_error(error: &AppError) -> bool {
    matches!(
        error.kind.as_str(),
        "notLoggedIn" | "deviceNotFound" | "unsupported"
    )
}

/// Reconnecting worker: opens the camera session and feeds frames to the hub.
async fn worker(hub: Arc<Hub>, stream: Arc<Stream>, connections: Arc<camera::Connections>) {
    let cancel = stream.cancel.clone();
    let mut backoff = 1u64;
    loop {
        if cancel.is_cancelled() {
            break;
        }
        stream.set_state("connecting", None);
        let mut produced = false;
        match run_session(&stream, &connections, &cancel, &mut produced).await {
            Ok(()) => {
                if cancel.is_cancelled() {
                    break;
                }
                // The camera ended the session on its own; keep the RTSP client
                // attached and reconnect with backoff instead of leaving a dead
                // stream in the hub.
                elog(format!(
                    "stream {} ended by camera, reconnecting",
                    mask(&stream.did)
                ));
                stream.set_state("stopped", None);
                if produced {
                    backoff = 1;
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(backoff)) => {}
                }
                backoff = (backoff * 2).min(30);
            }
            Err(error) => {
                if cancel.is_cancelled() {
                    break;
                }
                elog(format!(
                    "stream {} error: [{}] {}",
                    mask(&stream.did),
                    error.kind,
                    error.message
                ));
                stream.set_state("error", Some(format!("[{}] {}", error.kind, error.message)));
                // Permanent errors cannot be fixed by reconnecting; stop the
                // worker (and drop the stream) instead of retrying every 30s
                // and burning cloud quota while a client keeps the session.
                if is_permanent_error(&error) {
                    elog(format!(
                        "stream {} stopped: permanent error [{}]",
                        mask(&stream.did),
                        error.kind
                    ));
                    break;
                }
                if produced || error.kind == "cameraInUse" {
                    backoff = 1;
                }
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(backoff)) => {}
                }
                backoff = (backoff * 2).min(30);
            }
        }
    }
    cancel.cancel();
    hub.remove_stream(&stream.did, &stream);
}

/// One camera session, mirroring the live monitor's open flow.
async fn run_session(
    stream: &Arc<Stream>,
    connections: &Arc<camera::Connections>,
    cancel: &CancellationToken,
    produced: &mut bool,
) -> Result<()> {
    let did = stream.did.clone();
    let creds = auth::load()?
        .ok_or_else(|| AppError::new("notLoggedIn", "尚未登录小米账号", false))?;
    let cloud = Arc::new(Cloud::new(creds)?);
    let (home, device) = tokio::time::timeout(
        Duration::from_secs(20),
        find_device(&cloud, &did),
    )
    .await
    .map_err(|_| AppError::new("deviceLookupTimeout", "查询摄像头超时", true))??;
    if !camera::category_supported(&device) {
        return Err(AppError::new("unsupported", "设备不是摄像头", false));
    }
    let stop = Arc::new(AtomicBool::new(false));
    // Shared so a detached task can enable the camera's audio channel without
    // blocking the video read loop.
    let sessions = Arc::new(camera::Sessions::default());
    let ticket = sessions.begin();
    // If a desktop window already previews this camera, mirror its shared live
    // transport instead of opening a competing session to the device.
    let (session_id, mirrored) = if let Some(id) = sessions.subscribe_live(
        connections,
        cloud.clone(),
        &home.id,
        1,
        &device,
        ticket,
    )? {
        elog(format!("mirroring desktop live did={}", mask(&did)));
        (id, true)
    } else {
        let panel = SpecRepository::new()?.panel(&device).await?;
        let gate = connections.privacy(&cloud, &device)?;
        let revision = gate.revision()?;
        let intent = power::PlaybackIntent {
            manual: true,
            single_wake: true,
        };
        let mut reading = power::inspect_for_playback(
            &cloud,
            &panel,
            device.shared_read_only,
            device.online,
            intent,
        )
        .await?;
        let (privacy, revision) = gate.observe(reading.privacy, revision)?;
        reading.privacy = privacy;
        power::allow_playback(privacy, reading.prior.as_ref(), intent)?;
        // Claim the camera in the shared registry before negotiating so a
        // desktop preview cannot open a second session concurrently.
        let claim = connections.claim(&did, "rtsp", cloud.clone())?;
        let host = camera::resolve_camera_host(&cloud, &home, &device)
            .await
            .unwrap_or(None);
        let mut config = tokio::time::timeout(
            Duration::from_secs(18),
            camera::open_live(
                &cloud, &home, &device, &panel, host, &reading, intent, gate, revision,
                || !cancel.is_cancelled(),
            ),
        )
        .await
        .map_err(|_| AppError::new("videoConnectTimeout", "camera video connect timeout (18s)", true))??;
        config.select_quality(&stream.quality)?;
        camera::cloud_live::prepare(&mut config, &cloud, &home, &device, &panel, &reading);
        config.cancellable(stop.clone());
        // Publish a shared live stream so desktop windows can attach as mirrors.
        config.share_live(cloud.clone(), &home.id, &device);
        let id = sessions.start_reserved(
            home.id.clone(),
            1,
            did.clone(),
            config,
            ticket,
            Some(claim),
        )?;
        (id, false)
    };
    elog(format!(
        "session started did={} quality={} mode={}",
        mask(&did),
        stream.quality,
        if mirrored { "mirror" } else { "owner" }
    ));
    if !mirrored {
        // Ask the camera for its audio stream. `Operation::Listen` answers when
        // the first audio packet arrives (or fails after ~8s); run it in the
        // background so video frames keep draining from the session queue.
        stream.audio_requested.store(true, Ordering::Release);
        let sessions = sessions.clone();
        let home_id = home.id.clone();
        let listen_did = did.clone();
        let listen_session = session_id.clone();
        tokio::spawn(async move {
            match sessions
                .command(
                    &home_id,
                    1,
                    &listen_did,
                    &listen_session,
                    camera::media_control::Operation::Listen { enabled: true },
                    None,
                )
                .await
            {
                Ok(_) => elog(format!("audio listen enabled did={}", mask(&listen_did))),
                Err(error) => elog(format!(
                    "audio listen unavailable did={}: [{}] {}",
                    mask(&listen_did),
                    error.kind,
                    error.message
                )),
            }
        });
    }
    let mut demux = Demux::default();
    let outcome: Result<()> = 'session: loop {
        if cancel.is_cancelled() {
            break Ok(());
        }
        let events = match sessions.read(&home.id, 1, &did, &session_id) {
            Ok(events) => events,
            Err(error) => break Err(error),
        };
        for event in events {
            match event.state {
                "media" => {
                    let Some(data) = event.data.as_deref() else { continue };
                    let Ok(bytes) = STANDARD.decode(data) else {
                        elog_throttled("media-decode", Duration::from_secs(5), || {
                            "warn: media chunk base64 decode failed".to_string()
                        });
                        continue;
                    };
                    let codec = match event.codec {
                        Some("hevc") => Codec::Hevc,
                        _ => Codec::H264,
                    };
                    for (pts, annexb) in demux.push(&bytes) {
                        *produced = true;
                        stream.publish(pts, annexb, codec);
                    }
                    let sync_errors = demux.take_sync_errors();
                    if sync_errors > 0 {
                        elog_throttled("ts-sync", Duration::from_secs(5), || {
                            format!("warn: {sync_errors} TS packets lost 0x47 sync")
                        });
                    }
                }
                "audio" => {
                    let Some(data) = event.data.as_deref() else { continue };
                    let Ok(payload) = STANDARD.decode(data) else {
                        elog_throttled("audio-decode", Duration::from_secs(5), || {
                            "warn: audio chunk base64 decode failed".to_string()
                        });
                        continue;
                    };
                    let codec = match event.codec {
                        Some("opus") => AudioCodec::Opus,
                        Some("pcma") => AudioCodec::Pcma,
                        Some("pcmu") => AudioCodec::Pcmu,
                        Some("pcm") => AudioCodec::Pcm,
                        other => {
                            elog_throttled("audio-codec", Duration::from_secs(30), || {
                                format!("warn: unsupported camera audio codec {other:?}")
                            });
                            continue;
                        }
                    };
                    let sample_rate = event.sample_rate.unwrap_or(match codec {
                        AudioCodec::Opus => 48_000,
                        AudioCodec::Pcma | AudioCodec::Pcmu | AudioCodec::Pcm => 8_000,
                    });
                    *produced = true;
                    stream.publish_audio(codec, sample_rate, event.timestamp.unwrap_or(0), payload);
                }
                "error" => {
                    let error = event.error.unwrap_or_else(|| {
                        AppError::new("videoError", "session error without detail", true)
                    });
                    break 'session Err(error);
                }
                "stopped" => break 'session Ok(()),
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    stop.store(true, Ordering::Release);
    let _ = sessions.stop(&home.id, 1, &did, &session_id);
    outcome
}

// ---------------------------------------------------------------------------
// Connection accept loop
// ---------------------------------------------------------------------------

async fn accept_loop(listener: TcpListener, hub: Arc<Hub>, cancel: CancellationToken) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            accepted = listener.accept() => {
                match accepted {
                    Ok((socket, peer)) => {
                        let count = hub.active_connections.fetch_add(1, Ordering::AcqRel) + 1;
                        if count > MAX_CONNECTIONS {
                            hub.active_connections.fetch_sub(1, Ordering::AcqRel);
                            elog(format!("rejecting {peer}: connection limit reached"));
                            drop(socket);
                            continue;
                        }
                        let hub = hub.clone();
                        let cancel = cancel.clone();
                        tokio::spawn(async move {
                            let _ = socket.set_nodelay(true);
                            if let Err(error) = handle_connection(socket, hub.clone(), cancel).await {
                                elog(format!("client {peer} closed: {}", error.message));
                            }
                            hub.active_connections.fetch_sub(1, Ordering::AcqRel);
                        });
                    }
                    Err(error) => {
                        elog(format!("accept failed: {error}"));
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    }
}
