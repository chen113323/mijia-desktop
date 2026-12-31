use super::protocol::{
    bind_udp_pair, did_from_uri, parse_interleaved, parse_setup_transport, sdp, SetupTransport,
};
use super::rtp::{split_annexb, Codec, CodecParameters, Frame, RtpSender, RTP_PAYLOAD_TYPE};
use super::ts::{demux_ts, Demux};
use super::*;
use crate::camera::ts::Mux;
use std::net::{IpAddr, Ipv4Addr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};


    #[test]
    fn split_annexb_handles_three_and_four_byte_start_codes() {
        let data = [0, 0, 0, 1, 0x67, 1, 2, 0, 0, 1, 0x68, 3, 0, 0, 0, 1, 0x65, 4, 5];
        let nals = split_annexb(&data);
        assert_eq!(nals.len(), 3);
        assert_eq!(nals[0], &[0x67, 1, 2]);
        assert_eq!(nals[1], &[0x68, 3]);
        assert_eq!(nals[2], &[0x65, 4, 5]);
    }

    #[test]
    fn demux_ts_recovers_the_muxed_annex_b_frame() {
        let frame = [0, 0, 0, 1, 0x65, 9, 8, 7, 6];
        let ts = Mux::default().video(4, 0, &frame, true).unwrap();
        let frames = demux_ts(&ts);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].1, frame);
        assert!(frames[0].0 > 0);
    }

    #[test]
    fn rtp_packetizer_fragments_large_nals_with_fu_a() {
        let mut sender = RtpSender::new(0, 0x1122_3344);
        let mut nal = vec![0x65];
        nal.extend(std::iter::repeat(0xaa).take(4000));
        let frame = Frame::new(
            90000,
            [&[0, 0, 0, 1][..], &nal].concat(),
            true,
            Codec::H264,
        );
        let mut out = Vec::new();
        sender.packetize_frame(&frame, None, &mut out);
        // 4001-byte NAL -> 3 FU-A fragments
        let mut packets = Vec::new();
        let mut cursor = 0;
        while cursor < out.len() {
            assert_eq!(out[cursor], b'$');
            let len = u16::from_be_bytes([out[cursor + 2], out[cursor + 3]]) as usize;
            packets.push(&out[cursor + 4..cursor + 4 + len]);
            cursor += 4 + len;
        }
        assert_eq!(packets.len(), 3);
        assert_eq!(packets[0][0], 0x80);
        assert_eq!(packets[0][1] & 0x7f, RTP_PAYLOAD_TYPE);
        assert_eq!(packets[0][12] & 0x1f, 28);
        assert_eq!(packets[0][13] & 0x80, 0x80);
        assert_eq!(packets[2][13] & 0x40, 0x40);
        assert_eq!(packets[2][1] & 0x80, 0x80);
    }

    #[test]
    fn hevc_packetizer_emits_single_nal_and_fu_packets() {
        let mut sender = RtpSender::new(0, 0x5566_7788);
        let vps = [0x40u8, 0x01, 0x0c, 0x01];
        let sps = [0x42u8, 0x01, 0x01, 0x01];
        let pps = [0x44u8, 0x01, 0xc1, 0x72];
        let mut idr = vec![0x26u8, 0x01];
        idr.extend(std::iter::repeat(0xbb).take(5000));
        let data: Vec<u8> = keyframe_annexb(&vps, &sps, &pps).into_iter().chain(
            std::iter::once(0u8)
                .chain(std::iter::once(0u8))
                .chain(std::iter::once(0u8))
                .chain(std::iter::once(1u8))
                .chain(idr.iter().copied()),
        ).collect();
        let frame = Frame::new(90000, data, true, Codec::Hevc);
        let params = CodecParameters {
            codec: Codec::Hevc,
            vps: Some(vps.to_vec()),
            sps: sps.to_vec(),
            pps: pps.to_vec(),
        };
        let mut out = Vec::new();
        sender.packetize_frame(&frame, Some(&params), &mut out);
        let mut packets = Vec::new();
        let mut cursor = 0;
        while cursor < out.len() {
            assert_eq!(out[cursor], b'$');
            let len = u16::from_be_bytes([out[cursor + 2], out[cursor + 3]]) as usize;
            packets.push(&out[cursor + 4..cursor + 4 + len]);
            cursor += 4 + len;
        }
        // VPS, SPS, PPS single packets then FU fragments of the IDR
        assert_eq!(packets.len(), 3 + 4);
        assert_eq!((packets[0][12] >> 1) & 0x3f, 32);
        assert_eq!((packets[1][12] >> 1) & 0x3f, 33);
        assert_eq!((packets[2][12] >> 1) & 0x3f, 34);
        assert_eq!((packets[3][12] >> 1) & 0x3f, 49);
        assert_eq!(packets[3][13], 0x01);
        assert_eq!(packets[3][14], 0x80 | 19);
        assert_eq!(packets[6][14], 0x40 | 19);
        assert_eq!(packets[6][1] & 0x80, 0x80);
        assert_eq!(packets[0][12] >> 1, 32);
    }

    #[test]
    fn hevc_sdp_uses_h265_and_sprop_parameters() {
        // HEVC SPS with emulation prevention bytes (00 00 03) before level_idc.
        let sps = vec![
            0x42, 0x01, 0x01, 0x01, 0x60, 0x00, 0x00, 0x03, 0x00, 0x00, 0x03, 0x00, 0x00, 0x03,
            0x00, 0x00, 0x03, 0x00, 0x5d,
        ];
        let params = CodecParameters {
            codec: Codec::Hevc,
            vps: Some(vec![0x40, 0x01]),
            sps,
            pps: vec![0x44, 0x01],
        };
        let text = sdp("123456", &params, Some(IpAddr::V4(std::net::Ipv4Addr::new(192, 168, 0, 2))));
        assert!(text.contains("a=rtpmap:96 H265/90000"));
        assert!(text.contains("sprop-vps="));
        assert!(text.contains("sprop-sps="));
        assert!(text.contains("sprop-pps="));
        assert!(text.contains("profile-id=1;tier-flag=0;level-id=93"));
        assert!(text.contains("a=control:trackID=0"));
        assert!(text.contains("c=IN IP4 192.168.0.2"));
        let short = CodecParameters {
            codec: Codec::Hevc,
            vps: Some(vec![0x40, 0x01]),
            sps: vec![0x42, 0x01],
            pps: vec![0x44, 0x01],
        };
        let text = sdp("123456", &short, None);
        assert!(!text.contains("profile-id="));
        assert!(text.contains("c=IN IP4 0.0.0.0"));
        // Real camera SPS contains emulation prevention bytes before level_idc.
        let escaped = [
            0x42, 0x01, 0x01, 0x01, 0x60, 0x00, 0x00, 0x03, 0x00, 0x00, 0x03, 0x00, 0x00, 0x03,
            0x00, 0x00, 0x03, 0x00, 0x96, 0xa0,
        ];
        let params = CodecParameters {
            codec: Codec::Hevc,
            vps: Some(vec![0x40, 0x01]),
            sps: escaped.to_vec(),
            pps: vec![0x44, 0x01],
        };
        let text = sdp("123456", &params, None);
        assert!(text.contains("profile-id=1;tier-flag=0;level-id=150"), "{text}");
    }

    #[test]
    fn uri_and_transport_parsing() {
        assert_eq!(did_from_uri("rtsp://127.0.0.1:8554/1234567890").as_deref(), Some("1234567890"));
        assert_eq!(did_from_uri("rtsp://127.0.0.1:8554/1234567890/trackID=0").as_deref(), Some("1234567890"));
        assert_eq!(did_from_uri("/123456").as_deref(), Some("123456"));
        assert!(did_from_uri("rtsp://127.0.0.1:8554/").is_none());
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast;interleaved=0-1"), Some((0, 1)));
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast;INTERLEAVED=2-3"), Some((2, 3)));
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast"), None);
    }

    async fn read_response(stream: &mut TcpStream) -> (u16, String, Vec<u8>) {
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        loop {
            let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte))
                .await
                .expect("response timeout")
                .unwrap();
            assert!(read > 0, "connection closed before response");
            head.push(byte[0]);
            if head.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        let text = String::from_utf8_lossy(&head).to_string();
        let status = text
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok())
            .unwrap_or_else(|| panic!("status line: {:?}", text));
        let length = text
            .lines()
            .find_map(|line| {
                let lower = line.to_ascii_lowercase();
                lower
                    .strip_prefix("content-length:")
                    .and_then(|value| value.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        let mut body = vec![0u8; length];
        if length > 0 {
            tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut body))
                .await
                .expect("body timeout")
                .unwrap();
        }
        (status, text, body)
    }

    fn keyframe_annexb(sps: &[u8], pps: &[u8], idr: &[u8]) -> Vec<u8> {
        let mut data = Vec::new();
        for unit in [sps, pps, idr] {
            data.extend_from_slice(&[0, 0, 0, 1]);
            data.extend_from_slice(unit);
        }
        data
    }

    #[tokio::test]
    async fn rtsp_handshake_serves_sdp_and_rtp_over_tcp() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn(accept_loop(listener, hub.clone(), cancel.clone()));
        let mut client = TcpStream::connect(addr).await.unwrap();

        let sps = [0x67u8, 0x42, 0x00, 0x1f, 0xaa];
        let pps = [0x68u8, 0xce, 0x3c, 0x80];
        let idr = [0x65u8, 1, 2, 3, 4];
        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);

        client
            .write_all(b"OPTIONS rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 1\r\n\r\n")
            .await
            .unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains("DESCRIBE"));

        client
            .write_all(b"DESCRIBE rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 2\r\nAccept: application/sdp\r\n\r\n")
            .await
            .unwrap();
        let (status, head, body) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains("application/sdp"));
        let sdp = String::from_utf8(body).unwrap();
        assert!(sdp.contains("m=video 0 RTP/AVP 96"));
        assert!(sdp.contains("profile-level-id=42001F"));
        assert!(sdp.contains("sprop-parameter-sets="));

        client
            .write_all(b"SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 3\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
            .await
            .unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains("RTP/AVP/TCP;unicast;interleaved=0-1"));
        let session = head
            .lines()
            .find_map(|line| line.strip_prefix("Session:"))
            .and_then(|value| value.split(';').next())
            .unwrap()
            .trim()
            .to_string();

        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 4\r\nSession: {session}\r\nRange: npt=0.000-\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains("RTP-Info:"));
        let expected_seq = head
            .lines()
            .find_map(|line| line.strip_prefix("RTP-Info:"))
            .and_then(|value| value.split(';').find_map(|part| part.strip_prefix("seq=")))
            .and_then(|value| value.trim().parse::<u16>().ok())
            .expect("RTP-Info seq");

        // A P-frame published right after PLAY must be held back until the next
        // keyframe so the decoder never starts with missing references.
        let p_frame = [0u8, 0, 0, 1, 0x41, 9, 9];
        stream.publish(90000, p_frame.to_vec(), Codec::H264);
        let mut probe = [0u8; 4];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), client.read_exact(&mut probe))
                .await
                .is_err(),
            "P-frame must not be sent before a keyframe"
        );

        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);

        let mut seen = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut first_seq = None;
        while seen.len() < 3 {
            let mut header = [0u8; 4];
            tokio::time::timeout_at(deadline, client.read_exact(&mut header))
                .await
                .expect("rtp timeout")
                .unwrap();
            assert_eq!(header[0], b'$');
            assert_eq!(header[1], 0);
            let length = u16::from_be_bytes([header[2], header[3]]) as usize;
            let mut packet = vec![0u8; length];
            tokio::time::timeout_at(deadline, client.read_exact(&mut packet))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(packet[0], 0x80);
            assert_eq!(packet[1] & 0x7f, RTP_PAYLOAD_TYPE);
            if first_seq.is_none() {
                first_seq = Some(u16::from_be_bytes([packet[2], packet[3]]));
            }
            seen.push(packet[12] & 0x1f);
        }
        assert_eq!(seen, vec![7, 8, 5]);
        assert_eq!(first_seq, Some(expected_seq));

        // A second SETUP on the same connection is rejected and does not leak
        // connection counts.
        client
            .write_all(b"SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 5\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
            .await
            .unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 455);
        assert_eq!(stream.connections.load(Ordering::Acquire), 1);

        let teardown = format!(
            "TEARDOWN rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 6\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(teardown.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        for _ in 0..50 {
            if stream.subscribers.load(Ordering::Acquire) == 0
                && stream.connections.load(Ordering::Acquire) == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(stream.subscribers.load(Ordering::Acquire), 0);
        assert_eq!(stream.connections.load(Ordering::Acquire), 0);
        cancel.cancel();
    }

    #[test]
    fn mask_and_setup_transport_parsing() {
        assert_eq!(mask("9876543210"), "9876****3210");
        assert_eq!(mask("123456"), "***");
        // Multi-byte characters must not panic on byte slicing.
        assert_eq!(mask("摄像头摄像头摄像头"), "摄像头摄****头摄像头");
        assert_eq!(
            parse_setup_transport("RTP/AVP/TCP;unicast;interleaved=2-3"),
            Some(SetupTransport::Tcp(2))
        );
        assert_eq!(
            parse_setup_transport("RTP/AVP;unicast;client_port=5000-5001"),
            Some(SetupTransport::Udp {
                client_rtp: 5000,
                client_rtcp: 5001
            })
        );
        assert_eq!(
            parse_setup_transport("RTP/AVP/UDP;unicast;client_port=6000"),
            Some(SetupTransport::Udp {
                client_rtp: 6000,
                client_rtcp: 6001
            })
        );
        assert_eq!(parse_setup_transport("RTP/AVP;multicast"), None);
    }

    #[tokio::test]
    async fn rtsp_setup_accepts_udp_and_sends_rtp_datagrams() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn(accept_loop(listener, hub.clone(), cancel.clone()));
        let (client_udp, client_rtcp, client_port) =
            bind_udp_pair(IpAddr::V4(Ipv4Addr::LOCALHOST)).await.unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();

        let setup = format!(
            "SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP;unicast;client_port={client_port}-{}\r\n\r\n",
            client_port + 1
        );
        client.write_all(setup.as_bytes()).await.unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        assert!(head.contains(&format!("client_port={client_port}-{}", client_port + 1)), "{head}");
        let server_ports = head
            .lines()
            .find_map(|line| line.strip_prefix("Transport:"))
            .and_then(|value| value.split(';').find_map(|part| part.trim().strip_prefix("server_port=")))
            .and_then(|value| {
                let mut parts = value.split('-');
                let first: u16 = parts.next()?.parse().ok()?;
                let second: u16 = parts.next()?.parse().ok()?;
                Some((first, second))
            })
            .expect("server_port pair");
        assert_eq!(server_ports.1, server_ports.0 + 1);
        let ssrc = head
            .lines()
            .find_map(|line| line.strip_prefix("Transport:"))
            .and_then(|value| value.split(';').find_map(|part| part.trim().strip_prefix("ssrc=")))
            .and_then(|value| u32::from_str_radix(value.trim(), 16).ok())
            .expect("ssrc");
        let session = head
            .lines()
            .find_map(|line| line.strip_prefix("Session:"))
            .and_then(|value| value.split(';').next())
            .unwrap()
            .trim()
            .to_string();
        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 2\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);

        // PLAY sends an immediate RTCP Sender Report to client_rtcp so the
        // client gets sync info and the NAT mapping is established.
        let mut report = [0u8; 2048];
        let (length, _) = tokio::time::timeout(Duration::from_secs(3), client_rtcp.recv_from(&mut report))
            .await
            .expect("rtcp sender report timeout")
            .unwrap();
        assert_eq!(length, 28);
        assert_eq!(report[0], 0x80);
        assert_eq!(report[1], 200);
        assert_eq!(u16::from_be_bytes([report[2], report[3]]), 6);
        assert_eq!(u32::from_be_bytes([report[4], report[5], report[6], report[7]]), ssrc);

        // A client Receiver Report to the paired RTCP port is consumed quietly.
        let rr = [0x80u8, 201, 0, 1, 0, 0, 0, 0];
        client_rtcp
            .send_to(&rr, SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), server_ports.0 + 1))
            .await
            .unwrap();

        let sps = [0x67u8, 0x42, 0x00, 0x1f, 0xaa];
        let pps = [0x68u8, 0xce, 0x3c, 0x80];
        let idr = [0x65u8, 1, 2, 3, 4];
        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);

        let mut seen = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut buffer = [0u8; 2048];
        while seen.len() < 3 {
            let (length, _) = tokio::time::timeout_at(deadline, client_udp.recv_from(&mut buffer))
                .await
                .expect("udp rtp timeout")
                .unwrap();
            let packet = &buffer[..length];
            assert!(packet.len() > 12);
            assert_eq!(packet[0] >> 6, 2);
            assert_eq!(packet[1] & 0x7f, RTP_PAYLOAD_TYPE);
            seen.push(packet[12] & 0x1f);
        }
        assert_eq!(seen, vec![7, 8, 5]);

        let teardown = format!(
            "TEARDOWN rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 3\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(teardown.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        cancel.cancel();
    }

    #[test]
    fn sender_report_has_sr_header_and_counters() {
        let mut sender = RtpSender::new(0, 0x1122_3344);
        let frame = Frame::new(
            90000,
            keyframe_annexb(&[0x67, 0x42, 0x00, 0x1f], &[0x68, 0xce], &[0x65, 1, 2, 3, 4]),
            true,
            Codec::H264,
        );
        let mut out = Vec::new();
        sender.packetize_frame(&frame, None, &mut out);
        let report = sender.sender_report(90000);
        assert_eq!(report.len(), 28);
        assert_eq!(report[0], 0x80);
        assert_eq!(report[1], 200);
        assert_eq!(u16::from_be_bytes([report[2], report[3]]), 6);
        assert_eq!(u32::from_be_bytes([report[4], report[5], report[6], report[7]]), 0x1122_3344);
        assert!(u32::from_be_bytes([report[8], report[9], report[10], report[11]]) > 2_208_988_800);
        assert_eq!(u32::from_be_bytes([report[16], report[17], report[18], report[19]]), 90000);
        assert_eq!(u32::from_be_bytes([report[20], report[21], report[22], report[23]]), 3);
        assert_eq!(u32::from_be_bytes([report[24], report[25], report[26], report[27]]), 4 + 2 + 5);
    }

    #[tokio::test]
    async fn rtsp_pause_stops_rtp_and_rejects_wrong_session() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn(accept_loop(listener, hub.clone(), cancel.clone()));
        let mut client = TcpStream::connect(addr).await.unwrap();
        let sps = [0x67u8, 0x42, 0x00, 0x1f, 0xaa];
        let pps = [0x68u8, 0xce, 0x3c, 0x80];
        let idr = [0x65u8, 1, 2, 3, 4];
        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);

        client
            .write_all(b"SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
            .await
            .unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        let session = head
            .lines()
            .find_map(|line| line.strip_prefix("Session:"))
            .and_then(|value| value.split(';').next())
            .unwrap()
            .trim()
            .to_string();

        // Wrong session id is rejected for PLAY, PAUSE and TEARDOWN.
        client
            .write_all(b"PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 2\r\nSession: DEADBEEF\r\n\r\n")
            .await
            .unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 454);

        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 3\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);

        let pause = format!(
            "PAUSE rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 4\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(pause.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);

        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);
        let mut probe = [0u8; 4];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), client.read_exact(&mut probe))
                .await
                .is_err(),
            "PAUSE must stop RTP delivery"
        );

        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 5\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        stream.publish(90000, keyframe_annexb(&sps, &pps, &idr), Codec::H264);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        // Drain the whole keyframe (SPS, PPS, IDR) so the TEARDOWN response is
        // not preceded by leftover interleaved RTP data.
        for _ in 0..3 {
            let mut header = [0u8; 4];
            tokio::time::timeout_at(deadline, client.read_exact(&mut header))
                .await
                .expect("rtp after resume")
                .unwrap();
            assert_eq!(header[0], b'$');
            let length = u16::from_be_bytes([header[2], header[3]]) as usize;
            let mut packet = vec![0u8; length];
            tokio::time::timeout_at(deadline, client.read_exact(&mut packet))
                .await
                .unwrap()
                .unwrap();
        }

        let teardown = format!(
            "TEARDOWN rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 6\r\nSession: WRONG\r\n\r\n"
        );
        client.write_all(teardown.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 454);
        cancel.cancel();
    }

    #[test]
    fn interleaved_parser_and_session_rules_are_strict() {
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast;interleaved=254-255"), Some((254, 255)));
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast;interleaved=255"), None);
        assert_eq!(parse_interleaved("RTP/AVP/TCP;unicast;interleaved=255-0"), Some((255, 0)));
        assert_eq!(
            parse_setup_transport("RTP/AVP;unicast;destination=tcp.example;client_port=5000-5001"),
            Some(SetupTransport::Udp { client_rtp: 5000, client_rtcp: 5001 })
        );
        assert_eq!(parse_setup_transport("RTP/AVP;unicast;interleaved=0-1"), Some(SetupTransport::Tcp(0)));
        assert_eq!(parse_setup_transport("RTP/AVP/TCP;unicast"), Some(SetupTransport::Tcp(0)));
        assert_eq!(parse_setup_transport("RTP/AVP/UDP;unicast;client_port=65535"), None);
    }

    #[test]
    fn permanent_errors_stop_the_worker() {
        assert!(is_permanent_error(&AppError::new("notLoggedIn", "x", false)));
        assert!(is_permanent_error(&AppError::new("deviceNotFound", "x", false)));
        assert!(is_permanent_error(&AppError::new("unsupported", "x", false)));
        assert!(!is_permanent_error(&AppError::new("cameraInUse", "x", false)));
        assert!(!is_permanent_error(&AppError::new("videoError", "x", true)));
        assert!(!is_permanent_error(&AppError::new("rtspIo", "x", false)));
    }

    #[test]
    fn demux_keeps_partial_ts_packets_across_chunks() {
        let frame = [0, 0, 0, 1, 0x65, 9, 8, 7, 6];
        let ts = Mux::default().video(4, 0, &frame, true).unwrap();
        let mut demux = Demux::default();
        // Split inside the first 188-byte TS packet.
        assert!(demux.push(&ts[..100]).is_empty());
        let frames = demux.push(&ts[100..]);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].1, frame);
        assert_eq!(demux.take_sync_errors(), 0);
    }

    #[test]
    fn demux_counts_sync_errors() {
        let mut demux = Demux::default();
        assert!(demux.push(&[0u8; 188]).is_empty());
        assert_eq!(demux.take_sync_errors(), 1);
        assert_eq!(demux.take_sync_errors(), 0);
    }

    #[test]
    fn change_quality_keeps_existing_streams_running() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        hub.change_quality("sd");
        assert_eq!(*hub.quality.read().unwrap(), "sd");
        assert!(!stream.cancel.is_cancelled(), "existing stream must not be cancelled");
        assert!(hub.streams.lock().unwrap().contains_key("123456"));
    }

    #[tokio::test]
    async fn interleaved_rtcp_frames_do_not_break_request_parsing() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn(accept_loop(listener, hub.clone(), cancel.clone()));
        let mut client = TcpStream::connect(addr).await.unwrap();

        // SETUP + PLAY over TCP interleaved.
        client
            .write_all(b"SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
            .await
            .unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        let session = head
            .lines()
            .find_map(|line| line.strip_prefix("Session:"))
            .and_then(|value| value.split(';').next())
            .unwrap()
            .trim()
            .to_string();

        // A client RTCP Receiver Report sent interleaved on channel 1.
        let rr = [0x80u8, 201, 0, 1, 0, 0, 0, 0];
        let mut interleaved = vec![b'$', 1];
        interleaved.extend_from_slice(&(rr.len() as u16).to_be_bytes());
        interleaved.extend_from_slice(&rr);
        client.write_all(&interleaved).await.unwrap();
        // A large RTCP compound packet (> MAX_LINE) without any newline must not
        // trigger "line too long" and close the connection.
        let big = vec![0u8; 5000];
        let mut interleaved = vec![b'$', 1];
        interleaved.extend_from_slice(&(big.len() as u16).to_be_bytes());
        interleaved.extend_from_slice(&big);
        client.write_all(&interleaved).await.unwrap();

        let play = format!(
            "PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 2\r\nSession: {session}\r\n\r\n"
        );
        client.write_all(play.as_bytes()).await.unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);

        let options = "OPTIONS rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 3\r\n\r\n";
        client.write_all(options.as_bytes()).await.unwrap();
        let (status, head, _) = read_response(&mut client).await;
        assert_eq!(status, 200, "interleaved RTCP must be skipped, not parsed as RTSP: {head}");
        cancel.cancel();
    }

    #[tokio::test]
    async fn missing_session_header_is_rejected() {
        let hub = Arc::new(Hub::new("hd".to_string(), Arc::new(camera::Connections::default())));
        let stream = Arc::new(Stream::new("123456", "hd"));
        hub.streams
            .lock()
            .unwrap()
            .insert("123456".to_string(), stream.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        tokio::spawn(accept_loop(listener, hub.clone(), cancel.clone()));
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"SETUP rtsp://127.0.0.1/123456/trackID=0 RTSP/1.0\r\nCSeq: 1\r\nTransport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\r\n")
            .await
            .unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 200);
        client
            .write_all(b"PLAY rtsp://127.0.0.1/123456 RTSP/1.0\r\nCSeq: 2\r\n\r\n")
            .await
            .unwrap();
        let (status, _, _) = read_response(&mut client).await;
        assert_eq!(status, 454);
        cancel.cancel();
    }
