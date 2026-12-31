//! MPEG-TS demuxing for camera `media` chunks.

/// Extract video PES frames from an MPEG-TS chunk produced by `camera::ts::Mux`.
/// Returns `(pts_90k, annex_b)` pairs in order.
pub(super) fn demux_ts(bytes: &[u8]) -> Vec<(u32, Vec<u8>)> {
    let mut frames: Vec<(u32, Vec<u8>)> = Vec::new();
    let mut current: Option<(u32, Vec<u8>)> = None;
    for packet in bytes.chunks_exact(188) {
        if packet[0] != 0x47 {
            continue;
        }
        let pid = u16::from_be_bytes([packet[1] & 0x1f, packet[2]]);
        if pid == 0 || pid == 0x100 {
            continue;
        }
        let pusi = packet[1] & 0x40 != 0;
        let adaptation = (packet[3] >> 4) & 0x03;
        if adaptation == 0 || adaptation == 2 {
            continue;
        }
        let mut offset = 4usize;
        if adaptation == 3 {
            offset = 5 + packet[4] as usize;
        }
        if offset >= 188 {
            continue;
        }
        let payload = &packet[offset..];
        if pusi {
            if let Some(frame) = current.take() {
                frames.push(frame);
            }
            if payload.len() < 9
                || payload[0] != 0
                || payload[1] != 0
                || payload[2] != 1
                || payload[3] & 0xf0 != 0xe0
            {
                continue;
            }
            let flags = payload[7];
            let header_len = payload[8] as usize;
            let pts = if flags & 0x80 != 0 && payload.len() >= 14 {
                ((payload[9] as u32 & 0x0e) << 29)
                    | ((payload[10] as u32) << 22)
                    | ((payload[11] as u32 & 0xfe) << 14)
                    | ((payload[12] as u32) << 7)
                    | ((payload[13] as u32) >> 1)
            } else {
                0
            };
            let data_start = 9 + header_len;
            if data_start <= payload.len() {
                current = Some((pts, payload[data_start..].to_vec()));
            }
        } else if let Some((_, buffer)) = current.as_mut() {
            buffer.extend_from_slice(payload);
        }
    }
    if let Some(frame) = current {
        frames.push(frame);
    }
    frames
        .into_iter()
        .filter(|(_, data)| !data.is_empty())
        .collect()
}
