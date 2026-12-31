//! MPEG-TS demuxing for camera `media` chunks.

/// Stateful MPEG-TS demuxer: keeps partial 188-byte packets across chunks so a
/// TS packet split between two `media` events is reassembled instead of being
/// dropped. Each `push` flushes the video PES frame in progress (the camera
/// muxer emits one complete frame per chunk).
#[derive(Default)]
pub(super) struct Demux {
    carry: Vec<u8>,
    sync_errors: usize,
}

impl Demux {
    /// Feed a chunk of TS bytes and return the complete video frames found.
    pub(super) fn push(&mut self, bytes: &[u8]) -> Vec<(u32, Vec<u8>)> {
        self.carry.extend_from_slice(bytes);
        let complete = self.carry.len() - self.carry.len() % 188;
        if complete == 0 {
            return Vec::new();
        }
        let mut frames: Vec<(u32, Vec<u8>)> = Vec::new();
        let mut current: Option<(u32, Vec<u8>)> = None;
        for packet in self.carry[..complete].chunks_exact(188) {
            if packet[0] != 0x47 {
                self.sync_errors += 1;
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
        self.carry.drain(..complete);
        frames
            .into_iter()
            .filter(|(_, data)| !data.is_empty())
            .collect()
    }

    /// Number of TS packets that did not start with the 0x47 sync byte since
    /// the last call (useful for surfacing stream corruption).
    pub(super) fn take_sync_errors(&mut self) -> usize {
        std::mem::take(&mut self.sync_errors)
    }
}

/// One-shot helper for a complete TS chunk (used by tests and diagnostics).
#[cfg(test)]
pub(super) fn demux_ts(bytes: &[u8]) -> Vec<(u32, Vec<u8>)> {
    Demux::default().push(bytes)
}
