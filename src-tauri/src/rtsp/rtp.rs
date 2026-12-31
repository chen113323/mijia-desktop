//! Annex-B splitting and RTP packetization for H.264 (RFC 6184) and H.265
//! (RFC 7798).

const RTP_MTU: usize = 1400;
pub(super) const RTP_PAYLOAD_TYPE: u8 = 96;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Codec {
    H264,
    Hevc,
}

#[derive(Clone)]
pub(super) struct Frame {
    pub(super) pts: u32,
    pub(super) data: Vec<u8>,
    pub(super) keyframe: bool,
    pub(super) codec: Codec,
    /// Byte ranges of the NAL units inside `data` (start codes stripped),
    /// computed once in `Stream::publish` so every client does not re-scan the
    /// Annex-B stream.
    pub(super) nals: Vec<(usize, usize)>,
}

impl Frame {
    #[cfg(test)]
    pub(super) fn new(pts: u32, data: Vec<u8>, keyframe: bool, codec: Codec) -> Self {
        let nals = split_annexb(&data)
            .into_iter()
            .map(|nal| {
                let start = nal.as_ptr() as usize - data.as_ptr() as usize;
                (start, start + nal.len())
            })
            .collect();
        Self {
            pts,
            data,
            keyframe,
            codec,
            nals,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct CodecParameters {
    pub(super) codec: Codec,
    pub(super) vps: Option<Vec<u8>>,
    pub(super) sps: Vec<u8>,
    pub(super) pps: Vec<u8>,
}


pub(super) struct RtpSender {
    pub(super) channel: u8,
    pub(super) seq: u16,
    ssrc: u32,
    packets_sent: u32,
    octets_sent: u32,
}

impl RtpSender {
    pub(super) fn new(channel: u8, ssrc: u32) -> Self {
        Self {
            channel,
            seq: (ssrc >> 16) as u16,
            ssrc,
            packets_sent: 0,
            octets_sent: 0,
        }
    }

    /// Packetize one access unit (Annex-B) into interleaved RTP packets for
    /// RTP-over-TCP delivery.
    pub(super) fn packetize_frame(&mut self, frame: &Frame, params: Option<&CodecParameters>, out: &mut Vec<u8>) {
        let mut packets = Vec::new();
        self.packetize_frame_packets(frame, params, &mut packets);
        for packet in &packets {
            out.push(b'$');
            out.push(self.channel);
            out.extend_from_slice(&(packet.len() as u16).to_be_bytes());
            out.extend_from_slice(packet);
        }
    }

    /// Packetize one access unit into raw RTP packets (used for UDP delivery
    /// and by the interleaved TCP wrapper above).
    pub(super) fn packetize_frame_packets(
        &mut self,
        frame: &Frame,
        params: Option<&CodecParameters>,
        out: &mut Vec<Vec<u8>>,
    ) {
        let nals: Vec<&[u8]> = frame
            .nals
            .iter()
            .filter_map(|&(start, end)| frame.data.get(start..end))
            .collect();
        let mut units: Vec<&[u8]> = Vec::with_capacity(nals.len() + 3);
        if let Some(params) = params {
            if let Some(vps) = params.vps.as_deref() {
                units.push(vps);
            }
            units.push(&params.sps);
            units.push(&params.pps);
            for nal in nals {
                let is_parameter = match frame.codec {
                    Codec::H264 => matches!(nal[0] & 0x1f, 7 | 8),
                    Codec::Hevc => matches!((nal[0] >> 1) & 0x3f, 32 | 33 | 34),
                };
                if !is_parameter {
                    units.push(nal);
                }
            }
        } else {
            units.extend(nals);
        }
        let total = units.len();
        for (index, nal) in units.iter().enumerate() {
            let marker = index + 1 == total;
            self.packetize_nal(frame.codec, nal, frame.pts, marker, out);
        }
    }

    fn packetize_nal(
        &mut self,
        codec: Codec,
        nal: &[u8],
        timestamp: u32,
        marker: bool,
        out: &mut Vec<Vec<u8>>,
    ) {
        if nal.is_empty() {
            return;
        }
        if nal.len() + 12 <= RTP_MTU {
            self.packet(timestamp, marker, nal, out);
            return;
        }
        match codec {
            Codec::H264 => {
                let indicator = (nal[0] & 0xe0) | 28;
                let header = nal[0] & 0x1f;
                let body = &nal[1..];
                let chunk = RTP_MTU - 12 - 2;
                let mut offset = 0usize;
                while offset < body.len() {
                    let end = (offset + chunk).min(body.len());
                    let first = offset == 0;
                    let last = end == body.len();
                    let mut fragment = Vec::with_capacity(2 + end - offset);
                    fragment.push(indicator);
                    let mut fu_header = header;
                    if first {
                        fu_header |= 0x80;
                    }
                    if last {
                        fu_header |= 0x40;
                    }
                    fragment.push(fu_header);
                    fragment.extend_from_slice(&body[offset..end]);
                    self.packet(timestamp, marker && last, &fragment, out);
                    offset = end;
                }
            }
            Codec::Hevc => {
                // RFC 7798 FU: 2-byte PayloadHdr (type 49) + 1-byte FU header + fragment of NAL body.
                if nal.len() < 2 {
                    return;
                }
                let payload_header = [(nal[0] & 0x81) | (49 << 1), nal[1]];
                let nal_type = (nal[0] >> 1) & 0x3f;
                let body = &nal[2..];
                let chunk = RTP_MTU - 12 - 3;
                let mut offset = 0usize;
                while offset < body.len() {
                    let end = (offset + chunk).min(body.len());
                    let first = offset == 0;
                    let last = end == body.len();
                    let mut fragment = Vec::with_capacity(3 + end - offset);
                    fragment.extend_from_slice(&payload_header);
                    let mut fu_header = nal_type;
                    if first {
                        fu_header |= 0x80;
                    }
                    if last {
                        fu_header |= 0x40;
                    }
                    fragment.push(fu_header);
                    fragment.extend_from_slice(&body[offset..end]);
                    self.packet(timestamp, marker && last, &fragment, out);
                    offset = end;
                }
            }
        }
    }

    fn packet(&mut self, timestamp: u32, marker: bool, payload: &[u8], out: &mut Vec<Vec<u8>>) {
        let mut packet = Vec::with_capacity(12 + payload.len());
        packet.push(0x80);
        packet.push(if marker {
            0x80 | RTP_PAYLOAD_TYPE
        } else {
            RTP_PAYLOAD_TYPE
        });
        packet.extend_from_slice(&self.seq.to_be_bytes());
        self.seq = self.seq.wrapping_add(1);
        packet.extend_from_slice(&timestamp.to_be_bytes());
        packet.extend_from_slice(&self.ssrc.to_be_bytes());
        packet.extend_from_slice(payload);
        self.packets_sent = self.packets_sent.wrapping_add(1);
        self.octets_sent = self.octets_sent.wrapping_add(payload.len() as u32);
        out.push(packet);
    }

    /// Build an RTCP Sender Report (RFC 3550 §6.4.1, 28 bytes, no report
    /// blocks) for this sender. Used in UDP mode for A/V sync and to keep NAT
    /// mappings alive between RTP bursts.
    pub(super) fn sender_report(&self, rtp_timestamp: u32) -> [u8; 28] {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        let ntp_seconds = now.as_secs() as u32 + 2_208_988_800;
        let ntp_fraction = ((u64::from(now.subsec_nanos()) << 32) / 1_000_000_000) as u32;
        let mut report = [0u8; 28];
        report[0] = 0x80; // V=2, P=0, RC=0
        report[1] = 200; // PT = SR
        report[2..4].copy_from_slice(&6u16.to_be_bytes()); // length: (28/4) - 1
        report[4..8].copy_from_slice(&self.ssrc.to_be_bytes());
        report[8..12].copy_from_slice(&ntp_seconds.to_be_bytes());
        report[12..16].copy_from_slice(&ntp_fraction.to_be_bytes());
        report[16..20].copy_from_slice(&rtp_timestamp.to_be_bytes());
        report[20..24].copy_from_slice(&self.packets_sent.to_be_bytes());
        report[24..28].copy_from_slice(&self.octets_sent.to_be_bytes());
        report
    }
}

// ---------------------------------------------------------------------------
// TS demux + Annex-B helpers
// ---------------------------------------------------------------------------

/// Split an Annex-B byte stream into NAL units (start codes removed).
pub(super) fn split_annexb(data: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let len = data.len();
    let mut index = 0usize;
    let mut start: Option<usize> = None;
    while index + 2 < len {
        if data[index] == 0 && data[index + 1] == 0 && data[index + 2] == 1 {
            if let Some(begin) = start {
                let mut end = index;
                while end > begin && data[end - 1] == 0 {
                    end -= 1;
                }
                if end > begin {
                    out.push(&data[begin..end]);
                }
            }
            index += 3;
            start = Some(index);
        } else {
            index += 1;
        }
    }
    if let Some(begin) = start {
        let mut end = len;
        while end > begin && data[end - 1] == 0 {
            end -= 1;
        }
        if end > begin {
            out.push(&data[begin..end]);
        }
    }
    out
}

