// =====================================================================
// Vp8RtpReassembler — VP8 RTP 分片重组器（RFC 7741）
// =====================================================================
//
// Day 29 Step 2：webrtc_p2p.rs DummyConsumer 手动 poll TrackRemote
// → OnRtpPacket → feed() → 重组完整 VP8 帧 → 喂 VpxDecoder
//
// 🔴 Day 29 Bug 历史（已修）：
//   初版错误把 RFC 7741 的 N bit（Non-reference）当作「帧起点标记」，
//   导致 expected_seq 永远为 None → 所有包被跳过 → 零输出。
//
// 正确的帧边界判定（RFC 7741 flexible mode + webrtc 0.21.1）：
//   ┌────────────────────────────────────────────────────────────┐
//   │  RTP header marker=1  →  这是一帧的最后一个分片（或单分片帧）  │
//   │  marker=1 之后收到的第一个包  →  新帧起点                   │
//   │  帧起点唯一可靠标志 = marker=1 闭环后的下一个包              │
//   └────────────────────────────────────────────────────────────┘
//
// VP8 Payload Header（RFC 7741 flexible mode，webrtc 内部默认）：
//   字节 0:  [X(1) | R(1) | N(1) | PID(5)]
//   简化版先假设 X=0（无扩展）→ payload header = 1 字节
//   X=1 时 header 变长（ext byte + 可选 PID/TL/T 字段）
//
use bytes::Bytes;
use tracing::{debug, info, warn};
use webrtc::media_stream::track_remote::TrackRemoteEvent;

/// VP8 RTP 分片重组器
pub struct Vp8RtpReassembler {
    /// 当前帧缓冲
    buffer: Vec<u8>,
    /// 当前帧分片累加数（feed() 内部用）
    frag_count: u32,
    /// 输出帧计数（公共查询）
    frame_count: u64,
    /// 上一帧分片数（输出帧后更新，consumer 可查关键帧）
    last_frame_frag_count: u32,
    /// 上一包是否 marker=1（用于判定新帧起点）
    last_was_marker: bool,
}

impl Vp8RtpReassembler {
    pub fn new() -> Self {
        Self {
            buffer: Vec::with_capacity(200_000),
            frag_count: 0,
            frame_count: 0,
            last_frame_frag_count: 0,
            last_was_marker: true, // 初始 true → 第一包就是新帧起点
        }
    }

    pub fn frame_count(&self) -> u64 {
        self.frame_count
    }

    /// 上一帧的分片数（检测关键帧：>10 分片大概率是关键帧）
    pub fn last_frag_count(&self) -> u32 {
        self.last_frame_frag_count
    }

    /// 喂一个 RTP 包，返回重组出的完整 VP8 帧
    pub fn feed(&mut self, payload: &Bytes, seq: u16, marker: bool) -> Option<Vec<u8>> {
        if payload.is_empty() {
            return None;
        }

        // ── 解析 VP8 Payload Header 长度 ──
        let vp8_header_len = match self.parse_vp8_header_len(payload) {
            Some(len) => len,
            None => return None,
        };
        if payload.len() <= vp8_header_len {
            return None; // 只有 header 没有 payload，跳过
        }
        let vp8_payload = &payload[vp8_header_len..];
        let byte0 = payload[0];
        let n_bit = (byte0 >> 5) & 0x01; // N = Non-reference（不是帧起点！）
        let x_bit = (byte0 >> 7) & 0x01;

        debug!(
            "[RTP-VP8] ⬅ seq={} marker={} byte0={:#04x} X={} N={} hlen={} payload={}B",
            seq, marker, byte0, x_bit, n_bit, vp8_header_len, vp8_payload.len()
        );

        // ── 新帧起点判定 ──
        if self.last_was_marker {
            // 上一包 marker=1（或初始状态）→ 这包是新帧起点
            if !self.buffer.is_empty() {
                // 理论上不该到这里（上一轮 marker=1 应该已经输出）
                warn!(
                    "[RTP-VP8] 缓冲未空就开新帧，丢弃={}B",
                    self.buffer.len()
                );
                self.buffer.clear();
            }
            self.frag_count = 0;
            debug!("[RTP-VP8] 🎯 新帧起点 seq={}", seq);
        }

        // ── 追加 payload ──
        self.buffer.extend_from_slice(vp8_payload);
        self.frag_count += 1;

        let result: Option<Vec<u8>> = if marker {
            // marker=1：帧结束 → 输出完整帧
            let frame = std::mem::take(&mut self.buffer);
            self.frame_count += 1;
            let fc = self.frag_count;
            self.last_frame_frag_count = fc; // consumer 查关键帧用
            self.frag_count = 0;

            info!(
                "[RTP-VP8] ✅ 重组帧 #{}: {}B · {} 分片 · seq={}",
                self.frame_count,
                frame.len(),
                fc,
                seq
            );
            Some(frame)
        } else {
            None
        };

        self.last_was_marker = marker;
        result
    }

    /// 从 TrackRemoteEvent 提取参数后喂 feed()
    pub fn feed_event(&mut self, event: &TrackRemoteEvent) -> Option<Vec<u8>> {
        if let TrackRemoteEvent::OnRtpPacket(pkt) = event {
            let payload = pkt.payload.clone();
            let seq = pkt.header.sequence_number;
            let marker = pkt.header.marker;
            self.feed(&payload, seq, marker)
        } else {
            None
        }
    }

    /// 解析 VP8 payload header 长度（RFC 7741 flexible mode）
    ///
    /// 处理：X bit + 可选扩展字段 + Picture ID
    fn parse_vp8_header_len(&self, payload: &Bytes) -> Option<usize> {
        if payload.is_empty() {
            return None;
        }
        let first = payload[0];
        let x_bit = (first >> 7) & 0x01;

        let mut hlen: usize = 1; // 基础 1 字节

        if x_bit == 1 {
            if payload.len() < 2 {
                return Some(hlen); // 只有 X bit 没有 ext byte，返回基础长度
            }
            let ext = payload[1];
            hlen += 1; // ext byte

            let i_bit = (ext >> 7) & 0x01; // I = Picture ID present
            let p_bit = (ext >> 5) & 0x01; // P = TL0 picture index present
            let t_bit = (ext >> 6) & 0x01; // T = Temporal layer index present
            let l_bit = (ext >> 4) & 0x01; // L = Layer sync present

            let offset: usize = 2; // 已读 byte0 + ext byte

            if i_bit == 1 {
                // Picture ID：最低位 1 → 2 字节，0 → 1 字节
                if payload.len() > offset {
                    let pid_byte = payload[offset];
                    let pid_extended = (pid_byte & 0x80) != 0;
                    let pid_len: usize = if pid_extended { 2 } else { 1 };
                    hlen += pid_len;
                    // offset += pid_len — 不再需要后续读 offset，dead code 已删除
                } else {
                    hlen += 1; // 至少 1 字节
                }
            }
            if t_bit == 1 {
                hlen += 1;
            }
            if p_bit == 1 {
                hlen += 1;
            }
            if l_bit == 1 {
                hlen += 1;
            }
        }

        Some(hlen)
    }
}

impl Default for Vp8RtpReassembler {
    fn default() -> Self {
        Self::new()
    }
}
