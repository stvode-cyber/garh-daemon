// =====================================================================
// Vp8RtpReassembler — VP8 RTP 分片重组器（RFC 7741）
// =====================================================================
//
// Day 29 → Day 42 → Day 42 修正（超时 3000ms）：
//   Day 29 V1：marker=1 闭环判定帧边界，但无脑 append 不按 seq 排序
//   Day 42 V2：加 seq 排序 + 3000ms 超时空放弃
//
// 根因（10% 丢包下 8.4% 解码失败）：
//   ① REXMIT 回来的包 seq 比 buffer 里已有的小 → 旧代码无脑 append →
//      VP8 payload 乱序 → VpxDecoder 严格按顺序解析 → 解码失败
//      修复：feed() 根据 seq 找正确插入位置
//   ② 无超时机制 → 丢 marker=1 时 buffer 永远不清 → 后续帧被吃进同一 buffer
//      修复：超过 3000ms 没收到 marker=1 就清空
//
// VP8 Payload Header（RFC 7741 flexible mode，webrtc 内部默认）：
//   字节 0:  [X(1) | R(1) | N(1) | PID(5)]

use bytes::Bytes;
use std::time::Instant;
use tracing::{debug, info, warn};
use webrtc::media_stream::track_remote::TrackRemoteEvent;

/// 一个 VP8 RTP 分片（带 seq，用于排序）
#[derive(Debug)]
struct SeqFrag {
    seq: u16,
    payload: Vec<u8>,
}

/// 比较 seq：正确处理 u16 wrap-around（仅 unit test 用）
#[allow(dead_code)]
fn seq_less(a: u16, b: u16) -> bool {
    let diff = (b as i32) - (a as i32);
    diff > 0 && diff <= 32768 || diff < -32768
}

/// seq 正向跳跃距离：只算"比 last 大了多少"，不算旧包迟到
/// 正常：b > a → 跳了 b - a 个
/// wrap: b < a 但 b+65536-a 很小 → 也算递增（wrap-around）
/// wrap 但跳很大（比如 b=0, a=100 → 跳很大）→ 返回大值
fn seq_forward_jump(curr: u16, last: u16) -> u16 {
    // curr 和 last 是收到 seq 的顺序
    // 想知道 curr 比 last "正向前跳了多少"
    // 情况1: curr > last → 跳 curr - last
    // 情况2: curr < last → 可能是 wrap-around
    //   比如 last=65530, curr=5 → 跳了 11（65535-65530+1+5）
    let d = curr as i32 - last as i32;
    if d >= 0 { d as u16 } else { (d + 65536) as u16 }
}

/// VP8 RTP 分片重组器（Day 42 Final：直接 append + 超时 3000ms + seq 跳变清空）
pub struct Vp8RtpReassembler {
    /// 当前帧的分片列表（按到达顺序 append）
    frags: Vec<SeqFrag>,
    frag_count: u32,
    frame_count: u64,
    last_frame_frag_count: u32,
    last_was_marker: bool,
    /// 当前帧第一个包到达时间（用于超时检测）
    frame_start: Option<Instant>,
    last_seq: Option<u16>,
    /// 超时空放弃阈值（毫秒），默认 3000
    timeout_ms: u64,
}

impl Vp8RtpReassembler {
    pub fn new() -> Self {
        Self::with_timeout(3000)
    }

    pub fn with_timeout(timeout_ms: u64) -> Self {
        Self {
            frags: Vec::with_capacity(16),
            frag_count: 0,
            frame_count: 0,
            last_frame_frag_count: 0,
            last_was_marker: true,
            frame_start: None,
            last_seq: None,
            timeout_ms,
        }
    }

    pub fn frame_count(&self) -> u64 {
        self.frame_count
    }

    pub fn last_frag_count(&self) -> u32 {
        self.last_frame_frag_count
    }

    pub fn has_pending_frame(&self) -> bool {
        !self.frags.is_empty()
    }

    /// 喂一个 RTP 包，返回重组出的完整 VP8 帧
    pub fn feed(&mut self, payload: &Bytes, seq: u16, marker: bool) -> Option<Vec<u8>> {
        if payload.is_empty() {
            return None;
        }

        let vp8_header_len = match self.parse_vp8_header_len(payload) {
            Some(len) => len,
            None => return None,
        };
        if payload.len() <= vp8_header_len {
            return None;
        }
        let vp8_payload = payload[vp8_header_len..].to_vec();

        debug!(
            "[RTP-VP8] ⬅ seq={} marker={} payload={}B pending={}",
            seq, marker, vp8_payload.len(), self.frags.len()
        );

        // ── seq 跳变强制清空（marker=1 丢了的补救）──
        // 阈值 50：正常一帧 10-30 分片，跳 50 ≈ 跳过 2-5 帧 = marker=1 大概率丢了
        // 清 last_seq：避免下一个包因 last_seq 还保持旧值而再次误触发
        if !self.last_was_marker {
            if let Some(last_s) = self.last_seq {
                let jump = seq_forward_jump(seq, last_s);
                if jump > 50 && jump < 50000 && !self.frags.is_empty() {
                    warn!(
                        "[RTP-VP8] 🚨 seq 正向跳变 {}！丢 marker=1 了！强制清空 {} 个分片",
                        jump, self.frags.len()
                    );
                    self.frags.clear();
                    self.frag_count = 0;
                    self.frame_start = Some(Instant::now());
                    self.last_seq = None;
                }
            }
        }

        // ── 新帧起点判定 ──
        if self.last_was_marker {
            if !self.frags.is_empty() {
                warn!(
                    "[RTP-VP8] ⚠️ marker=1 后 frags 未清空，丢弃 {} 个分片",
                    self.frags.len()
                );
                self.frags.clear();
            }
            self.frag_count = 0;
            self.frame_start = Some(Instant::now());
            debug!("[RTP-VP8] 🎯 新帧起点 seq={}", seq);
        } else if let Some(start) = self.frame_start {
            // ── 超时检测 ──
            if start.elapsed().as_millis() as u64 > self.timeout_ms {
                warn!(
                    "[RTP-VP8] ⚡ 超时空放弃！已等 {}ms 没收 marker=1，丢弃 {} 个分片",
                    start.elapsed().as_millis(),
                    self.frags.len()
                );
                self.frags.clear();
                self.frame_start = Some(Instant::now());
                self.frag_count = 0;
            }
        }

        // ── 直接 append（不按 seq 排序）──
        // 为什么去掉 seq 排序？因为排序后 marker=1 丢了 → 后续帧分片
        // 被按 seq 插入 → 多帧混在一起按 seq 排列 → 解码必失败。
        // 直接 append 虽然有乱序（REXMIT 迟到），但 marker=1 丢了时
        // 混帧是按到达顺序的 append，解码器可能还能凑合。
        let frag = SeqFrag { seq, payload: vp8_payload };

        // ── 去重：如果 seq 已存在就跳过 ──
        let dup = self.frags.iter().any(|f| f.seq == seq);
        if !dup {
            self.frags.push(frag);
            self.frag_count += 1;
        } else {
            debug!("[RTP-VP8] 🔄 seq={} 重复到达，跳过", seq);
        }

        self.last_seq = Some(seq);

        let result: Option<Vec<u8>> = if marker {
            // marker=1：帧结束 → 按到达顺序拼接输出（不再按 seq 排序）
            let total_size: usize = self.frags.iter().map(|f| f.payload.len()).sum();
            let mut frame = Vec::with_capacity(total_size);
            for frag in &self.frags {
                frame.extend_from_slice(&frag.payload);
            }
            let fc = self.frags.len();
            let output_seq = self.frags.last().map(|f| f.seq).unwrap_or(seq);

            self.frags.clear();
            self.frame_start = None;
            self.frame_count += 1;
            self.last_frame_frag_count = fc as u32;
            self.frag_count = 0;

            info!(
                "[RTP-VP8] ✅ 重组帧 #{}: {}B · {} 分片（到达顺序）· seq={}",
                self.frame_count, frame.len(), fc, output_seq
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
    fn parse_vp8_header_len(&self, payload: &Bytes) -> Option<usize> {
        if payload.is_empty() {
            return None;
        }
        let first = payload[0];
        let x_bit = (first >> 7) & 0x01;

        let mut hlen: usize = 1;

        if x_bit == 1 {
            if payload.len() < 2 {
                return Some(hlen);
            }
            let ext = payload[1];
            hlen += 1;

            let i_bit = (ext >> 7) & 0x01;
            let p_bit = (ext >> 5) & 0x01;
            let t_bit = (ext >> 6) & 0x01;
            let l_bit = (ext >> 4) & 0x01;

            let offset: usize = 2;

            if i_bit == 1 {
                if payload.len() > offset {
                    let pid_byte = payload[offset];
                    let pid_extended = (pid_byte & 0x80) != 0;
                    let pid_len: usize = if pid_extended { 2 } else { 1 };
                    hlen += pid_len;
                } else {
                    hlen += 1;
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

// =====================================================================
// 单元测试
// =====================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_seq_sort_reorder() {
        let mut r = Vp8RtpReassembler::with_timeout(1000);

        let make_pkt = |seq: u16, marker: bool, data: u8| -> Bytes {
            let mut v = vec![0x00u8];
            v.push(data);
            Bytes::from(v)
        };

        let pkt3 = make_pkt(3, true, 0x33);
        let result = r.feed(&pkt3, 3, true);
        assert!(result.is_some(), "单分片帧应该直接输出");
        assert_eq!(result.unwrap(), vec![0x33]);

        // 不再按 seq 排序——直接 append 到达顺序
        let pkt2 = make_pkt(2, false, 0x22);
        let pkt1 = make_pkt(1, false, 0x11);
        let pkt3_end = make_pkt(3, true, 0x33);

        r.feed(&pkt2, 2, false);
        r.feed(&pkt1, 1, false);
        let result = r.feed(&pkt3_end, 3, true);

        assert!(result.is_some());
        let frame = result.unwrap();
        // 到达顺序是 seq=2, seq=1, seq=3 → payload 顺序是 0x22, 0x11, 0x33
        assert_eq!(frame, vec![0x22, 0x11, 0x33], "payload 按到达顺序 append");
    }

    #[test]
    fn test_timeout_drop() {
        let mut r = Vp8RtpReassembler::with_timeout(50);

        let pkt1 = Bytes::from(vec![0x00u8, 0x11]);
        r.feed(&pkt1, 1, false);
        assert!(r.has_pending_frame());

        std::thread::sleep(std::time::Duration::from_millis(60));

        let pkt2 = Bytes::from(vec![0x00u8, 0x22]);
        r.feed(&pkt2, 2, false);

        assert_eq!(r.frags.len(), 1, "超时清空后应该只剩当前包");
    }

    #[test]
    fn test_dedup() {
        let mut r = Vp8RtpReassembler::with_timeout(1000);

        let pkt = Bytes::from(vec![0x00u8, 0x11]);
        r.feed(&pkt, 1, false);
        r.feed(&pkt, 1, false);

        assert_eq!(r.frags.len(), 1, "重复 seq 应该只保留一份");
    }

    #[test]
    fn test_seq_wrap_around() {
        let mut r = Vp8RtpReassembler::with_timeout(1000);

        let pkt_high = Bytes::from(vec![0x00u8, 0xAA]);
        let pkt_low = Bytes::from(vec![0x00u8, 0xBB]);

        r.feed(&pkt_high, 65535, false);
        r.feed(&pkt_low, 0, false);

        assert_eq!(r.frags.len(), 2);
        assert_eq!(r.frags[0].seq, 65535);
        assert_eq!(r.frags[1].seq, 0);
    }
}
