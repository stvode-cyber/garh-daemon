// =====================================================================
// 🎬 视频编码引擎 —— Day 5 交付 · Day 7 临时升 VP9 实测不兼容
//   Day 29 回 VP8（硬事实：VpxEncoder::new() = vpx_codec_vp8_cx()）
// =====================================================================
//
// 复用 vpx_ffi::VpxEncoder（VP8，BSD-3-Clause，零新依赖）
//   lib.rs: VpxEncoder { new / set_bitrate / encode }
//   encode 内部自动 BGRA→I420 + libvpx VP8 编码
//
// 分辨率策略：BGRA 先降采样到 960×540 再喂 encoder
//   为什么 960×540：2880×1800 降 3×3，像素少 9 倍
//   为什么降采样后再喂：VpxEncoder.encode 内部 px_to_i420 是 BGRA→I420
//   直接对降采样 BGRA 跑就行，不需要改 encoder
//
// 帧元信息通道：通过 IPC 主管道 JSON 推送
//   {"type":"frame","seq":N,"codec":"vp8","w":960,"h":540,"size":XXXB}
//   帧二进制 Day 6 再开独立管道（不走 JSON）
// =====================================================================

use std::thread;
use std::time::Instant;

use tracing::{error, info, warn};
use vpx_ffi::VpxEncoder;

use crate::capture::CapturedFrame;

/// 降采样后喂编码器的分辨率
pub const ENC_W: u32 = 960;
pub const ENC_H: u32 = 540;
/// 目标码率（kbps）
pub const ENC_BITRATE_KBPS: u32 = 2000;
/// 帧率目标（仅影响日志计数，不控节奏）
pub const ENC_FPS_TARGET: u32 = 30;

/// 编码输出帧（推给 ipc 的帧管道）
#[derive(Debug, Clone)]
pub struct EncodedFrame {
    pub seq: u64,
    pub is_kf: bool,
    pub data: Vec<u8>,
    pub size: usize,
}

/// 编码引擎：独立线程，从 capture_rx 读 BGRA → 降采样 → VP8 编码 → 推到 frame_tx
/// Day 9 加 relay_tx：一帧双路（IPC Flutter + Relay WebSocket）
/// Day 24 加 p2p_tx：一帧三路（IPC + Relay + WebRTC P2P TrackLocalStaticSample）
/// Day 44 加 bitrate_rx：GCC/TWCC 拥塞控制热更新码率
pub fn run_encode_loop(
    capture_rx: crossbeam_channel::Receiver<CapturedFrame>,
    frame_tx: crossbeam_channel::Sender<EncodedFrame>,
    relay_tx: Option<crossbeam_channel::Sender<EncodedFrame>>,
    p2p_tx: Option<crossbeam_channel::Sender<EncodedFrame>>,
    bitrate_rx: Option<crossbeam_channel::Receiver<u32>>,
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    info!(
        "[ENC] 编码线程启动 · {}x{} · {}kbps · codec=vp8",
        ENC_W, ENC_H, ENC_BITRATE_KBPS
    );

    let mut encoder: Option<VpxEncoder> = None;
    let mut seq: u64 = 0;
    let mut drop_count: u64 = 0;
    let mut log_interval = Instant::now();

    while !stop.load(std::sync::atomic::Ordering::SeqCst) {
        // 非阻塞读——采集端可能没帧（BitBlt fallback 时慢）
        let frame = match capture_rx.try_recv() {
            Ok(f) => f,
            Err(crossbeam_channel::TryRecvError::Empty) => {
                thread::sleep(std::time::Duration::from_millis(5));
                continue;
            }
            Err(crossbeam_channel::TryRecvError::Disconnected) => {
                info!("[ENC] capture_rx 断了，编码线程退出");
                break;
            }
        };

        // Lazy init encoder（等第一帧知道原始分辨率）
        if encoder.is_none() {
            encoder = match VpxEncoder::new(ENC_W, ENC_H, ENC_FPS_TARGET, ENC_BITRATE_KBPS) {
                Some(enc) => {
                    info!(
                        "[ENC] VP8 encoder init OK · {}x{} → {}x{} · {}kbps",
                        frame.width, frame.height, ENC_W, ENC_H, ENC_BITRATE_KBPS
                    );
                    Some(enc)
                }
                None => {
                    error!("[ENC] VpxEncoder::new 失败，Day 5 功能停用");
                    return;
                }
            };
        }

        let enc = encoder.as_mut().unwrap();

        // Day 44: GCC/TWCC 拥塞控制热更新码率（非阻塞，几百 ms 才一次变化）
        if let Some(rx) = &bitrate_rx {
            if let Ok(new_kbps) = rx.try_recv() {
                enc.set_bitrate(new_kbps);
                info!("[ENC] 码率自适应：{} kbps → {} kbps", ENC_BITRATE_KBPS, new_kbps);
            }
        }

        // 降采样 BGRA → BGRA 960×540（线性最近邻，够快）
        let mut scaled = vec![0u8; (ENC_W as usize) * (ENC_H as usize) * 4];
        if frame.width == ENC_W && frame.height == ENC_H {
            scaled.copy_from_slice(&frame.data[..(ENC_W as usize * ENC_H as usize * 4)]);
        } else {
            bgra_resize_nearest(
                &frame.data, frame.width as usize, frame.height as usize,
                &mut scaled, ENC_W as usize, ENC_H as usize,
            );
        }

        let seq_num = seq;
        let force_kf = seq_num.is_multiple_of(15); // 每 15 帧一个关键帧
        let encoded = match enc.encode(&scaled, force_kf, 0) {
            Some(data) => data,
            None => {
                drop_count += 1;
                if drop_count.is_multiple_of(30) {
                    warn!("[ENC] 连续丢帧计数={}", drop_count);
                }
                continue;
            }
        };

        seq += 1;
        let size = encoded.len();
        // VP8 keyframe: 直接用 force_kf（每 15 帧强制一次），VP8 bitstream 检测复杂
        let is_kf = force_kf;

        // 每秒打一条 stats
        if log_interval.elapsed() > std::time::Duration::from_secs(1) {
            info!(
                "[ENC] 帧 #{} · {}x{} · VP8 · {:?}B · kf={} · drop={}",
                seq, ENC_W, ENC_H, size, is_kf, drop_count
            );
            log_interval = Instant::now();
        }

        // Day 6: 推到帧管道给 ipc → 再转给 Dart
        // Day 9: 同时推 Relay WebSocket（base64 后发）
        // Day 24: 同时推 WebRTC P2P TrackLocalStaticSample 裸帧
        let enc_frame = EncodedFrame { seq, is_kf, data: encoded, size };
        // bounded channel 满了丢旧帧——只留最新，跟 capture 策略一致
        let _ = frame_tx.try_send(enc_frame.clone());
        if let Some(tx) = &relay_tx {
            let _ = tx.try_send(enc_frame.clone());
        }
        if let Some(tx) = &p2p_tx {
            let _ = tx.try_send(enc_frame);
        }
    }

    info!("[ENC] 编码线程退出 · 总帧={} · 丢帧={}", seq, drop_count);
}

/// BGRA 最近邻降采样（纯 Rust，够快）
fn bgra_resize_nearest(src: &[u8], sw: usize, sh: usize, dst: &mut [u8], dw: usize, dh: usize) {
    let x_ratio = sw as f64 / dw as f64;
    let y_ratio = sh as f64 / dh as f64;
    for dy in 0..dh {
        let sy = (dy as f64 * y_ratio) as usize;
        for dx in 0..dw {
            let sx = (dx as f64 * x_ratio) as usize;
            let si = (sy * sw + sx) * 4;
            let di = (dy * dw + dx) * 4;
            dst[di] = src[si];
            dst[di + 1] = src[si + 1];
            dst[di + 2] = src[si + 2];
            dst[di + 3] = src[si + 3];
        }
    }
}
