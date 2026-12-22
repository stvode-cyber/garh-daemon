// =====================================================================
// 🎥 webrtc_p2p.rs — Day 24 WebRTC P2P 直连
// =====================================================================
// Step 1: 骨架 + P2PCfg + run_p2p_task stub
// Step 2: 完整信令实现 —— PeerConnection 创建 + SDP/ICE 走 Relay 交换
// Step 3 截 A: SDP/ICE 双向通（P2P → channel → transport Send → Relay）
// Step 3 截 B: VP8 TrackLocalStaticSample 裸帧发送
// Step 4: DataChannel "garh-input" 键鼠事件（Controller 发 → Controlled 注入）
// =====================================================================

use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{anyhow, Result};
/// Day 29 Step 2：VP8 RTP 分片重组
use crate::rtp_vp8::Vp8RtpReassembler;
/// Day 29 Step 2：VP8 decoder（encode 端实际是 VP8 encoder！）
use vpx_ffi::VpxDecoder;
use bytes::Bytes;
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

// ═══ webrtc 0.21.1 公开 re-export ═══
use webrtc::peer_connection::{
    PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
    RTCConfigurationBuilder, RTCIceServer,
    RTCSessionDescription, RTCIceCandidateInit, RTCPeerConnectionIceEvent,
    MediaEngine,  // re-export from rtc::peer_connection::configuration::media_engine
    // Day 31 补 ICE 状态回调 enum
    RTCIceConnectionState, RTCPeerConnectionState, RTCSignalingState,
};
// TrackLocalStaticSample 内部 packetizers/sequencers/payloader 全 private，
// 无法缓存 rtp::Packet 做 sender 端 NACK 重传 → 换 TrackLocalStaticRTP pass-through
use webrtc::media_stream::track_local::static_rtp::TrackLocalStaticRTP;
use webrtc::media_stream::track_local::TrackLocal;
use rtc::rtcp::transport_feedbacks::transport_layer_nack::TransportLayerNack;
use rtc::rtp::packet::Packet;
use std::sync::atomic::AtomicU16;
use webrtc::media_stream::track_remote::{TrackRemote, TrackRemoteEvent};
use webrtc::data_channel::{DataChannel, DataChannelEvent};
// Day 29 Step 2：拿协商后的 payload_type（get_parameters() 需要 RtpSender trait 在作用域）
#[allow(unused_imports)]
use webrtc::rtp_transceiver::RtpSender;

// ═══ rtc crate 原始路径（webrtc 没 re-export 这些）═══
use rtc::media_stream::MediaStreamTrack;
/// Day 29 Step 2 关键修复：encode 端 VpxEncoder::new() 实际是 VP8 encoder，
/// 不是 VP9！MediaEngine 必须注册 VP8 codec，否则 webrtc 内部用 VP9 payloader 分片
/// → 接收端 TrackRemote poll 零事件 + Vp8RtpReassembler 解析全错
use rtc::peer_connection::configuration::media_engine::MIME_TYPE_VP8;
use rtc::rtp_transceiver::rtp_sender::{
    RTCRtpCodec, RTCRtpCodecParameters, RTCRtpCodingParameters, RTCRtpEncodingParameters,
    RtpCodecKind,
};
// Day 32：P-024 RTP 丢包重传 —— register_default_interceptors 包含 NACK + RTCP + TWCC
use rtc::peer_connection::configuration::interceptor_registry::{
    Registry, register_default_interceptors
};
// Day 43：FEC FlexFEC-03 正向纠错 + Chg-011 弱网丢包模拟
// Day 44：GCC 拥塞控制 + TargetBitrateChanged → encoder set_bitrate 热更新
// Day 44 Fix: register_default_interceptors 只调 configure_twcc_receiver_only（缺 TwccSender）
// → 手动加 TwccSenderBuilder 让 sender 端往 RTP header 塞 TWCC seq number
use rtc::interceptor::{
    Attribute, CongestionControlBuilder, FlexFec03ReceiveBuilder, FlexFec03SendBuilder, Gcc,
    Interceptor, Slot, StreamInfo, TaggedPacket, TwccSenderBuilder,
};
use rtc::sansio::Protocol;

// 内部模块
use crate::encode::EncodedFrame;
use crate::transport::InputCmd;

// VP8 轨道常量（Day 29 Step 2：encode 端实际是 VP8 encoder）
const VP8_SSRC: u32 = 12345;
const VP8_DEFAULT_PAYLOAD_TYPE: u8 = 96;
const VP8_CLOCK_RATE: u32 = 90000;

// =====================================================================
// 配置
// =====================================================================

#[derive(Debug, Clone)]
pub struct P2PCfg {
    /// "controlled" (Offer 方) / "controller" (Answer 方)
    pub role: String,
    pub session_id: String,
    pub stun_url: String,
    pub turn_url: String,
    /// Day 25：coturn static-user 认证
    pub turn_username: String,
    pub turn_credential: String,
    /// Day 30：剪贴板 P2P DC 通道
    ///   Controller 侧：收对端 garh-clip DC 帧 → write_clipboard_text
    pub clipboard_tx: Option<crossbeam_channel::Sender<String>>,
    /// Day 31：P2P BGRA 帧 → IPC 管道给 Flutter 渲染
    ///   (bgra_bytes, width, height) try_send → main.rs → ipc.rs frame pipe
    pub bgra_tx: Option<crossbeam_channel::Sender<(Vec<u8>, u32, u32)>>,
    /// Day 44：GCC 拥塞控制估计 → crossbeam channel → encode loop set_bitrate 热更新
    pub bitrate_tx: Option<crossbeam_channel::Sender<u32>>,
}

// ─── P2-B re-offer 期间 VP8 encode 暂停标志 ───
// 当 ICE Disconnected 触发 re-offer 时，旧 track 的 SRTP context 被清，
// 但 VP8 encode 线程还在跑 → write_rtp 会刷 "local_srtp_context is not set yet" WARN。
// 主循环里 re-offer 设 true，VP8 encode 循环检查后跳过 track.write_rtp。
// 恢复条件：新 ICE Connected 事件 → handler 里 clear，或 30s 后主循环自动 clear。
static RECONNECT_PAUSED: AtomicBool = AtomicBool::new(false);

// ─── P2-D SRTP context ready 标志 ───
// signaling state stable 后，DTLS 还需要几百 ms 握手才能建好 SRTP context。
// 这段时间 write_rtp 会被 webrtc-rs SRTP handler 拒绝 → 狂刷 WARN。
// RTCPeerConnectionState::Connected 触发 = 信令+ICE+DTLS+SCTP 全链路 ready = SRTP context 肯定在。
// re-offer 时重置为 false，等新的 Connected 事件再 set true。
static P2P_CONNECTED: AtomicBool = AtomicBool::new(false);

/// 🎥 P2P 侧 → Relay 发送配置（截 A Day 24）
/// P2P task 产生的 SdpOffer/SdpAnswer/IceCandidate → try_send 进这些 Sender
/// transport Send task try_recv → 组装 RelayFrame → send_json 发回对端
#[derive(Debug, Clone)]
pub struct P2pSendCfg {
    pub sdpo_tx: Option<crossbeam_channel::Sender<serde_json::Value>>,
    pub sdpa_tx: Option<crossbeam_channel::Sender<serde_json::Value>>,
    pub ice_tx: Option<crossbeam_channel::Sender<serde_json::Value>>,
}

// =====================================================================
// Event Handler（覆写 on_ice_candidate → ice_tx channel）
// =====================================================================
// Day 32 P-024：Day 31 预埋的 SeqRingBuffer/Vp8SenderState 已删
// webrtc-rs 0.21.1 内置 register_default_interceptors 包含
// NackGeneratorInterceptor + NackResponderInterceptor + RTCP + TWCC
// =====================================================================

#[derive(Clone)]
struct P2PEventHandler {
    ice_tx: Option<crossbeam_channel::Sender<serde_json::Value>>,
    /// Day 25：Controlled 侧 DC OnOpen 时设 true → Relay Recv Input 自动让道
    p2p_dc_flag: Option<Arc<AtomicBool>>,
    /// Day 30：收对端 garh-clip DC 帧 → 传给外部 clipboard::write_clipboard_text
    clipboard_tx: Option<crossbeam_channel::Sender<String>>,
    /// Day 31：P2P TrackRemote → VP8 decode → BGRA → try_send → IPC → Flutter 渲染
    bgra_tx: Option<crossbeam_channel::Sender<(Vec<u8>, u32, u32)>>,
    /// P2-B ICE Disconnected → 通知 run_p2p_task 主循环做 1 次 SDP re-offer 自愈
    reconnect_tx: Option<crossbeam_channel::Sender<()>>,
}

#[async_trait::async_trait]
impl PeerConnectionEventHandler for P2PEventHandler {
    /// ICE 候选收集完成或新候选 → 推进 ice_tx channel → transport Send task
    async fn on_ice_candidate(&self, event: RTCPeerConnectionIceEvent) {
        if let Some(tx) = self.ice_tx.as_ref() {
            // 先把 RTCIceCandidate（扁平 ICE 协议字段）转成 RTCIceCandidateInit
            // （封装 SDP candidate 行字符串），才能让对端 handle_ice 正确解析
            let init = match event.candidate.to_json() {
                Ok(i) => i,
                Err(e) => {
                    warn!("[P2P-EVT] ICE candidate to_json 失败: {}", e);
                    return;
                }
            };
            match serde_json::to_value(&init) {
                Ok(payload) => {
                    match tx.try_send(payload) {
                        Ok(_) => info!("[P2P-EVT] ✅ ICE candidate → channel"),
                        Err(_) => warn!("[P2P-EVT] ICE candidate channel full/disconnected, drop"),
                    }
                }
                Err(e) => warn!("[P2P-EVT] ICE candidate to_value 失败: {}", e),
            }
        } else {
            info!("[P2P-EVT] ICE candidate（无 ice_tx，跳过）");
        }
    }

    /// Day 24 Step 4 + Day 30：收远端 DataChannel
    ///   garh-input → 键鼠事件 → transport::handle_input_frame → inject::*
    ///   garh-clip  → 剪贴板文本 → clipboard_tx channel → main.rs 写本地剪贴板
    async fn on_data_channel(&self, data_channel: Arc<dyn DataChannel>) {
        let label = match data_channel.label().await {
            Ok(l) => l,
            Err(e) => {
                error!("[P2P-DC] ❌ label() 失败: {}", e);
                return;
            }
        };
        let dc_id = data_channel.id();
        info!("[P2P-DC] 📥 收到远端 DataChannel label='{}' id={}", label, dc_id);

        match label.as_str() {
            "garh-input" => {
                info!("[P2P-DC] 🎮 garh-input → 启动 poll loop 等键鼠事件");
                self.spawn_input_dc_poll(data_channel);
            }
            "garh-clip" => {
                info!("[P2P-DC] 📋 garh-clip → 启动 poll loop 等剪贴板事件");
                self.spawn_clip_dc_poll(data_channel);
            }
            _ => {
                info!("[P2P-DC] 未知 label={}，忽略", label);
            }
        }
    }

    async fn on_track(&self, track: Arc<dyn TrackRemote>) {
        let track_kind = track.kind().await;
        let track_label = track.label().await;
        info!("[P2P-REC] 📥 收到远端 track kind='{}' label='{}' → spawn VP8 consumer", track_kind, track_label);

        // Day 29 Step 2：初始化重组器 + VP8 decoder（encode 用 VP8 encoder）
        let mut reassembler = Vp8RtpReassembler::new();
        let mut vp8_decoder: Option<VpxDecoder> = VpxDecoder::new();
        let mut bgra_total: u64 = 0;
        let bmp_dir = Path::new("frames_bmp");
        let _ = fs::create_dir_all(bmp_dir);

        // Day 31：clone BGRA channel（Controller 模式 P2P 收视频推 Flutter 渲染）
        let bgra_tx_clone = self.bgra_tx.clone();

        tokio::spawn(async move {
            let mut rtp_count = 0u64;
            let mut rtcp_count = 0u64;
            // ── P2-Fa NACK 重传验证：seq gap / duplicate 检测 ──
            let mut prev_seq: Option<u16> = None;
            let mut recent_seqs: std::collections::HashSet<u16> = std::collections::HashSet::new();
            let mut lost_seqs: std::collections::HashSet<u16> = std::collections::HashSet::new();
            let mut total_gaps: u64 = 0;
            let mut total_rexmits: u64 = 0;
            info!("[VP8-RTP] 🚀 consumer started — waiting OnRtpPacket...");
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(tokio::time::Duration::from_secs(5)) => {
                        info!("[VP8-RTP] ⏳ poll 5s 无事件 — RTP={} RTCP={} frames={} → 还在等...",
                              rtp_count, rtcp_count, reassembler.frame_count());
                    }
                    result = track.poll() => {
                        match result {
                            Some(event) => {
                                match &event {
                                    TrackRemoteEvent::OnRtpPacket(pkt) => {
                                        rtp_count += 1;
                                        let seq = pkt.header.sequence_number;

                                        // ── P2-Fa NACK 重传验证：REXMIT 优先看 lost_seqs ──
                                        // NACK 重传包第一次到达 receiver（不在 recent_seqs），
                                        // 但 seq 在之前检测到的 GAP 缺包里（lost_seqs）
                                        let is_rexmit = lost_seqs.remove(&seq)
                                            || recent_seqs.contains(&seq);
                                        if is_rexmit {
                                            total_rexmits += 1;
                                            warn!("[VP8-RTP-REXMIT] ✨ seq={} 重传到达！NACK 重传生效！total_rexmits={} total_gaps={}",
                                                  seq, total_rexmits, total_gaps);
                                        } else {
                                            // ── P2-Fa NACK 重传验证：seq gap 检测 ──
                                            if let Some(prev) = prev_seq {
                                                let diff = seq.wrapping_sub(prev) as i32;
                                                if diff > 1 {
                                                    let missing_seqs: Vec<u16> = (1..diff)
                                                        .map(|i| prev.wrapping_add(i as u16))
                                                        .collect();
                                                    // 把缺包 seq 记入 lost_seqs，等 NACK 重传回来时识别
                                                    lost_seqs.extend(&missing_seqs);
                                                    total_gaps += 1;
                                                    warn!("[VP8-RTP-GAP] 🔴 seq gap! prev={} curr={} 缺={:?} total_gaps={} → receiver NackResponderInterceptor 应该发 NACK 给 sender",
                                                          prev, seq, missing_seqs, total_gaps);
                                                }
                                            }
                                            recent_seqs.insert(seq);
                                            prev_seq = Some(seq);
                                        }

                                        // 每 500 个包清理一次 recent_seqs 防内存膨胀
                                        if rtp_count % 500 == 0 {
                                            // 只保留最近 2048 个 seq
                                            if recent_seqs.len() > 2048 {
                                                // 简单清理：丢掉最旧的
                                                let keep: std::collections::HashSet<u16> =
                                                    recent_seqs.iter()
                                                        .filter(|&&s| prev_seq.map_or(false, |p| {
                                                            let diff = s as i32 - p as i32;
                                                            diff.unsigned_abs() <= 2048
                                                        }))
                                                        .cloned()
                                                        .collect();
                                                recent_seqs = keep;
                                            }
                                            info!("[VP8-RTP-STATS] 📊 RTP={} gaps={} rexmits={}",
                                                  rtp_count, total_gaps, total_rexmits);
                                        }

                                        // 每 10 帧打日志
                                        if rtp_count <= 5 || rtp_count % 10 == 0 {
                                            let seq_str = pkt.header.sequence_number;
                                            info!("[VP8-RTP] 📥 RTP pkt #{} seq={} pt={} payload={}B",
                                                  rtp_count, seq_str,
                                                  pkt.header.payload_type,
                                                  pkt.payload.len());
                                        }

                                        // Day 29 Step 2：重组 + 解码
                                        if let Some(frame) = reassembler.feed_event(&event) {
                                            match vp8_decoder.as_mut() {
                                                Some(dec) => {
                                                    match dec.decode(&frame, 960, 540) {
                                                        Some(bgra) => {
                                                            bgra_total += bgra.len() as u64;
                                                            let frame_idx = reassembler.frame_count();
                                                            let frags = reassembler.last_frag_count();
                                                            let is_key = frags > 10; // >10 分片大概率关键帧

                                                            // Day 31：P2P BGRA → IPC channel → Flutter 渲染
                                                            if let Some(ref tx) = bgra_tx_clone {
                                                                match tx.try_send((bgra.clone(), 960u32, 540u32)) {
                                                                    Ok(_) => {},
                                                                    Err(crossbeam_channel::TrySendError::Full(_)) => {
                                                                        // 背压：Flutter 端暂时处理不过来 → 丢帧（可接受，实时视频）
                                                                    }
                                                                    Err(crossbeam_channel::TrySendError::Disconnected(_)) => {
                                                                        warn!("[P2P-BGRA] channel 断开，停止推 Flutter");
                                                                    }
                                                                }
                                                            }

                                                            // 每 30 帧 + 关键帧存 BMP 验证画面
                                                            if is_key || frame_idx % 30 == 0 {
                                                                let fname = format!(
                                                                    "frames_bmp/frame_{:06}_frags{}{}.bmp",
                                                                    frame_idx, frags,
                                                                    if is_key { "_KEY" } else { "" }
                                                                );
                                                                if save_bgra_to_bmp(&bgra, 960, 540, &fname).is_ok() {
                                                                    info!(
                                                                        "[VP8-RTP] 💾 BMP 保存 → {} ({}B · {} 分片{})",
                                                                        fname, bgra.len(), frags,
                                                                        if is_key { " KEY" } else { "" }
                                                                    );
                                                                }
                                                            }

                                                            info!(
                                                                "[VP8-RTP] ✅ 帧 #{} → BGRA={}B total={}B",
                                                                frame_idx,
                                                                bgra.len(),
                                                                bgra_total
                                                            );
                                                        }
                                                        None => {
                                                            warn!(
                                                                "[VP8-RTP] ❌ 帧 #{} decode fail ({}B)",
                                                                reassembler.frame_count(),
                                                                frame.len()
                                                            );
                                                        }
                                                    }
                                                }
                                                None => {
                                                    error!("[VP8-RTP] ❌ VP8 decoder 初始化失败");
                                                }
                                            }
                                        }
                                    }
                                    TrackRemoteEvent::OnRtcpPacket(packets) => {
                                        rtcp_count += packets.len() as u64;
                                        // P2-Fa NACK 日志验证：解析 RTCP 内容
                                        for pkt in packets.into_iter() {
                                            if let Some(nack) = pkt.as_any()
                                                .downcast_ref::<TransportLayerNack>()
                                            {
                                                // nack.nacks = Vec<NackPair>, 每个 pair 是 (packet_id, lost_packets bitmap)
                                                let seqs: Vec<u16> = nack.nacks.iter()
                                                    .flat_map(|p| p.packet_list())
                                                    .collect();
                                                if !seqs.is_empty() {
                                                    warn!(
                                                        "[VP8-RTP-NACK] 🚨 接收端检测到 RTP 丢包！\
                                                         media_ssrc=0x{:08x} nack_pairs={} seqs={:?}",
                                                        nack.media_ssrc, nack.nacks.len(), seqs
                                                    );
                                                }
                                            }
                                        }
                                        if rtcp_count % 5 == 0 {
                                            info!("[VP8-RTP] 📥 RTCP #{}", rtcp_count);
                                        }
                                    }
                                    TrackRemoteEvent::OnOpen(_) => {
                                        info!("[VP8-RTP] 🎉 track OnOpen — ready for RTP!");
                                    }
                                    TrackRemoteEvent::OnEnding | TrackRemoteEvent::OnEnded => {
                                        info!(
                                            "[P2P-REC] track ended — RTP={} RTCP={} · VP8 frames={} · BGRA total={}B",
                                            rtp_count, rtcp_count,
                                            reassembler.frame_count(),
                                            bgra_total
                                        );
                                        break;
                                    }
                                    TrackRemoteEvent::OnError => {
                                        warn!("[VP8-RTP] ⚠️ track OnError");
                                    }
                                    TrackRemoteEvent::OnMute => {
                                        warn!("[VP8-RTP] 🔇 track muted");
                                    }
                                    TrackRemoteEvent::OnUnmute => {
                                        info!("[VP8-RTP] 🔊 track unmuted");
                                    }
                                    _ => {
                                        debug!("[VP8-RTP] 其他 TrackRemoteEvent variant");
                                    }
                                }
                            }
                            None => {
                                info!("[P2P-REC] 🚪 track.poll() returned None → consumer exit (RTP={} RTCP={} · frames={})",
                                      rtp_count, rtcp_count, reassembler.frame_count());
                                break;
                            }
                        }
                    }
                }
            }
        });
    }

    // ═══ Day 31 补 ICE 状态回调（之前缺失！断链零日志就是因为没实现）═══

    async fn on_ice_connection_state_change(&self, state: RTCIceConnectionState) {
        let label = match state {
            RTCIceConnectionState::New => "🆕 New",
            RTCIceConnectionState::Checking => "🔍 Checking",
            RTCIceConnectionState::Connected => "✅ Connected",
            RTCIceConnectionState::Completed => "🏁 Completed",
            RTCIceConnectionState::Failed => "❌ Failed",
            RTCIceConnectionState::Disconnected => "🔌 Disconnected",
            RTCIceConnectionState::Closed => "🚪 Closed",
            _ => "❓Unknown",
        };
        match state {
            RTCIceConnectionState::Connected | RTCIceConnectionState::Completed => {
                info!("[P2P-ICE] {label} — ICE connectivity check passed, pair confirmed");
                // P2-B：re-offer 后新 ICE Connected → 提前恢复 VP8 write_rtp
                if RECONNECT_PAUSED.load(Ordering::SeqCst) {
                    RECONNECT_PAUSED.store(false, Ordering::SeqCst);
                    info!("[P2P-RECONNECT] ✅ 新 ICE Connected → 提前恢复 VP8 write_rtp");
                }
            }
            RTCIceConnectionState::Disconnected => {
                error!("[P2P-ICE] 🔴 Disconnected — ICE agent 断链！");
                // P2-B 自动重连：通知主循环做 1 次 SDP re-offer
                if let Some(tx) = self.reconnect_tx.as_ref() {
                    match tx.try_send(()) {
                        Ok(_) => info!("[P2P-ICE] 🚦 已通知主循环 → 准备 SDP re-offer"),
                        Err(crossbeam_channel::TrySendError::Full(_)) => {
                            warn!("[P2P-ICE] reconnect channel 满（已有重连在进行？），跳过");
                        }
                        Err(crossbeam_channel::TrySendError::Disconnected(_)) => {
                            info!("[P2P-ICE] reconnect channel disconnected，重连信号丢失");
                        }
                    }
                }
            }
            RTCIceConnectionState::Failed => {
                error!(
                    "[P2P-ICE] 💀 Failed — ICE connectivity check 全部 pair 失败，无 nominee！ \
                     检查: 两个 coturn server 是否可达？候选交换是否完整？"
                );
            }
            RTCIceConnectionState::Closed => {
                info!("[P2P-ICE] Closed — PeerConnection 已 close()，正常终止");
            }
            _ => {
                debug!("[P2P-ICE] {label}");
            }
        }
    }

    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        let label = match state {
            RTCPeerConnectionState::New => "🆕 New",
            RTCPeerConnectionState::Connecting => "🔗 Connecting",
            RTCPeerConnectionState::Connected => "✅ Connected",
            RTCPeerConnectionState::Disconnected => "🔌 Disconnected",
            RTCPeerConnectionState::Failed => "❌ Failed",
            RTCPeerConnectionState::Closed => "🚪 Closed",
            _ => "❓Unknown",
        };
        match state {
            RTCPeerConnectionState::Connected => {
                info!("[P2P-PC] ✅ Connected — 信令 + ICE + DTLS + SCTP 全链路 ready");
                // P2-D：DTLS 握手完成 → SRTP context 已建 → write_rtp 安全
                P2P_CONNECTED.store(true, Ordering::SeqCst);
                info!("[P2P-VP8] ✅ SRTP context ready → VP8 write_rtp 安全");
            }
            RTCPeerConnectionState::Disconnected => {
                error!("[P2P-PC] 🔴 Disconnected — PeerConnection 高层断链！看 ICE state change 找根因");
            }
            RTCPeerConnectionState::Failed => {
                error!("[P2P-PC] 💀 Failed — PeerConnection 彻底挂了");
            }
            RTCPeerConnectionState::Closed => {
                info!("[P2P-PC] 🚪 Closed — 正常 close()");
            }
            _ => {
                debug!("[P2P-PC] {label}");
            }
        }
    }

    async fn on_signaling_state_change(&self, state: RTCSignalingState) {
        let label = match state {
            RTCSignalingState::Stable => "Stable",
            RTCSignalingState::HaveLocalOffer => "HaveLocalOffer",
            RTCSignalingState::HaveRemoteOffer => "HaveRemoteOffer",
            RTCSignalingState::Closed => "Closed",
            _ => "❓Unknown",
        };
        debug!("[P2P-SIG] {label}");
    }
}

// =====================================================================
// P2PEventHandler 固有方法（非 trait 方法，被 on_data_channel 调用）
// =====================================================================
impl P2PEventHandler {
    /// Day 24：收 garh-input DC → spawn poll loop → OnMessage → handle_input_frame
    fn spawn_input_dc_poll(&self, data_channel: Arc<dyn DataChannel>) {
        let p2p_dc_flag_for_spawn = self.p2p_dc_flag.clone();
        tokio::spawn(async move {
            let mut msg_count = 0u64;
            while let Some(event) = data_channel.poll().await {
                match event {
                    DataChannelEvent::OnOpen => {
                        info!("[P2P-DC] ✅ garh-input OnOpen — 开始收键鼠");
                        if let Some(flag) = p2p_dc_flag_for_spawn.as_ref() {
                            flag.store(true, Ordering::Relaxed);
                            info!("[P2P-DC] 🚦 p2p_dc_flag = true → Relay 键鼠注入让道");
                        }
                    }
                    DataChannelEvent::OnClose => {
                        info!("[P2P-DC] 🚪 garh-input OnClose — 收消息结束 (共 {} 条)", msg_count);
                        break;
                    }
                    DataChannelEvent::OnError => {
                        warn!("[P2P-DC] ⚠️ garh-input OnError");
                    }
                    DataChannelEvent::OnMessage(msg) => {
                        msg_count += 1;
                        let json_str = String::from_utf8(msg.data.to_vec())
                            .unwrap_or_else(|_| {
                                warn!("[P2P-DC] UTF-8 解码失败，尝试 lossy");
                                String::from_utf8_lossy(&msg.data).into_owned()
                            });
                        match serde_json::from_str::<serde_json::Value>(&json_str) {
                            Ok(value) => {
                                if msg_count % 30 == 0 {
                                    info!("[P2P-DC] ← #{} 键鼠帧: {}", msg_count, value);
                                }
                                crate::transport::handle_input_frame(&value);
                            }
                            Err(e) => warn!("[P2P-DC] ❌ JSON 解析失败 #{}: {} | raw={}", msg_count, e, json_str.chars().take(80).collect::<String>()),
                        }
                    }
                    _ => {}
                }
            }
        });
    }

    /// Day 30：收 garh-clip DC → spawn poll loop → OnMessage → clipboard_tx channel
    fn spawn_clip_dc_poll(&self, data_channel: Arc<dyn DataChannel>) {
        let clipboard_tx = self.clipboard_tx.clone();
        tokio::spawn(async move {
            let mut msg_count = 0u64;
            while let Some(event) = data_channel.poll().await {
                match event {
                    DataChannelEvent::OnOpen => {
                        info!("[P2P-DC] ✅ garh-clip OnOpen — 开始收剪贴板");
                    }
                    DataChannelEvent::OnClose => {
                        info!("[P2P-DC] 🚪 garh-clip OnClose — 收消息结束 (共 {} 条)", msg_count);
                        break;
                    }
                    DataChannelEvent::OnError => {
                        warn!("[P2P-DC] ⚠️ garh-clip OnError");
                    }
                    DataChannelEvent::OnMessage(msg) => {
                        msg_count += 1;
                        let json_str = String::from_utf8(msg.data.to_vec())
                            .unwrap_or_else(|_| {
                                warn!("[P2P-DC] garh-clip UTF-8 解码失败，尝试 lossy");
                                String::from_utf8_lossy(&msg.data).into_owned()
                            });
                        match serde_json::from_str::<serde_json::Value>(&json_str) {
                            Ok(value) => {
                                if let Some(data) = value.get("data").and_then(|v| v.as_str()) {
                                    if let Some(tx) = clipboard_tx.as_ref() {
                                        match tx.try_send(data.to_string()) {
                                            Ok(_) => {
                                                info!(
                                                    "[P2P-DC] ← #{} garh-clip: {:?}",
                                                    msg_count,
                                                    data.chars().take(40).collect::<String>()
                                                );
                                            }
                                            Err(crossbeam_channel::TrySendError::Full(_)) => {
                                                warn!("[P2P-DC] ⚠️ clipboard_tx channel 满，丢弃本次剪贴板");
                                            }
                                            Err(crossbeam_channel::TrySendError::Disconnected(_)) => {
                                                info!("[P2P-DC] clipboard_tx disconnected");
                                            }
                                        }
                                    } else {
                                        info!("[P2P-DC] clipboard_tx 未配置，clipboard 帧丢弃");
                                    }
                                } else {
                                    warn!("[P2P-DC] ❌ garh-clip payload 缺 data 字段: {}", json_str.chars().take(80).collect::<String>());
                                }
                            }
                            Err(e) => {
                                warn!(
                                    "[P2P-DC] ❌ garh-clip JSON 解析失败 #{}: {} | raw={}",
                                    msg_count, e, json_str.chars().take(80).collect::<String>()
                                );
                            }
                        }
                    }
                    _ => {}
                }
            }
        });
    }
}

// =====================================================================
// Chg-011：弱网丢包模拟 LossyInterceptor（方案 B 落地）
// =====================================================================
// Slot 3500 —— 在 NackResponder(4000, send_buffer.add 缓存) 和 Pacer(3000) 之间
// write 方向（application→wire）先经过 NackResponder 缓存包，再到我们这里决定丢不丢
// 丢了 → 包不进 write_queue → 真没发出去 → receiver NackGenerator 看到 seq gap → 发 NACK
// → sender NackResponder 从 send_buffer 重传（包已经在缓存里了！）→ 弱网闭环 ✨
// 只丢 outbound RTP，不丢 RTCP（NACK/TWCC/SR/RR feedback 必须正常流通）
// warmup 机制：前 WARMUP_RTP_COUNT 个 RTP 包全 pass，等 receiver track OnOpen 稳定后再丢
const WARMUP_RTP_COUNT: u64 = 500;

#[derive(Default)]
struct LossyInterceptor {
    loss_pct: u8,
    warmup_countdown: u64,  // 前 N 个 RTP 包全 pass
    rtp_counter: u64,        // 递增计数器做均匀丢包（比 SystemTime 伪随机更稳定）
    total_dropped: u64,
    total_passed: u64,
    write_queue: VecDeque<TaggedPacket>,
    read_queue: VecDeque<TaggedPacket>,
}

impl LossyInterceptor {
    fn new(loss_pct: u8) -> Self {
        Self {
            loss_pct: loss_pct.min(100),
            warmup_countdown: WARMUP_RTP_COUNT,
            rtp_counter: 0,
            total_dropped: 0,
            total_passed: 0,
            write_queue: VecDeque::new(),
            read_queue: VecDeque::new(),
        }
    }
}

// Protocol trait 完整实现 —— 参考 rtc-interceptor Marker struct 模式
impl Protocol<TaggedPacket, TaggedPacket, ()> for LossyInterceptor {
    type Rout = TaggedPacket;
    type Wout = TaggedPacket;
    type Eout = ();
    type Error = rtc::shared::error::Error;
    type Time = Instant;

    fn handle_read(&mut self, msg: TaggedPacket) -> Result<(), Self::Error> {
        // Read 方向：完全 pass-through，只丢 write（sender→receiver）的包
        self.read_queue.push_back(msg);
        Ok(())
    }

    fn poll_read(&mut self) -> Option<Self::Rout> {
        self.read_queue.pop_front()
    }

    fn handle_write(&mut self, msg: TaggedPacket) -> Result<(), Self::Error> {
        // Write 方向：只丢 RTP 包，不丢 RTCP（NACK/PLI/TWCC/SR/RR 都走 RTCP）
        let is_rtp = matches!(&msg.message.packet, rtc::interceptor::Packet::Rtp(_));
        if is_rtp {
            // Warmup：前 N 个 RTP 包全 pass，等 receiver track OnOpen 稳定
            if self.warmup_countdown > 0 {
                self.warmup_countdown -= 1;
                self.total_passed += 1;
                self.write_queue.push_back(msg);
                return Ok(());
            }
            if self.loss_pct > 0 {
                // 用递增计数器做确定性均匀丢包（比 SystemTime 伪随机更稳定）
                // rtp_counter % 100 < loss_pct → 丢包（20% = 每 100 个丢 0~19 号）
                self.rtp_counter += 1;
                let should_drop = self.rtp_counter % 100 < self.loss_pct as u64;
                if should_drop {
                // 丢包！不进 write_queue → 不会发出去
                    self.total_dropped += 1;
                    // 每 50 次丢包打一次日志，避免刷屏
                    if self.total_dropped % 50 == 1 {
                        warn!(
                            "[LOSSY] 🌊 丢包! loss_pct={} counter={} total_dropped={} total_passed={}",
                            self.loss_pct, self.rtp_counter, self.total_dropped, self.total_passed
                        );
                    }
                    return Ok(()); // 不 queue = 丢了
                }
            }
        }
        self.total_passed += 1;
        self.write_queue.push_back(msg);
        Ok(())
    }

    fn poll_write(&mut self) -> Option<Self::Wout> {
        self.write_queue.pop_front()
    }

    fn handle_timeout(&mut self, _now: Instant) -> Result<(), Self::Error> {
        Ok(())
    }

    fn poll_timeout(&mut self) -> Option<Self::Time> {
        None
    }
}

// Interceptor trait —— 四个 bind/unbind 空实现
impl Interceptor for LossyInterceptor {
    fn bind_local_stream(&mut self, _info: &StreamInfo) {}
    fn unbind_local_stream(&mut self, _info: &StreamInfo) {}
    fn bind_remote_stream(&mut self, _info: &StreamInfo) {}
    fn unbind_remote_stream(&mut self, _info: &StreamInfo) {}
}

// =====================================================================
// Day 44：TargetBitrateBridgeInterceptor
// =====================================================================
// GCC Slot=1000 在 read 路径（RTCP feedback）计算带宽估计，
// 把 Attribute::TargetBitrateChanged { bits_per_second } 加到 RTCP feedback packet 上
// 这个桥接 interceptor 紧跟 GCC（Slot 500）消费 attribute，
// bits_per_second（f64 bps）→ 转 kbps → crossbeam channel try_send
// encode loop 订阅 channel → VpxEncoder::set_bitrate 热更新编码器内部码率
//
// 设计：bounded(1) channel，满了丢新值不阻塞 interceptor pipeline
// GCC 估计变化几百 ms 一次，丢了也不影响下一轮 estimate update

#[derive(Default)]
struct TargetBitrateBridgeInterceptor {
    bitrate_tx: Option<crossbeam_channel::Sender<u32>>,
    write_queue: VecDeque<TaggedPacket>,
    read_queue: VecDeque<TaggedPacket>,
}

impl TargetBitrateBridgeInterceptor {
    fn new(bitrate_tx: Option<crossbeam_channel::Sender<u32>>) -> Self {
        Self {
            bitrate_tx,
            write_queue: VecDeque::new(),
            read_queue: VecDeque::new(),
        }
    }
}

impl Protocol<TaggedPacket, TaggedPacket, ()> for TargetBitrateBridgeInterceptor {
    type Rout = TaggedPacket;
    type Wout = TaggedPacket;
    type Eout = ();
    type Error = rtc::shared::error::Error;
    type Time = Instant;

    fn handle_read(&mut self, msg: TaggedPacket) -> Result<(), Self::Error> {
        let probe = Attribute::TargetBitrateChanged { bits_per_second: 0.0 };
        let has_attr = msg.message.has(&probe);
        if has_attr {
            if let Some(&Attribute::TargetBitrateChanged { bits_per_second }) = msg.message.get(&probe) {
                let kbps = (bits_per_second / 1000.0) as u32;
                info!("[Bridge] 🎯 GCC TargetBitrateChanged: {:.0} bps → {} kbps", bits_per_second, kbps);
                if let Some(tx) = &self.bitrate_tx {
                    let _ = tx.try_send(kbps);
                }
            }
        }
        static BRIDGE_READ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = BRIDGE_READ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // 每次 RTP（非 RTCP）都打，前 5 次 RTCP 也打
        if let rtc::interceptor::Packet::Rtp(ref rtp_packet) = msg.message.packet {
            let has_ext4 = rtp_packet.header.get_extension(4).is_some();
            if n < 3 || n % 500 == 0 {
                info!("[Bridge] handle_read #{} — RTP has_TWCC_ext4={} ssrc={}", n, has_ext4, rtp_packet.header.ssrc);
            }
        } else if n < 5 || n % 200 == 0 {
            info!("[Bridge] handle_read #{} — RTCP has_GCC_attr={}", n, has_attr);
        }
        self.read_queue.push_back(msg);
        Ok(())
    }

    fn poll_read(&mut self) -> Option<Self::Rout> { self.read_queue.pop_front() }
    fn handle_write(&mut self, msg: TaggedPacket) -> Result<(), Self::Error> {
        static BRIDGE_WRITE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = BRIDGE_WRITE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if n == 1 || n % 500 == 0 {
            if let rtc::interceptor::Packet::Rtp(ref rtp_packet) = msg.message.packet {
                let has_ext4 = rtp_packet.header.get_extension(4).is_some();
                info!("[Bridge] handle_write #{} — has_TWCC_ext4={}", n, has_ext4);
            } else {
                info!("[Bridge] handle_write #{} — NOT RTP", n);
            }
        }
        self.write_queue.push_back(msg);
        Ok(())
    }
    fn poll_write(&mut self) -> Option<Self::Wout> { self.write_queue.pop_front() }
    fn handle_timeout(&mut self, _now: Instant) -> Result<(), Self::Error> { Ok(()) }
    fn poll_timeout(&mut self) -> Option<Self::Time> { None }
}

impl Interceptor for TargetBitrateBridgeInterceptor {
    fn bind_local_stream(&mut self, info: &StreamInfo) {
        let exts: Vec<String> = info.rtp_header_extensions.iter()
            .map(|e| format!("id={} uri={}", e.id, e.uri)).collect();
        info!("[Bridge] 📌 bind_local_stream ssrc={} exts=[{}]", info.ssrc, exts.join(", "));
    }
    fn unbind_local_stream(&mut self, _info: &StreamInfo) {}
    fn bind_remote_stream(&mut self, info: &StreamInfo) {
        let exts: Vec<String> = info.rtp_header_extensions.iter()
            .map(|e| format!("id={} uri={}", e.id, e.uri)).collect();
        info!("[Bridge] 📌 bind_remote_stream ssrc={} exts=[{}]", info.ssrc, exts.join(", "));
    }
    fn unbind_remote_stream(&mut self, _info: &StreamInfo) {}
}
// =====================================================================
/// PeerConnection + VP8 track + 两个 DC + 相关 engine，主循环包 Option 可重建
struct P2pCore {
    pub pc: Arc<dyn webrtc::peer_connection::PeerConnection>,
    pub vp8_track_with_pt: Option<(Arc<TrackLocalStaticRTP>, u8)>,
    pub dc_input_opt: Option<Arc<dyn DataChannel>>,
    pub dc_clip_opt: Option<Arc<dyn DataChannel>>,
}

/// GAP-011 helper：重建整个 PeerConnection + 关联对象
/// 被 run_p2p_task 开头调用 + 主循环内旧 PC state 残留时 rebuild 调用
async fn build_pc_core(
    cfg: &P2PCfg,
    is_offer: bool,
    p2p_send_cfg: &Option<P2pSendCfg>,
    sample_rx: Option<&crossbeam_channel::Receiver<EncodedFrame>>,
    input_rx: Option<&crossbeam_channel::Receiver<InputCmd>>,
    clipboard_rx: Option<&crossbeam_channel::Receiver<String>>,
    p2p_dc_flag: Option<&Arc<AtomicBool>>,
    reconnect_tx: &crossbeam_channel::Sender<()>,
) -> Result<P2pCore> {
    // ① MediaEngine + VP8 codec
    let mut media_engine = MediaEngine::default();
    let video_codec = RTCRtpCodecParameters {
        rtp_codec: RTCRtpCodec {
            mime_type: MIME_TYPE_VP8.to_owned(),
            clock_rate: VP8_CLOCK_RATE,
            channels: 0,
            sdp_fmtp_line: "".to_owned(),
            // P2-F 根因修复：必须声明 nack feedback → SDP a=rtcp-fb:96 nack
            // → 对端 Controller 丢包后发 NACK RTCP → sender 端 NackResponderInterceptor
            // stream_supports_nack() 返回 true → 创建 LocalStream.send_buffer → 自动重传
            rtcp_feedback: vec![rtc::rtp_transceiver::rtp_sender::RTCPFeedback {
                typ: "nack".to_owned(),
                parameter: "".to_owned(),
            }],
        },
        payload_type: VP8_DEFAULT_PAYLOAD_TYPE,
        ..Default::default()
    };
    media_engine.register_codec(video_codec.clone(), RtpCodecKind::Video)
        .map_err(|e| anyhow!("[P2P] MediaEngine 注册 VP8 失败: {}", e))?;

    // Day 32 P-024：默认 interceptor chain（NACK + RTCP + TWCC Receiver only ⚠️）
    let registry = Registry::new();
    let registry = register_default_interceptors(registry, &mut media_engine)
        .map_err(|e| anyhow!("[P2P] register_default_interceptors 失败: {}", e))?;

    // ⚠️ Day 44 Fix：register_default_interceptors 内部调 configure_twcc_receiver_only
    // 只插了 TwccReceiver(8000)，**缺 TwccSender(2000)**！
    // → sender 端发 RTP 时没人往 header extension 塞 TWCC seq number
    // → receiver 端 TwccReceiver 没 seq 可跟踪 → 不发 TWCC feedback → GCC 永远收不到
    // → 手动补 TwccSender（Slot=2000，在 Pacer=3000 之前，正确位置）
    let registry = registry.with(Slot::TwccSender, TwccSenderBuilder::new().build());
    info!("[P2P] ⚠️ Day 44 Fix: 手动补 TwccSender(Slot=2000) — register_default_interceptors 只插了 receiver");

    // Day 44：GCC 拥塞控制（Slot 1000）+ Bridge（Slot 500）
    // GCC 只 sender 端（需要 bitrate_tx channel）
    // Bridge 两端都插（controller 端也需要看 inbound/outbound 流量）
    let registry = {
        // GCC：只 sender 端
        let registry = if let Some(bitrate_tx) = &cfg.bitrate_tx {
            info!("[P2P] Day 44 sender 端启用 GCC 拥塞控制：Twcc → GCC → 热更新码率");
            let gcc = CongestionControlBuilder::new(Gcc::default()).build();
            registry.with(Slot::CongestionControl, gcc)
        } else {
            info!("[P2P] Day 44 receiver 端跳过 GCC（无 encoder）");
            registry
        };
        // Day 44 Fix：Bridge 放 GCC(1000) **后面** Slot=1500
        // 原来 Slot=500 在 GCC 前面，read 路径 Bridge 先跑，看不到 GCC 加的
        // TargetBitrateChanged attribute——永远 has_GCC_attr=false！
        // Slot=1500 之后：read 路径 GCC(1000) → Bridge(1500) 能看到 attribute
        // write 路径 Bridge(1500) → TwccSender(2000)（大 Slot 先跑）TwccSender 先塞 seq
        let bridge = TargetBitrateBridgeInterceptor::new(cfg.bitrate_tx.clone());
        registry.with(Slot::from(1500), bridge)
    };

    // Day 43：FEC FlexFEC-03 正向纠错（NACK 重传 + FEC 双保险）
    // Slot::FecEncoder 在 NackResponder 之上，先缓存→再产 FEC 修复包→再发媒体包
    // Slot::FecDecoder 在 NackGenerator 之前，先 FEC 恢复→再判断 gap 发 NACK
    let registry = registry.with(Slot::FecEncoder, FlexFec03SendBuilder::new().build());
    let registry = registry.with(Slot::FecDecoder, FlexFec03ReceiveBuilder::new().build());

    // Chg-011：弱网丢包模拟 —— 读 env GARH_WEAKNET_LOSS_PCT，只在 sender 端（is_offer）挂载
    // Day 44 关键修改：Slot 从 3500 移到 6500（FecEncoder=5000/FecDecoder=6000 之后）
    // 原因：Slot 3500 在 FEC Encoder 之前丢 RTP → FEC Encoder 补 FEC → controller FecDecoder 恢复 RTP
    //       → receiver 端真实观测 loss 只有 ~4-5%（不是 30%）→ GCC 收到的 TWCC feedback 认为网络好
    //       → GCC 不触发码率自适应！Slot 6500 丢 FEC 编码后的最终 RTP+FEC 包
    //       → controller FecDecoder 无法恢复 → receiver 端观测到真正 ~30% 丢包 → GCC 正确响应
    let loss_pct: u8 = std::env::var("GARH_WEAKNET_LOSS_PCT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let registry = if loss_pct > 0 && is_offer {
        warn!("[LOSSY] 🌐 WEAKNET 模式已启用: {}% 丢包率（sender 端 is_offer=true, Slot=6500 after FEC Encoder）", loss_pct);
        registry.with(Slot::from(6500), LossyInterceptor::new(loss_pct))
    } else {
        registry
    };

    // ② STUN/TURN servers
    let stun_servers = vec![
        RTCIceServer {
            urls: vec![cfg.stun_url.clone()],
            ..Default::default()
        },
        RTCIceServer {
            urls: vec![cfg.turn_url.clone()],
            username: cfg.turn_username.clone(),
            credential: cfg.turn_credential.clone(),
        },
    ];

    // Day 31 ICE timeout 调优
    let setting_engine = rtc::peer_connection::configuration::setting_engine::SettingEngineBuilder::new()
        .with_ice_timeouts(
            Some(Duration::from_secs(30)),
            Some(Duration::from_secs(60)),
            Some(Duration::from_secs(5)),
        )
        .build();

    let ice_tx_for_handler = p2p_send_cfg.as_ref().and_then(|c| c.ice_tx.clone());
    let pc_built = PeerConnectionBuilder::new()
        .with_configuration(
            RTCConfigurationBuilder::default()
                .with_ice_servers(stun_servers)
                .build(),
        )
        .with_media_engine(media_engine)
        .with_interceptor_registry(registry)
        .with_setting_engine(setting_engine)
        .with_handler(Arc::new(P2PEventHandler {
            ice_tx: ice_tx_for_handler,
            p2p_dc_flag: p2p_dc_flag.cloned(),
            clipboard_tx: cfg.clipboard_tx.clone(),
            bgra_tx: cfg.bgra_tx.clone(),
            reconnect_tx: Some(reconnect_tx.clone()),
        }))
        .with_udp_addrs(vec!["0.0.0.0:0".to_string()])
        .build()
        .await
        .map_err(|e| anyhow!("[P2P] PeerConnection 创建失败: {}", e))?;
    let pc: Arc<dyn webrtc::peer_connection::PeerConnection> = Arc::new(pc_built);

    info!("[P2P] ✅ PeerConnection 创建成功（MediaEngine+Interceptor）");

    // ③ Controlled(Offer) 方：创建 VP8 TrackLocalStaticRTP + add_track
    let vp8_track_with_pt: Option<(Arc<TrackLocalStaticRTP>, u8)> = if is_offer && sample_rx.is_some() {
        let track_result = create_vp8_track(&video_codec).await;
        match track_result {
            Ok(track) => {
                match pc.add_track(Arc::clone(&track) as Arc<dyn TrackLocal>).await {
                    Ok(sender) => {
                        let negotiated_pt = match sender.get_parameters().await {
                            Ok(params) => {
                                params.rtp_parameters.codecs
                                    .first()
                                    .map(|c| c.payload_type)
                                    .unwrap_or(VP8_DEFAULT_PAYLOAD_TYPE)
                            }
                            Err(_) => VP8_DEFAULT_PAYLOAD_TYPE,
                        };
                        info!("[P2P] ✅ VP8 TrackLocalStaticRTP add_track 成功（ssrc={}, pt={}）",
                              VP8_SSRC, negotiated_pt);
                        Some((track, negotiated_pt))
                    }
                    Err(e) => {
                        error!("[P2P] add_track 失败: {}", e);
                        None
                    }
                }
            }
            Err(e) => {
                error!("[P2P] create_vp8_track 失败: {}", e);
                None
            }
        }
    } else if is_offer {
        info!("[P2P] Controlled 但无 sample_rx → 跳过 VP8 Track");
        None
    } else {
        // Chg-012：Controller 方（receiver）必须创建 recvonly video transceiver！
        // 否则 sender 发来的 RTP 包全被 webrtc-rs 内部丢弃 → 零 VP8-RTP-GAP 零 REXMIT
        // add_transceiver_from_kind(Video, None) 等价于 recvonly transceiver
        let _tx = pc.add_transceiver_from_kind(RtpCodecKind::Video, None).await
            .map_err(|e| anyhow!("[P2P] Controller 方 add_transceiver_from_kind 失败: {}", e))?;
        info!("[P2P] ✅ Controller 方 → add_transceiver_from_kind(Video, None) → recvonly video transceiver");
        None
    };

    // ④ Offer 方：先 create_data_channel，SDP offer 才会包含 m=application
    if is_offer {
        match pc.create_data_channel("garh-probe", None).await {
            Ok(_) => info!("[P2P-DC] ✅ Offer 方 → create_data_channel('garh-probe') 成功"),
            Err(e) => error!("[P2P-DC] ❌ Offer 方 create_data_channel 失败: {}", e),
        }
    }

    // ⑤ Controller 方：create_data_channel("garh-input")
    let dc_input_opt: Option<Arc<dyn DataChannel>> = if !is_offer && input_rx.is_some() {
        match pc.create_data_channel("garh-input", None).await {
            Ok(dc) => {
                info!("[P2P-DC] ✅ Controller → create_data_channel('garh-input') 成功");
                Some(dc)
            }
            Err(e) => {
                error!("[P2P-DC] ❌ garh-input create_data_channel 失败: {}", e);
                None
            }
        }
    } else { None };

    // ⑥ 两边都 create_data_channel("garh-clip")（剪贴板双向）
    let dc_clip_opt: Option<Arc<dyn DataChannel>> = if clipboard_rx.is_some() {
        match pc.create_data_channel("garh-clip", None).await {
            Ok(dc) => {
                info!("[P2P-DC] ✅ create_data_channel('garh-clip') 成功");
                Some(dc)
            }
            Err(e) => {
                error!("[P2P-DC] ❌ garh-clip create_data_channel 失败: {}", e);
                None
            }
        }
    } else { None };

    Ok(P2pCore { pc, vp8_track_with_pt, dc_input_opt, dc_clip_opt })
}

// =====================================================================
// run_p2p_task —— main.rs tokio::spawn 这个
// =====================================================================
//
// 完整流程：
//   ① 创建 PeerConnection + STUN/TURN 配置
//   ② Controlled(Offer) → create_offer → SdpOffer payload 进 channel
//   ③ Controller(Answer) → 等 SdpOffer → set_remote → create_answer → SdpAnswer payload 进 channel
//   ④ 双方 IceCandidate 进 channel（由 EventHandler 收集后 try_send）
//   ⑤ SDP/ICE payload → transport Send task → Relay → 对端
//
// Step 2 简化版：
//   ✅ PC 创建 + STUN/TURN
//   ✅ Controlled 启 create_offer 并打印 SDP
//   ✅ Controller 等 SdpOffer channel → set_remote → create_answer
//   ✅ 从 Relay Recv channel 读 SDP/ICE → set_remote
//   ❌ SDP/ICE 发回 Relay → Step 2 暂 stub（transport Send task 扩展）
// =====================================================================

pub async fn run_p2p_task(
    cfg: P2PCfg,
    mut shutdown_rx: broadcast::Receiver<()>,
    sdpo_rx: Option<crossbeam_channel::Receiver<serde_json::Value>>,
    sdpa_rx: Option<crossbeam_channel::Receiver<serde_json::Value>>,
    ice_rx: Option<crossbeam_channel::Receiver<serde_json::Value>>,
    // 🎥 截 A：P2P → Relay 发送配置（Day 24 Step 3）
    p2p_send_cfg: Option<P2pSendCfg>,
    // 🎥 截 B：编码帧 → P2P TrackLocalStaticSample 裸帧发送
    sample_rx: Option<crossbeam_channel::Receiver<EncodedFrame>>,
    // 🎮 Step 4：Controller 侧键鼠命令 → DataChannel "garh-input" → Controlled 侧
    input_rx: Option<crossbeam_channel::Receiver<InputCmd>>,
    // Day 25：P2P DC 握手成功标志（DC OnOpen / send_text 成功时设 true，Relay 让道）
    p2p_dc_flag: Option<Arc<AtomicBool>>,
    // 📋 Day 30 Step 5：剪贴板变化 → garh-clip DC 发对端（Controlled 侧）
    clipboard_rx: Option<crossbeam_channel::Receiver<String>>,
) -> Result<()> {
    info!("[P2P] ==== Day 24 run_p2p_task 启动 ====");
    info!(
        "[P2P] role={} · session={} · stun={} · turn={} · sample_rx={} · input_rx={} · clipboard_rx={}",
        cfg.role, cfg.session_id, cfg.stun_url, cfg.turn_url,
        sample_rx.is_some(), input_rx.is_some(), clipboard_rx.is_some()
    );

    let p2p_send_cfg = p2p_send_cfg.clone();
    // ice_tx_for_handler 现在在 build_pc_core 里构建 handler 时使用，此处无用

    // P2-B：reconnect channel —— on_ice_connection_state_change(Disconnected) → 主循环
    let (reconnect_tx, reconnect_rx) = crossbeam_channel::unbounded::<()>();
    info!("[P2P] 📶 reconnect channel 就绪（unbounded）");

    // GAP-011 helper：统一 build pc + track + dc（主循环内 rebuild 旧 PC 时复用）
    let is_offer = cfg.role == "controlled";
    let core = build_pc_core(
        &cfg, is_offer, &p2p_send_cfg,
        sample_rx.as_ref(), input_rx.as_ref(), clipboard_rx.as_ref(),
        p2p_dc_flag.as_ref(), &reconnect_tx,
    ).await?;
    let mut pc = core.pc;  // GAP-011：mut → 主循环内可 rebuild
    let mut video_track_with_pt = core.vp8_track_with_pt;
    let mut dc_input_opt = core.dc_input_opt;
    let mut dc_clip_opt = core.dc_clip_opt;
    let mut vp8_track = video_track_with_pt.as_ref()
        .map(|(track, _pt)| Arc::clone(track));

    // Day 32 P-024：webrtc-rs register_default_interceptors 内置 NACK
    // → Day 31 预埋的 SeqRingBuffer/Vp8SenderState 缓存已删（冗余）
    // 但自建 VP8 RTP packetizer 必须保留（TrackLocalStaticRTP 需要完整 rtp::Packet 输入）

    // ⑤ Controlled(Offer) 方：create_offer → set_local → 发 SdpOffer
    // 保存 payload 用于主循环定时重发（对端可能还没注册 Relay，帧被丢弃）
    let sdp_offer_payload_opt: Option<serde_json::Value> = if is_offer {
        info!("[P2P] 🎭 Offer 方 → create_offer...");
        let offer = pc.create_offer(None).await
            .map_err(|e| anyhow!("[P2P] create_offer 失败: {}", e))?;

        pc.set_local_description(offer.clone()).await
            .map_err(|e| anyhow!("[P2P] set_local_description 失败: {}", e))?;

        let sdp_str = offer.sdp;
        let short_sdp = if sdp_str.len() > 200 {
            let mut end = 200;
            while !sdp_str.is_char_boundary(end) && end > 0 { end -= 1; }
            format!("{}...", &sdp_str[..end])
        } else {
            sdp_str.clone()
        };
        info!("[P2P] ✅ create_offer 成功！SDP 预览:\n{}", short_sdp);

        let payload = serde_json::json!({
            "sdp": sdp_str.clone(),
            "type": "offer",
        });

        // 🎥 截 A：SdpOffer 发回 Relay（Day 24 Step 3）
        if let Some(ref cfg) = p2p_send_cfg {
            if let Some(ref tx) = cfg.sdpo_tx {
                match tx.try_send(payload.clone()) {
                    Ok(_) => info!("[P2P] ✅ SdpOffer → channel → transport Send task → Relay"),
                    Err(_) => warn!("[P2P] SdpOffer channel full/disconnected, drop"),
                }
            }
        }
        Some(payload)
    } else {
        None
    };

    // ③ 主循环：从 channel 读 SDP/ICE → set_remote + VP8 Track 写帧 + Input DC 发送
    info!("[P2P] 📡 进入信令循环 — 等 Relay 转发 SDP/ICE...");
    let p2p_dc_flag_local = p2p_dc_flag.clone();
    let mut controller_dc_connected = false;  // Controller 侧 send_text 成功第一次时设 true
    let sdpo_rx = sdpo_rx.as_ref();
    let sdpa_rx = sdpa_rx.as_ref();
    let ice_rx = ice_rx.as_ref();
    let sample_rx_ref = sample_rx.as_ref();
    let input_rx_ref = input_rx.as_ref();
    let clip_rx_ref = clipboard_rx.as_ref();

    // === SdpOffer 重发状态（Offer 方专属）===
    // Relay 可能在 Offer 方启动时还没注册对端，帧被丢弃
    // Day 33：无限重发 + 递增间隔（5s → 10s → 20s → 30s 封顶），
    // 不再有 20 次上限——对端无论何时重启都能收到 Offer
    let mut sdp_answer_received = false;
    // GAP-ICE-1：Controller(Answer) 方 dedup——Controlled 无限重发 SdpOffer
    // （Day 33 重发机制）会让 Controller 每次收到都 close+rebuild PC + apply_ice_restart
    // → 生成新随机 ufrag/pwd → 但新 credentials 没同步回 Controlled → ErrMismatchUsername
    // 根因确认：Controller 连续收到 3 次重复 SdpOffer → 3 次 apply_ice_restart
    // → 每次生成新 ufrag（如 TAHEtcXaJAMtFcIO）→ Controlled 还在用旧的（SdpAnswer 里的）
    // GAP-ICE-1 gap fix #2：用 ufrag 对比替代 bool
    // bool 标记无法区分"同一 Offer 无限重发"vs"对端重建 PC 后的全新 Offer"
    // 新 Offer 的 ufrag 一定不同（webrtc-rs 每次重建随机生成）
    let mut last_offer_ufrag: Option<String> = None;
    // Chg-013: 初始化为 Instant::now() 让第一次重发等完整间隔（5s），
    // 而不是用 -10s 让主循环第一次 tick 就触发重发（200ms 内就重发 → receiver rebuild → TrackRemote drop!）
    let mut last_offer_resend = Instant::now();
    let mut offer_resend_interval = Duration::from_secs(5);
    const OFFER_RESEND_CAP: Duration = Duration::from_secs(30);
    let mut offer_resend_count = 0u32;
    let sdp_offer_tx_opt = p2p_send_cfg.as_ref().and_then(|c| c.sdpo_tx.clone());

    // === P2-B ICE 自动重连状态 ===
    // 方案 1 最小闭环：Offer 方 · 1 次机会 · 10s cooldown
    const RECONNECT_COOLDOWN: Duration = Duration::from_secs(10);
    let mut reconnect_used = false;
    let mut last_reconnect = Instant::now() - RECONNECT_COOLDOWN;
    // re-offer 期间 VP8 encode 暂停的超时点（30s 兜底，新 ICE Connected 可提前 clear）
    let mut paused_until = Instant::now() - Duration::from_secs(1);

    // === WebRTC Stats API 周期轮询（P2P Connected 后每 10s）===
    // Day 42：webrtc-rs 0.21.1 get_stats() —— 原生 WebRTC 指标（丢包/抖动/RTT/带宽）
    const STATS_POLL_INTERVAL: Duration = Duration::from_secs(10);
    let mut last_stats_polled = Instant::now() - Duration::from_secs(9); // 首次 Connected 后约 1s 触发

    // 临时测试开关：GARH_FORCE_RECONNECT_TEST=1 → Offer 方 5s 后自动 try_send reconnect_rx
    // 用途：coturn srflx pair 不会因 TURN server 停而 Disconnected，
    //       强制触发验证 do_reconnect() 代码路径
    let force_test = std::env::var("GARH_FORCE_RECONNECT_TEST")
        .map(|v| v == "1")
        .unwrap_or(false);
    let mut force_test_fired = false;
    let force_test_deadline = Instant::now() + Duration::from_secs(5);

    // P2-Fa 接收端 NACK 日志验证：保留 SeqRingBuffer + Vp8SenderState struct（未使用），
    // 留作将来 sender 端重传升级基础。当前阶段只做接收端 NACK 解析验证。

    // 等对端 SdpAnswer（Offer 方）或 SdpOffer（Answer 方）
    loop {
        // shutdown 检查
        if shutdown_rx.try_recv().is_ok() {
            info!("[P2P] shutdown 信号，退出");
            break;
        }

        tokio::select! {
            biased;  // 优先 shutdown

            _ = shutdown_rx.recv() => {
                info!("[P2P] shutdown，退出");
                break;
            }

            // 200ms tick：try_recv 非阻塞处理 SDP/ICE/VP8/Input
            // 注意：crossbeam_channel 的 recv() 是同步阻塞的，
            // 不能直接塞进 tokio::select!（会阻塞 worker thread），
            // 所以全部在 tick 里用 try_recv() 非阻塞轮询。
            _ = tokio::time::sleep(tokio::time::Duration::from_millis(200)) => {
                // ─── P2-B ICE Disconnected → 自动重连 ───
                loop {
                    match reconnect_rx.try_recv() {
                        Ok(()) => {
                            if last_reconnect.elapsed() < RECONNECT_COOLDOWN {
                                info!("[P2P-RECONNECT] ⏳ 冷却中 ({:?} left)，跳过本次",
                                      RECONNECT_COOLDOWN - last_reconnect.elapsed());
                                break;
                            }
                            if reconnect_used {
                                info!("[P2P-RECONNECT] ❌ 已用尽 1 次重连机会，放弃自愈");
                                break;
                            }
                            reconnect_used = true;
                            last_reconnect = Instant::now();
                            info!("[P2P-RECONNECT] 🔁 触发 SDP re-offer —— Disconnected 自愈尝试");

                            // P2-B：set_local_description() 清 SRTP context 前，先 pause VP8 write_rtp
                            // 避免 200ms race 窗口内的 SrtpHandler WARN 刷屏
                            RECONNECT_PAUSED.store(true, Ordering::SeqCst);
                            // P2-D：re-offer 会清 SRTP context → P2P_CONNECTED 也重置，等新 Connected 事件
                            P2P_CONNECTED.store(false, Ordering::SeqCst);
                            paused_until = Instant::now() + Duration::from_secs(30);
                            info!("[P2P-RECONNECT] ⏸️ VP8 write_rtp 暂停 30s (提前于 set_local_description)");

                            match do_reconnect(pc.as_ref(), &p2p_send_cfg, is_offer).await {
                                Ok(_) => {
                                    info!("[P2P-RECONNECT] ✅ SDP re-offer 成功发出");
                                }
                                Err(e) => {
                                    error!("[P2P-RECONNECT] ❌ SDP re-offer 失败: {}", e);
                                    // re-offer 失败 → 恢复，别一直 pause
                                    RECONNECT_PAUSED.store(false, Ordering::SeqCst);
                                    info!("[P2P-RECONNECT] ↩️ re-offer 失败，提前恢复 VP8 write_rtp");
                                }
                            }
                        }
                        Err(crossbeam_channel::TryRecvError::Empty) => break,
                        Err(crossbeam_channel::TryRecvError::Disconnected) => break,
                    }
                }

                // ─── 临时测试开关：5s 后强制触发 reconnect_rx ───
                if force_test && !force_test_fired && Instant::now() >= force_test_deadline {
                    force_test_fired = true;
                    info!("[P2P-RECONNECT-TEST] 🔥 force_test → try_send(())");
                    match reconnect_tx.try_send(()) {
                        Ok(_) => info!("[P2P-RECONNECT-TEST] ✅ force_test sent → 主循环下一 tick 会处理"),
                        Err(e) => error!("[P2P-RECONNECT-TEST] ❌ force_test send 失败: {}", e),
                    }
                }

                // ─── P2-B：RECONNECT_PAUSED 超时自动恢复（30s 兜底）───
                if RECONNECT_PAUSED.load(Ordering::SeqCst) && Instant::now() >= paused_until {
                    RECONNECT_PAUSED.store(false, Ordering::SeqCst);
                    info!("[P2P-RECONNECT] ⏰ VP8 write_rtp 暂停超时，自动恢复");
                }

                // ─── Day 42：WebRTC Stats API 周期轮询（P2P Connected 后每 10s）───
                if P2P_CONNECTED.load(Ordering::SeqCst)
                    && !RECONNECT_PAUSED.load(Ordering::SeqCst)
                    && last_stats_polled.elapsed() >= STATS_POLL_INTERVAL
                {
                    last_stats_polled = Instant::now();
                    let report = pc.get_stats(Instant::now(), webrtc::peer_connection::StatsSelector::None).await;

                    // 合并所有 inbound RTP stream 指标
                    let (pkts_recv, pkts_lost_i64, jitter_s, bytes_recv, nack_count) =
                        report.inbound_rtp_streams().fold(
                            (0u64, 0i64, 0.0f64, 0u64, 0u32),
                            |acc, s| {
                                (
                                    acc.0 + s.received_rtp_stream_stats.packets_received,
                                    acc.1 + s.received_rtp_stream_stats.packets_lost,
                                    acc.2.max(s.received_rtp_stream_stats.jitter),
                                    acc.3 + s.bytes_received,
                                    acc.4 + s.nack_count,
                                )
                            },
                        );

                    // 丢包率（负数 packets_lost 代表实际恢复了，按 0 处理）
                    let pkts_lost = pkts_lost_i64.max(0) as u64;
                    let loss_rate = if pkts_recv + pkts_lost > 0 {
                        pkts_lost as f64 / (pkts_recv + pkts_lost) as f64 * 100.0
                    } else {
                        0.0
                    };

                    // 合并所有 outbound RTP stream 指标
                    let (pkts_sent, bytes_sent) =
                        report.outbound_rtp_streams().fold(
                            (0u64, 0u64),
                            |acc, s| (acc.0 + s.sent_rtp_stream_stats.packets_sent, acc.1 + s.sent_rtp_stream_stats.bytes_sent),
                        );

                    // ICE RTT：找 nominated 的 candidate pair
                    let rtt_ms = report.candidate_pairs()
                        .find(|p| p.nominated)
                        .map(|p| p.current_round_trip_time * 1000.0)
                        .unwrap_or(0.0);

                    info!(
                        "[P2P-WEBRTC-STATS] 📊 recv={}B/{}pkt loss={:.2}% jitter={:.1}ms nack={} | send={}B/{}pkt | rtt={:.0}ms",
                        bytes_recv, pkts_recv, loss_rate, jitter_s * 1000.0, nack_count,
                        bytes_sent, pkts_sent, rtt_ms
                    );
                }

                // ─── Offer 方：定时重发 SdpOffer（无限次 + 递增间隔，Day 33）───
                if is_offer && !sdp_answer_received {
                    if let (Some(payload), Some(tx)) = (sdp_offer_payload_opt.as_ref(), sdp_offer_tx_opt.as_ref()) {
                        if last_offer_resend.elapsed() >= offer_resend_interval {
                            offer_resend_count += 1;
                            last_offer_resend = Instant::now();
                            // 间隔递增：5s → 10s → 20s → 30s（封顶）
                            offer_resend_interval = Duration::from_secs(
                                (offer_resend_interval.as_secs().saturating_mul(2)).min(OFFER_RESEND_CAP.as_secs())
                            );
                            match tx.try_send(payload.clone()) {
                                Ok(_) => info!("[P2P] 🔁 SdpOffer 重发 #{} · 间隔 {:?}", offer_resend_count, offer_resend_interval),
                                Err(_) => warn!("[P2P] SdpOffer 重发 channel full/disconnected"),
                            }
                        }
                    }
                }

                // ─── SdpOffer / SdpAnswer / IceCandidate 三通道 ───
                loop {
                    let handled = if let Some(rx) = sdpo_rx {
                        match rx.try_recv() {
                            Ok(payload) => {
                                // GAP-ICE-1 修复：Controller(Answer) 方 dedup SdpOffer
                                // Controlled 的无限重发机制（Day 33）会重复投递同一 SdpOffer
                                // 之前每次都触发 rebuild + apply_ice_restart → 生成新 ufrag/pwd
                                // → 新 credentials 没同步回 Controlled → ErrMismatchUsername 狂刷
                                //
                                // v2 gap fix：从 bool 升级为 ufrag 对比
                                // bool 区分不了"同一 Offer 无限重发"vs"对端重建 PC 后全新 Offer"
                                // 新 Offer 的 ufrag 一定不同（webrtc-rs 每次重建随机生成）
                                let incoming_ufrag = extract_ice_ufrag(&payload);
                                if !is_offer {
                                    // Controller(Answer) 方：ufrag 对比 dedup
                                    let is_same_offer = last_offer_ufrag.as_deref()
                                        == incoming_ufrag.as_deref();
                                    if is_same_offer {
                                        // ufrag 完全相同 = 同一 Offer 重发（Day 33 无限重发机制）
                                        // → 跳过，不 rebuild 不 apply_ice_restart
                                        warn!("[P2P] ⚠️ SdpOffer 重复到达（ufrag={:?}），跳过", incoming_ufrag);
                                        true // drain 但不处理
                                    } else {
                                        // ufrag 不同 = 全新 Offer（对端重建 PC 后新发）
                                        // → rebuild + handle_sdp + 更新 last_offer_ufrag
                                        let old_ref = last_offer_ufrag.as_deref();
                                        match (old_ref, incoming_ufrag.as_deref()) {
                                            (Some(last), Some(curr)) => {
                                                info!("[P2P] 🆕 SdpOffer ufrag 变化 ({:?} → {:?})，视为新 Offer", last, curr);
                                            }
                                            (None, _) => {
                                                info!("[P2P] 📥 首次 SdpOffer 到达，处理");
                                            }
                                            _ => {
                                                // 老 Offer 有 ufrag 但新 Offer 没有（理论上不会）
                                                info!("[P2P] 📥 SdpOffer 到达（old={:?} new={:?}），处理", old_ref, incoming_ufrag.as_deref());
                                            }
                                        }

                                        // GAP-ICE-1 gap fix #1：rebuild 路径也必须 reset P2P_CONNECTED
                                        // （re-offer 路径 line 1131 已有 reset，但 rebuild 分支漏了）
                                        // 旧 PC 留下的 P2P_CONNECTED=true 会让新 PC DTLS 握手阶段
                                        // 提前放行 VP8 write_rtp → 刷 SrtpHandler WARN
                                        P2P_CONNECTED.store(false, Ordering::SeqCst);

                                        let old_pc = pc;
                                        info!("[P2P] GAP-011 旧 PC close + rebuild（Answer 方收到新 Offer）");
                                        let _ = old_pc.close().await;
                                        match build_pc_core(
                                            &cfg, is_offer, &p2p_send_cfg,
                                            sample_rx.as_ref(), input_rx.as_ref(), clipboard_rx.as_ref(),
                                            p2p_dc_flag.as_ref(), &reconnect_tx,
                                        ).await {
                                            Ok(core) => {
                                                pc = core.pc;
                                                video_track_with_pt = core.vp8_track_with_pt;
                                                let _old_dc_input = std::mem::replace(&mut dc_input_opt, core.dc_input_opt);
                                                let _old_dc_clip = std::mem::replace(&mut dc_clip_opt, core.dc_clip_opt);
                                                vp8_track = video_track_with_pt.as_ref()
                                                    .map(|(t, _pt)| Arc::clone(t));
                                                info!("[P2P] ✅ GAP-011 rebuild 成功 → pc is Stable，可接受新 Offer");
                                            }
                                            Err(e) => {
                                                error!("[P2P] ❌ GAP-011 rebuild 失败: {}", e);
                                                return Err(e);
                                            }
                                        }
                                        handle_sdp(pc.as_ref(), "offer", payload, p2p_send_cfg.as_ref()).await;
                                        last_offer_ufrag = incoming_ufrag;
                                        true
                                    }
                                } else {
                                    // is_offer=true（Controlled 方）→ 收到对端 SdpOffer（本不该发生）
                                    handle_sdp(pc.as_ref(), "offer", payload, p2p_send_cfg.as_ref()).await;
                                    true
                                }
                            }
                            Err(crossbeam_channel::TryRecvError::Empty) => false,
                            Err(crossbeam_channel::TryRecvError::Disconnected) => {
                                info!("[P2P] sdpo_rx disconnected"); true
                            }
                        }
                    } else { false };
                    if !handled { break; }
                }

                // ─── 📡 SdpAnswer 接收（Offer 方 Controlled）───
                loop {
                    let handled = if let Some(rx) = sdpa_rx {
                        match rx.try_recv() {
                            Ok(payload) => {
                                // 防 Relay 重复投递 SdpAnswer → 第二次 set_remote_description 会失败
                                if sdp_answer_received {
                                    warn!("[P2P] ⚠️ SdpAnswer 重复到达，跳过（已收到过）");
                                    true // drain 掉但不处理
                                } else {
                                    handle_sdp(pc.as_ref(), "answer", payload, p2p_send_cfg.as_ref()).await;
                                    // Offer 方收到 SdpAnswer → 停止重发
                                    if is_offer {
                                        sdp_answer_received = true;
                                        info!("[P2P] ✅ 收到 SdpAnswer → 停止 SdpOffer 重发 (共重发 {} 次)", offer_resend_count);
                                    }
                                    true
                                }
                            }
                            Err(crossbeam_channel::TryRecvError::Empty) => false,
                            Err(crossbeam_channel::TryRecvError::Disconnected) => {
                                info!("[P2P] sdpa_rx disconnected"); true
                            }
                        }
                    } else { false };
                    if !handled { break; }
                }

                loop {
                    let handled = if let Some(rx) = ice_rx {
                        match rx.try_recv() {
                            Ok(payload) => {
                                handle_ice(pc.as_ref(), payload).await;
                                true
                            }
                            Err(crossbeam_channel::TryRecvError::Empty) => false,
                            Err(crossbeam_channel::TryRecvError::Disconnected) => {
                                info!("[P2P] ice_rx disconnected"); true
                            }
                        }
                    } else { false };
                    if !handled { break; }
                }

                // ─── VP8 编码帧 → 自建 RTP packetize → TrackLocalStaticRTP ───
                // Day 32 P-024：Day 31 预埋 SeqRingBuffer 已删
                // webrtc-rs register_default_interceptors 内置 NackResponderInterceptor
                // 自动缓存 TrackLocalStaticRTP.write_rtp() 的包 + 处理 NACK 重传
                // 自建 packetizer 保留：TrackLocalStaticSample 内部 private packetizer 不可控
                if let (Some(track), Some(rx)) = (vp8_track.as_ref(), sample_rx_ref) {
                    let mtu = 1200usize;
                    let rtp_header_size = 12usize;
                    let vp8_descriptor_size = 1usize;
                    let max_vp8_fragment = mtu - rtp_header_size - vp8_descriptor_size; // 1187B
                    let clock_rate = VP8_CLOCK_RATE as f64; // 90000Hz

                    // Day 32：从 video_track_with_pt 拿协商后的 payload_type
                    let pt = video_track_with_pt.as_ref()
                        .map(|(_, pt)| *pt)
                        .unwrap_or(VP8_DEFAULT_PAYLOAD_TYPE);

                    // Day 32：全局 seq counter（Day 31 Vp8SenderState.seq_counter 已删）
                    static VP8_SEQ_COUNTER: AtomicU16 = AtomicU16::new(0);

                    // [FIX-D] try_iter().take(8)：每 tick 最多处理 8 帧
                    // channel 空自动退 → 不阻塞主循环 →
                    // 还能每 tick 留时间给 sdpa/sdpo/ice try_recv
                    for frame in rx.try_iter().take(8) {
                                let vp8_frame = &frame.data;
                                let frame_ts_start =
                                    SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)
                                    .map(|d| (d.as_secs_f64() * clock_rate) as u32)
                                    .unwrap_or(0);

                                let mut packets_sent = 0u32;
                                let mut packets_skipped_paused = 0u32;
                                let mut offset = 0usize;

                                while offset < vp8_frame.len() {
                                    let remaining = vp8_frame.len() - offset;
                                    let chunk_size = if offset == 0 {
                                        max_vp8_fragment.min(remaining)
                                    } else {
                                        (mtu - rtp_header_size).min(remaining)
                                    };
                                    // [FIX] offset 提前递增——vp8_paused 的 continue 不会跳过去
                                    let this_offset = offset;
                                    offset += chunk_size;
                                    let is_last = this_offset + chunk_size >= vp8_frame.len();
                                    let is_first = this_offset == 0;

                                    let mut rtp_payload = Vec::with_capacity(vp8_descriptor_size + chunk_size);
                                    if is_first {
                                        rtp_payload.push(0x10u8); // VP8 Payload Descriptor
                                        rtp_payload.extend_from_slice(&vp8_frame[this_offset..this_offset + chunk_size]);
                                    } else {
                                        rtp_payload.extend_from_slice(&vp8_frame[this_offset..this_offset + chunk_size]);
                                    }

                                    // P2-B / [FIX-D]：paused check 提前 → seq 不在 paused 时 increment
                                    // webrtc-rs TrackLocalStaticRTP 文档警告：
                                    // "Care must be taken to not increase the sequence number
                                    //  while the sender is paused... breaks SRTP"
                                    let vp8_paused = RECONNECT_PAUSED.load(Ordering::SeqCst)
                                        || (is_offer && !sdp_answer_received)
                                        || !P2P_CONNECTED.load(Ordering::SeqCst);
                                    if vp8_paused {
                                        packets_skipped_paused += 1;
                                        if packets_skipped_paused <= 3 || packets_skipped_paused % 50 == 0 {
                                            let reason = if RECONNECT_PAUSED.load(Ordering::SeqCst) {
                                                "reconnect"
                                            } else if !P2P_CONNECTED.load(Ordering::SeqCst) {
                                                "dtls-handshake"
                                            } else {
                                                "no-answer"
                                            };
                                            let upcoming_seq = VP8_SEQ_COUNTER.load(Ordering::Relaxed);
                                            info!("[P2P-VP8] ⏸️ 跳过 write_rtp upcoming_seq={} ({}) pkt={}",
                                                  upcoming_seq, reason, packets_skipped_paused);
                                        }
                                        continue;
                                    }

                                    let seq = VP8_SEQ_COUNTER.fetch_add(1, Ordering::Relaxed) as u16;
                                    let marker = is_last;

                                    let pkt = Packet {
                                        header: rtc::rtp::header::Header {
                                            version: 2,
                                            marker,
                                            payload_type: pt,
                                            sequence_number: seq,
                                            timestamp: frame_ts_start,
                                            ssrc: VP8_SSRC,
                                            ..Default::default()
                                        },
                                        payload: Bytes::copy_from_slice(&rtp_payload),
                                    };

                                    // Day 32 P-024：SeqRingBuffer 缓存已删（webrtc-rs NackResponderInterceptor 自动缓存）
                                    match track.write_rtp(pkt).await {
                                        Ok(_) => {
                                            packets_sent += 1;
                                            if packets_sent <= 3 || packets_sent % 50 == 0 {
                                                info!("[P2P-VP8] ✅ RTP sent seq={} frame_seq={} pkt={}",
                                                      seq, frame.seq, packets_sent);
                                            }
                                        }
                                        Err(e) => {
                                            warn!("[P2P-VP8] ❌ write_rtp seq={} frame_seq={} pkt={}: {}",
                                                  seq, frame.seq, packets_sent, e);
                                        }
                                    }

                                } // while offset < vp8_frame.len()

                                if frame.seq % 30 == 0 {
                                    info!("[P2P-VP8] ✅ frame_seq={} size={}B kf={} pkts={} pts={} → P2P RTP (NACK built-in)",
                                          frame.seq, frame.size, frame.is_kf, packets_sent, pt);
                                }
                    }
                }

                // ─── 🎮 键鼠 InputCmd → DataChannel "garh-input"（Day 24 Step 4）───
                // 只有 Controller 方 + dc_input_opt.is_some() + input_rx.is_some() 才跑
                if let (Some(dc), Some(rx)) = (dc_input_opt.as_ref(), input_rx_ref) {
                    let mut input_count = 0u64;
                    // 批量 try_recv：一帧一帧喂，直到 Empty 或 Disconnected
                    loop {
                        match rx.try_recv() {
                            Ok(cmd) => {
                                input_count += 1;
                                // InputCmd → JSON（跟 transport Send task 完全一致的格式）
                                let json_value = match cmd {
                                    InputCmd::MouseMove { dx65535, dy65535 } => {
                                        serde_json::json!({"type":"mouse_move","dx65535":dx65535,"dy65535":dy65535})
                                    }
                                    InputCmd::MouseClick { left, down, dx65535, dy65535 } => {
                                        serde_json::json!({"type":"mouse_click","left":left,"down":down,"dx65535":dx65535,"dy65535":dy65535})
                                    }
                                    InputCmd::Key { vk, up, shift } => {
                                        serde_json::json!({"type":"key","vk":vk,"up":up,"shift":shift})
                                    }
                                    InputCmd::Wheel { delta } => {
                                        serde_json::json!({"type":"wheel","delta":delta})
                                    }
                                };
                                let json_str = match serde_json::to_string(&json_value) {
                                    Ok(s) => s,
                                    Err(e) => { warn!("[P2P-DC] InputCmd to_string 失败: {}", e); break; }
                                };
                                match dc.send_text(&json_str).await {
                                    Ok(_) => {
                                        // Day 25：Controller 侧第一次 send_text 成功 = DC OnOpen
                                        // 设 true 让 Relay Send Input 通道让道（clone Receiver 不再竞争消费）
                                        if !controller_dc_connected {
                                            controller_dc_connected = true;
                                            if let Some(flag) = p2p_dc_flag_local.as_ref() {
                                                flag.store(true, Ordering::Relaxed);
                                                info!("[P2P-DC] 🚦 Controller send_text 首次成功 → p2p_dc_flag = true → Relay Input 发送让道");
                                            }
                                        }
                                        // 每 30 条打一条日志
                                        if input_count % 30 == 0 {
                                            info!("[P2P-DC] ✅ #{} → garh-input: {}", input_count, json_str.chars().take(40).collect::<String>());
                                        }
                                    }
                                    Err(e) => {
                                        warn!("[P2P-DC] ❌ send_text 失败: {} — DataChannel 可能还没 OnOpen", e);
                                        // 不要 break——DC 还没 open 时 send_text 会失败，
                                        // 但 try_recv 继续循环等下一个 tick
                                    }
                                }
                            }
                            Err(crossbeam_channel::TryRecvError::Empty) => break,
                            Err(crossbeam_channel::TryRecvError::Disconnected) => {
                                info!("[P2P-DC] input_rx disconnected");
                                break;
                            }
                        }
                    }
                }

                // ─── 📋 Day 30：剪贴板变化 → DataChannel "garh-clip" ───
                // Controlled 侧 run_clipboard_poll 检测到变化 → clipboard_tx channel → 这里
                if let (Some(dc), Some(rx)) = (dc_clip_opt.as_ref(), clip_rx_ref) {
                    match rx.try_recv() {
                        Ok(text) => {
                            let payload = serde_json::json!({
                                "type": "clipboard",
                                "mime": "text/plain",
                                "data": text,
                            });
                            let json_str = match serde_json::to_string(&payload) {
                                Ok(s) => s,
                                Err(e) => {
                                    warn!("[P2P-DC] 剪贴板 payload to_string 失败: {}", e);
                                    continue;
                                }
                            };
                            match dc.send_text(&json_str).await {
                                Ok(_) => {
                                    info!(
                                        "[P2P-DC] ✅ garh-clip: {:?}",
                                        text.chars().take(40).collect::<String>()
                                    );
                                }
                                Err(e) => {
                                    warn!(
                                        "[P2P-DC] ❌ garh-clip send_text 失败: {} — DC 可能还没 OnOpen",
                                        e
                                    );
                                }
                            }
                        }
                        Err(crossbeam_channel::TryRecvError::Empty) => {}
                        Err(crossbeam_channel::TryRecvError::Disconnected) => {
                            info!("[P2P-DC] clipboard_rx disconnected");
                        }
                    }
                }
            }
        }
    }

    // 优雅关闭
    let _ = pc.close().await;
    info!("[P2P] 👋 PeerConnection close 成功");

    Ok(())
}

/// 从 SDP payload 里提取 a=ice-ufrag: 值
/// 用 ufrag 对比替代 bool 标记，区分"同一 Offer 重发"vs"对端重建后的全新 Offer"
fn extract_ice_ufrag(payload: &serde_json::Value) -> Option<String> {
    let sdp = payload.get("sdp").and_then(|v| v.as_str())?;
    for line in sdp.lines() {
        if let Some(rest) = line.strip_prefix("a=ice-ufrag:") {
            return Some(rest.trim().to_string());
        }
    }
    None
}

// =====================================================================
// 内部：处理 SDP（Day 24 Step 3 截 A 加 p2p_send_cfg 参数）
// =====================================================================

async fn handle_sdp(
    pc: &dyn PeerConnection,
    kind: &str,
    payload: serde_json::Value,
    p2p_send_cfg: Option<&P2pSendCfg>,
) {
    info!("[P2P] ← Relay SDP {} payload={}", kind, payload);

    // payload 结构：{"sdp": "...", "type": "offer"/"answer"} —— Relay FrameKind::SdpOffer/SdpAnswer 的 payload
    // 先直接用 payload.sdp / payload.type，兼容 relay 原始 payload 结构
    let sdp = match payload.get("sdp").and_then(|s| s.as_str()) {
        Some(s) => s.to_string(),
        None => {
            warn!("[P2P] SDP payload 缺少 sdp 字段 → skip");
            return;
        }
    };
    let sdp_type = payload.get("type")
        .and_then(|t| t.as_str())
        .unwrap_or(kind);  // fallback 到 channel 来源

    let desc = match sdp_type {
        "offer" => match RTCSessionDescription::offer(sdp.clone()) {
            Ok(d) => d,
            Err(e) => {
                error!("[P2P] RTCSessionDescription::offer 解析失败: {}", e);
                return;
            }
        },
        "answer" => match RTCSessionDescription::answer(sdp.clone()) {
            Ok(d) => d,
            Err(e) => {
                error!("[P2P] RTCSessionDescription::answer 解析失败: {}", e);
                return;
            }
        },
        other => {
            warn!("[P2P] 未知 SDP type={} → skip", other);
            return;
        }
    };

    match pc.set_remote_description(desc).await {
        Ok(_) => {
            let short = if sdp.len() > 150 {
                let mut end = 150;
                while !sdp.is_char_boundary(end) && end > 0 { end -= 1; }
                format!("{}...", &sdp[..end])
            } else { sdp.clone() };
            info!("[P2P] ✅ set_remote_description({}) 成功！SDP 预览:\n{}", kind, short);

            // Answer 方：收到 offer → create_answer → 发回 Relay
            if kind == "offer" {
                info!("[P2P] 🎭 Answer 方 → create_answer...");
                match pc.create_answer(None).await {
                    Ok(answer) => {
                        let answer_sdp = answer.sdp.clone();
                        // Day 25：打印完整 Answer SDP 预览（确认 DataChannel SCTP 是否进了协商）
                        let short_ans = if answer_sdp.len() > 300 {
                            let mut end = 300;
                            while !answer_sdp.is_char_boundary(end) && end > 0 { end -= 1; }
                            format!("{}...", &answer_sdp[..end])
                        } else { answer_sdp.clone() };
                        info!("[P2P] ✅ create_answer 成功！Answer SDP 预览:\n{}", short_ans);
                        // Day 25：搜 m=application 行——有就是 DataChannel 进了
                        if answer_sdp.contains("m=application") {
                            info!("[P2P-DC] ✅ Answer SDP 含 m=application → DataChannel 已进协商！");
                        } else {
                            warn!("[P2P-DC] ❌ Answer SDP 缺 m=application → DataChannel 没进协商！");
                        }
                        match pc.set_local_description(answer).await {
                            Ok(_) => {
                                info!("[P2P] ✅ Answer 方 set_local_description 成功");

                                // 🎥 截 A：SdpAnswer 发回 Relay（Day 24 Step 3）
                                if let Some(cfg) = p2p_send_cfg {
                                    if let Some(tx) = cfg.sdpa_tx.as_ref() {
                                        let payload = serde_json::json!({
                                            "sdp": answer_sdp,
                                            "type": "answer",
                                        });
                                        match tx.try_send(payload) {
                                            Ok(_) => info!("[P2P] ✅ SdpAnswer → channel → transport Send task → Relay"),
                                            Err(_) => warn!("[P2P] SdpAnswer channel full/disconnected, drop"),
                                        }
                                    } else {
                                        info!("[P2P] SdpAnswer（无 sdpa_tx，跳过发回）");
                                    }
                                }
                            }
                            Err(e) => error!("[P2P] set_local_description 失败: {}", e),
                        }
                    }
                    Err(e) => error!("[P2P] create_answer 失败: {}", e),
                }
            }
        }
        Err(e) => error!("[P2P] set_remote_description({}) 失败: {}", kind, e),
    }
}

// =====================================================================
// 内部：处理 IceCandidate
// =====================================================================

async fn handle_ice(pc: &dyn PeerConnection, payload: serde_json::Value) {
    // ICE candidate payload: {"candidate": "...", "sdpMid": "...", "sdpMLineIndex": 0}
    let candidate_str = match payload.get("candidate").and_then(|c| c.as_str()) {
        Some(c) => c.to_string(),
        None => {
            warn!("[P2P] IceCandidate payload 缺少 candidate 字段 → skip");
            return;
        }
    };
    let sdp_mid = payload.get("sdpMid").and_then(|m| m.as_str()).map(|s| s.to_string());
    let sdp_line_idx = payload.get("sdpMLineIndex").and_then(|i| i.as_i64()).map(|i| i as u16);

    let ice_candidate = RTCIceCandidateInit {
        candidate: candidate_str.clone(),
        sdp_mid,
        sdp_mline_index: sdp_line_idx,
        username_fragment: None,
        url: None,
    };

    match pc.add_ice_candidate(ice_candidate).await {
        Ok(_) => {
            let short = if candidate_str.len() > 80 {
                let mut end = 80;
                while !candidate_str.is_char_boundary(end) && end > 0 { end -= 1; }
                format!("{}...", &candidate_str[..end])
            } else { candidate_str.clone() };
            info!("[P2P] ✅ add_ice_candidate({}) 成功", short);
        }
        Err(e) => warn!("[P2P] add_ice_candidate 失败: {}", e),
    }
}

// =====================================================================
// P2-B ICE 自动重连：SDP re-offer（方案 1 最小闭环）
// =====================================================================
/// ICE Disconnected 时由主循环调用 → Offer 方做 SDP re-offer 自愈
///
/// 为什么 offer-only：Answer 方收到新 offer → handle_sdp 会自动 create_answer，
/// 所以 Offer 方只重发 offer 就够了，Answer 方被动响应。
async fn do_reconnect(
    pc: &dyn PeerConnection,
    p2p_send_cfg: &Option<P2pSendCfg>,
    is_offer: bool,
) -> Result<()> {
    if !is_offer {
        info!("[P2P-RECONNECT] Answer 方无需主动 re-offer，跳过");
        return Ok(());
    }

    info!("[P2P-RECONNECT] 🎭 create_offer（reconnect）...");
    let offer = pc.create_offer(None).await
        .map_err(|e| anyhow!("[P2P-RECONNECT] create_offer 失败: {}", e))?;

    pc.set_local_description(offer.clone()).await
        .map_err(|e| anyhow!("[P2P-RECONNECT] set_local_description 失败: {}", e))?;

    let payload = serde_json::json!({
        "sdp": offer.sdp,
        "type": "offer",
    });

    if let Some(cfg) = p2p_send_cfg.as_ref() {
        if let Some(tx) = cfg.sdpo_tx.as_ref() {
            match tx.try_send(payload.clone()) {
                Ok(_) => info!("[P2P-RECONNECT] ✅ SdpOffer → channel → Relay"),
                Err(_) => warn!("[P2P-RECONNECT] sdpo channel 满，drop re-offer"),
            }
        }
    }

    Ok(())
}

// =====================================================================
// Day 29 Step 2：VP8 TrackLocalStaticSample 创建
// =====================================================================
// 参考 webrtc 0.21.1 play-from-disk-vpx.rs + static_sample.rs doctest
// create_vp8_track → MediaStreamTrack::new → RTCRtpEncodingParameters → TrackLocalStaticSample::new
// Day 29 Step 2 关键：codec 必须用 VP8（encode 端 VpxEncoder::new() = VP8 encoder！）
// SSRC=12345, payload_type=协商后的值（sample_writer 调用时传入）
// =====================================================================

async fn create_vp8_track(
    video_codec: &RTCRtpCodecParameters,
) -> Result<Arc<TrackLocalStaticRTP>> {
    let track = TrackLocalStaticRTP::new(
        MediaStreamTrack::new(
            "garh-p2p-stream".to_owned(),
            format!("garh-p2p-track-vp8-{}", VP8_SSRC),
            "garh-p2p-video".to_owned(),
            RtpCodecKind::Video,
            vec![RTCRtpEncodingParameters {
                rtp_coding_parameters: RTCRtpCodingParameters {
                    ssrc: Some(VP8_SSRC),
                    ..Default::default()
                },
                codec: video_codec.rtp_codec.clone(),
                ..Default::default()
            }],
        ),
    );

    Ok(Arc::new(track))
}

// =====================================================================
// Day 30 BMP 工具函数 — BGRA → BMP 存盘验证画面
// =====================================================================
/// 把 BGRA 帧存成 BMP（Windows BITMAPINFOHEADER + bottom-up DIB）
///
/// VP8 decoder 输出 BGRA（每像素 4 字节，B-G-R-A 顺序），
/// BMP 标准要求 bottom-up 存储（从下到上行），并且每行要 4 字节对齐。
pub fn save_bgra_to_bmp(bgra: &[u8], w: u32, h: u32, path: &str) -> std::io::Result<()> {
    let stride_pixels = w; // BGRA 1 像素 4 字节
    let row_size = (stride_pixels * 4) as usize;
    let row_padded = (row_size + 3) & !3; // 4 字节对齐
    let pixel_data_size = row_padded * h as usize;

    const BMP_HEADER_SIZE: usize = 14;
    const DIB_HEADER_SIZE: usize = 40; // BITMAPINFOHEADER
    const TOTAL_HEADER: usize = BMP_HEADER_SIZE + DIB_HEADER_SIZE;
    let file_size = TOTAL_HEADER + pixel_data_size;

    let mut buf = Vec::with_capacity(file_size);

    // ── BMP File Header (14 bytes) ──
    buf.extend_from_slice(b"BM");                         // signature
    buf.extend_from_slice(&(file_size as u32).to_le_bytes()); // file size
    buf.extend_from_slice(&0u16.to_le_bytes());            // reserved 1
    buf.extend_from_slice(&0u16.to_le_bytes());            // reserved 2
    buf.extend_from_slice(&(TOTAL_HEADER as u32).to_le_bytes()); // pixel data offset

    // ── DIB Header: BITMAPINFOHEADER (40 bytes) ──
    buf.extend_from_slice(&(DIB_HEADER_SIZE as u32).to_le_bytes());
    buf.extend_from_slice(&w.to_le_bytes());               // width
    buf.extend_from_slice(&h.to_le_bytes());               // height（正数=bottom-up）
    buf.extend_from_slice(&1u16.to_le_bytes());            // planes
    buf.extend_from_slice(&32u16.to_le_bytes());           // bpp = 32 (BGRA)
    buf.extend_from_slice(&0u32.to_le_bytes());            // compression = BI_RGB
    buf.extend_from_slice(&(pixel_data_size as u32).to_le_bytes()); // image size
    buf.extend_from_slice(&0u32.to_le_bytes());            // x ppm
    buf.extend_from_slice(&0u32.to_le_bytes());            // y ppm
    buf.extend_from_slice(&0u32.to_le_bytes());            // colors used
    buf.extend_from_slice(&0u32.to_le_bytes());            // colors important

    // ── Pixel Data (bottom-up) ──
    // 注意：vpx decoder 输出 BGRA 已经是 B-G-R-A 顺序，直接写
    // BMP 要求 bottom-up，所以从最后一行开始
    for row in (0..h as usize).rev() {
        let row_start = row * row_size;
        let row_end = row_start + row_size;
        buf.extend_from_slice(&bgra[row_start..row_end]);
        // 行尾 padding 到 4 字节（BGRA 已经是 4 字节对齐，这里实际不需要）
        let padding = row_padded - row_size;
        if padding > 0 {
            buf.extend(std::iter::repeat(0u8).take(padding));
        }
    }

    fs::write(path, buf)
}

// =====================================================================
// 进度标记
// =====================================================================
// Step 2 验证点（Day 24 原完成）：
// ✅ PeerConnectionBuilder + STUN/TURN 配置
// ✅ PeerConnectionEventHandler(ice_tx) impl on_ice_candidate → serde_json → channel
// ✅ Controlled(Offer) → create_offer + set_local + sdpo_tx.try_send
// ✅ Controller(Answer) → 等 SdpOffer → handle_sdp → create_answer → sdpa_tx.try_send
// ✅ IceCandidate → add_ice_candidate（从 Relay Recv channel try_recv）
//
// Step 3 截 A（Day 24 完成）：
// ✅ transport Send task → try_recv sdpo_rx/sdpa_rx/ice_rx → RelayFrame → send_json
// ✅ Recv task → SdpOffer/SdpAnswer/IceCandidate → try_send → P2P channel
//
// Step 3 截 B（本轮）：
// ✅ MediaEngine::default() + register_codec(VP8, clock_rate=90000, pt=96)
// ✅ PeerConnectionBuilder.with_media_engine(media_engine)
// ✅ create_vp8_track() → MediaStreamTrack + TrackLocalStaticSample
// ✅ pc.add_track() 在 create_offer 之前（SDP 必须包含轨道）
// ✅ 主循环 200ms tick → sample_rx try_recv → Sample → sample_writer.write_sample()
// ✅ encode.rs run_encode_loop 第三路 fan-out
// ✅ main.rs 创建 p2p_sample channel + 传参
// ❌ DataChannel "garh-input" 键鼠 → 远期 Step 4
