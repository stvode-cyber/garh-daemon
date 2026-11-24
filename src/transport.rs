// =====================================================================
// 🌐 transport.rs — Day 9 Relay WebSocket 迁移
// =====================================================================
//
// 架构：daemon 采集编码 VP8 → base64 → 直发 Relay WS（不经 Flutter）
// Wire format：RelayFrame { kind, session_id, seq, payload } JSON snake_case
// WebSocket：ws://47.116.59.141:31118（生产 Relay）
//
// 重连：指数退避 1→2→4→8→16→32→60s（上限），成功后重置
// Ping：每 30s 发 Ping 保活
// 帧 fan-out：encode loop try_send 两路（IPC Flutter + Relay Web）
//
// tokio-tungstenite 0.24：
//   connect_async(url) 内部自己做 TCP + WS 握手
//   SplitSink 不可 Clone → 用 Arc<Mutex<SplitSink>> 多 task 共享
//   WebSocketConfig 的 size 字段是 Option<usize>
// =====================================================================

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use base64::Engine;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, Mutex as AsyncMutex};
use tokio_native_tls::TlsConnector;
/// Day 29：VP8 decoder 验证用（Step 1 务实快验证）
use vpx_ffi::VpxDecoder;
use tokio_tungstenite::{
    client_async, tungstenite::protocol::Message,
    MaybeTlsStream, WebSocketStream,
};
use tracing::{error, info, warn};
use url::Url;

use crate::encode::EncodedFrame;

// =====================================================================
// Day 42：运行时文件传输通道全局 OnceLock
//   IPC handler 收到 send_file 命令时 → 启 run_file_send → lock().replace(rx)
//   transport send task 循环里 lock().unwrap().as_ref().and_then(|r| r.try_recv())
// =====================================================================
pub static FILE_SEND_RX: OnceLock<Arc<Mutex<Option<crossbeam_channel::Receiver<(String, crate::file_transfer::FileChunk)>>>>> = OnceLock::new();

// =====================================================================
// Controller 模式输入命令（IPC main pipe → transport → relay Input 帧）
// =====================================================================

#[derive(Debug, Clone)]
pub enum InputCmd {
    MouseMove { dx65535: i32, dy65535: i32 },
    MouseClick { left: bool, down: bool, dx65535: Option<i32>, dy65535: Option<i32> },
    Key { vk: u8, up: bool, shift: bool },
    Wheel { delta: i32 },
}

// =====================================================================
// RelayFrame 协议定义（与 backend/relay/src/frame.rs wire format 一致）
// =====================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelayFrame {
    pub kind: FrameKind,
    pub session_id: String,
    pub seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameKind {
    Hello,
    HelloAck,
    Video,
    Input,
    Clipboard,
    FileChunk,
    Privacy,
    MonitorList,
    MonitorSwitch,
    QualitySwitch,
    Ping,
    Pong,
    Bye,
    TurnReady,
    SdpOffer,
    SdpAnswer,
    IceCandidate,
    MaintenanceNotice,
}

// =====================================================================
// 配置
// =====================================================================

// =====================================================================
// 配置 + 参数包
// =====================================================================

#[derive(Debug, Clone)]
pub struct TransportConfig {
    pub relay_url: String,          // "ws://47.116.59.141:31118"
    pub session_id: String,         // 与 controller 共用的 session
    pub peer_role: String,          // "controlled"
    pub screen_w: i32,
    pub screen_h: i32,
    pub auth_token: Option<String>, // JWT，生产必填
    pub passcode_hash: String,      // SHA256 永久密码
    /// Day 29：强制走 Relay Video 通道（绕过 p2p_dc_flag 让道）
    /// 用于 Step 1 验证 VpxDecoder 解完整 VP8 帧（debug 用 · 硬事实=VP8 encoder）
    pub force_relay_video: bool,
}

/// run_transport 完整参数包 —— 把 main.rs 传的 7 个散参数收进来
/// main.rs 用 TransportArgs::builder() 构建，空 channel 自动 None
pub struct TransportArgs {
    pub cfg: TransportConfig,
    pub frame_rx: Option<crossbeam_channel::Receiver<EncodedFrame>>,
    pub recv_video_tx: Option<crossbeam_channel::Sender<EncodedFrame>>,
    pub input_rx: Option<crossbeam_channel::Receiver<InputCmd>>,
    pub hook_rx: Option<crossbeam_channel::Receiver<crate::hook::HookEvent>>,
    pub file_send_rx: Option<crossbeam_channel::Receiver<(String, crate::file_transfer::FileChunk)>>,
    pub file_recv_tx: Option<crossbeam_channel::Sender<crate::file_transfer::FileChunk>>,
    // 🎥 P2P 信令管道（Day 24 WebRTC 集成）
    // === Recv 方向（Relay WS → transport Recv task → Sender → P2P task Receiver）===
    pub sdpo_tx: Option<crossbeam_channel::Sender<serde_json::Value>>,  // SdpOffer Recv→P2P
    pub sdpa_tx: Option<crossbeam_channel::Sender<serde_json::Value>>,  // SdpAnswer Recv→P2P
    pub ice_tx: Option<crossbeam_channel::Sender<serde_json::Value>>,   // IceCandidate Recv→P2P
    // === Send 方向（P2P task Sender → transport Send task Receiver → Relay WS → 对端）===
    pub sdpo_rx: Option<crossbeam_channel::Receiver<serde_json::Value>>,  // SdpOffer P2P→Send→Relay
    pub sdpa_rx: Option<crossbeam_channel::Receiver<serde_json::Value>>,  // SdpAnswer P2P→Send→Relay
    pub ice_rx: Option<crossbeam_channel::Receiver<serde_json::Value>>,   // IceCandidate P2P→Send→Relay
    /// Day 25：P2P DataChannel 是否已握手成功（DC OnOpen 时设 true）
    /// 设 true 后 Relay 通道自动让道——Controller 端不再 try_recv input 发 Relay，
    /// Controlled 端不再 handle_input_frame 走 Relay 注入，由 P2P DC 独占键鼠链路。
    pub p2p_dc_flag: Option<Arc<AtomicBool>>,
    pub shutdown_rx: broadcast::Receiver<()>,
}

impl TransportArgs {
    pub fn new(cfg: TransportConfig, shutdown_rx: broadcast::Receiver<()>) -> Self {
        Self {
            cfg,
            frame_rx: None,
            recv_video_tx: None,
            input_rx: None,
            hook_rx: None,
            file_send_rx: None,
            file_recv_tx: None,
            sdpo_tx: None,
            sdpa_tx: None,
            ice_tx: None,
            sdpo_rx: None,
            sdpa_rx: None,
            ice_rx: None,
            p2p_dc_flag: None,
            shutdown_rx,
        }
    }
    pub fn with_frame_rx(mut self, rx: Option<crossbeam_channel::Receiver<EncodedFrame>>) -> Self {
        self.frame_rx = rx;
        self
    }
    pub fn with_recv_video_tx(mut self, tx: Option<crossbeam_channel::Sender<EncodedFrame>>) -> Self {
        self.recv_video_tx = tx;
        self
    }
    pub fn with_input_rx(mut self, rx: Option<crossbeam_channel::Receiver<InputCmd>>) -> Self {
        self.input_rx = rx;
        self
    }
    pub fn with_hook_rx(mut self, rx: Option<crossbeam_channel::Receiver<crate::hook::HookEvent>>) -> Self {
        self.hook_rx = rx;
        self
    }
    #[allow(dead_code)]
    pub fn with_file_send_rx(mut self, rx: Option<crossbeam_channel::Receiver<(String, crate::file_transfer::FileChunk)>>) -> Self {
        self.file_send_rx = rx;
        self
    }
    pub fn with_file_recv_tx(mut self, tx: Option<crossbeam_channel::Sender<crate::file_transfer::FileChunk>>) -> Self {
        self.file_recv_tx = tx;
        self
    }
    pub fn with_sdpo_tx(mut self, tx: Option<crossbeam_channel::Sender<serde_json::Value>>) -> Self {
        self.sdpo_tx = tx;
        self
    }
    pub fn with_sdpa_tx(mut self, tx: Option<crossbeam_channel::Sender<serde_json::Value>>) -> Self {
        self.sdpa_tx = tx;
        self
    }
    pub fn with_ice_tx(mut self, tx: Option<crossbeam_channel::Sender<serde_json::Value>>) -> Self {
        self.ice_tx = tx;
        self
    }
    pub fn with_sdpo_rx(mut self, rx: Option<crossbeam_channel::Receiver<serde_json::Value>>) -> Self {
        self.sdpo_rx = rx;
        self
    }
    pub fn with_sdpa_rx(mut self, rx: Option<crossbeam_channel::Receiver<serde_json::Value>>) -> Self {
        self.sdpa_rx = rx;
        self
    }
    pub fn with_ice_rx(mut self, rx: Option<crossbeam_channel::Receiver<serde_json::Value>>) -> Self {
        self.ice_rx = rx;
        self
    }
    pub fn with_p2p_dc_flag(mut self, flag: Option<Arc<AtomicBool>>) -> Self {
        self.p2p_dc_flag = flag;
        self
    }
}

// =====================================================================
// 类型别名
// =====================================================================

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;
type WsSink = futures_util::stream::SplitSink<WsStream, Message>;
type SharedSink = Arc<AsyncMutex<WsSink>>;

// =====================================================================
// 主入口 —— main.rs spawn 这个
// =====================================================================

pub async fn run_transport(args: TransportArgs) {
    let TransportArgs {
        cfg,
        frame_rx,
        recv_video_tx,
        input_rx,
        hook_rx,
        file_send_rx,
        file_recv_tx,
        sdpo_tx,
        sdpa_tx,
        ice_tx,
        sdpo_rx,
        sdpa_rx,
        ice_rx,
        p2p_dc_flag,
        mut shutdown_rx,
    } = args;
    info!(
        "[RELAY] 🌐 transport 启动 → {} · session={} · role={}",
        cfg.relay_url, cfg.session_id, cfg.peer_role
    );

    let mut backoff_secs = 1u64;
    let role_is_controller = cfg.peer_role == "controller";
    // 提前 clone 所有 channel，重连循环每次 spawn 用自己的 clone
    let frame_rx_for_loop = frame_rx.clone();
    let recv_video_tx_for_loop = recv_video_tx.clone();
    let input_rx_for_loop = input_rx.clone();
    let hook_rx_for_loop = hook_rx.clone();
    let file_send_rx_for_loop = file_send_rx.clone();
    let file_recv_tx_for_loop = file_recv_tx.clone();
    // 🎥 P2P 信令 channel clone（Day 24）
    let sdpo_tx_for_loop = sdpo_tx.clone();
    let sdpa_tx_for_loop = sdpa_tx.clone();
    let ice_tx_for_loop = ice_tx.clone();
    let sdpo_rx_for_loop = sdpo_rx.clone();
    let sdpa_rx_for_loop = sdpa_rx.clone();
    let ice_rx_for_loop = ice_rx.clone();

    loop {
        // 检查 shutdown
        if shutdown_rx.try_recv().is_ok() {
            info!("[RELAY] shutdown 信号，退出");
            break;
        }

        // 1. 连接
        let (ws_sink, mut ws_src) = match connect(&cfg.relay_url).await {
            Ok(split) => split,
            Err(e) => {
                error!(
                    "[RELAY] 连接失败 → {} → {:.0}s 后重试",
                    e, backoff_secs
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                    _ = shutdown_rx.recv() => break,
                }
                backoff_secs = (backoff_secs * 2).min(60);
                continue;
            }
        };

        // 连接成功，重置退避
        backoff_secs = 1;
        info!("[RELAY] ✅ WebSocket 已连接");

        // 共享 sink —— 让 ping task / send task / recv task 都能写
        let shared_sink: SharedSink = Arc::new(AsyncMutex::new(ws_sink));

        // 2. 发 Hello
        match send_hello(&shared_sink, &cfg).await {
            Ok(_) => info!("[RELAY] ✅ Hello 已发送"),
            Err(e) => {
                error!("[RELAY] Hello 发送失败: {}", e);
                continue;
            }
        }

        // 3. 启三个子任务，其中任何一个失败都跳出重连
        let (ping_stop_tx, mut ping_stop_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let frame_rx_for_send = frame_rx_for_loop.clone();
        let input_rx_for_send = input_rx_for_loop.clone();
        let hook_rx_for_send = hook_rx_for_loop.clone();
        let file_send_rx_for_send = file_send_rx_for_loop.clone();
        let sink_for_video = shared_sink.clone();
        let session_id_v = cfg.session_id.clone();
        let mut shutdown_rx_v = shutdown_rx.resubscribe();
        let role_is_ctrl = role_is_controller;
        // Day 25：P2P DC 握手标志 clone，Send/Recv task 都要查
        let p2p_dc_flag_for_send = p2p_dc_flag.clone();
        let p2p_dc_flag_for_recv = p2p_dc_flag.clone();
        // 🎥 P2P Send 方向 channel（Day 24 截 A）
        let sdpo_rx_for_send = sdpo_rx_for_loop.clone();
        let sdpa_rx_for_send = sdpa_rx_for_loop.clone();
        let ice_rx_for_send = ice_rx_for_loop.clone();

        // === Ping 保活 task ===
        let sink_for_ping = shared_sink.clone();
        let session_id_p = cfg.session_id.clone();
        let ping_task = tokio::spawn(async move {
            let mut seq: u64 = 1u64;
            let mut consecutive_errs: u8 = 0u8;
            let mut tick = tokio::time::interval(Duration::from_secs(30));
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        let frame = RelayFrame {
                            kind: FrameKind::Ping,
                            session_id: session_id_p.clone(),
                            seq,
                            payload: None,
                        };
                        if let Err(e) = send_json(&sink_for_ping, &frame).await {
                            consecutive_errs += 1;
                            if consecutive_errs >= 3 {
                                error!("[RELAY-PING] 连续 {} 次发送失败，判定连接死: {}", consecutive_errs, e);
                                break;
                            }
                            warn!("[RELAY-PING] 瞬时失败 {}/3，继续尝试: {}", consecutive_errs, e);
                            continue;
                        }
                        consecutive_errs = 0;
                        seq += 1;
                    }
                    _ = ping_stop_rx.recv() => {
                        info!("[RELAY-PING] stop 信号");
                        break;
                    }
                }
            }
            info!("[RELAY-PING] 退出，共发 {} 个 Ping", seq.saturating_sub(1));
        });

        // === Send task: Controlled 发 Video / Controller 发 Input ===
        let send_task = tokio::spawn(async move {
            let mut seq: u64 = 1u64;
            let mut consecutive_errs: u8 = 0u8;
            let mut send_interval = tokio::time::interval(Duration::from_millis(2));
            let mut log_interval = tokio::time::interval(Duration::from_secs(2));
            let mut sent_stats: u64 = 0u64;
            let mut drop_stats: u64 = 0u64;
            let mut input_sent: u64 = 0u64;

            loop {
                // 🎥 P2P Send 方向：**每次迭代先跑**（Bug 修复 #1 #2）
                // 原位置在 role 分支之后，Controller 分支全 continue 永远到不了，
                // Controlled 分支 Video 帧 Empty 时 continue 也跳过 P2P try_recv
                // 改到 loop 顶部 → 不管 role 先批量 try_recv SDP/ICE 直到 Empty
                {
                    let mut p2p_count = 0u32;
                    loop {
                        let mut p2p_sent_this = false;
                        // SdpOffer 优先级最高
                        if let Some(rx) = sdpo_rx_for_send.as_ref() {
                            match rx.try_recv() {
                                Ok(payload) => {
                                    let relay_frame = RelayFrame { kind: FrameKind::SdpOffer, session_id: session_id_v.clone(), seq, payload: Some(payload) };
                                    let payload_size = relay_frame.payload.as_ref().map(|p| p.to_string().len()).unwrap_or(0);
                                    match send_json(&sink_for_video, &relay_frame).await {
                                        Ok(_) => { info!("[RELAY-SEND] ✅ SdpOffer → Relay (payload ~{}B) seq={}", payload_size, seq); consecutive_errs = 0; seq += 1; p2p_sent_this = true; p2p_count += 1; }
                                        Err(e) => { warn!("[RELAY-SEND] ❌ SdpOffer send fail (payload ~{}B): {}", payload_size, e); break; }
                                    }
                                }
                                Err(crossbeam_channel::TryRecvError::Empty) => {}
                                Err(crossbeam_channel::TryRecvError::Disconnected) => { info!("[RELAY-SEND] sdpo_rx disconnected"); break; }
                            }
                        }
                        if p2p_sent_this { continue; }
                        // SdpAnswer 次优先
                        if let Some(rx) = sdpa_rx_for_send.as_ref() {
                            match rx.try_recv() {
                                Ok(payload) => {
                                    let relay_frame = RelayFrame { kind: FrameKind::SdpAnswer, session_id: session_id_v.clone(), seq, payload: Some(payload) };
                                    let payload_size = relay_frame.payload.as_ref().map(|p| p.to_string().len()).unwrap_or(0);
                                    match send_json(&sink_for_video, &relay_frame).await {
                                        Ok(_) => { info!("[RELAY-SEND] ✅ SdpAnswer → Relay (payload ~{}B) seq={}", payload_size, seq); consecutive_errs = 0; seq += 1; p2p_sent_this = true; p2p_count += 1; }
                                        Err(e) => { warn!("[RELAY-SEND] ❌ SdpAnswer send fail: {}", e); break; }
                                    }
                                }
                                Err(crossbeam_channel::TryRecvError::Empty) => {}
                                Err(crossbeam_channel::TryRecvError::Disconnected) => { info!("[RELAY-SEND] sdpa_rx disconnected"); break; }
                            }
                        }
                        if p2p_sent_this { continue; }
                        // IceCandidate 第三
                        if let Some(rx) = ice_rx_for_send.as_ref() {
                            match rx.try_recv() {
                                Ok(payload) => {
                                    let relay_frame = RelayFrame { kind: FrameKind::IceCandidate, session_id: session_id_v.clone(), seq, payload: Some(payload) };
                                    let payload_size = relay_frame.payload.as_ref().map(|p| p.to_string().len()).unwrap_or(0);
                                    match send_json(&sink_for_video, &relay_frame).await {
                                        Ok(_) => { info!("[RELAY-SEND] ✅ IceCandidate → Relay (payload ~{}B) seq={}", payload_size, seq); consecutive_errs = 0; seq += 1; p2p_sent_this = true; p2p_count += 1; }
                                        Err(e) => { warn!("[RELAY-SEND] ❌ IceCandidate send fail (payload ~{}B): {}", payload_size, e); break; }
                                    }
                                }
                                Err(crossbeam_channel::TryRecvError::Empty) => {}
                                Err(crossbeam_channel::TryRecvError::Disconnected) => { info!("[RELAY-SEND] ice_rx disconnected"); break; }
                            }
                        }
                        if !p2p_sent_this { break; }
                    }
                    if p2p_count > 0 && p2p_count % 100 == 0 {
                        info!("[RELAY-SEND] P2P batch sent={}", p2p_count);
                    }
                }

                // === Controller 模式优先级：FileChunk（不能丢） → Input → sleep ===
                if role_is_ctrl {
                    // 1. FileChunk（最高优先级，每次 tick 最多发 1 个 chunk ≈ 256KB）
                    //    Day 42：从全局 FILE_SEND_RX OnceLock 读，IPC handler 运行时可 .replace(rx)
                    if let Some((file_id, chunk)) = FILE_SEND_RX.get()
                        .and_then(|arc| arc.lock().ok())
                        .and_then(|mut guard| guard.as_ref().and_then(|r| r.try_recv().ok())) {
                            let relay_frame = RelayFrame {
                                kind: FrameKind::FileChunk,
                                session_id: session_id_v.clone(),
                                seq,
                                payload: Some(serde_json::json!({
                                    "type": "file_chunk",
                                    "file_id": file_id,
                                    "chunk_idx": chunk.chunk_idx,
                                    "total_chunks": chunk.total_chunks,
                                    "offset": chunk.offset,
                                    "chunk_size": chunk.chunk_size,
                                    "total_size": chunk.total_size,
                                    "data_b64": chunk.data_b64,
                                    "resume": chunk.resume,
                                })),
                            };
                            match send_json(&sink_for_video, &relay_frame).await {
                                Ok(_) => { consecutive_errs = 0; seq += 1; sent_stats += 1; }
                                Err(e) => { warn!("[RELAY-SEND] FileChunk 发送失败: {}", e); drop_stats += 1; }
                            }
                            continue;
                    }
                    // 2. Input（低延迟键鼠控制）
                    // Day 25：P2P DataChannel 已握手时 Relay 让道——
                    //   不 try_recv input_rx_for_send，让 P2P task 独占 channel（解决 clone Receiver 竞争消费）
                    let p2p_dc_on = p2p_dc_flag_for_send.as_ref()
                        .map(|f| f.load(Ordering::Relaxed))
                        .unwrap_or(false);
                    if !p2p_dc_on {
                        if let Some(input) = input_rx_for_send.as_ref().and_then(|r| r.try_recv().ok()) {
                            let (payload, kind_str) = match input {
                                InputCmd::MouseMove { dx65535, dy65535 } => (
                                    serde_json::json!({"type":"mouse_move","dx65535":dx65535,"dy65535":dy65535}), "mouse_move"
                                ),
                                InputCmd::MouseClick { left, down, dx65535, dy65535 } => (
                                    serde_json::json!({"type":"mouse_click","left":left,"down":down,"dx65535":dx65535,"dy65535":dy65535}), "mouse_click"
                                ),
                                InputCmd::Key { vk, up, shift } => (
                                    serde_json::json!({"type":"key","vk":vk,"up":up,"shift":shift}), "key"
                                ),
                                InputCmd::Wheel { delta } => (
                                    serde_json::json!({"type":"wheel","delta":delta}), "wheel"
                                ),
                            };
                            let relay_frame = RelayFrame {
                                kind: FrameKind::Input,
                                session_id: session_id_v.clone(),
                                seq,
                                payload: Some(payload),
                            };
                            match send_json(&sink_for_video, &relay_frame).await {
                                Ok(_) => { consecutive_errs = 0; seq += 1; input_sent += 1; sent_stats += 1; }
                                Err(e) => { warn!("[RELAY-SEND] Input 发送失败({}): {}", kind_str, e); drop_stats += 1; }
                            }
                            continue;
                        }
                    }

                    // Controller 模式不需要发 Video，统一 P2P try_recv 在 role 分支后

                    tokio::select! {
                        _ = shutdown_rx_v.recv() => break,
                        _ = send_interval.tick() => continue,
                    }
                } else {
                    // === Controlled 模式发 Hook（先最多 3 个）+ Video ===
                    tokio::select! {
                        _ = shutdown_rx_v.recv() => { info!("[RELAY-SEND] shutdown"); break; }
                        _ = send_interval.tick() => {
                            // HookEvent（密集抓，每次 tick 最多发 3 个）
                            for _ in 0..3 {
                                match hook_rx_for_send.as_ref().and_then(|r| r.try_recv().ok()) {
                                    Some(hook) => {
                                        let (payload, kind_str) = map_hook_to_input_payload(hook);
                                        let relay_frame = RelayFrame {
                                            kind: FrameKind::Input,
                                            session_id: session_id_v.clone(),
                                            seq,
                                            payload: Some(payload),
                                        };
                                        match send_json(&sink_for_video, &relay_frame).await {
                                            Ok(_) => { consecutive_errs = 0; seq += 1; input_sent += 1; sent_stats += 1; }
                                            Err(e) => { warn!("[RELAY-SEND] Hook({}) 瞬时失败: {}", kind_str, e); drop_stats += 1; break; }
                                        }
                                    }
                                    None => break,
                                }
                            }

                            // Video 帧 — P2P DC 连上后让道（VP8 RTP track 已直连对端）
                            // Day 29 Step 1：force_relay_video 绕过让道 → Send 侧继续往 Relay 发
                            let p2p_dc_on_send = p2p_dc_flag_for_send.as_ref()
                                .map(|f| f.load(Ordering::Relaxed))
                                .unwrap_or(false);
                            let force_relay_send = cfg.force_relay_video;
                            if p2p_dc_on_send && !force_relay_send {
                                // P2P 直连已生效 — 停 Relay Video 发送，让 P2P RTP 独占带宽
                                if sent_stats % 200 == 0 {
                                    info!("[RELAY-SEND] Video 让道（P2P DC 已连上，relay_video_off=true）");
                                }
                            } else if let Some(frame) = frame_rx_for_send.as_ref().and_then(|r| r.try_recv().ok()) {
                                let b64 = base64::engine::general_purpose::STANDARD.encode(&frame.data);
                                let relay_frame = RelayFrame {
                                    kind: FrameKind::Video,
                                    session_id: session_id_v.clone(),
                                    seq,
                                    payload: Some(serde_json::json!({
                                        "vp8_base64": b64,
                                        "vp9_base64": b64,  // fallback 兼容旧客户端协议字段，不得删
                                        "width": crate::encode::ENC_W,
                                        "height": crate::encode::ENC_H,
                                        "codec": "vp8",
                                        "bytes": frame.size,
                                        "is_kf": frame.is_kf,
                                    })),
                                };

                                match send_json(&sink_for_video, &relay_frame).await {
                                    Ok(_) => { consecutive_errs = 0; sent_stats += 1; seq += 1; }
                                    Err(e) => {
                                        consecutive_errs += 1;
                                        drop_stats += 1;
                                        if consecutive_errs >= 3 {
                                            error!("[RELAY-SEND] 连续 {} 次 Video 帧发送失败，判定连接死: {}", consecutive_errs, e);
                                            break;
                                        }
                                        warn!("[RELAY-SEND] Video 帧瞬时失败 {}/3，继续尝试: {}", consecutive_errs, e);
                                    }
                                }
                            }
                        }
                    }
                }

                if log_interval.tick().await.elapsed() <= Duration::from_secs(1) {
                    info!("[RELAY-SEND] sent={} drop={} input={} consecutive_errs={} role={}", sent_stats, drop_stats, input_sent, consecutive_errs,
                        if role_is_ctrl { "controller" } else { "controlled" });
                }
            }
            info!("[RELAY-SEND] 退出 · sent={} drop={} input={}", sent_stats, drop_stats, input_sent);
        });

        // === 接收 task ===
        let sink_for_recv = shared_sink.clone();
        let mut shutdown_rx_r = shutdown_rx.resubscribe();
        let recv_video_tx_for_spawn = recv_video_tx_for_loop.clone();
        let file_recv_tx_for_spawn = file_recv_tx_for_loop.clone();
        // 🎥 P2P 信令 channel 传进 Recv task（Day 24）
        let sdpo_tx_for_spawn = sdpo_tx_for_loop.clone();
        let sdpa_tx_for_spawn = sdpa_tx_for_loop.clone();
        let ice_tx_for_spawn = ice_tx_for_loop.clone();
        let recv_task = tokio::spawn(async move {
            let mut recv_seq: u64 = 0u64;
            let mut pong_received = 0u64;
            let mut input_received = 0u64;
            let mut video_received = 0u64;
            // Day 29 Step 1：decoder 提循环外跨帧保活
            // 关键：encode 端 VpxEncoder 用的是 VP8 encoder（vpx_codec_vp8_cx）
            // 所以解码必须用 VP8 decoder（VpxDecoder::new() = vpx_codec_vp8_dx）
            let mut vp8_decoder: Option<VpxDecoder> = if cfg.force_relay_video {
                VpxDecoder::new()
            } else {
                None
            };

            loop {
                tokio::select! {
                    _ = shutdown_rx_r.recv() => {
                        info!("[RELAY-RECV] shutdown");
                        break;
                    }
                    msg_res = ws_src.next() => {
                        let msg = match msg_res {
                            Some(Ok(m)) => m,
                            Some(Err(e)) => {
                                error!("[RELAY-RECV] WS 读错误: {}", e);
                                break;
                            }
                            None => {
                                info!("[RELAY-RECV] 对端 WS 断开");
                                break;
                            }
                        };

                        let text = match msg {
                            Message::Text(t) => t,
                            Message::Close(_) => {
                                info!("[RELAY-RECV] Close 帧");
                                break;
                            }
                            Message::Ping(_) | Message::Pong(_) => continue,
                            Message::Binary(_) => {
                                warn!("[RELAY-RECV] 二进制帧（跳过）");
                                continue;
                            }
                            _ => continue,
                        };

                        // 诊断预览
                        let preview = if text.len() > 150 {
                            let mut end = 150;
                            while !text.is_char_boundary(end) && end > 0 { end -= 1; }
                            format!("{}...", &text[..end])
                        } else { text.clone() };
                        info!("[RELAY-RECV] ← len={} | {}", text.len(), preview);

                        let frame: RelayFrame = match serde_json::from_str(&text) {
                            Ok(f) => f,
                            Err(e) => {
                                warn!("[RELAY-RECV] JSON parse: {}", e);
                                continue;
                            }
                        };

                        recv_seq += 1;

                        match frame.kind {
                            FrameKind::HelloAck => {
                                let peer_role = frame.payload.as_ref()
                                    .and_then(|p| p.get("peer_role"))
                                    .and_then(|r| r.as_str())
                                    .unwrap_or("?");
                                let peer_screen = frame.payload.as_ref()
                                    .and_then(|p| {
                                        let w = p.get("peer_screen_w").and_then(|v| v.as_i64())?;
                                        let h = p.get("peer_screen_h").and_then(|v| v.as_i64())?;
                                        Some(format!("{}x{}", w, h))
                                    })
                                    .unwrap_or_else(|| "unknown".to_string());
                                info!(
                                    "[RELAY-RECV] ✅ HelloAck → peer={} · peer_screen={} · session={}",
                                    peer_role, peer_screen, frame.session_id
                                );
                            }

                            FrameKind::Pong => {
                                pong_received += 1;
                                if pong_received % 10 == 1 {
                                    info!("[RELAY-RECV] Pong #{pong_received} — 心跳正常");
                                }
                            }

                            FrameKind::Ping => {
                                let pong = RelayFrame {
                                    kind: FrameKind::Pong,
                                    session_id: frame.session_id,
                                    seq: frame.seq,
                                    payload: None,
                                };
                                if let Err(e) = send_json(&sink_for_recv, &pong).await {
                                    error!("[RELAY-RECV] 回 Pong 失败: {}", e);
                                    break;
                                }
                            }

                            FrameKind::Bye => {
                                let reason = frame.payload.as_ref()
                                    .and_then(|p| p.get("reason"))
                                    .and_then(|r| r.as_str())
                                    .unwrap_or("unknown");
                                info!("[RELAY-RECV] 对端 Bye → reason={}", reason);
                                break;
                            }

                            FrameKind::Input => {
                                input_received += 1;
                                // Day 25：P2P DataChannel 已握手时 Relay 让道——
                                //   由 P2P DC DataChannel EventHandler poll loop 独占 inject
                                let p2p_dc_on = p2p_dc_flag_for_recv.as_ref()
                                    .map(|f| f.load(Ordering::Relaxed))
                                    .unwrap_or(false);
                                if !p2p_dc_on {
                                    if let Some(payload) = &frame.payload {
                                        handle_input_frame(payload);
                                    }
                                } else if input_received % 30 == 0 {
                                    info!("[RELAY-RECV] Input #{} skipped（P2P DC 已连上，Relay 让道）", input_received);
                                }
                            }

                            FrameKind::Video => {
                                // Day 25：P2P DC 连上后 Relay Video 让道
                                // Day 29 Step 1：force_relay_video 绕过让道 → 验证 VpxDecoder
                                let p2p_dc_on_recv = p2p_dc_flag_for_recv.as_ref()
                                    .map(|f| f.load(Ordering::Relaxed))
                                    .unwrap_or(false);
                                let force_relay = cfg.force_relay_video;
                                if p2p_dc_on_recv && !force_relay {
                                    // P2P 直连已生效 — 跳过 Relay Video（带宽优化）
                                    video_received += 1;
                                    if video_received % 200 == 0 {
                                        info!("[RELAY-RECV] Video 让道 #{}（P2P DC 已连上，relay_video_off=true）", video_received);
                                    }
                                    continue;
                                }

                                let bytes = frame.payload.as_ref()
                                    .and_then(|p| p.get("bytes"))
                                    .and_then(|b| b.as_i64())
                                    .unwrap_or(-1);
                                let is_kf = frame.payload.as_ref()
                                    .and_then(|p| p.get("is_kf"))
                                    .and_then(|k| k.as_bool())
                                    .unwrap_or(false);

                                if let Some(ref tx) = recv_video_tx_for_spawn {
                                    // Controller 模式：解 b64 → try_send → IPC frame pipe
                                    // Day 29 Step 1：fallback 读旧字段 vp9_base64 / vp9_b64（协议兼容层，不得删）
                                    let b64_str = frame.payload.as_ref()
                                        .and_then(|p| p.get("vp9_b64"))
                                        .or_else(|| frame.payload.as_ref().and_then(|p| p.get("vp9_base64")))
                                        .and_then(|s| s.as_str());
                                    if let Some(b64) = b64_str {
                                        match base64::engine::general_purpose::STANDARD.decode(b64) {
                                            Ok(vp8_bytes) => {
                                                // Day 29 Step 1：force_relay_video 时验证 VpxDecoder 解完整 VP8 帧
                                                // decoder 在循环外跨帧保活（L591-596 new），这里复用 &mut
                                                // 宽高从 Relay payload 取（encode 端硬编码 960×540），不是 cfg.screen（桌面分辨率）
                                                if force_relay {
                                                    let w = frame.payload.as_ref()
                                                        .and_then(|p| p.get("width")).and_then(|w| w.as_u64())
                                                        .unwrap_or(960) as u32;
                                                    let h = frame.payload.as_ref()
                                                        .and_then(|p| p.get("height")).and_then(|h| h.as_u64())
                                                        .unwrap_or(540) as u32;
                                                    match vp8_decoder.as_mut() {
                                                        Some(dec) => {
                                                            match dec.decode(&vp8_bytes, w, h) {
                                                                Some(bgra) => {
                                                                    info!(
                                                                        "[VP8-DECODE] ✅ seq={} encoded={}B → BGRA={}B ({}x{})",
                                                                        frame.seq, vp8_bytes.len(), bgra.len(), w, h
                                                                    );
                                                                }
                                                                None => {
                                                                    warn!(
                                                                        "[VP8-DECODE] ❌ seq={} {}x{} 解码失败 encoded={}B",
                                                                        frame.seq, w, h, vp8_bytes.len()
                                                                    );
                                                                }
                                                            }
                                                        }
                                                        None => error!("[VP8-DECODE] ❌ vp8_decoder 未初始化"),
                                                    }
                                                }

                                                let enc = EncodedFrame {
                                                    seq: frame.seq,
                                                    data: vp8_bytes,
                                                    size: bytes as usize,
                                                    is_kf,
                                                };
                                                match tx.try_send(enc) {
                                                    Ok(_) => {}
                                                    Err(crossbeam_channel::TrySendError::Full(_)) => {
                                                        // Flutter 读慢了就丢新帧（屏幕继续刷新）
                                                        warn!("[RELAY-RECV] Video channel full, drop seq={}", frame.seq);
                                                    }
                                                    Err(e) => warn!("[RELAY-RECV] Video channel err: {}", e),
                                                }
                                            }
                                            Err(e) => warn!("[RELAY-RECV] Video base64 decode: {}", e),
                                        }
                                    }
                                } else {
                                    // Controlled 模式收到反向 Video（对端还没就绪）
                                    warn!("[RELAY-RECV] 反向 Video {}B（非 Controller 模式跳过）", bytes);
                                }
                            }

                            FrameKind::FileChunk => {
                                let pc = match frame.payload.as_ref() {
                                    Some(p) => p,
                                    None => { warn!("[RELAY-RECV] FileChunk payload 缺失"); continue; }
                                };
                                let file_id = pc.get("file_id").and_then(|v| v.as_str()).unwrap_or("").to_string();
                                let chunk_idx = pc.get("chunk_idx").and_then(|v| v.as_u64()).unwrap_or(0);
                                let total_chunks = pc.get("total_chunks").and_then(|v| v.as_u64()).unwrap_or(0);
                                let offset = pc.get("offset").and_then(|v| v.as_u64()).unwrap_or(0);
                                let chunk_size = pc.get("chunk_size").and_then(|v| v.as_u64()).unwrap_or(0);
                                let total_size = pc.get("total_size").and_then(|v| v.as_u64()).unwrap_or(0);
                                let data_b64 = pc.get("data_b64").and_then(|v| v.as_str()).unwrap_or("").to_string();
                                let resume = pc.get("resume").and_then(|v| v.as_bool()).unwrap_or(false);

                                let chunk = crate::file_transfer::FileChunk {
                                    file_id, chunk_idx, total_chunks, offset,
                                    chunk_size, total_size, data_b64, resume,
                                };

                                if let Some(ref tx) = file_recv_tx_for_spawn {
                                    let (fid, cidx) = (chunk.file_id.clone(), chunk.chunk_idx);
                                    match tx.try_send(chunk) {
                                        Ok(_) => {}
                                        Err(crossbeam_channel::TrySendError::Full(_)) => {
                                            warn!("[RELAY-RECV] FileChunk channel full, drop file_id={} chunk_idx={}", fid, cidx);
                                        }
                                        Err(e) => warn!("[RELAY-RECV] FileChunk channel err: {}", e),
                                    }
                                }
                            }

                            FrameKind::MaintenanceNotice => {
                                let msg = frame.payload.as_ref()
                                    .and_then(|p| p.get("message"))
                                    .and_then(|m| m.as_str())
                                    .unwrap_or("");
                                warn!("[RELAY-RECV] 服务端维护: {}", msg);
                            }

                            FrameKind::SdpOffer => {
                                if let Some(ref tx) = sdpo_tx_for_spawn {
                                    match tx.try_send(frame.payload.clone().unwrap_or_default()) {
                                        Ok(_) => info!("[RELAY-RECV] ✅ SdpOffer → P2P channel"),
                                        Err(_) => warn!("[RELAY-RECV] SdpOffer channel full/disconnected, drop seq={}", frame.seq),
                                    }
                                } else {
                                    info!("[RELAY-RECV] SdpOffer（无 P2P channel，跳过）");
                                }
                            }
                            FrameKind::SdpAnswer => {
                                if let Some(ref tx) = sdpa_tx_for_spawn {
                                    match tx.try_send(frame.payload.clone().unwrap_or_default()) {
                                        Ok(_) => info!("[RELAY-RECV] ✅ SdpAnswer → P2P channel"),
                                        Err(_) => warn!("[RELAY-RECV] SdpAnswer channel full/disconnected, drop seq={}", frame.seq),
                                    }
                                } else {
                                    info!("[RELAY-RECV] SdpAnswer（无 P2P channel，跳过）");
                                }
                            }
                            FrameKind::IceCandidate => {
                                if let Some(ref tx) = ice_tx_for_spawn {
                                    match tx.try_send(frame.payload.clone().unwrap_or_default()) {
                                        Ok(_) => info!("[RELAY-RECV] ✅ IceCandidate → P2P channel"),
                                        Err(_) => warn!("[RELAY-RECV] IceCandidate channel full/disconnected, drop seq={}", frame.seq),
                                    }
                                } else {
                                    info!("[RELAY-RECV] IceCandidate（无 P2P channel，跳过）");
                                }
                            }

                            _ => {
                                info!("[RELAY-RECV] {:?}（暂不处理）", frame.kind);
                            }
                        }
                    }
                }
            }
            info!("[RELAY-RECV] 退出 · total={} · pong={} · input={}",
                recv_seq, pong_received, input_received);
        });

        // === 关键修复：只等 Recv task（对端真断）或 shutdown ===
        // Ping/Send 自己崩了只日志，不触发重连——让它们停后 Recv 继续等对端
        tokio::select! {
            _ = ping_task => info!("[RELAY] Ping task 结束（日志，不触发重连）"),
            _ = send_task => info!("[RELAY] Send task 结束（日志，不触发重连）"),
            _ = recv_task => info!("[RELAY] Recv task 结束 → 对端真断开，重连"),
            _ = shutdown_rx.recv() => {
                info!("[RELAY] shutdown");
                let _ = ping_stop_tx.send(());
                break;
            }
        }

        let _ = ping_stop_tx.send(());
        info!("[RELAY] {}s 后重连...", backoff_secs);
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
            _ = shutdown_rx.recv() => break,
        }
        backoff_secs = (backoff_secs * 2).min(60);
    }

    info!("[RELAY] transport 退出");
}

// =====================================================================
// 内部工具
// =====================================================================

async fn connect(url_str: &str) -> Result<(WsSink, futures_util::stream::SplitStream<WsStream>)> {
    let url = Url::parse(url_str).with_context(|| format!("解析 relay_url 失败: {}", url_str))?;
    let host = url.host_str().ok_or_else(|| anyhow!("URL 缺少 host: {}", url_str))?.to_string();
    let port = url.port_or_known_default().ok_or_else(|| anyhow!("URL 缺少 port: {}", url_str))?;

    let addr = format!("{}:{}", host, port);
    let tcp = tokio::time::timeout(
        Duration::from_secs(5),
        TcpStream::connect(&addr),
    )
    .await
    .with_context(|| format!("TCP 连接超时 (5s) → {}", addr))?
    .with_context(|| format!("TCP 连接 {}", addr))?;

    // 统一类型：ws:// 用 MaybeTlsStream::Plain(tcp)，wss:// 先 TLS 握手再包装
    // 用 native-tls (Windows SChannel) + danger_accept_invalid_certs 跳自签验证
    let stream: MaybeTlsStream<TcpStream> = if url.scheme() == "wss" {
        let native_connector = native_tls::TlsConnector::builder()
            .danger_accept_invalid_certs(true)
            .build()
            .with_context(|| "native-tls connector 构造失败")?;
        let connector = TlsConnector::from(native_connector);
        let tls = connector.connect(&host, tcp)
            .await
            .with_context(|| format!("TLS 握手 {}", addr))?;
        MaybeTlsStream::NativeTls(tls)
    } else {
        MaybeTlsStream::Plain(tcp)
    };

    let (ws_stream, _response) = tokio::time::timeout(
        Duration::from_secs(10),
        client_async(url, stream),
    )
    .await
    .with_context(|| format!("WebSocket 升级超时 (10s) → {}", addr))?
    .with_context(|| format!("WebSocket 升级 {}", addr))?;

    Ok(ws_stream.split())
}

async fn send_json(sink: &SharedSink, frame: &RelayFrame) -> Result<()> {
    let json = serde_json::to_string(frame)?;
    let mut guard = sink.lock().await;
    guard.send(Message::Text(json)).await?;
    Ok(())
}

async fn send_hello(sink: &SharedSink, cfg: &TransportConfig) -> Result<()> {
    let mut payload = serde_json::json!({
        "role": cfg.peer_role,
        "screen_w": cfg.screen_w,
        "screen_h": cfg.screen_h,
    });

    if let Some(tok) = &cfg.auth_token {
        payload["auth_token"] = serde_json::json!(tok);
    }
    if !cfg.passcode_hash.is_empty() {
        payload["passcode_hash"] = serde_json::json!(cfg.passcode_hash.to_lowercase());
    }
    payload["lan_ips"] = serde_json::json!(collect_lan_ips());

    let frame = RelayFrame {
        kind: FrameKind::Hello,
        session_id: cfg.session_id.clone(),
        seq: 0,
        payload: Some(payload),
    };

    send_json(sink, &frame).await
}

/// 枚举本机非 loopback 网卡 IP
fn collect_lan_ips() -> Vec<String> {
    let mut ips = Vec::new();
    if let Ok(ifaces) = get_if_addrs::get_if_addrs() {
        for iface in ifaces {
            if !iface.is_loopback() {
                ips.push(iface.ip().to_string());
            }
        }
    }
    ips
}

/// 处理 controller 发来的 Input 帧 → 转 inject
/// Day 24 Step 4：改成 pub，webrtc_p2p.rs DataChannel 收到键鼠消息也走这条
pub fn handle_input_frame(payload: &serde_json::Value) {
    let kind = payload.get("type").and_then(|t| t.as_str()).unwrap_or("");
    info!("[RELAY-INPUT] ← kind={} | payload={}", kind, payload);

    match kind {
        "mouse_move" => {
            let dx = payload.get("dx65535").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
            let dy = payload.get("dy65535").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
            let ok = crate::inject::inject_mouse_move(dx, dy);
            if !ok {
                warn!("[RELAY-INPUT] mouse_move SetCursorPos 失败");
            }
        }
        "mouse_click" => {
            let left = payload.get("left").and_then(|v| v.as_bool()).unwrap_or(true);
            let down = payload.get("down").and_then(|v| v.as_bool()).unwrap_or(true);
            let dx = payload.get("dx65535").and_then(|v| v.as_i64()).map(|v| v as i32);
            let dy = payload.get("dy65535").and_then(|v| v.as_i64()).map(|v| v as i32);
            crate::inject::inject_mouse_click(left, down, dx, dy);
        }
        "key" => {
            let vk = payload.get("vk").and_then(|v| v.as_i64()).unwrap_or(0) as u8;
            let up = payload.get("up").and_then(|v| v.as_bool()).unwrap_or(false);
            let shift = payload.get("shift").and_then(|v| v.as_bool()).unwrap_or(false);
            crate::inject::inject_key(vk, up, shift);
        }
        "wheel" => {
            let delta = payload.get("delta").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
            crate::inject::inject_wheel(delta);
        }
        _ => {
            warn!("[RELAY-INPUT] 未知 Input type: {}", kind);
        }
    }
}

/// HookEvent → Relay Input 帧 payload（Controlled 模式向 Relay 发本地键鼠事件）
fn map_hook_to_input_payload(hook: crate::hook::HookEvent) -> (serde_json::Value, &'static str) {
    match hook {
        crate::hook::HookEvent::KeyDown { vk } => (
            serde_json::json!({"type":"hook_key_down","vk":vk}), "hook_key_down",
        ),
        crate::hook::HookEvent::KeyUp { vk } => (
            serde_json::json!({"type":"hook_key_up","vk":vk}), "hook_key_up",
        ),
        crate::hook::HookEvent::MouseMove { x, y } => (
            serde_json::json!({"type":"hook_mouse_move","x":x,"y":y}), "hook_mouse_move",
        ),
        crate::hook::HookEvent::MouseClick { button, down, x, y } => (
            serde_json::json!({"type":"hook_mouse_click","button":button,"down":down,"x":x,"y":y}), "hook_mouse_click",
        ),
        crate::hook::HookEvent::MouseWheel { delta, x, y } => (
            serde_json::json!({"type":"hook_mouse_wheel","delta":delta,"x":x,"y":y}), "hook_mouse_wheel",
        ),
    }
}
