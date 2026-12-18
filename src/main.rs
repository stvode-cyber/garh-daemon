// =====================================================================
// 🦀 绿角犀远控 · Rust 守护进程（宿主）
// =====================================================================
// Day 1：panic 钩子 + tracing 日志 + 命名管道骨架 + 心跳
// =====================================================================

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use once_cell::sync::Lazy;
use parking_lot::RwLock;

mod capture;
mod clipboard;
mod encode;
mod file_transfer;
mod hook;
mod inject;
mod ipc;
mod rtp_vp8;
mod transport;
mod webrtc_p2p;

use anyhow::Result;
use serde::Deserialize;
use tokio::sync::broadcast;
use tracing::{error, info, warn};
use tracing_subscriber::prelude::*;
use tracing_subscriber::EnvFilter;

// ===== 全局退出信号 =====
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

// ===== crash.log 路径 =====
fn crash_log_path() -> PathBuf {
    let exe_dir = std::env::current_exe()
        .unwrap_or_else(|_| PathBuf::from("."))
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .to_path_buf();
    exe_dir.join("garh-daemon-crash.log")
}

// ===== 心跳日志路径 =====
// 支持 env GARH_LOG_FILE 覆盖（双 daemon 同机冒烟时用，文件名带 role 区分）
fn heartbeat_log_path() -> PathBuf {
    let exe_dir = std::env::current_exe()
        .unwrap_or_else(|_| PathBuf::from("."))
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .to_path_buf();
    let fname = std::env::var("GARH_LOG_FILE").unwrap_or_else(|_| "garh-daemon.log".to_string());
    exe_dir.join(&fname)
}

/// 写一条消息到 crash.log（紧急，不依赖 tracing）
fn append_crash(msg: &str) {
    let path = crash_log_path();
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&path) {
        let ts = chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f");
        let _ = writeln!(f, "[{}] {}", ts, msg);
    }
}

/// 覆盖全局 panic hook —— 写 crash.log
fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let thread_name = std::thread::current()
            .name()
            .map(|s| s.to_string())
            .unwrap_or_else(|| "unnamed".to_string());
        let msg = format!("[PANIC] thread='{}' info={}", thread_name, info);
        eprintln!("{}", msg);
        append_crash(&msg);

        // 打印 backtrace（如果 RUST_BACKTRACE=1）
        if std::env::var("RUST_BACKTRACE").is_ok() {
            let bt = std::backtrace::Backtrace::force_capture();
            let bt_str = format!("{bt}");
            eprintln!("{}", bt_str);
            append_crash(&format!("[BACKTRACE]\n{}", bt_str));
        }
    }));
}

/// 全局 SEH 兜底 —— SetUnhandledExceptionFilter
/// Rust panic hook 不捕获 extern "system" 回调栈上的 SEH 异常（如 GDI 0xC0000005）
/// 本函数确保任何未处理 SEH 都写 crash.log 然后让系统终止
fn install_seh_filter() {
    use std::ffi::c_void;
    unsafe extern "system" fn seh_handler(
        _exception_info: *mut c_void, // PEXCEPTION_POINTERS，我们只取 ExceptionCode
    ) -> i32 {
        // 注意：SEH handler 里写日志要尽量短、尽量不分配内存
        // 因为进程已处于异常状态，任何额外的 alloc 都可能再次触发 SEH
        let msg = format!(
            "[SEH] 未处理结构化异常！code=0x{:08X} pid={}",
            // ExceptionRecord 在 ExceptionInfo+0 偏移，ExceptionCode 在 ExceptionRecord+0 偏移
            // 但为了安全（exception_info 可能是 null），我们用 0 兜底
            if _exception_info.is_null() { 0u32 } else {
                let exception_record = *(_exception_info as *const *mut c_void);
                if exception_record.is_null() { 0u32 } else {
                    *(exception_record as *const u32)
                }
            },
            std::process::id(),
        );
        eprintln!("{}", msg);
        // 用 try_create 方式追加，避免 String 分配再次崩
        let _ = std::panic::catch_unwind(|| {
            append_crash(&msg);
        });
        // EXCEPTION_CONTINUE_SEARCH = 0 → 让系统继续走默认处理（终止进程）
        0
    }

    unsafe {
        extern "system" {
            fn SetUnhandledExceptionFilter(
                lpTopLevelExceptionFilter: unsafe extern "system" fn(*mut c_void) -> i32,
            ) -> *mut c_void;
        }
        let _old = SetUnhandledExceptionFilter(seh_handler);
    }
}

/// 初始化 tracing 日志 —— 控制台（stderr）+ 文件追加
fn init_logging() -> Result<()> {
    let log_path = heartbeat_log_path();
    let file_appender = tracing_appender::rolling::never(
        log_path.parent().unwrap_or_else(|| std::path::Path::new(".")),
        log_path.file_name().unwrap_or_default(),
    );
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);

    // 环境变量 RUST_LOG 控制级别，默认 info
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("garh_daemon=info,tipsy=warn"));

    // 用 layer 组合：控制台输出 + 文件输出
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_target(true)
        .with_line_number(true)
        .with_thread_ids(true);

    let file_layer = tracing_subscriber::fmt::layer()
        .with_writer(non_blocking)
        .with_target(true)
        .with_thread_ids(true);

    tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt_layer)
        .with(file_layer)
        .init();

    // guard 必须活到 main 结束，否则文件日志会丢
    std::mem::forget(_guard);

    info!("日志初始化完成 → {}", log_path.display());
    Ok(())
}

/// 心跳线程：每 5 秒写一条心跳
async fn heartbeat_task() {
    let mut interval = tokio::time::interval(Duration::from_secs(5));
    let mut count = 0u64;
    loop {
        tokio::select! {
            _ = interval.tick() => {
                count += 1;
                info!("💓 心跳 #{count} · 守护进程存活 · pid={}", std::process::id());
                append_crash(&format!("[HEARTBEAT #{count}] pid={}", std::process::id()));
            }
            _ = tokio::signal::ctrl_c() => {
                info!("收到 Ctrl+C，准备退出...");
                SHUTDOWN.store(true, Ordering::SeqCst);
                break;
            }
        }
    }
}

/// 双角色统一架构配置（从 exe 同目录 config.json 读取）
/// GAP-A 兼容：#[serde(alias="...")] 让发版包大写键（GARH_ROLE/GARH_RELAY_PATH 等）也能被识别
#[derive(Debug, Deserialize, Clone)]
struct DaemonConfig {
    #[serde(default = "default_role", alias = "GARH_ROLE")]
    garh_role: String,
    #[serde(default, alias = "RELAY_URL", alias = "GARH_RELAY_PATH")]
    relay_url: Option<String>,
    #[serde(default, alias = "SESSION_ID", alias = "GARH_SESSION_ID")]
    session_id: Option<String>,
    #[serde(default, alias = "GARH_HOOK")]
    garh_hook: Option<bool>,
    #[serde(default, alias = "GARH_FILE")]
    garh_file: Option<bool>,
    #[serde(default)]
    garh_test_send_file: Option<String>,
    /// 设备永久密码 SHA256 hex hash（小写）—— 空 = 不给 relay 发
    #[serde(default, alias = "PASSCODE_HASH", alias = "GARH_PASSCODE_HASH")]
    passcode_hash: Option<String>,
    /// P2P Offer 方开关——Controlled 端启 WebRTC Offer 模式
    #[serde(default, alias = "WEBRTC_OFFER", alias = "GARH_WEBRTC_OFFER")]
    webrtc_offer: Option<bool>,
    /// P2P STUN URL——coturn UDP 3478，默认 stun:47.116.59.141:3478
    #[serde(default, alias = "STUN_URL", alias = "GARH_STUN_URL")]
    stun_url: Option<String>,
    /// P2P TURN URL——coturn relay 兜底，默认 turn:47.116.59.141:3478
    #[serde(default, alias = "TURN_URL", alias = "GARH_TURN_URL")]
    turn_url: Option<String>,
    /// Day 25：TURN 静态用户名（coturn static-user 认证，默认 garh）
    #[serde(default, alias = "TURN_USERNAME", alias = "GARH_TURN_USER")]
    turn_username: Option<String>,
    /// Day 29：强制走 Relay Video 通道（绕过 p2p_dc_flag 让道）—— 用于 VP8 decoder 验证
    #[serde(default, alias = "FORCE_RELAY_VIDEO")]
    force_relay_video: Option<bool>,
    /// Day 25：TURN 静态密码（coturn static-user 认证，默认 GarhTurnDay32_2026_secure）
    #[serde(default, alias = "TURN_CREDENTIAL", alias = "GARH_TURN_PASS")]
    turn_credential: Option<String>,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            garh_role: default_role(),
            relay_url: None,
            session_id: None,
            garh_hook: None,
            garh_file: None,
            garh_test_send_file: None,
            passcode_hash: None,
            webrtc_offer: Some(false),
            stun_url: Some("stun:47.116.59.141:3478".to_string()),
            turn_url: Some("turn:47.116.59.141:3478".to_string()),
            // Day 25：coturn static-user 默认凭证（和 VPS harden_coturn.sh 同步）
            turn_username: Some("garh".to_string()),
            turn_credential: Some("GarhTurnDay32_2026_secure".to_string()),
            force_relay_video: None,
        }
    }
}

fn default_role() -> String {
    "controlled".to_string()
}

/// GARH_HOOK 开关：env GARH_HOOK=1 或 config.json "garh_hook": true
fn hook_enabled(cfg: &DaemonConfig) -> bool {
    if std::env::var("GARH_HOOK").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true")) {
        return true;
    }
    cfg.garh_hook.unwrap_or(false)
}

/// GARH_FILE 开关：env GARH_FILE=1 或 config.json "garh_file": true
fn file_enabled(cfg: &DaemonConfig) -> bool {
    if std::env::var("GARH_FILE").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true")) {
        return true;
    }
    cfg.garh_file.unwrap_or(false)
}

/// passcode_hash 解析：env GARH_PASSCODE_HASH (SHA256 hex) 优先，其次 config.json
/// 空字符串 = 不给 relay 发 → relay 侧检测 expected_hash.is_empty() 跳过比对
fn resolve_passcode_hash(cfg: &DaemonConfig) -> String {
    if let Ok(v) = std::env::var("GARH_PASSCODE_HASH") {
        let t = v.trim();
        if !t.is_empty() { return t.to_lowercase(); }
    }
    cfg.passcode_hash.clone()
        .map(|s| s.trim().to_lowercase())
        .unwrap_or_default()
}

fn get_config_path() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.to_path_buf()))
        .unwrap_or_else(|| std::path::PathBuf::from("."))
        .join("config.json")
}

/// GAP-010 热加载：config.json 全局 store（Lazy + RwLock，无锁读，锁内写）
static CFG: Lazy<RwLock<DaemonConfig>> = Lazy::new(|| {
    let path = get_config_path();
    let cfg = load_config_from_path(&path);
    RwLock::new(cfg)
});

/// 从指定 path 读 config（供初次加载 + reload 共用）
fn load_config_from_path(cfg_path: &Path) -> DaemonConfig {
    match std::fs::read_to_string(cfg_path) {
        Ok(s) => {
            let s = s.trim_start_matches('\u{FEFF}');
            match serde_json::from_str::<DaemonConfig>(s) {
                Ok(cfg) => cfg,
                Err(e) => {
                    warn!(
                        "[CONFIG] config.json 解析失败（{}）—— 走默认 controlled。检查文件里有没有 # 注释（纯 JSON 不支持注释）",
                        e
                    );
                    DaemonConfig::default()
                }
            }
        }
        Err(e) => {
            warn!(
                "[CONFIG] config.json 不存在或读不到（{}）—— 走默认 controlled。可通过 exe 同目录 config.json 指定 role/relay_url/session_id",
                e
            );
            DaemonConfig::default()
        }
    }
}

/// GAP-010 热加载后台 task：notify 监听 config.json → debounce 200ms → reload + 写 CFG
async fn config_watcher_task() {
    use notify::{recommended_watcher, Event, RecursiveMode, Watcher};

    let cfg_path = get_config_path();
    let watch_dir = cfg_path.parent().map(|p| p.to_path_buf()).unwrap_or_else(|| PathBuf::from("."));

    let (tx, rx) = crossbeam_channel::unbounded::<Result<Event, notify::Error>>();
    let mut watcher = match recommended_watcher(move |res| {
        let _ = tx.send(res);
    }) {
        Ok(w) => w,
        Err(e) => {
            warn!("[CONFIG] GAP-010 watcher 创建失败（{}）—— 跳过热加载", e);
            return;
        }
    };

    if let Err(e) = watcher.watch(&watch_dir, RecursiveMode::NonRecursive) {
        warn!("[CONFIG] GAP-010 监听 {} 失败（{}）—— 跳过热加载", watch_dir.display(), e);
        return;
    }

    info!("[CONFIG] GAP-010 ✅ config_watcher 启动（监听 {}，debounce 200ms）", cfg_path.display());

    // debounce 200ms
    loop {
        match rx.recv() {
            Ok(Ok(event)) => {
                // notify 7.x 的 event.kind 是 EventKind::{Any, Create, Modify, Remove}
                let is_cfg_file = event.paths.iter().any(|p| p == &cfg_path);
                if !is_cfg_file { continue; }

                // debounce：等 200ms 内没有新事件才算稳定
                while let Ok(Ok(_)) = rx.recv_timeout(Duration::from_millis(200)) {}

                info!("[CONFIG] GAP-010 检测到 config.json 变更 → reload...");
                let new_cfg = load_config_from_path(&cfg_path);
                let mut guard = CFG.write();
                *guard = new_cfg.clone();
                info!(
                    "[CONFIG] GAP-010 ✅ reload 完成：role={} force_relay_video={:?} webrtc_offer={:?}",
                    guard.garh_role,
                    guard.force_relay_video,
                    guard.webrtc_offer,
                );
            }
            Ok(Err(e)) => warn!("[CONFIG] GAP-010 watcher error: {}", e),
            Err(_) => break,
        }
    }
}

fn load_config() -> DaemonConfig {
    // 首次调用：直接用全局 CFG（已在 Lazy 里初始化）
    CFG.read().clone()
}

/// 主入口
#[tokio::main]
async fn main() -> Result<()> {
    // ===== 0. 先设 panic hook + SEH 兜底（任何崩溃都要写 crash.log） =====
    install_panic_hook();
    install_seh_filter();

    // ===== 1. 初始化 tracing =====
    init_logging()?;

    // ===== 2. 启动横幅 =====
    info!("========================================");
    info!("🦀 绿角犀远控 · Rust 守护进程 启动");
    info!("   PID: {}", std::process::id());
    info!("   版本: {}", env!("CARGO_PKG_VERSION"));
    info!("========================================");
    append_crash(&format!(
        "[START] garh-daemon v{} pid={}",
        env!("CARGO_PKG_VERSION"),
        std::process::id()
    ));

    // ===== 2.4 读 config.json + 角色判定（双角色统一架构 Day 17）=====
    let daemon_cfg = load_config();

    // GAP-010 热加载：后台 spawn config_watcher_task
    // 监听 exe 同目录 config.json，debounce 200ms 后 reload 写全局 CFG
    tokio::spawn(config_watcher_task());

    let is_controller = daemon_cfg.garh_role == "controller";
    let pc_hash = resolve_passcode_hash(&daemon_cfg);
    info!(
        "🎭 角色: {} · session_id={} · relay_url={} · passcode_hash={} · webrtc_offer={} · stun={} · turn={}",
        daemon_cfg.garh_role,
        daemon_cfg.session_id.as_deref().unwrap_or("default"),
        daemon_cfg.relay_url.as_deref().unwrap_or("default"),
        if pc_hash.is_empty() { "(空·跳过)".to_string() } else { format!("{}...", &pc_hash[..pc_hash.len().min(8)]) },
        daemon_cfg.webrtc_offer.unwrap_or(false),
        daemon_cfg.stun_url.as_deref().unwrap_or("-"),
        daemon_cfg.turn_url.as_deref().unwrap_or("-"),
    );
    append_crash(&format!("[CONFIG] garh_role={} passcode_hash={}", daemon_cfg.garh_role, if pc_hash.is_empty() { "empty" } else { "set" }));

    // ===== 2.5 初始化 DPI 感知（inject 之前必须调） =====
    inject::init_dpi_awareness();

    // ===== 2.6 INJ 自测（INJ_TEST=1 时跑一次然后退出）=====
    if std::env::var("INJ_TEST").is_ok_and(|v| v == "1") {
        info!("[INJ_TEST] ==== 键鼠注入自测开始 ====");
        let info = inject::describe_cursor_target();
        info!("[INJ_TEST] {}", info);

        // MOVE: 移到屏幕中心
        let sw = inject::screen_w();
        let sh = inject::screen_h();
        info!("[INJ_TEST] 屏幕 {}x{} → 中心 (65535/2, 65535/2)", sw, sh);
        let mv_ok = inject::inject_mouse_move(32767, 32767);
        info!("[INJ_TEST] SetCursorPos 中心: {}", if mv_ok { "✅" } else { "❌" });

        let (cx, cy) = inject::read_cursor();
        info!("[INJ_TEST] 实际光标位置: ({}, {})", cx, cy);

        info!("[INJ_TEST] ==== 自测完成，退出 ====");
        return Ok(());
    }

    // ===== 3. 创建退出信号 =====
    let (shutdown_tx, shutdown_rx) = broadcast::channel::<()>(1);
    let shutdown_tx_clone = shutdown_tx.clone();

    // ===== 4. 启动心跳 =====
    let heartbeat_handle = tokio::spawn(async {
        heartbeat_task().await;
    });

    // ===== 5. 按角色启动 pipeline（Day 17 · 双角色统一架构）=====
    let screen_w = inject::screen_w();
    let screen_h = inject::screen_h();
    let session_id = daemon_cfg.session_id.clone().unwrap_or_else(|| format!("daemon-{}", std::process::id()));
    // 默认生产 TLS wss（nginx 反代 443 → 31118 · /garh/relay/ 前缀）
    // connect() 自签证书 danger_accept_invalid_certs(true) 已开启
    // 开发如需直连 31118 明文：config.json 里改 relay_url="ws://47.116.59.141:31118"
    let relay_url = daemon_cfg.relay_url.clone().unwrap_or_else(|| "wss://47.116.59.141/garh/relay/".to_string());

    // 提前声明——Controlled 模式才会赋值，停止逻辑按 Role 条件用
    let mut capture_engine: Option<capture::CaptureEngine> = None;
    let mut encode_stop: Option<Arc<AtomicBool>> = None;

    if !is_controller {
        // ═══ Controlled 模式：采屏→编码→IPC+Relay send, Relay recv Input→inject ═══
        // 帧管道: encode → 三路 fan-out（IPC + Relay + P2P）
        let (frame_tx, frame_rx_ipc) = crossbeam_channel::bounded::<encode::EncodedFrame>(16);
        let (relay_tx, frame_rx_relay) = crossbeam_channel::bounded::<encode::EncodedFrame>(16);
        // Day 24 Step 3 截 B：P2P TrackLocalStaticSample 裸帧通道（默认 None，webrtc_offer=true 才启用）
        let (p2p_sample_tx, p2p_sample_rx) = crossbeam_channel::bounded::<encode::EncodedFrame>(16);
        let webrtc_offer = daemon_cfg.webrtc_offer.unwrap_or(false);
        let p2p_tx_for_encode = if webrtc_offer { Some(p2p_sample_tx) } else { None };

        // 采集引擎
        capture_engine = match capture::CaptureEngine::new(0) {
            Ok(eng) => Some(eng),
            Err(e) => {
                error!("[CAPTURE] 启动失败: {}", e);
                append_crash(&format!("[CAPTURE-ERR] 启动失败: {}", e));
                return Ok(());
            }
        };

        // VP8 编码线程（Day 24 三路 fan-out：IPC + Relay + P2P）
        // Day 44：加 bitrate channel（bounded 1，满了丢新值——GCC 估计几百 ms 才变一次）
        let capture_rx = capture_engine.as_ref().unwrap().frame_rx.clone();
        let (bitrate_tx, bitrate_rx) = crossbeam_channel::bounded::<u32>(1);
        let stop = Arc::new(AtomicBool::new(false));
        encode_stop = Some(stop.clone());
        tokio::task::spawn_blocking(move || {
            encode::run_encode_loop(capture_rx, frame_tx, Some(relay_tx), p2p_tx_for_encode, Some(bitrate_rx), stop);
        });

        // HookEvent channel（bounded 1024，满了丢新事件——鼠标 Move 事件量大会压满）
        let (hook_tx, hook_rx) = crossbeam_channel::bounded::<hook::HookEvent>(1024);

        // 全局键鼠钩子线程（Day 19 重建 · 只 Controlled + GARH_HOOK=1）
        let _hook_handle = hook::start_hook(hook_tx.clone(), hook_enabled(&daemon_cfg));

        // 🎬 Day 42：Controlled 端也启 IPC 帧管道（本地 Flutter 瘦壳连同机 daemon，自看画面+本地注入）
        // Controlled 模式 InputCmd 直接本地 inject（ipc.rs handle_command 里 role_is_controller=false 分支）
        let shutdown_for_ipc_c = shutdown_rx.resubscribe();
        tokio::spawn(async move {
            if let Err(e) = ipc::run_pipe_ipc(shutdown_for_ipc_c, frame_rx_ipc, "controlled".to_string(), None, None).await {
                error!("[IPC] Controlled 双管道启动失败: {}", e);
            }
        });

        // Relay WebSocket transport
        let shutdown_for_relay = shutdown_rx.resubscribe();
        let relay_cfg = transport::TransportConfig {
            relay_url,
            session_id: session_id.clone(),
            peer_role: "controlled".to_string(),
            screen_w,
            screen_h,
            auth_token: None,
            passcode_hash: resolve_passcode_hash(&daemon_cfg),
            force_relay_video: daemon_cfg.force_relay_video.unwrap_or(false),
        };
        info!(
            "[RELAY] 🚀 Controlled 模式 → session={} · screen={}x{} · hook={} · file={}",
            session_id, screen_w, screen_h, hook_enabled(&daemon_cfg), file_enabled(&daemon_cfg)
        );

        // 断点续传文件传输（Day 19 重建 · 只 Controlled + GARH_FILE=1）
        let file_recv_tx = if file_enabled(&daemon_cfg) {
            let (tx, rx) = crossbeam_channel::bounded::<file_transfer::FileChunk>(128);
            let exe_dir_for_file = std::env::current_exe()
                .ok()
                .and_then(|p| p.parent().map(|d| d.to_path_buf()))
                .unwrap_or_else(|| PathBuf::from("."));
            let base_dir = exe_dir_for_file.join("received_files");
            let _file_handle = file_transfer::run_file_recv(rx, base_dir, exe_dir_for_file);
            info!("[FILE] ✅ Controlled 模式 file_recv 已启");
            Some(tx)
        } else {
            None
        };

        // ═══ 📋 Day 30 剪贴板 P2P DC（daemon 层接管 · 双向）═══
        let clip_state = clipboard::ClipboardState::new();
        let (clip_send_tx, clip_send_rx) = crossbeam_channel::bounded::<String>(32);  // poll → P2P DC 发
        let (clip_recv_tx, clip_recv_rx) = crossbeam_channel::bounded::<String>(32);  // P2P DC 收 → 写本地
        // poll 本地剪贴板变化 → 发 clip_send_tx
        let clip_state_for_poll = clip_state.clone();
        let clip_send_tx_for_poll = clip_send_tx.clone();
        tokio::spawn(async move {
            clipboard::run_clipboard_poll(clip_state_for_poll, clip_send_tx_for_poll, 500).await;
        });
        // P2P DC 收的剪贴板帧 → 写本地剪贴板（防回环：write_clipboard_text 内部会打标记）
        let clip_state_for_recv = clip_state.clone();
        tokio::spawn(async move {
            loop {
                match clip_recv_rx.recv() {
                    Ok(text) => {
                        match clipboard::write_clipboard_text(&clip_state_for_recv, &text) {
                            Ok(_) => info!("[CLIP-REC] ✅ 写入本地剪贴板: {:?}", text.chars().take(40).collect::<String>()),
                            Err(e) => warn!("[CLIP-REC] ⚠️ 写入剪贴板失败: {}", e),
                        }
                    }
                    Err(crossbeam_channel::RecvError) => {
                        info!("[CLIP-REC] clip_recv_rx disconnected，退出");
                        break;
                    }
                }
            }
        });

        // ═══ 🎥 P2P 信令管道（Day 24 WebRTC 集成 · 双向通）═══
        // === Recv 方向：Relay → transport Recv → Sender → P2P Receiver ===
        let (sdpo_tx, sdpo_rx) = crossbeam_channel::bounded::<serde_json::Value>(32);
        let (sdpa_tx, sdpa_rx) = crossbeam_channel::bounded::<serde_json::Value>(32);
        let (ice_tx, ice_rx) = crossbeam_channel::bounded::<serde_json::Value>(128);
        // === Send 方向：P2P Sender → transport Send Receiver → Relay → 对端 ===
        let (sdpo_sender, sdpo_sender_rx) = crossbeam_channel::bounded::<serde_json::Value>(32);
        let (sdpa_sender, sdpa_sender_rx) = crossbeam_channel::bounded::<serde_json::Value>(32);
        let (ice_sender, ice_sender_rx) = crossbeam_channel::bounded::<serde_json::Value>(128);

        let p2p_send_cfg = webrtc_p2p::P2pSendCfg {
            sdpo_tx: Some(sdpo_sender),
            sdpa_tx: Some(sdpa_sender),
            ice_tx: Some(ice_sender),
        };
        // Day 25：Controlled 端 P2P DC 握手共享标志（Controlled + Relay Recv Input 让道）
        let p2p_dc_flag_ctrl = Arc::new(AtomicBool::new(false));
        let p2p_dc_flag_ctrl_for_transport = p2p_dc_flag_ctrl.clone();
        let p2p_dc_flag_ctrl_for_p2p = p2p_dc_flag_ctrl.clone();

        tokio::spawn(async move {
            transport::run_transport(
                transport::TransportArgs::new(relay_cfg, shutdown_for_relay)
                    .with_frame_rx(Some(frame_rx_relay))
                    .with_hook_rx(Some(hook_rx))
                    .with_file_recv_tx(file_recv_tx)
                    .with_sdpo_tx(Some(sdpo_tx))
                    .with_sdpa_tx(Some(sdpa_tx))
                    .with_ice_tx(Some(ice_tx))
                    // 🎥 Send 方向：transport Send task try_recv → Relay 发回对端（Day 24 截 A）
                    .with_sdpo_rx(Some(sdpo_sender_rx))
                    .with_sdpa_rx(Some(sdpa_sender_rx))
                    .with_ice_rx(Some(ice_sender_rx))
                    // Day 25：P2P DC 握手 → Relay Recv Input 注入让道
                    .with_p2p_dc_flag(Some(p2p_dc_flag_ctrl_for_transport))
            ).await;
        });

        // ═══ 🎥 WebRTC P2P task（Day 24 · Controlled = Offer 方）═══
        if webrtc_offer {
            let p2p_cfg = webrtc_p2p::P2PCfg {
                role: "controlled".to_string(),
                session_id: session_id.clone(),
                stun_url: daemon_cfg.stun_url.clone().unwrap_or_else(|| "stun:47.116.59.141:3478".to_string()),
                turn_url: daemon_cfg.turn_url.clone().unwrap_or_else(|| "turn:47.116.59.141:3478".to_string()),
                // Day 25：coturn static-user 认证（和 VPS harden_coturn.sh 同步）
                turn_username: daemon_cfg.turn_username.clone().unwrap_or_else(|| "garh".to_string()),
                turn_credential: daemon_cfg.turn_credential.clone().unwrap_or_else(|| "GarhTurnDay32_2026_secure".to_string()),
                // Day 30：剪贴板 P2P DC 收（P2PEventHandler.clipboard_tx → main.rs clip_recv_rx → write_clipboard_text）
                clipboard_tx: Some(clip_recv_tx),
                // Day 31：Controlled 是发视频方，不需要 BGRA 回推 Flutter
                bgra_tx: None,
                // Day 44：GCC 拥塞控制 → channel → encode loop set_bitrate
                bitrate_tx: Some(bitrate_tx),
            };
            let shutdown_for_p2p = shutdown_rx.resubscribe();
            info!("[P2P] 🚀 Controlled(Offer) → webrtc_offer=true → 启 P2P task + VP8 Track");
            tokio::spawn(async move {
                if let Err(e) = webrtc_p2p::run_p2p_task(
                    p2p_cfg, shutdown_for_p2p,
                    Some(sdpo_rx), Some(sdpa_rx), Some(ice_rx),
                    Some(p2p_send_cfg),           // 🎥 Day 24 截 A：SDP/ICE 发回 Relay
                    Some(p2p_sample_rx),          // 🎥 Day 24 截 B：编码帧 → VP8 TrackLocalStaticSample
                    None,                         // Controlled 方不发键鼠（收），无 input_rx
                    Some(p2p_dc_flag_ctrl_for_p2p),  // Day 25：DC OnOpen 时设 true → Relay 让道
                    Some(clip_send_rx),           // Day 30：剪贴板变化 → garh-clip DC 发对端
                ).await {
                    error!("[P2P] task error: {}", e);
                }
            });
        } else {
            info!("[P2P] webrtc_offer=false → 跳过 P2P task");
        }
    } else {
        // ═══ Controller 模式：Relay recv Video→解b64→IPC Frame Pipe→Flutter, Flutter Input→IPC→InputCmd→Relay ═══
        // GAP-014 fix：daemon 端 video recv channel 从 32 → 512（Relay 端已扩到 2048）
        let (recv_video_tx, recv_video_rx) = crossbeam_channel::bounded::<encode::EncodedFrame>(512);
        let (input_cmd_tx, input_cmd_rx) = crossbeam_channel::bounded::<transport::InputCmd>(16);
        // Day 24 Step 4：IPC → InputCmd 三路 fan-out（IPC 注入 + transport Send + P2P DC）
        let input_cmd_rx_for_p2p = input_cmd_rx.clone();
        // Day 25：P2P DataChannel 握手共享标志（Controller + Relay Send 让道）
        let p2p_dc_flag_c = Arc::new(AtomicBool::new(false));
        let p2p_dc_flag_c_for_transport = p2p_dc_flag_c.clone();
        let p2p_dc_flag_c_for_p2p = p2p_dc_flag_c.clone();

        // ═══ 📋 Day 30 剪贴板 P2P DC（Controller 侧也 poll 本地 · 双向）═══
        let clip_state_c = clipboard::ClipboardState::new();
        let (clip_send_tx_c, clip_send_rx_c) = crossbeam_channel::bounded::<String>(32);
        let (clip_recv_tx_c, clip_recv_rx_c) = crossbeam_channel::bounded::<String>(32);
        // poll 本地剪贴板变化 → 发 clip_send_tx_c
        let clip_state_for_poll_c = clip_state_c.clone();
        let clip_send_tx_for_poll_c = clip_send_tx_c.clone();
        tokio::spawn(async move {
            clipboard::run_clipboard_poll(clip_state_for_poll_c, clip_send_tx_for_poll_c, 500).await;
        });
        // P2P DC 收的剪贴板帧 → 写本地剪贴板
        let clip_state_for_recv_c = clip_state_c.clone();
        tokio::spawn(async move {
            loop {
                match clip_recv_rx_c.recv() {
                    Ok(text) => {
                        match clipboard::write_clipboard_text(&clip_state_for_recv_c, &text) {
                            Ok(_) => info!("[CLIP-REC] ✅ Controller 写本地剪贴板: {:?}", text.chars().take(40).collect::<String>()),
                            Err(e) => warn!("[CLIP-REC] ⚠️ Controller 剪贴板写入失败: {}", e),
                        }
                    }
                    Err(crossbeam_channel::RecvError) => { break; }
                }
            }
        });

        // IPC 双管道（Flutter Input→IPC→InputCmd channel, Video←Relay←IPC frame pipe）
        // Day 31：P2P BGRA → IPC frame pipe（Controller 模式 P2P 收视频推 Flutter 渲染）
        let (bgra_tx, bgra_rx) = crossbeam_channel::bounded::<(Vec<u8>, u32, u32)>(8);
        let shutdown_for_ipc = shutdown_rx.resubscribe();
        tokio::spawn(async move {
            if let Err(e) = ipc::run_pipe_ipc(shutdown_for_ipc, recv_video_rx, "controller".to_string(), Some(input_cmd_tx), Some(bgra_rx)).await {
                error!("[IPC] 双管道启动失败: {}", e);
            }
        });

        // Relay WebSocket transport
        let shutdown_for_relay = shutdown_rx.resubscribe();
        let relay_cfg = transport::TransportConfig {
            relay_url,
            session_id: session_id.clone(),
            peer_role: "controller".to_string(),
            screen_w,
            screen_h,
            auth_token: None,
            passcode_hash: resolve_passcode_hash(&daemon_cfg),
            force_relay_video: daemon_cfg.force_relay_video.unwrap_or(false),
        };
        info!(
            "[RELAY] 🎮 Controller 模式 → session={} · 等待对端发 Video",
            session_id
        );

        // ═══ 📄 Day 35：Controller 侧文件发送（config.garh_test_send_file 触发）═══
        let file_send_rx_opt = if let Some(test_path) = daemon_cfg.garh_test_send_file.clone().filter(|p| !p.is_empty()) {
            let uuid = format!("garh-test-{}-{}", session_id, chrono::Utc::now().timestamp_millis());
            info!("[FILE-SEND] 🧪 检测到 garh_test_send_file={} → file_id={}", test_path, uuid);
            let (_tx, rx) = file_transfer::run_file_send(file_transfer::FileChunkCmd {
                file_id: uuid,
                path: test_path,
                chunk_size: 256 * 1024,
                resume_from_idx: None,
            });
            drop(_tx);
            Some(rx)
        } else {
            None
        };
        // Day 42：初始化全局 FILE_SEND_RX OnceLock，IPC handler 运行时可 .replace(rx)
        let initial_rx = file_send_rx_opt.clone();
        match transport::FILE_SEND_RX.set(Arc::new(Mutex::new(initial_rx))) {
            Ok(_) => info!("[FILE-SEND] ✅ FILE_SEND_RX 全局通道已初始化（IPC 运行时触发发送就绪）"),
            Err(_) => warn!("[FILE-SEND] FILE_SEND_RX OnceLock 已被 set（重复初始化）"),
        }
        // ═══ 🎥 P2P 信令管道（Day 24 · Controller = Answer 方 · 双向通）═══
        let (sdpo_tx_c, sdpo_rx_c) = crossbeam_channel::bounded::<serde_json::Value>(32);
        let (sdpa_tx_c, sdpa_rx_c) = crossbeam_channel::bounded::<serde_json::Value>(32);
        let (ice_tx_c, ice_rx_c) = crossbeam_channel::bounded::<serde_json::Value>(128);
        // Send 方向：P2P task Sender → transport Send Receiver → Relay
        let (sdpo_sender_c, sdpo_sender_rx_c) = crossbeam_channel::bounded::<serde_json::Value>(32);
        let (sdpa_sender_c, sdpa_sender_rx_c) = crossbeam_channel::bounded::<serde_json::Value>(32);
        let (ice_sender_c, ice_sender_rx_c) = crossbeam_channel::bounded::<serde_json::Value>(128);

        let p2p_send_cfg_c = webrtc_p2p::P2pSendCfg {
            sdpo_tx: Some(sdpo_sender_c),
            sdpa_tx: Some(sdpa_sender_c),
            ice_tx: Some(ice_sender_c),
        };

        tokio::spawn(async move {
            transport::run_transport(
                transport::TransportArgs::new(relay_cfg, shutdown_for_relay)
                    .with_recv_video_tx(Some(recv_video_tx))
                    .with_input_rx(Some(input_cmd_rx))
                    // Day 35：Controller 侧文件发送（env GARH_TEST_SEND_FILE）
                    .with_file_send_rx(file_send_rx_opt)
                    .with_sdpo_tx(Some(sdpo_tx_c))
                    .with_sdpa_tx(Some(sdpa_tx_c))
                    .with_ice_tx(Some(ice_tx_c))
                    // 🎥 Send 方向
                    .with_sdpo_rx(Some(sdpo_sender_rx_c))
                    .with_sdpa_rx(Some(sdpa_sender_rx_c))
                    .with_ice_rx(Some(ice_sender_rx_c))
                    // Day 25：P2P DC 握手 → Relay Input 发送让道
                    .with_p2p_dc_flag(Some(p2p_dc_flag_c_for_transport))
            ).await;
        });

        // ═══ 🎥 WebRTC P2P task（Day 24 · Controller = Answer 方）═══
        let p2p_cfg = webrtc_p2p::P2PCfg {
            role: "controller".to_string(),
            session_id: session_id.clone(),
            stun_url: daemon_cfg.stun_url.clone().unwrap_or_else(|| "stun:47.116.59.141:3478".to_string()),
            turn_url: daemon_cfg.turn_url.clone().unwrap_or_else(|| "turn:47.116.59.141:3478".to_string()),
            // Day 25：coturn static-user 认证（和 VPS harden_coturn.sh 同步）
            turn_username: daemon_cfg.turn_username.clone().unwrap_or_else(|| "garh".to_string()),
            turn_credential: daemon_cfg.turn_credential.clone().unwrap_or_else(|| "GarhTurnDay32_2026_secure".to_string()),
            // Day 30：剪贴板 P2P DC 收（P2PEventHandler.clipboard_tx → main.rs clip_recv_rx_c → write_clipboard_text）
            clipboard_tx: Some(clip_recv_tx_c),
            // Day 31：P2P 收视频 BGRA → channel → IPC → Flutter 渲染
            bgra_tx: Some(bgra_tx.clone()),
            // Day 44：Controller 是收视频方，不跑 VP8 encoder → 不需要 GCC 码率通道
            bitrate_tx: None,
        };
        let shutdown_for_p2p_c = shutdown_rx.resubscribe();
            info!("[P2P] 🚀 Controller(Answer) → 启 P2P task（等 SdpOffer + 键鼠 DC 发送）");
        tokio::spawn(async move {
            if let Err(e) = webrtc_p2p::run_p2p_task(
                p2p_cfg, shutdown_for_p2p_c,
                Some(sdpo_rx_c), Some(sdpa_rx_c), Some(ice_rx_c),
                Some(p2p_send_cfg_c),  // 🎥 Day 24 截 A：SDP/ICE 发回 Relay
                None,                  // Controller 方不发视频，无 sample_rx
                Some(input_cmd_rx_for_p2p),  // 🎮 Step 4：键鼠 InputCmd → DataChannel "garh-input"
                Some(p2p_dc_flag_c_for_p2p),  // Day 25：DC OnOpen 时设 true → Relay 让道
                Some(clip_send_rx_c),  // Day 30：Controller poll 剪贴板变化 → garh-clip DC 发对端
            ).await {
                error!("[P2P] Controller task error: {}", e);
            }
        });
    }

    // ===== 等待退出信号 =====
    loop {
        if SHUTDOWN.load(Ordering::SeqCst) {
            info!("收到退出信号，优雅关闭...");
            let _ = shutdown_tx_clone.send(());
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // ===== 8. 停止 Controlled 模式专属资源 =====
    if let Some(ref mut engine) = capture_engine {
        engine.stop();
    }
    if let Some(stop) = encode_stop {
        stop.store(true, Ordering::SeqCst);
    }

    // ===== 9. 等待所有任务结束 =====
    heartbeat_handle.abort();
    // IPC + Transport tokio::spawn 会在 shutdown 信号后自行退出

    info!("👋 守护进程已退出");
    append_crash("[STOP] garh-daemon 已退出");
    Ok(())
}

// =====================================================================
// 🧪 Step 3 · main.rs 配置函数单元测试
// =====================================================================
// 测试写在同一文件里 → private 函数可以用 super::* 直接访问
// env 是进程级的 → 用 serial_test 串行 + 每个测试手动 save/restore
// =====================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    // ── DaemonConfig 默认值 ──

    #[test]
    fn test_daemon_config_default_role() {
        let cfg = DaemonConfig::default();
        assert_eq!(cfg.garh_role, "controlled");
        assert!(cfg.relay_url.is_none());
        assert!(cfg.session_id.is_none());
        assert!(cfg.garh_hook.is_none());
        assert!(cfg.garh_file.is_none());
        assert!(cfg.passcode_hash.is_none());
    }

    #[test]
    fn test_daemon_config_deserialize_defaults() {
        // 空 JSON → 所有字段走 #[serde(default)]
        let cfg: DaemonConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(cfg.garh_role, "controlled");
        assert!(cfg.garh_hook.is_none());
        assert!(cfg.garh_file.is_none());
        assert!(cfg.passcode_hash.is_none());
    }

    #[test]
    fn test_daemon_config_deserialize_partial() {
        let json = r#"{
            "garh_role": "controller",
            "garh_hook": true,
            "passcode_hash": "ABCDEF0123456789"
        }"#;
        let cfg: DaemonConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.garh_role, "controller");
        assert_eq!(cfg.garh_hook, Some(true));
        assert_eq!(cfg.passcode_hash.as_deref(), Some("ABCDEF0123456789"));
        assert!(cfg.relay_url.is_none()); // default
    }

    // ── hook_enabled ──

    #[test]
    #[serial]
    fn test_hook_enabled_env_overrides_config() {
        // env=1 覆盖 config=false
        let saved = std::env::var("GARH_HOOK").ok();
        std::env::set_var("GARH_HOOK", "1");
        let cfg = DaemonConfig { garh_hook: Some(false), ..Default::default() };
        assert!(hook_enabled(&cfg));
        // restore
        match saved {
            Some(v) => std::env::set_var("GARH_HOOK", v),
            None => std::env::remove_var("GARH_HOOK"),
        }
    }

    #[test]
    #[serial]
    fn test_hook_enabled_env_true_lowercase() {
        // env="true"/"TRUE" 都能触发
        let saved = std::env::var("GARH_HOOK").ok();
        std::env::set_var("GARH_HOOK", "TRUE");
        let cfg = DaemonConfig { garh_hook: Some(false), ..Default::default() };
        assert!(hook_enabled(&cfg));
        std::env::set_var("GARH_HOOK", "true");
        assert!(hook_enabled(&cfg));
        match saved {
            Some(v) => std::env::set_var("GARH_HOOK", v),
            None => std::env::remove_var("GARH_HOOK"),
        }
    }

    #[test]
    #[serial]
    fn test_hook_enabled_config_fallback() {
        // env 不存在 → config 生效
        let saved = std::env::var("GARH_HOOK").ok();
        std::env::remove_var("GARH_HOOK");
        let cfg = DaemonConfig { garh_hook: Some(true), ..Default::default() };
        assert!(hook_enabled(&cfg));
        let cfg2 = DaemonConfig { garh_hook: Some(false), ..Default::default() };
        assert!(!hook_enabled(&cfg2));
        // config None → false
        let cfg3 = DaemonConfig::default();
        assert!(!hook_enabled(&cfg3));
        match saved {
            Some(v) => std::env::set_var("GARH_HOOK", v),
            None => {}
        }
    }

    // ── file_enabled ──

    #[test]
    #[serial]
    fn test_file_enabled_env_overrides_config() {
        let saved = std::env::var("GARH_FILE").ok();
        std::env::set_var("GARH_FILE", "1");
        let cfg = DaemonConfig { garh_file: Some(false), ..Default::default() };
        assert!(file_enabled(&cfg));
        match saved {
            Some(v) => std::env::set_var("GARH_FILE", v),
            None => std::env::remove_var("GARH_FILE"),
        }
    }

    #[test]
    #[serial]
    fn test_file_enabled_default_false() {
        let saved = std::env::var("GARH_FILE").ok();
        std::env::remove_var("GARH_FILE");
        let cfg = DaemonConfig::default();
        assert!(!file_enabled(&cfg));
        match saved {
            Some(v) => std::env::set_var("GARH_FILE", v),
            None => {}
        }
    }

    // ── resolve_passcode_hash ──

    #[test]
    #[serial]
    fn test_passcode_hash_trim_and_lowercase() {
        let saved = std::env::var("GARH_PASSCODE_HASH").ok();
        std::env::set_var("GARH_PASSCODE_HASH", "  ABCDEF0123456789  ");
        let cfg = DaemonConfig::default();
        let result = resolve_passcode_hash(&cfg);
        assert_eq!(result, "abcdef0123456789");
        match saved {
            Some(v) => std::env::set_var("GARH_PASSCODE_HASH", v),
            None => std::env::remove_var("GARH_PASSCODE_HASH"),
        }
    }

    #[test]
    #[serial]
    fn test_passcode_hash_env_blank_falls_back_to_config() {
        // env 空字符串 → 走 config
        let saved = std::env::var("GARH_PASSCODE_HASH").ok();
        std::env::set_var("GARH_PASSCODE_HASH", "   ");
        let cfg = DaemonConfig {
            passcode_hash: Some("CONFIG_HASH_UPPER".to_string()),
            ..Default::default()
        };
        let result = resolve_passcode_hash(&cfg);
        assert_eq!(result, "config_hash_upper");
        match saved {
            Some(v) => std::env::set_var("GARH_PASSCODE_HASH", v),
            None => std::env::remove_var("GARH_PASSCODE_HASH"),
        }
    }

    #[test]
    #[serial]
    fn test_passcode_hash_config_only() {
        let saved = std::env::var("GARH_PASSCODE_HASH").ok();
        std::env::remove_var("GARH_PASSCODE_HASH");
        let cfg = DaemonConfig {
            passcode_hash: Some("  MyHash123  ".to_string()),
            ..Default::default()
        };
        let result = resolve_passcode_hash(&cfg);
        assert_eq!(result, "myhash123");
        match saved {
            Some(v) => std::env::set_var("GARH_PASSCODE_HASH", v),
            None => {}
        }
    }

    #[test]
    #[serial]
    fn test_passcode_hash_empty_default() {
        let saved = std::env::var("GARH_PASSCODE_HASH").ok();
        std::env::remove_var("GARH_PASSCODE_HASH");
        let cfg = DaemonConfig::default();
        let result = resolve_passcode_hash(&cfg);
        assert!(result.is_empty());
        match saved {
            Some(v) => std::env::set_var("GARH_PASSCODE_HASH", v),
            None => {}
        }
    }
}
