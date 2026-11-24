// =====================================================================
// 📡 IPC 进程间通信 —— Day 8 完整双管道（设计文档 §4.1+§4.3）
// =====================================================================
//
// 双管道架构（跟设计文档完全对齐）：
//   主管道: \\.\pipe\garh-daemon-main
//     - JSON line 双向（\n 结尾），命令/响应
//     - tokio::net::windows::named_pipe (overlapped IO)
//
//   帧管道: \\.\pipe\garh-daemon-frame
//     - 单向（daemon→Flutter），[4字节大端 vp8_len][vp8 bytes]
//     - Day 8 实现完成 · 硬事实=VP8 encoder/decoder
//
// Rust 侧用 tokio::net::windows::named_pipe ServerOptions
// Dart 侧：优先用 dart:io File() 开命名管道 → openRead()/openWrite() async 流
//          如果 dart:io 不行 → win32 CreateFileW + Isolate
// =====================================================================

use std::sync::atomic::Ordering;

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::windows::named_pipe::ServerOptions;
use tokio::sync::broadcast;
use tokio::time::{Duration, sleep};
use tracing::{error, info};

use crate::encode::EncodedFrame;
use crate::SHUTDOWN;
use crate::transport::{self, InputCmd};

// =====================================================================
// 协议定义（JSON line）
// =====================================================================

#[derive(Debug, Deserialize)]
#[serde(tag = "cmd")]
enum IpcCmd {
    #[serde(rename = "ping")]
    Ping { id: u64 },
    #[serde(rename = "status")]
    Status { id: u64 },
    #[serde(rename = "mouse_move")]
    MouseMove { id: u64, dx65535: i32, dy65535: i32 },
    #[serde(rename = "mouse_click")]
    MouseClick {
        id: u64,
        left: bool,
        down: bool,
        dx65535: Option<i32>,
        dy65535: Option<i32>,
    },
    #[serde(rename = "key")]
    Key { id: u64, vk: u8, up: bool, shift: bool },
    #[serde(rename = "wheel")]
    Wheel { id: u64, delta: i32 },
    #[serde(rename = "send_file")]
    SendFile { id: u64, path: String, chunk_size: Option<usize> },
    #[serde(rename = "quit")]
    Quit { id: u64 },
}

#[derive(Debug, Serialize)]
struct IpcResp {
    ok: bool,
    id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    err: Option<String>,
}

// =====================================================================
// 主入口
// =====================================================================

pub async fn run_pipe_ipc(
    mut shutdown_rx: broadcast::Receiver<()>,
    frame_rx: Receiver<EncodedFrame>,
    role: String,
    input_cmd_tx: Option<Sender<InputCmd>>,
    bgra_rx: Option<Receiver<(Vec<u8>, u32, u32)>>,
) -> anyhow::Result<()> {
    let main_path = r"\\.\pipe\garh-daemon-main".to_string();
    let frame_path = r"\\.\pipe\garh-daemon-frame".to_string();
    let frame_bgra_path = r"\\.\pipe\garh-daemon-frame-bgra".to_string();

    info!("[IPC] ===== 完整双管道模式启动 · role={} =====", role);
    info!("[IPC]   主管道 (JSON):   {}", main_path);
    info!("[IPC]   帧管道 (VP8):    {}", frame_path);

    // ===== 1. 主管道（双向 JSON line）=====
    let shutdown_for_main = shutdown_rx.resubscribe();
    let role_for_main = role.clone();
    let input_tx_clone = input_cmd_tx.clone();
    tokio::spawn(async move {
        if let Err(e) = main_cmd_loop(&main_path, shutdown_for_main, role_for_main, input_tx_clone).await {
            error!("[IPC-MAIN] 主管道错误: {}", e);
        }
    });

    // ===== 2. 帧管道 A：Relay VP8（daemon→Flutter 单向推 [4B len][VP8 bytes]）=====
    let shutdown_for_frame = shutdown_rx.resubscribe();
    let frame_path_vp8 = frame_path.clone();
    tokio::spawn(async move {
        if let Err(e) = frame_push_loop_vp8(&frame_path_vp8, frame_rx, shutdown_for_frame).await {
            error!("[IPC-FRAME-VP8] 帧管道错误: {}", e);
        }
    });

    // ===== 3. 帧管道 B：P2P BGRA（Controller 模式 Day 31 新增 · 独立管道名防冲突）=====
    if let Some(bgra_rx_val) = bgra_rx {
        let shutdown_for_bgra = shutdown_rx.resubscribe();
        let frame_path_bgra = frame_bgra_path.clone();
        info!("[IPC] 🎬 P2P BGRA 帧推 task 启动（Controller 模式 · pipe={}", frame_bgra_path);
        tokio::spawn(async move {
            if let Err(e) = frame_push_loop_bgra(&frame_path_bgra, bgra_rx_val, shutdown_for_bgra).await {
                error!("[IPC-FRAME-BGRA] 帧管道错误: {}", e);
            }
        });
    }

    // ===== 4. 等 shutdown =====
    let _ = shutdown_rx.recv().await;
    SHUTDOWN.store(true, Ordering::SeqCst);
    info!("[IPC] shutdown 信号，管道退出");

    Ok(())
}

// =====================================================================
// 主命令循环（双向 JSON line · tokio named_pipe）
// =====================================================================

async fn main_cmd_loop(
    path: &str,
    mut shutdown_rx: broadcast::Receiver<()>,
    role: String,
    input_cmd_tx: Option<Sender<InputCmd>>,
) -> anyhow::Result<()> {
    info!("[IPC-MAIN] 等待 Flutter 连接主管道 {} · role={}", path, role);
    let role_is_controller = role == "controller";

    // 外循环：Flutter 断开后重连（跟 frame_push_loop 一致）
    loop {
        if SHUTDOWN.load(Ordering::SeqCst) {
            info!("[IPC-MAIN] shutdown 标志，退出");
            break;
        }

        let server = match ServerOptions::new()
            .first_pipe_instance(false)
            .create(path)
        {
            Ok(s) => s,
            Err(e) => {
                error!("[IPC-MAIN] create pipe 失败: {} · 500ms 后重试", e);
                sleep(Duration::from_millis(500)).await;
                continue;
            }
        };

        info!("[IPC-MAIN] 管道创建成功 · 等待 Flutter Connect");

        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!("[IPC-MAIN] shutdown，退出");
                break;
            }
            connect_res = server.connect() => {
                match connect_res {
                    Ok(_) => {}
                    Err(e) => { error!("[IPC-MAIN] connect 错: {}", e); continue; }
                }
            }
        }

        info!("[IPC-MAIN] Flutter 已连接主管道");

        let (reader, mut writer) = tokio::io::split(server);
        let mut buf_reader = BufReader::new(reader);
        let mut line_buf = String::with_capacity(512);

        loop {
            tokio::select! {
                _ = shutdown_rx.recv() => {
                    info!("[IPC-MAIN] shutdown，退出");
                    return Ok(());
                }

                read_res = buf_reader.read_line(&mut line_buf) => {
                    match read_res {
                        Ok(0) => {
                            info!("[IPC-MAIN] Flutter 断开 · 等待重连");
                            break; // → 外层 loop 重新 create + connect
                        }
                        Ok(_) => {
                            let line = line_buf.trim();
                            if line.is_empty() { line_buf.clear(); continue; }

                            match handle_command(line, role_is_controller, input_cmd_tx.as_ref()) {
                                Ok(resp) => {
                                    if let Ok(json) = serde_json::to_string(&resp) {
                                        let _ = writer.write_all(json.as_bytes()).await;
                                        let _ = writer.write_all(b"\n").await;
                                        let _ = writer.flush().await;
                                    }
                                }
                                Err(e) => error!("[IPC-MAIN] 命令处理错: {}", e),
                            }
                            line_buf.clear();
                        }
                        Err(e) => {
                            error!("[IPC-MAIN] read_line 错: {} · 等待重连", e);
                            break; // → 外层 loop
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

// =====================================================================
// 命令派发
// =====================================================================

fn handle_command(line: &str, role_is_controller: bool, input_tx: Option<&Sender<InputCmd>>) -> anyhow::Result<IpcResp> {
    let cmd: IpcCmd = serde_json::from_str(line)?;
    let resp = match cmd {
        IpcCmd::Ping { id } => IpcResp {
            ok: true,
            id,
            data: Some(serde_json::json!({"pong": true, "pid": std::process::id()})),
            err: None,
        },

        IpcCmd::Status { id } => {
            let sw = crate::inject::screen_w();
            let sh = crate::inject::screen_h();
            let cur = crate::inject::read_cursor();
            let target = crate::inject::describe_cursor_target();
            IpcResp {
                ok: true,
                id,
                data: Some(serde_json::json!({
                    "pid": std::process::id(),
                    "screen_w": sw,
                    "screen_h": sh,
                    "cursor": [cur.0, cur.1],
                    "target": target,
                    "version": env!("CARGO_PKG_VERSION"),
                    "codec": "vp8",  // 硬事实：VpxEncoder::new() = VP8 encoder
                    "role": if role_is_controller { "controller" } else { "controlled" },
                })),
                err: None,
            }
        }

        IpcCmd::MouseMove { id, dx65535, dy65535 } => {
            if role_is_controller {
                if let Some(tx) = input_tx {
                    let _ = tx.try_send(InputCmd::MouseMove { dx65535, dy65535 });
                }
                IpcResp { ok: true, id, data: None, err: None }
            } else {
                let ok = crate::inject::inject_mouse_move(dx65535, dy65535);
                IpcResp { ok, id, data: None, err: if ok { None } else { Some("SetCursorPos 失败".into()) } }
            }
        }

        IpcCmd::MouseClick { id, left, down, dx65535, dy65535 } => {
            if role_is_controller {
                if let Some(tx) = input_tx {
                    let _ = tx.try_send(InputCmd::MouseClick { left, down, dx65535, dy65535 });
                }
                IpcResp { ok: true, id, data: None, err: None }
            } else {
                crate::inject::inject_mouse_click(left, down, dx65535, dy65535);
                IpcResp { ok: true, id, data: None, err: None }
            }
        }

        IpcCmd::Key { id, vk, up, shift } => {
            if role_is_controller {
                if let Some(tx) = input_tx {
                    let _ = tx.try_send(InputCmd::Key { vk, up, shift });
                }
                IpcResp { ok: true, id, data: None, err: None }
            } else {
                crate::inject::inject_key(vk, up, shift);
                IpcResp { ok: true, id, data: None, err: None }
            }
        }

        IpcCmd::Wheel { id, delta } => {
            if role_is_controller {
                if let Some(tx) = input_tx {
                    let _ = tx.try_send(InputCmd::Wheel { delta });
                }
                IpcResp { ok: true, id, data: None, err: None }
            } else {
                crate::inject::inject_wheel(delta);
                IpcResp { ok: true, id, data: None, err: None }
            }
        }

        // Day 42：运行时文件发送（Controller 侧，IPC 触发 → run_file_send → FILE_SEND_RX .replace(rx)）
        IpcCmd::SendFile { id, path, chunk_size } => {
            if !role_is_controller {
                IpcResp { ok: false, id, data: None, err: Some("文件发送只允许 Controller 角色".into()) }
            } else {
                // 1. 检查全局 FILE_SEND_RX OnceLock 是否已初始化
                let rx_arc = match transport::FILE_SEND_RX.get() {
                    Some(arc) => arc,
                    None => return Ok(IpcResp {
                        ok: false, id, data: None,
                        err: Some("FILE_SEND_RX 未初始化（IPC 启动 race）".into()),
                    }),
                };

                // 2. 检查文件是否存在 + 取大小
                let file_path = std::path::Path::new(&path);
                if !file_path.exists() {
                    return Ok(IpcResp {
                        ok: false, id, data: None,
                        err: Some(format!("文件不存在: {}", path)),
                    });
                }
                let file_size = std::fs::metadata(file_path).map(|m| m.len()).unwrap_or(0);
                let uuid = format!("garh-ipc-{}-{}", std::process::id(), chrono::Utc::now().timestamp_millis());
                let chunk = chunk_size.unwrap_or(256 * 1024);

                // 3. 启 run_file_send → 拿到 rx
                let (_tx, rx) = crate::file_transfer::run_file_send(
                    crate::file_transfer::FileChunkCmd {
                        file_id: uuid.clone(),
                        path: path.clone(),
                        chunk_size: chunk as u64,
                        resume_from_idx: None,
                    }
                );
                drop(_tx);

                // 4. 塞到全局 FILE_SEND_RX（replace 旧值或注入 None）
                match rx_arc.lock() {
                    Ok(mut guard) => {
                        let _ = guard.replace(rx);
                        info!("[IPC] 📤 send_file → path={} size={}B file_id={}", path, file_size, uuid);
                        IpcResp {
                            ok: true, id,
                            data: Some(serde_json::json!({
                                "file_id": uuid,
                                "file_size": file_size,
                                "file_name": file_path.file_name().and_then(|n| n.to_str()).unwrap_or(""),
                                "chunk_size": chunk,
                            })),
                            err: None,
                        }
                    }
                    Err(e) => IpcResp {
                        ok: false, id, data: None,
                        err: Some(format!("FILE_SEND_RX lock 失败: {}", e)),
                    },
                }
            }
        }

        IpcCmd::Quit { id } => {
            SHUTDOWN.store(true, Ordering::SeqCst);
            IpcResp {
                ok: true,
                id,
                data: Some(serde_json::json!({"shutting_down": true})),
                err: None,
            }
        }
    };
    Ok(resp)
}

// =====================================================================
// 帧推送循环（daemon→Flutter 单向二进制）
// =====================================================================
//
// 帧格式: [4字节大端 vp8_len][vp8 bytes]
// - 等 Flutter Connect → 从 frame_rx 拉帧 → 写帧前缀 → 写 VP8 bytes
// - 如果 Flutter 没连，用 try_recv 不阻塞编码线程，丢旧帧（drop=0 是理想，实际看网络）
// - 如果 Flutter 断开，等下一个 ConnectNamedPipe 循环重连
//
// GAP-B: writer.write_all 加 500ms 超时保护
//   Flutter 端 ReadFile 是同步阻塞，若 Flutter UI 冻结或不再读管道 → daemon writer 缓冲满
//   → write_all 永远 await 不返回 → 占死 tokio worker 线程 → 心跳/日志/tracing 全停。
//   超时 500ms = Flutter 端不读 → break → 外层重连管道 → 恢复心跳。

async fn frame_push_loop_vp8(
    path: &str,
    frame_rx: Receiver<EncodedFrame>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> anyhow::Result<()> {
    info!("[IPC-FRAME-VP8] 帧管道线程启动 · 等待 Flutter 连接 {}", path);

    // 外循环：Flutter 断开后重连
    loop {
        if SHUTDOWN.load(Ordering::SeqCst) {
            info!("[IPC-FRAME] shutdown 标志，退出");
            break;
        }

        // 创建 pipe server（每次重连都新建一个 ServerOptions）
        let server = match ServerOptions::new()
            .first_pipe_instance(false)
            .create(path)
        {
            Ok(s) => s,
            Err(e) => {
                error!("[IPC-FRAME] create pipe 失败: {}", e);
                sleep(Duration::from_millis(500)).await;
                continue;
            }
        };

        // 阻塞等 Flutter CreateFileW 连上
        tokio::select! {
            _ = shutdown_rx.recv() => {
                info!("[IPC-FRAME] shutdown，退出等待");
                break;
            }
            connect_res = server.connect() => {
                match connect_res {
                    Ok(()) => {
                        info!("[IPC-FRAME] Flutter 已连接帧管道 → 开始推 VP8");
                    }
                    Err(e) => {
                        error!("[IPC-FRAME] connect 失败: {}", e);
                        sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            }
        }

        // 进入推帧循环：read from frame_rx → write [4B len][VP8 bytes]
        let (_, mut writer) = tokio::io::split(server);
        let mut pushed = 0u64;
        let dropped = 0u64;
        let mut log_interval = tokio::time::interval(Duration::from_secs(3));

        loop {
            if SHUTDOWN.load(Ordering::SeqCst) {
                eprintln!("[IPC-FRAME] shutdown，退出推帧循环");
                break;
            }

            // 阻塞等帧（最多 100ms 超时就重新检查 shutdown）
            // crossbeam_channel 的 recv_timeout 不阻塞 tokio runtime
            let frame = match frame_rx.recv_timeout(Duration::from_millis(100)) {
                Ok(f) => f,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    eprintln!("[IPC-FRAME] frame_rx 断开，退出推帧");
                    break;
                }
            };

            // 写帧: [4B 大端 len][VP8 bytes]
            let len_be = (frame.data.len() as u32).to_be_bytes();

            if tokio::time::timeout(Duration::from_millis(2000), writer.write_all(&len_be)).await.is_err() {
                eprintln!("[IPC-FRAME] ❌ 超时写 len #{}·pushed={}→break", frame.seq, pushed); break;
            }
            if tokio::time::timeout(Duration::from_millis(2000), writer.write_all(&frame.data)).await.is_err() {
                eprintln!("[IPC-FRAME] ❌ 超时写 data #{}·pushed={}→break", frame.seq, pushed); break;
            }
            let _ = tokio::time::timeout(Duration::from_millis(500), writer.flush()).await;

            pushed += 1;
            eprintln!("[IPC-FRAME] ✅ 推帧 #{} · size={}B · kf={} · pushed_total={}", frame.seq, frame.size, frame.is_kf, pushed);
        }

        // 内循环退出 → Flutter 断开或 shutdown
        // 外循环继续（除非 shutdown）
        if SHUTDOWN.load(Ordering::SeqCst) {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }

    info!("[IPC-FRAME-VP8] 帧管道线程退出");
    Ok(())
}

// =====================================================================
// Day 31：P2P BGRA 帧推送循环（Controller 模式独有）
// =====================================================================
//
// 帧格式: [4B BE total_len][2B w LE][2B h LE][BGRA bytes (w*h*4)]
// total_len = (2 + 2 + w*h*4) as u32
// - P2P consumer 解码 VP8 → BGRA → try_send crossbeam channel → 这里 recv_timeout 写管道
// - 独立 spawn，和 VP8 帧循环各连各的 pipe（两个 writer 不冲突）
async fn frame_push_loop_bgra(
    path: &str,
    bgra_rx: Receiver<(Vec<u8>, u32, u32)>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> anyhow::Result<()> {
    info!("[IPC-FRAME-BGRA] 🎬 P2P BGRA 帧管道线程启动 · 等待 Flutter 连接 {}", path);

    loop {
        if SHUTDOWN.load(Ordering::SeqCst) {
            info!("[IPC-FRAME-BGRA] shutdown，退出");
            break;
        }

        let server = match ServerOptions::new()
            .first_pipe_instance(false)
            .create(path)
        {
            Ok(s) => s,
            Err(e) => {
                error!("[IPC-FRAME-BGRA] create pipe 失败: {}", e);
                sleep(Duration::from_millis(500)).await;
                continue;
            }
        };

        tokio::select! {
            _ = shutdown_rx.recv() => { break; }
            connect_res = server.connect() => {
                match connect_res {
                    Ok(()) => info!("[IPC-FRAME-BGRA] ✅ Flutter 已连接 → 推 BGRA 帧"),
                    Err(e) => {
                        error!("[IPC-FRAME-BGRA] connect 失败: {}", e);
                        sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            }
        }

        let (_, mut writer) = tokio::io::split(server);
        let mut pushed = 0u64;
        let dropped = 0u64;
        let mut log_interval = tokio::time::interval(Duration::from_secs(3));

        loop {
            if SHUTDOWN.load(Ordering::SeqCst) { break; }

            let (bgra, w, h) = match bgra_rx.recv_timeout(Duration::from_millis(100)) {
                Ok(t) => t,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => { break; }
            };

            // 帧格式: [4B BE total_len][2B w LE][2B h LE][BGRA]
            let header_len: u32 = 4; // 2+2
            let frame_len: u32 = header_len + bgra.len() as u32;
            let frame_len_be = frame_len.to_be_bytes();
            let w_le = w.to_le_bytes();
            let h_le = h.to_le_bytes();

            // GAP-B: 写 BGRA 帧各段加 500ms 超时，Flutter 端不读就 break
            if tokio::time::timeout(Duration::from_millis(500), writer.write_all(&frame_len_be)).await.is_err() { break; }
            if tokio::time::timeout(Duration::from_millis(500), writer.write_all(&w_le)).await.is_err() { break; }
            if tokio::time::timeout(Duration::from_millis(500), writer.write_all(&h_le)).await.is_err() { break; }
            if tokio::time::timeout(Duration::from_millis(500), writer.write_all(&bgra)).await.is_err() { break; }
            let _ = tokio::time::timeout(Duration::from_millis(100), writer.flush()).await;

            pushed += 1;

            if log_interval.tick().await.elapsed() <= Duration::from_secs(1) {
                info!("[IPC-FRAME-BGRA] #{} · w={} h={} · {}B · dropped={}",
                    pushed, w, h, frame_len, dropped);
            }
        }

        if SHUTDOWN.load(Ordering::SeqCst) { break; }
        sleep(Duration::from_millis(100)).await;
    }

    info!("[IPC-FRAME-BGRA] 帧管道线程退出");
    Ok(())
}
