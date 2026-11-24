// 📋 clipboard.rs — Day 30 剪贴板 daemon 层接管
//
// 设计：
//   ① Controlled 侧：run_clipboard_poll 每 500ms 轮询本地剪贴板 →
//      检测到变化 → changed_tx channel → webrtc_p2p → P2P DC → 对端
//   ② Controller 侧：收对端 P2P DC garh-clip 帧 → write_clipboard_text →
//      arboard 写本地剪贴板 → 用户可粘贴
//   ③ 防回环（核心！）：write_clipboard_text 写前先在 ClipboardState
//      里打 last_written 标记 → poll 读到相同内容且 <1.5s → skip 不发
//
// 依赖：arboard 3（BSD-3 · Windows 走 OpenClipboard/SetClipboardData）

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use crossbeam_channel::Sender;
use tracing::{debug, error, info, warn};

/// 剪贴板共享状态（poll 线程 + write 调用共用）
///
/// 两个字段都用 Mutex 保护（最小锁粒度，每次只 hold 几纳秒）：
/// - last_text: 上次本地 poll 读到的内容（检测变化用）
/// - last_written: 刚写进本地剪贴板的内容 + 时间戳（防回环）
#[derive(Debug, Default)]
pub struct ClipboardState {
    /// 上次 poll 读到的本地文本（None = 还没 poll 过）
    pub last_text: Mutex<Option<String>>,
    /// 刚写入本地剪贴板的内容（防回环：poll 读到相同且 <1.5s 则 skip）
    pub last_written: Mutex<Option<(Instant, String)>>,
}

impl ClipboardState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

/// Day 30 Step A：Controlled 侧轮询本地剪贴板
///
/// 每 `interval_ms` 读一次本地剪贴板文本，检测是否变了。
/// 变了就通过 changed_tx channel 发出去（下游：webrtc_p2p P2P DC）。
///
/// 退出条件：changed_tx disconnect（对端 drop receiver） → break loop。
/// 内部不会 panic——arboard 读失败 → warn + 等下一轮。
pub async fn run_clipboard_poll(
    state: Arc<ClipboardState>,
    changed_tx: Sender<String>,
    interval_ms: u64,
) {
    info!(
        "[CLIP] 📋 run_clipboard_poll 启动 · poll={}ms",
        interval_ms
    );

    let interval = Duration::from_millis(interval_ms);
    let mut poll_count: u64 = 0;
    let mut change_count: u64 = 0;
    let mut skip_count: u64 = 0;

    loop {
        tokio::time::sleep(interval).await;
        poll_count += 1;

        // 每 20 轮（500ms×20=10s）打一条汇总，防止日志静默
        if poll_count % 20 == 0 {
            let last_text_preview = state.last_text.lock().ok().and_then(|g| {
                g.as_ref().map(|s| s.chars().take(20).collect::<String>())
            });
            let last_written_preview = state.last_written.lock().ok().and_then(|g| {
                g.as_ref().map(|(t, s)| {
                    format!("{}ms {:?}", t.elapsed().as_millis(), s.chars().take(20).collect::<String>())
                })
            });
            info!(
                "[CLIP] 📊 poll #{:>4} · change={} skip={} \
                 · last_text={:?} · last_written={:?}",
                poll_count,
                change_count,
                skip_count,
                last_text_preview,
                last_written_preview,
            );
        }

        // 1. 读本地剪贴板
        let mut clipboard = match arboard::Clipboard::new() {
            Ok(cb) => cb,
            Err(e) => {
                warn!(
                    "[CLIP] ⚠️ poll #{} 打开剪贴板失败: {} — 等下一轮",
                    poll_count, e
                );
                skip_count += 1;
                continue;
            }
        };

        let current = match clipboard.get_text() {
            Ok(text) => text,
            Err(arboard::Error::ContentNotAvailable) => {
                // 剪贴板空的（没文本），正常情况，不算错误
                debug!("[CLIP] poll #{} 剪贴板空（ContentNotAvailable）", poll_count);
                skip_count += 1;
                continue;
            }
            Err(e) => {
                warn!(
                    "[CLIP] ⚠️ poll #{} 读取剪贴板文本失败: {}",
                    poll_count, e
                );
                skip_count += 1;
                continue;
            }
        };

        debug!(
            "[CLIP] poll #{} 读到文本 len={} preview={:?}",
            poll_count,
            current.len(),
            current.chars().take(30).collect::<String>()
        );

        // 2. 防回环：刚写进去的，1.5s 内 poll 读到相同 → skip
        {
            let guard = state.last_written.lock();
            if let Ok(ref guard) = guard {
                if let Some((wrote_at, wrote_text)) = guard.as_ref() {
                    if current == *wrote_text
                        && wrote_at.elapsed() < Duration::from_millis(1500)
                    {
                        // 这是我们刚写的 → skip，不要发回对端（死循环！）
                        info!(
                            "[CLIP] 🛑 poll #{} 防回环跳过（刚写的 {:?}，距现在 {}ms）",
                            poll_count,
                            current.chars().take(30).collect::<String>(),
                            wrote_at.elapsed().as_millis()
                        );
                        skip_count += 1;
                        continue;
                    }
                }
            }
        }

        // 3. 检测变化：和上次 poll 读到的不一样才发
        let should_send = {
            let mut guard = match state.last_text.lock() {
                Ok(g) => g,
                Err(e) => {
                    error!("[CLIP] ❌ last_text lock poisoned: {}", e);
                    skip_count += 1;
                    continue;
                }
            };
            if guard.is_none() {
                // 第一次 poll → 初始化但不发（我们不知道是初始化还是真变化）
                *guard = Some(current.clone());
                info!(
                    "[CLIP] ℹ️ poll #{} 首次 poll 初始化 last_text={:?}",
                    poll_count,
                    current.chars().take(30).collect::<String>()
                );
                skip_count += 1;
                continue;
            }
            if guard.as_ref() != Some(&current) {
                // 变了 → 发
                *guard = Some(current.clone());
                true
            } else {
                debug!(
                    "[CLIP] poll #{} 没变 · len={} · skip",
                    poll_count,
                    current.len()
                );
                false // 没变 → skip
            }
        };

        if should_send {
            change_count += 1;
            match changed_tx.try_send(current.clone()) {
                Ok(_) => {
                    info!(
                        "[CLIP] ✅ poll #{} 检测到变化 #{:?} → channel 发",
                        poll_count,
                        current.chars().take(40).collect::<String>()
                    );
                }
                Err(crossbeam_channel::TrySendError::Full(_)) => {
                    warn!(
                        "[CLIP] ⚠️ poll #{} changed_tx channel 满（bounded），丢弃这次变化",
                        poll_count
                    );
                    skip_count += 1;
                }
                Err(crossbeam_channel::TrySendError::Disconnected(_)) => {
                    info!(
                        "[CLIP] 🚪 poll #{} changed_tx 已 disconnect，poll loop 退出 · \
                         总计 poll={} change={} skip={}",
                        poll_count, poll_count, change_count, skip_count
                    );
                    break;
                }
            }
        }
    }
}

/// Day 30 Step B：写本地剪贴板（Controller 收对端 P2P DC 帧后调用）
///
/// 核心时序：先打 last_written 标记 → 再写剪贴板。
/// 这样即使 poll 立刻读到，也能正确识别为「我们刚写的」并 skip。
pub fn write_clipboard_text(state: &Arc<ClipboardState>, text: &str) -> Result<()> {
    // ① 先打防回环标记（写前标记，保证 poll 能看到）
    {
        let mut guard = state.last_written.lock()
            .map_err(|e| anyhow::anyhow!("last_written lock poisoned: {}", e))?;
        *guard = Some((Instant::now(), text.to_string()));
        info!(
            "[CLIP] 🏷️ last_written 标记: {:?}",
            text.chars().take(40).collect::<String>()
        );
    }

    // ② 写本地剪贴板
    match arboard::Clipboard::new() {
        Ok(mut clipboard) => match clipboard.set_text(text) {
            Ok(()) => {
                info!(
                    "[CLIP] ✅ 写入本地剪贴板: {:?}",
                    text.chars().take(40).collect::<String>()
                );
                Ok(())
            }
            Err(e) => {
                // 写失败 → 清掉 last_written 标记（否则下次 poll 会错误 skip 真正的变化）
                {
                    if let Ok(mut guard) = state.last_written.lock() {
                        *guard = None;
                    }
                }
                error!("[CLIP] ❌ set_text 失败: {}", e);
                Err(anyhow::anyhow!("剪贴板写入失败: {}", e))
            }
        },
        Err(e) => {
            // 连剪贴板都打不开 → 同样清标记
            if let Ok(mut guard) = state.last_written.lock() {
                *guard = None;
            }
            error!("[CLIP] ❌ Clipboard::new() 失败: {}", e);
            Err(anyhow::anyhow!("剪贴板打开失败: {}", e))
        }
    }
}
