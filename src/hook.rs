// =====================================================================
// 🪝 hook.rs — Day 19 重建（原 Day 11 物理丢失）
// =====================================================================
//
// 全局键鼠钩子：willhook 0.6.3（BSD-3）
//   - WH_KEYBOARD_LL + WH_MOUSE_LL SetWindowsHookEx 低级钩子
//   - 回调不阻塞（hook.try_recv 轮询模式）
//   - 默认关闭（GARH_HOOK=1 才启）—— config.json 或 env 均可
//   - 只给 Controlled 角色启（Controller 端不需要抓本地事件）
//
// 数据流：
//   willhook → InputEvent → crossbeam bounded(1024) → main.rs → transport → Relay Input 帧
//
// 丢包策略：channel bounded(1024) + try_send + 满了丢新事件（远控只传当前状态）
// 线程清理：Hook drop 自动 unhook + join 线程（willhook 自带 RAII）
// =====================================================================

use std::time::Duration;

use crossbeam_channel::Sender;
use tracing::{error, info, warn};
use windows::Win32::UI::WindowsAndMessaging::{
    DispatchMessageW, MSG, PeekMessageW, PM_REMOVE, TranslateMessage,
};

// =====================================================================
// 对外事件类型（transport.rs 发 Relay 帧用）
// =====================================================================

#[derive(Debug, Clone)]
pub enum HookEvent {
    KeyDown { vk: u32 },
    KeyUp { vk: u32 },
    MouseMove { x: i32, y: i32 },
    MouseClick { button: u8, down: bool, x: i32, y: i32 },
    MouseWheel { delta: i32, x: i32, y: i32 },
}

// =====================================================================
// 启动钩子线程（main.rs Controlled 模式调用）
// enabled=false → 不启钩子，直接返回 None
// =====================================================================

pub fn start_hook(hook_tx: Sender<HookEvent>, enabled: bool) -> Option<std::thread::JoinHandle<()>> {
    if !enabled {
        info!("[HOOK] GARH_HOOK 未启用 → 跳过");
        return None;
    }

    info!("[HOOK] 🪝 启动全局键鼠钩子...");

    match willhook::willhook() {
        Some(hook) => {
            let handle = std::thread::spawn(move || {
                info!("[HOOK] ✅ willhook 注册成功，启动消息循环 + 事件轮询");
                let mut empty_count = 0u64;
                loop {
                    // ===== 1. 消息泵 =====
                    let mut msg = unsafe { std::mem::zeroed::<MSG>() };
                    while unsafe { PeekMessageW(&mut msg, None, 0, 0, PM_REMOVE).as_bool() } {
                        unsafe {
                            let _ = TranslateMessage(&msg);
                            DispatchMessageW(&msg);
                        }
                    }

                    // ===== 2. 轮询钩子事件 =====
                    match hook.try_recv() {
                        Ok(input_event) => {
                            empty_count = 0;
                            // ⚠️ 不再跳过 is_injected——willhook 在这台 Win 上把所有真实键鼠
                            // 事件都标记为 Injected，跳过会导致 sent=0 input=0（GAP-HOOK 根因）
                            let mapped = map_event(input_event);
                            match hook_tx.try_send(mapped) {
                                Ok(_) => {}
                                Err(crossbeam_channel::TrySendError::Full(_)) => {
                                    warn!("[HOOK] channel 满，丢事件（远控只传当前状态）");
                                }
                                Err(e) => {
                                    error!("[HOOK] channel 关闭 → 线程退出: {}", e);
                                    break;
                                }
                            }
                        }
                        Err(_) => {
                            empty_count += 1;
                            std::thread::sleep(Duration::from_millis(2));
                            if empty_count % 2000 == 1 {
                                info!("[HOOK] 心跳（空转 {} 次）", empty_count);
                            }
                        }
                    }
                }
                info!("[HOOK] 线程退出（willhook drop 自动 unhook）");
            });
            Some(handle)
        }
        None => {
            // 钩子注册失败（权限不足 / Windows hook 超时）—— 降级关闭但不阻塞主流程
            error!("[HOOK] ❌ willhook 注册失败（降级关闭）");
            warn!("[HOOK] 降级：全局钩子未启用，远控键鼠事件依赖 PostMessage 路线");
            None
        }
    }
}

// =====================================================================
// willhook InputEvent → 我们的 HookEvent
// =====================================================================

fn map_event(ev: willhook::InputEvent) -> HookEvent {
    match ev {
        willhook::InputEvent::Keyboard(kb) => {
            let vk = kb.key.map(keyboard_key_to_vk).unwrap_or(0);
            match kb.pressed {
                willhook::KeyPress::Down(_) => HookEvent::KeyDown { vk },
                willhook::KeyPress::Up(_) => HookEvent::KeyUp { vk },
                _ => HookEvent::KeyDown { vk },
            }
        }
        willhook::InputEvent::Mouse(m) => {
            match m.event {
                willhook::MouseEventType::Press(pe) => {
                    let (x, y) = (0i32, 0i32); // Press 事件没坐标
                    let button = match pe.button {
                        willhook::MouseButton::Left(_) => 1u8,
                        willhook::MouseButton::Right(_) => 2u8,
                        willhook::MouseButton::Middle(_) => 3u8,
                        willhook::MouseButton::X1(_) => 4u8,
                        willhook::MouseButton::X2(_) => 5u8,
                        _ => 0u8,
                    };
                    let down = matches!(pe.pressed, willhook::MouseButtonPress::Down);
                    HookEvent::MouseClick { button, down, x, y }
                }
                willhook::MouseEventType::Move(me) => {
                    let (x, y) = match me.point {
                        Some(p) => (p.x, p.y),
                        None => (0, 0),
                    };
                    HookEvent::MouseMove { x, y }
                }
                willhook::MouseEventType::Wheel(we) => {
                    let delta = match we.direction {
                        Some(willhook::MouseWheelDirection::Forward) => 120,
                        Some(willhook::MouseWheelDirection::Backward) => -120,
                        _ => 0,
                    };
                    HookEvent::MouseWheel { delta, x: 0, y: 0 }
                }
                willhook::MouseEventType::Other(_) => HookEvent::MouseMove { x: 0, y: 0 },
            }
        }
        willhook::InputEvent::Other(_) => HookEvent::MouseMove { x: 0, y: 0 },
    }
}

/// willhook KeyboardKey → Windows Virtual Key 码
pub(crate) fn keyboard_key_to_vk(key: willhook::KeyboardKey) -> u32 {
    use willhook::KeyboardKey::*;
    match key {
        Number0 => 0x30, Number1 => 0x31, Number2 => 0x32, Number3 => 0x33, Number4 => 0x34,
        Number5 => 0x35, Number6 => 0x36, Number7 => 0x37, Number8 => 0x38, Number9 => 0x39,
        A => 0x41, B => 0x42, C => 0x43, D => 0x44, E => 0x45,
        F => 0x46, G => 0x47, H => 0x48, I => 0x49, J => 0x4A,
        K => 0x4B, L => 0x4C, M => 0x4D, N => 0x4E, O => 0x4F,
        P => 0x50, Q => 0x51, R => 0x52, S => 0x53, T => 0x54,
        U => 0x55, V => 0x56, W => 0x57, X => 0x58, Y => 0x59, Z => 0x5A,
        F1 => 0x70, F2 => 0x71, F3 => 0x72, F4 => 0x73,
        F5 => 0x74, F6 => 0x75, F7 => 0x76, F8 => 0x77,
        F9 => 0x78, F10 => 0x79, F11 => 0x7A, F12 => 0x7B,
        F13 => 0x7C, F14 => 0x7D, F15 => 0x7E, F16 => 0x7F,
        F17 => 0x80, F18 => 0x81, F19 => 0x82, F20 => 0x83,
        F21 => 0x84, F22 => 0x85, F23 => 0x86, F24 => 0x87,
        Escape => 0x1B,
        Enter => 0x0D,
        Tab => 0x09,
        BackSpace => 0x08,
        Space => 0x20,
        CapsLock => 0x14,
        LeftShift => 0xA0, RightShift => 0xA1,
        LeftControl => 0xA2, RightControl => 0xA3,
        LeftAlt => 0xA4, RightAlt => 0xA5,
        LeftWindows => 0x5B, RightWindows => 0x5C,
        ArrowLeft => 0x25, ArrowUp => 0x26, ArrowRight => 0x27, ArrowDown => 0x28,
        Insert => 0x2D, Delete => 0x2E, Home => 0x24, PageUp => 0x21, PageDown => 0x22,
        NumLock => 0x90, ScrollLock => 0x91, PrintScreen => 0x2C,
        Numpad0 => 0x60, Numpad1 => 0x61, Numpad2 => 0x62, Numpad3 => 0x63, Numpad4 => 0x64,
        Numpad5 => 0x65, Numpad6 => 0x66, Numpad7 => 0x67, Numpad8 => 0x68, Numpad9 => 0x69,
        Other(n) => n,
        InvalidKeyCodeReceived => 0,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use willhook::KeyboardKey::*;

    #[test]
    fn test_keyboard_key_to_vk_digits() {
        assert_eq!(keyboard_key_to_vk(Number0), 0x30);
        assert_eq!(keyboard_key_to_vk(Number1), 0x31);
        assert_eq!(keyboard_key_to_vk(Number5), 0x35);
        assert_eq!(keyboard_key_to_vk(Number9), 0x39);
    }

    #[test]
    fn test_keyboard_key_to_vk_letters() {
        assert_eq!(keyboard_key_to_vk(A), 0x41);
        assert_eq!(keyboard_key_to_vk(M), 0x4D);
        assert_eq!(keyboard_key_to_vk(Z), 0x5A);
    }

    #[test]
    fn test_keyboard_key_to_vk_function_keys() {
        assert_eq!(keyboard_key_to_vk(F1), 0x70);
        assert_eq!(keyboard_key_to_vk(F12), 0x7B);
        assert_eq!(keyboard_key_to_vk(F24), 0x87);
    }

    #[test]
    fn test_keyboard_key_to_vk_special() {
        assert_eq!(keyboard_key_to_vk(Escape), 0x1B);
        assert_eq!(keyboard_key_to_vk(Enter), 0x0D);
        assert_eq!(keyboard_key_to_vk(Tab), 0x09);
        assert_eq!(keyboard_key_to_vk(BackSpace), 0x08);
        assert_eq!(keyboard_key_to_vk(Space), 0x20);
    }

    #[test]
    fn test_keyboard_key_to_vk_modifiers() {
        assert_eq!(keyboard_key_to_vk(LeftShift), 0xA0);
        assert_eq!(keyboard_key_to_vk(RightShift), 0xA1);
        assert_eq!(keyboard_key_to_vk(LeftControl), 0xA2);
        assert_eq!(keyboard_key_to_vk(RightAlt), 0xA5);
        assert_eq!(keyboard_key_to_vk(LeftWindows), 0x5B);
    }

    #[test]
    fn test_keyboard_key_to_vk_arrows() {
        assert_eq!(keyboard_key_to_vk(ArrowLeft), 0x25);
        assert_eq!(keyboard_key_to_vk(ArrowUp), 0x26);
        assert_eq!(keyboard_key_to_vk(ArrowRight), 0x27);
        assert_eq!(keyboard_key_to_vk(ArrowDown), 0x28);
    }

    #[test]
    fn test_keyboard_key_to_vk_other() {
        // Other(n) 直接透传
        assert_eq!(keyboard_key_to_vk(Other(0x42)), 0x42);
        assert_eq!(keyboard_key_to_vk(Other(0xFF)), 0xFF);
        // InvalidKeyCodeReceived → 0
        assert_eq!(keyboard_key_to_vk(InvalidKeyCodeReceived), 0);
    }
}
