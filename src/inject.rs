// =====================================================================
// 🎮 键鼠输入注入引擎 —— Day 3 交付
// =====================================================================
// ⚠️ 关键：听 Dart 实测，不信设计文档的 "SendInput 主通路"
//   Dart 端 (input_inject.dart) 已实测验证：
//     - SendInput ABSOLUTE MOVE → RDP + 高 DPI 乱飞（弃用）
//     - SetCursorPos 物理像素直定 → 100% 精准 ✅
//     - SendInput/keybd_event/SendKeys 键盘 → RDP 会话全部返回成功
//       但事件被架空（弃用）
//     - PostMessage WM_CHAR 可打印键 → 精准无重复 ✅
//     - PostMessage WM_KEYDOWN 可打印键 → TSF 输入面板判"按住不放"，
//       记事本无限刷屏至崩溃（禁）
//     - 可打印键：只发 WM_CHAR（一次）
//     - 非可打印键：WM_KEYDOWN/UP + keybd_event 双通路
//     - 鼠标：SetCursorPos + PostMessage + mouse_event 三通路
//
// 核心难点：_resolve_target() 窗口穿透链（40 行微妙逻辑）
// =====================================================================

#![allow(dead_code)]

use std::ffi::c_void;
use std::ptr;

use tracing::{info, warn};

// =====================================================================
// 手写 extern FFI（跟 capture.rs GDI 保持一致风格，稳）
// =====================================================================

#[allow(clippy::upper_case_acronyms)]
type HWND = *mut c_void;

extern "system" {
    // === DPI Awareness ===
    fn SetProcessDpiAwarenessContext(dpi_context: isize) -> i32;

    // === 窗口查找 ===
    fn WindowFromPoint(x: i32, y: i32) -> HWND;
    fn ChildWindowFromPointEx(hwnd: HWND, x: i32, y: i32, flags: u32) -> HWND;
    fn FindWindowExW(hwnd_parent: HWND, hwnd_child_after: HWND, lpsz_class: *const u16, lpsz_window: *const u16) -> HWND;
    fn GetClassNameW(hwnd: HWND, lp_class_name: *mut u16, n_max_count: i32) -> i32;
    fn GetParent(hwnd: HWND) -> HWND;
    fn GetWindowRect(hwnd: HWND, lp_rect: *mut i32) -> i32;
    fn ScreenToClient(hwnd: HWND, lp_point: *mut i32) -> i32;
    fn GetForegroundWindow() -> HWND;
    fn ShowWindow(hwnd: HWND, n_cmd_show: i32) -> i32;

    // === 坐标 ===
    fn GetCursorPos(lp_point: *mut i32) -> i32;
    fn SetCursorPos(x: i32, y: i32) -> i32;
    fn GetSystemMetrics(n_index: i32) -> i32;

    // === 进程信息 ===
    fn GetCurrentProcessId() -> u32;
    fn GetWindowThreadProcessId(hwnd: HWND, lpdw_process_id: *mut u32) -> u32;

    // === 消息 ===
    fn PostMessageW(hwnd: HWND, msg: u32, w_param: usize, l_param: isize) -> i32;

    // === 硬件级注入 ===
    fn mouse_event(dw_flags: u32, dw_data: u32);
    fn keybd_event(b_vk: u8, b_scan: u8, dw_flags: u32, dw_extra_info: *mut c_void);
}

// === 常量 ===
const DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2: isize = -4;
const DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE: isize = -3;
const DPI_AWARENESS_CONTEXT_SYSTEM_AWARE: isize = -2;

const WM_KEYDOWN: u32 = 0x0100;
const WM_KEYUP: u32 = 0x0101;
const WM_CHAR: u32 = 0x0102;
const WM_LBUTTONDOWN: u32 = 0x0201;
const WM_LBUTTONUP: u32 = 0x0202;
const WM_RBUTTONDOWN: u32 = 0x0204;
const WM_RBUTTONUP: u32 = 0x0205;
const WM_MOUSEWHEEL: u32 = 0x020A;

const MOUSEEVENTF_LEFTDOWN: u32 = 0x0002;
const MOUSEEVENTF_LEFTUP: u32 = 0x0004;
const MOUSEEVENTF_RIGHTDOWN: u32 = 0x0008;
const MOUSEEVENTF_RIGHTUP: u32 = 0x0010;
const KEYEVENTF_KEYUP: u32 = 0x0002;

const CWP_SKIPINVISIBLE: u32 = 0x0001;
const CWP_SKIPDISABLED: u32 = 0x0002;
const CWP_SKIPTRANSPARENT: u32 = 0x0004;

// =====================================================================
// 一次性 DPI 初始化（main 启动时调）
// =====================================================================

pub fn init_dpi_awareness() {
    unsafe {
        let ok = SetProcessDpiAwarenessContext(DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2) != 0
            || SetProcessDpiAwarenessContext(DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE) != 0
            || SetProcessDpiAwarenessContext(DPI_AWARENESS_CONTEXT_SYSTEM_AWARE) != 0;
        let w = GetSystemMetrics(0);
        let h = GetSystemMetrics(1);
        info!(
            "[INJECT] DPI awareness init={} · 物理屏幕 {}x{}",
            ok, w, h
        );
    }
}

// =====================================================================
// 静态常量表（比 HashMap 简单快）
// =====================================================================

/// VK → 扫描码（只列常用，缺的 fallback 0）
static SCAN_CODE: &[(u8, u8)] = &[
    (0x41, 0x1E), (0x42, 0x30), (0x43, 0x2E), (0x44, 0x20), (0x45, 0x12),
    (0x46, 0x21), (0x47, 0x22), (0x48, 0x23), (0x49, 0x17), (0x4A, 0x24),
    (0x4B, 0x25), (0x4C, 0x26), (0x4D, 0x32), (0x4E, 0x31), (0x4F, 0x18),
    (0x50, 0x19), (0x51, 0x10), (0x52, 0x13), (0x53, 0x1F), (0x54, 0x14),
    (0x55, 0x16), (0x56, 0x2F), (0x57, 0x11), (0x58, 0x2D), (0x59, 0x15),
    (0x5A, 0x1C),
    (0x0D, 0x1C), (0x09, 0x0F), (0x08, 0x0E), (0x20, 0x39),
    (0x1B, 0x01), (0x11, 0x1D), (0x12, 0x38), (0x14, 0x3A), (0x10, 0x2A),
    // 导航簇
    (0x21, 0x49), (0x22, 0x51), (0x23, 0x4F), (0x24, 0x47),
    (0x25, 0x4B), (0x26, 0x48), (0x27, 0x4D), (0x28, 0x50),
    (0x2D, 0x52), (0x2E, 0x53),
];

static EXTENDED_KEYS: &[u8] = &[
    0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x2D, 0x2E,
];

fn scan_code(vk: u8) -> u8 {
    for &(k, s) in SCAN_CODE {
        if k == vk { return s; }
    }
    if (0x70..=0x7B).contains(&vk) { return 0x3B + (vk - 0x70); }
    0
}

fn is_extended(vk: u8) -> bool {
    EXTENDED_KEYS.contains(&vk)
}

/// VK + Shift → 可打印字符；不可打印返回 None
fn char_for_vk(vk: u8, shift: bool) -> Option<u16> {
    match vk {
        0x0D | 0x09 | 0x20 => Some(vk as u16),
        0x30..=0x39 => {
            if shift {
                // shiftedDigits[0x30-'0']
                let shifted = [')', '!', '@', '#', '$', '%', '^', '&', '*', '('];
                Some(shifted[(vk - 0x30) as usize] as u16)
            } else {
                Some(vk as u16)
            }
        }
        0x41..=0x5A => Some(if shift { vk as u16 } else { vk as u16 + 32 }),
        0x60..=0x69 => Some((vk - 0x30) as u16),
        0x6A => Some('*' as u16),
        0x6B => Some('+' as u16),
        0x6D => Some('-' as u16),
        0x6E => Some('.' as u16),
        0x6F => Some('/' as u16),
        _ => oem_char(vk, shift),
    }
}

fn oem_char(vk: u8, shift: bool) -> Option<u16> {
    match (vk, shift) {
        (0xBA, false) => Some(';' as u16), (0xBA, true) => Some(':' as u16),
        (0xBB, false) => Some('=' as u16), (0xBB, true) => Some('+' as u16),
        (0xBC, false) => Some(',' as u16), (0xBC, true) => Some('<' as u16),
        (0xBD, false) => Some('-' as u16), (0xBD, true) => Some('_' as u16),
        (0xBE, false) => Some('.' as u16), (0xBE, true) => Some('>' as u16),
        (0xBF, false) => Some('/' as u16), (0xBF, true) => Some('?' as u16),
        (0xC0, false) => Some('`' as u16), (0xC0, true) => Some('~' as u16),
        (0xDB, false) => Some('[' as u16), (0xDB, true) => Some('{' as u16),
        (0xDC, false) => Some('\\' as u16), (0xDC, true) => Some('|' as u16),
        (0xDD, false) => Some(']' as u16), (0xDD, true) => Some('}' as u16),
        (0xDE, false) => Some('\'' as u16), (0xDE, true) => Some('"' as u16),
        _ => None,
    }
}

// =====================================================================
// 窗口穿透链（核心难点，从 Dart 40 行逻辑忠实搬）
// =====================================================================

fn get_class_name(hwnd: HWND) -> String {
    if hwnd.is_null() { return String::new(); }
    let mut buf = [0u16; 256];
    let len = unsafe { GetClassNameW(hwnd, buf.as_mut_ptr(), 255) };
    if len <= 0 { return String::new(); }
    String::from_utf16_lossy(&buf[..len as usize]).to_lowercase()
}

fn is_framework(hwnd: HWND) -> bool {
    let cls = get_class_name(hwnd);
    cls.contains("chrome_renderwidget")
        || cls.contains("chrome_widgetwin")
        || cls.contains("flutter_runner")
        || cls.contains("thumbnaildevice")
        || cls.contains("dwm")
        || cls == "bannerclass"
        || cls == "workerw"
        || cls == "progman"
}

fn rect_contains(hwnd: HWND, x: i32, y: i32) -> bool {
    let mut r = [0i32; 4];
    unsafe {
        if GetWindowRect(hwnd, r.as_mut_ptr()) == 0 { return false; }
    }
    x >= r[0] && x < r[2] && y >= r[1] && y < r[3]
}

fn find_editable_at(top_hwnd: HWND, x: i32, y: i32) -> HWND {
    static EDITABLE: &[&str] = &[
        "Edit", "RichEdit20W", "RichEdit20A", "RICHEDIT50W", "RichEditD2DPT", "Scintilla",
    ];
    for &cls in EDITABLE {
        // UTF-16 空结尾
        let mut cls_utf16: Vec<u16> = cls.encode_utf16().collect();
        cls_utf16.push(0);
        let pcls = cls_utf16.as_ptr();

        let mut child: HWND = ptr::null_mut();
        for _ in 0..16 {
            let found = unsafe { FindWindowExW(top_hwnd, child, pcls, ptr::null()) };
            if found.is_null() { break; }
            if rect_contains(found, x, y) { return found; }
            child = found;
        }
    }
    ptr::null_mut()
}

/// 物理坐标 → [顶层hwnd, 最终目标hwnd, 客户区x, 客户区y]
///
/// 1. WindowFromPoint 拿命中窗口
/// 2. 跳过自己进程的窗口（Flutter 全屏覆盖会拿到自己）
/// 3. 跳过框架层（Chrome/Flutter 渲染窗口等）
/// 4. 优先找坐标命中的 Edit/RichEdit 真控件
/// 5. 退化到 ChildWindowFromPointEx 最深子窗口
pub fn resolve_target(phys_x: i32, phys_y: i32) -> (HWND, HWND, i32, i32) {
    let my_pid = unsafe { GetCurrentProcessId() };
    let mut top_hwnd = unsafe { WindowFromPoint(phys_x, phys_y) };
    if top_hwnd.is_null() {
        return (ptr::null_mut(), ptr::null_mut(), phys_x, phys_y);
    }

    // 跳过自己进程
    let mut pid = 0u32;
    while !top_hwnd.is_null() {
        unsafe { GetWindowThreadProcessId(top_hwnd, &mut pid) };
        if pid != my_pid { break; }
        let parent = unsafe { GetParent(top_hwnd) };
        if parent.is_null() || parent == top_hwnd { break; }
        top_hwnd = parent;
    }

    // 跳过框架层
    while is_framework(top_hwnd) {
        let parent = unsafe { GetParent(top_hwnd) };
        if parent.is_null() || parent == top_hwnd { break; }
        top_hwnd = parent;
    }

    let mut target = find_editable_at(top_hwnd, phys_x, phys_y);
    if target.is_null() {
        let flags = CWP_SKIPINVISIBLE | CWP_SKIPDISABLED | CWP_SKIPTRANSPARENT;
        target = unsafe { ChildWindowFromPointEx(top_hwnd, phys_x, phys_y, flags) };
        if target.is_null() || target == top_hwnd || is_framework(target) {
            target = top_hwnd;
        }
    }

    let mut pt = [phys_x, phys_y];
    unsafe { ScreenToClient(target, pt.as_mut_ptr()) };
    let (cx, cy) = (pt[0], pt[1]);

    (top_hwnd, target, cx, cy)
}

pub fn find_target_at_cursor() -> (HWND, HWND, i32, i32) {
    let mut pt = [0i32; 2];
    unsafe { GetCursorPos(pt.as_mut_ptr()) };
    resolve_target(pt[0], pt[1])
}

// =====================================================================
// 对外 API —— SetCursorPos + PostMessage + mouse_event/keybd_event 三通路
// =====================================================================

pub fn screen_w() -> i32 { unsafe { GetSystemMetrics(0) } }
pub fn screen_h() -> i32 { unsafe { GetSystemMetrics(1) } }

/// 读当前物理光标位置
pub fn read_cursor() -> (i32, i32) {
    let mut pt = [0i32; 2];
    unsafe { GetCursorPos(pt.as_mut_ptr()) };
    (pt[0], pt[1])
}

/// MOVE: 65535 归一化 → SetCursorPos 物理像素直定
pub fn inject_mouse_move(dx65535: i32, dy65535: i32) -> bool {
    let sw = screen_w();
    let sh = screen_h();
    let px = ((dx65535.clamp(0, 65535) as f64) * (sw - 1) as f64 / 65535.0) as i32;
    let py = ((dy65535.clamp(0, 65535) as f64) * (sh - 1) as f64 / 65535.0) as i32;
    let ok = unsafe { SetCursorPos(px, py) } != 0;
    if !ok {
        warn!("[INJECT] SetCursorPos({}, {}) 失败", px, py);
    }
    ok
}

fn mk_lparam(lo: i32, hi: i32) -> isize {
    (((hi & 0xFFFF) as isize) << 16) | ((lo & 0xFFFF) as isize)
}

/// CLICK: SetCursorPos + PostMessage 精准窗口 + mouse_event 硬件级
pub fn inject_mouse_click(left: bool, down: bool, dx65535: Option<i32>, dy65535: Option<i32>) -> bool {
    let (phys_x, phys_y) = match (dx65535, dy65535) {
        (Some(dx), Some(dy)) => {
            inject_mouse_move(dx, dy);
            let sw = screen_w();
            let sh = screen_h();
            (
                ((dx.clamp(0, 65535) as f64) * (sw - 1) as f64 / 65535.0) as i32,
                ((dy.clamp(0, 65535) as f64) * (sh - 1) as f64 / 65535.0) as i32,
            )
        }
        _ => read_cursor(),
    };

    let (top, target, cx, cy) = resolve_target(phys_x, phys_y);
    if target.is_null() {
        warn!("[INJECT] CLICK target=0 → 丢弃");
        return false;
    }

    let msg = if left {
        if down { WM_LBUTTONDOWN } else { WM_LBUTTONUP }
    } else {
        if down { WM_RBUTTONDOWN } else { WM_RBUTTONUP }
    };
    let w_param = if left { 0x0001usize } else { 0x0002usize };
    let l_param = mk_lparam(cx, cy);

    let post_ret = unsafe { PostMessageW(target, msg, w_param, l_param) };
    let mut top_ret = 0;
    if !top.is_null() && top != target {
        top_ret = unsafe { PostMessageW(top, msg, w_param, l_param) };
    }

    let mouse_flag = if left {
        if down { MOUSEEVENTF_LEFTDOWN } else { MOUSEEVENTF_LEFTUP }
    } else {
        if down { MOUSEEVENTF_RIGHTDOWN } else { MOUSEEVENTF_RIGHTUP }
    };
    unsafe { mouse_event(mouse_flag, 0) };

    info!(
        "[INJECT] CLICK {} msg=0x{:X} → target=0x{:X} top=0x{:X} cx={} cy={} post_ret={} top_ret={}",
        if left { "L" } else { "R" }, { msg }, target as usize, top as usize, cx, cy, post_ret, top_ret
    );
    true
}

/// KEY: 可打印只发 WM_CHAR；非字符发 WM_KEYDOWN/UP + keybd_event
pub fn inject_key(vk: u8, up: bool, shift: bool) -> bool {
    let sc = scan_code(vk);
    let flags = if up { KEYEVENTF_KEYUP } else { 0 };

    if let Some(ch) = char_for_vk(vk, shift) {
        // 可打印字符
        if up {
            // UP: 只发硬件级 keyup（PostMessage 不发，避免重复）
            unsafe { keybd_event(vk, sc, flags, ptr::null_mut()) };
            return true;
        }
        // DOWN: PostMessage WM_CHAR + keybd_event
        let (_top, target, _cx, _cy) = find_target_at_cursor();
        if target.is_null() {
            unsafe { keybd_event(vk, sc, flags, ptr::null_mut()) };
            return true;
        }
        unsafe { keybd_event(vk, sc, flags, ptr::null_mut()) };
        let ret = unsafe { PostMessageW(target, WM_CHAR, ch as usize, 1) };
        info!("[INJECT] KEY char=0x{:X} WM_CHAR ret={}", ch, ret);
        true
    } else {
        // 非字符键
        let (top, target, _cx, _cy) = find_target_at_cursor();
        unsafe { keybd_event(vk, sc, flags, ptr::null_mut()) };

        if target.is_null() { return true; }

        let l_param_base = (sc as isize) << 16 | if up { 0xC001 } else { 0x0001 };
        let l_param = if is_extended(vk) { l_param_base | 0x01000000 } else { l_param_base };
        let msg = if up { WM_KEYUP } else { WM_KEYDOWN };

        let ret = unsafe { PostMessageW(target, msg, vk as usize, l_param) };
        if !top.is_null() && top != target {
            let _ = unsafe { PostMessageW(top, msg, vk as usize, l_param) };
        }
        info!(
            "[INJECT] KEY vk=0x{:X} sc=0x{:X} msg=0x{:X} ret={}",
            vk, sc, { msg }, ret
        );
        true
    }
}

/// WHEEL: PostMessage WM_MOUSEWHEEL → 光标下的窗口
pub fn inject_wheel(delta: i32) -> bool {
    let (top, target, cx, cy) = find_target_at_cursor();
    if target.is_null() { return false; }
    let w_param = ((delta as isize) << 16) & 0xFFFF0000;
    let l_param = mk_lparam(cx, cy);
    let ret = unsafe { PostMessageW(target, WM_MOUSEWHEEL, w_param as usize, l_param) };
    let _ = if !top.is_null() && top != target {
        unsafe { PostMessageW(top, WM_MOUSEWHEEL, w_param as usize, l_param) }
    } else { 0 };
    info!("[INJECT] WHEEL delta={} ret={}", delta, ret);
    ret != 0
}

pub fn minimize_own_window() {
    let hwnd = unsafe { GetForegroundWindow() };
    if !hwnd.is_null() {
        unsafe { ShowWindow(hwnd, 0) }; // SW_HIDE
    }
}

/// 排障：当前光标 + 目标窗口链 + DPI 状态
pub fn describe_cursor_target() -> String {
    let (cx, cy) = read_cursor();
    let (top, target, tcx, tcy) = find_target_at_cursor();
    format!(
        "cursor=({}, {}) screen={}x{} top=0x{:X}({}) target=0x{:X}({}) client=({}, {})",
        cx, cy,
        screen_w(), screen_h(),
        top as usize, get_class_name(top),
        target as usize, get_class_name(target),
        tcx, tcy,
    )
}
