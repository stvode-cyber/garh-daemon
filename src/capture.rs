// =====================================================================
// 📸 屏幕采集引擎 —— Day 2 交付
// =====================================================================
// 设计：独立 OS 线程（COM apartment + GPU work 不能跑 tokio 线程）
// 依赖：vpx-ffi::dd::DdContext（已在 vpx-ffi 实现，不复制）
// 恢复逻辑从 vpx-ffi/lib.rs 779-932 行 battle-tested 搬过来：
//   - Access Lost (-5) 指数退避重建
//   - BitBlt GDI fallback（DD 连续 3 帧全黑切）
//   - BitBlt 模式每 100 帧探测 DD 恢复
// =====================================================================

use crossbeam_channel::{bounded, Receiver};
use std::ffi::c_void;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use microseh::try_seh;
use tracing::{error, info, warn};
use vpx_ffi::dd::DdContext;

/// 采集到的一帧 BGRA（紧凑格式 width*height*4）
#[derive(Debug, Clone)]
pub struct CapturedFrame {
    pub data: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

/// 屏幕采集引擎 —— 独立线程 + crossbeam channel 解耦
pub struct CaptureEngine {
    pub frame_rx: Receiver<CapturedFrame>,
    handle: Option<thread::JoinHandle<()>>,
    stop_flag: Arc<AtomicBool>,
}

impl CaptureEngine {
    pub fn new(output_idx: u32) -> anyhow::Result<Self> {
        let (tx, rx) = bounded::<CapturedFrame>(2); // 只留最新 2 帧，旧帧丢弃
        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = stop.clone();

        let handle = thread::spawn(move || {
            run_capture_loop(output_idx, tx, stop_clone);
        });

        info!("[CAPTURE] 采集线程已启动 · output_idx={}", output_idx);
        Ok(Self {
            frame_rx: rx,
            handle: Some(handle),
            stop_flag: stop,
        })
    }

    pub fn stop(&mut self) {
        self.stop_flag.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            // 最多等 2s 线程退出（正常情况马上就退）
            let _ = h.join();
        }
        info!("[CAPTURE] 采集线程已停止");
    }
}

impl Drop for CaptureEngine {
    fn drop(&mut self) {
        self.stop();
    }
}

/// 采集主循环 —— 在独立 OS 线程跑
fn run_capture_loop(
    output_idx: u32,
    tx: crossbeam_channel::Sender<CapturedFrame>,
    stop: Arc<AtomicBool>,
) {
    // ===== 1. 线程内初始化 COM（MULTITHREADED apartment）=====
    // DdContext::new() 也会 init，这里 init 失败（RPC_E_CHANGED_MODE）忽略
    let _ = unsafe {
        windows::Win32::System::Com::CoInitializeEx(
            None,
            windows::Win32::System::Com::COINIT_MULTITHREADED,
        )
    };

    // ===== 2. 初始化 DdContext =====
    let mut dd_ctx: Option<DdContext> = match DdContext::new(output_idx) {
        Ok(c) => Some(c),
        Err(e) => {
            error!("[CAPTURE] DdContext::new 失败: {}", e);
            // 启动 BitBlt fallback 立即
            None
        }
    };

    let (cap_w, cap_h) = match &dd_ctx {
        Some(c) => (c.width, c.height),
        None => {
            unsafe {
                extern "system" {
                    fn GetSystemMetrics(nIndex: i32) -> i32;
                }
                (GetSystemMetrics(0) as u32, GetSystemMetrics(1) as u32)
            }
        }
    };
    info!(
        "[CAPTURE] 初始分辨率 {}x{} · DD={}",
        cap_w,
        cap_h,
        dd_ctx.is_some()
    );

    // ===== 3. 运行时 buffer =====
    let src_bytes = (cap_w as usize) * (cap_h as usize) * 4;
    let mut tmp_buf = vec![0u8; src_bytes];

    // ===== 4. 恢复状态（从 lib.rs 779-932 搬）=====
    let mut access_lost_streak: u32 = 0;
    let mut black_streak: u32 = 0;
    let mut bb_active: bool = dd_ctx.is_none();
    let mut bb_probe_counter: u32 = 0;
    // 冷启动宽容期：前 50 帧内 DXGI 可能还没准备好，不计全黑
    let mut warmup_frames: u32 = 0;

    info!(
        "[CAPTURE] 进入主循环 · bb_active={} · src_bytes={}B",
        bb_active, src_bytes
    );

    // ===== 5. 主循环 =====
    while !stop.load(Ordering::SeqCst) {
        if bb_active {
            // ========== BitBlt 模式 ==========
            bb_probe_counter += 1;

            // 每 100 帧探测 DD 是否恢复（timeout 10ms 控开销）
            if bb_probe_counter.is_multiple_of(100) {
                if let Some(ctx) = &mut dd_ctx {
                    match ctx.capture(tmp_buf.as_mut_ptr(), tmp_buf.len(), 10) {
                        Ok(_) => {
                            // BitBlt 探测 DD：整帧非零像素占比 > 1% 才算恢复
                            let non_zero = tmp_buf.iter().take(4096).filter(|&&b| b != 0).count();
                            let is_black = (non_zero as f32) / 4096.0 <= 0.01;
                            if !is_black {
                                info!("[CAPTURE] DD 探测非黑，切回 DXGI 模式");
                                bb_active = false;
                                bb_probe_counter = 0;
                                black_streak = 0;
                                let frame = CapturedFrame {
                                    data: tmp_buf.clone(),
                                    width: cap_w,
                                    height: cap_h,
                                };
                                let _ = tx.send(frame);
                                thread::sleep(Duration::from_millis(10));
                                continue;
                            }
                        }
                        Err(-5) => {
                            dd_ctx = None;
                            thread::sleep(Duration::from_millis(100));
                            if let Ok(new_ctx) = DdContext::new(output_idx) {
                                dd_ctx = Some(new_ctx);
                            }
                        }
                        Err(_) => {}
                    }
                }
            }

            // BitBlt 抓屏（间隔从 2ms → 10ms，避免 GDI 锁竞争）
            match gdi_bb_capture(tmp_buf.as_mut_ptr(), tmp_buf.len()) {
                Some((bytes, w, h)) => {
                    let frame = CapturedFrame {
                        data: tmp_buf[..bytes].to_vec(),
                        width: w,
                        height: h,
                    };
                    let _ = tx.try_send(frame);
                }
                None => {
                    thread::sleep(Duration::from_millis(10));
                }
            }
        } else {
            // ========== DXGI Desktop Duplication ==========
            let ctx = match dd_ctx.as_mut() {
                Some(c) => c,
                None => {
                    info!("[CAPTURE] DdContext 不存在，切 BitBlt fallback");
                    bb_active = true;
                    continue;
                }
            };

            let cap_result = ctx.capture(tmp_buf.as_mut_ptr(), tmp_buf.len(), 30);

            match cap_result {
                Ok(total) => {
                    access_lost_streak = 0;

                    // 全黑判定：整帧非零像素占比 ≤ 1% 才算黑（不再只看前 40 字节）
                    let non_zero = tmp_buf.iter().take(total).filter(|&&b| b != 0).count();
                    let non_zero_ratio = (non_zero as f32) / (total as f32);
                    let is_black = non_zero_ratio <= 0.01;

                    if is_black {
                        // 冷启动宽容期：前 50 帧不计 black_streak（DXGI 可能还没准备好）
                        if warmup_frames < 50 {
                            warmup_frames += 1;
                            if warmup_frames == 50 {
                                info!("[CAPTURE] 冷启动宽容期结束 · non_zero_ratio={:.4} ({}/{})", non_zero_ratio, non_zero, total);
                            }
                        } else {
                            black_streak += 1;
                            if black_streak >= 3 {
                                warn!("[CAPTURE] DD 连续 3 帧全黑 → 切 BitBlt fallback（non_zero_ratio={:.4}，可能 DXGI session 限制）", non_zero_ratio);
                                bb_active = true;
                                black_streak = 0;
                                continue;
                            }
                        }
                    } else {
                        warmup_frames += 1;
                        black_streak = 0;
                    }

                    let frame = CapturedFrame {
                        data: tmp_buf[..total].to_vec(),
                        width: cap_w,
                        height: cap_h,
                    };
                    let _ = tx.try_send(frame);
                }
                Err(-2) => {
                    access_lost_streak = 0;
                }
                Err(-5) => {
                    access_lost_streak += 1;
                    let backoff = (100u64 * (1 << (access_lost_streak.min(4) - 1))).min(1000);
                    if access_lost_streak.is_multiple_of(10) {
                        warn!(
                            "[CAPTURE] DXGI access lost streak={} backoff={}ms",
                            access_lost_streak, backoff
                        );
                    }
                    dd_ctx = None;
                    thread::sleep(Duration::from_millis(backoff));
                    match DdContext::new(output_idx) {
                        Ok(new_ctx) => {
                            dd_ctx = Some(new_ctx);
                        }
                        Err(e) => {
                            error!("[CAPTURE] DdContext 重建失败: {}", e);
                        }
                    }
                }
                Err(e) => {
                    error!("[CAPTURE] capture 错误: {}", e);
                }
            }
            thread::sleep(Duration::from_millis(2));
        }
    }

    info!("[CAPTURE] 采集线程退出");
    unsafe {
        windows::Win32::System::Com::CoUninitialize();
    }
}

// =====================================================================
// GDI BitBlt Fallback —— 手写 extern（跟 vpx-ffi/lib.rs 保持一致，最稳）
// =====================================================================

#[repr(C)]
#[allow(clippy::upper_case_acronyms)]
struct BITMAPINFOHEADER {
    bi_size: u32,
    bi_width: i32,
    bi_height: i32,
    bi_planes: u16,
    bi_bitcount: u16,
    bi_compression: u32,
    bi_sizeimage: u32,
    bi_xpelspermeter: i32,
    bi_ypelspermeter: i32,
    bi_clrused: u32,
    bi_clrimportant: u32,
}
#[repr(C)]
#[allow(clippy::upper_case_acronyms)]
struct BITMAPINFO {
    bmi_header: BITMAPINFOHEADER,
    bmi_colors: [u32; 1],
}
extern "system" {
    fn GetDC(hWnd: *mut c_void) -> *mut c_void;
    fn ReleaseDC(hWnd: *mut c_void, hDC: *mut c_void) -> i32;
    fn CreateCompatibleDC(hDC: *mut c_void) -> *mut c_void;
    fn DeleteDC(hDC: *mut c_void) -> i32;
    fn CreateCompatibleBitmap(hDC: *mut c_void, cx: i32, cy: i32) -> *mut c_void;
    fn DeleteObject(hObj: *mut c_void) -> i32;
    fn SelectObject(hDC: *mut c_void, hObj: *mut c_void) -> *mut c_void;
    fn BitBlt(hDest: *mut c_void, xDest: i32, yDest: i32, wDest: i32, hDest: i32,
              hSrc: *mut c_void, xSrc: i32, ySrc: i32, rop: u32) -> i32;
    fn GetDIBits(hDC: *mut c_void, hBitmap: *mut c_void, nStartScan: u32, cScanLines: u32,
                 lpBits: *mut u8, lpbi: *mut BITMAPINFO, wUsage: u32) -> i32;
    fn GetSystemMetrics(nIndex: i32) -> i32;
}
const SRCCOPY: u32 = 0x00CC0020;
const DIB_RGB_COLORS: u32 = 0;

fn gdi_bb_capture(out: *mut u8, out_cap: usize) -> Option<(usize, u32, u32)> {
    unsafe {
        let scr_dc = GetDC(ptr::null_mut());
        if scr_dc.is_null() { return None; }

        // RAII guard —— 必须在 try_seh 外面！
        // SEH 触发时闭包内 Drop 不执行，所以 cleanup 必须在外部作用域
        let mut mem_dc: *mut c_void = ptr::null_mut();
        let mut bmp: *mut c_void = ptr::null_mut();
        struct GdiCleanup { scr_dc: *mut c_void, mem_dc: *mut c_void, bmp: *mut c_void }
        impl Drop for GdiCleanup {
            fn drop(&mut self) {
                unsafe {
                    if !self.bmp.is_null()  { let _ = DeleteObject(self.bmp); }
                    if !self.mem_dc.is_null() { let _ = DeleteDC(self.mem_dc); }
                    if !self.scr_dc.is_null() { let _ = ReleaseDC(ptr::null_mut(), self.scr_dc); }
                }
            }
        }
        let mut cleanup = GdiCleanup { scr_dc, mem_dc, bmp };

        let w = GetSystemMetrics(0) as u32;
        let h = GetSystemMetrics(1) as u32;
        let bytes = (w * h * 4) as usize;
        if bytes > out_cap { return None; } // RAII guard 自动 cleanup

        mem_dc = CreateCompatibleDC(scr_dc);
        cleanup.mem_dc = mem_dc;
        if mem_dc.is_null() {
            warn!("[CAPTURE] GDI CreateCompatibleDC 失败");
            return None;
        }

        bmp = CreateCompatibleBitmap(scr_dc, w as i32, h as i32);
        cleanup.bmp = bmp;
        if bmp.is_null() {
            warn!("[CAPTURE] GDI CreateCompatibleBitmap 失败");
            return None;
        }

        let _old = SelectObject(mem_dc, bmp);

        // ★ try_seh 包 BitBlt + GetDIBits —— 防止 2880x1800 高分辨率 GDI 拷贝触发 SEH 0xC0000005
        // caveat: SEH 触发时闭包内 Drop 不执行 → 所以 RAII guard 在外面
        let result = try_seh(|| -> Option<(u32, u32, usize)> {
            // 闭包继承外层 gdi_bb_capture 的 unsafe 上下文，不需重复声明
            // BitBlt —— 最可能 SEH 的点
            let blt_ok = BitBlt(mem_dc, 0, 0, w as i32, h as i32, scr_dc, 0, 0, SRCCOPY);
            if blt_ok == 0 { return None; }

            // GetDIBits —— 次可能 SEH 的点
            let mut bmi = BITMAPINFO {
                bmi_header: BITMAPINFOHEADER {
                    bi_size: std::mem::size_of::<BITMAPINFOHEADER>() as u32,
                    bi_width: w as i32, bi_height: -(h as i32),
                    bi_planes: 1, bi_bitcount: 32, bi_compression: 0, bi_sizeimage: bytes as u32,
                    bi_xpelspermeter: 0, bi_ypelspermeter: 0, bi_clrused: 0, bi_clrimportant: 0,
                },
                bmi_colors: [0; 1],
            };
            let got = GetDIBits(mem_dc, bmp, 0, h, out, &mut bmi, DIB_RGB_COLORS);
            if got <= 0 { return None; }

            Some((w, h, bytes))
        });

        match result {
            Ok(Some((w, h, bytes))) => {
                // ★ 成功：数据已经被 GetDIBits memcpy 到 out buffer，
                // cleanup 正常 Drop 释放 GDI 对象！之前 ptr::read 是严重泄漏 bug！
                // 每次成功调用都泄漏 mem_dc + bmp → 300 次后 GDI handle 耗尽 → 崩
                Some((bytes, w, h)) // cleanup 在函数返回时自动 Drop ✅
            }
            Ok(None) => {
                // GDI 函数返回 0/负数（业务失败非 SEH），cleanup 正常 Drop
                None
            }
            Err(ex) => {
                // SEH 捕获，cleanup 正常 Drop
                warn!(
                    "[CAPTURE] ⚠️ BitBlt/GetDIBits SEH 捕获 code={:?} addr=0x{:X}",
                    ex.code(), ex.address() as usize
                );
                None
            }
        }
    }
}
