# garh-daemon · 核心守护进程

> 最后更新：2026-12-28
> 被控端和控制端跑的同一个程序，读 config.json 切角色

---

## 干啥

被控端和控制端跑的同一个 `garh-daemon.exe`，根据 `config.json` 里的角色配置启动不同流程：

- **被控端（controlled）**：截屏幕 → VP8 编码 → 推视频流给控制端 → 收控制端键鼠指令 → 注入本地
- **控制端（controller）**：收视频流 → 解码显示给 Flutter 界面 → 发键鼠控制指令给被控端

---

## 11 个模块（src/ 下）

| 模块 | 干啥 | 大概行数 |
|---|---|---|
| main.rs | 启动入口 + 读配置 + 切角色 | ~400 |
| capture.rs | 截屏幕（DXGI 桌面复制 + BitBlt 兜底） | 330 |
| encode.rs | VP8 编码 + 降采样 + 码率自适应 | 150 |
| inject.rs | 键鼠注入（PostMessage + SendInput 三通路） | 430 |
| ipc.rs | 命名管道通信（给 Flutter 传帧和指令） | 395 |
| transport.rs | Relay 服务器收发帧 | 800 |
| webrtc_p2p.rs | WebRTC P2P 直连（NAT 穿透后不走中继） | ~1000 |
| rtp_vp8.rs | VP8 RTP 包重组（marker=1 闭环） | ~210 |
| hook.rs | 全局键鼠钩子（监听本地键鼠） | 210 |
| file_transfer.rs | 断点续传文件传输 | 389 |
| clipboard.rs | 剪贴板跨端同步（防回环） | ~150 |

---

## 怎么编译

```
cd backend/garh-daemon
cargo build --release
```

产出：`target/release/garh-daemon.exe`（约 8.7MB）

---

## 怎么跑

冒烟测试两个实例：
- `smoke-controlled/garh-daemon.exe`（被控端）
- `smoke-controller/garh-daemon.exe`（控制端）

配合 `backend/relay/target/release/garh-relay.exe` 中继服务器一起跑。

---

## 关键设计决策

- **VP8 编码**（不是 VP9）：WebRTC MediaEngine 兼容性硬事实，VpxEncoder::new() 始终调 `vpx_codec_vp8_cx()`
- **命名管道**：IPC 用 Windows 命名管道（`\\.\pipe\garh-daemon-main`），不用 stdin/stdout
- **P2P 优先**：WebRTC 打洞成功后走 P2P 直连，不走 Relay 中转（省 95% 带宽）
- **GCC 码率自适应**：controller 发 TWCC feedback → controlled GCC 算目标码率 → 桥接小纸条传给编码端 → 动态调码率
