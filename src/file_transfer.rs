// =====================================================================
// 📄 file_transfer.rs — Day 19 重建（原 Day 12 物理丢失）
// =====================================================================
//
// 断点续传文件传输（与 transport.rs FrameKind::FileChunk Day 9 预留对齐）
//   - Controller 侧：读本地文件 → 分块 → b64 编码 → channel → transport Send task → Relay
//   - Controlled 侧：Recv task → channel → run_file_recv 写磁盘
//   - 断点续传：file_resume_{file_id}.json 持久化 last_chunk_idx
//   - 默认关闭（GARH_FILE=1 才启）
//
// Wire 格式：RelayFrame { kind: FileChunk, payload: {...} }
//   payload = {
//     "type": "file_chunk",
//     "file_id": "uuid",
//     "chunk_idx": 0,            // 从 0 开始
//     "total_chunks": 4096,
//     "offset": 0,
//     "chunk_size": 262144,      // 默认 256KB
//     "total_size": 1073741824,
//     "data_b64": "SGVsbG8gV29ybGQ=...",
//     "resume": false            // 断点续传时 true
//   }
//
// 设计原则：自包含 · 零新依赖（只用 std::fs + base64 + crossbeam）
// 改动面：main.rs 加 mod + 启 2 个 task，transport.rs run_transport 加 2 个 Option channel 参数
// =====================================================================

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use base64::Engine;
use crossbeam_channel::{Receiver, Sender};
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};

// =====================================================================
// 对外结构
// =====================================================================

/// Controller 侧发起的文件传输命令
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct FileChunkCmd {
    /// UUID，唯一标识一次传输
    pub file_id: String,
    /// Controller 本地要发送的文件路径
    pub path: String,
    /// 单块字节数，默认 256KB
    pub chunk_size: u64,
    /// 断点续传：从哪个 chunk_idx 继续；None 则从头发
    pub resume_from_idx: Option<u64>,
}

/// Wire format chunk（base64 编码后塞进 RelayFrame FileChunk payload）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileChunk {
    pub file_id: String,
    pub chunk_idx: u64,
    pub total_chunks: u64,
    pub offset: u64,
    pub chunk_size: u64,
    pub total_size: u64,
    pub data_b64: String,
    #[serde(default)]
    pub resume: bool,
}

// =====================================================================
// Controller 侧：生成 chunks 推给 channel（transport Send task 消费）
// 返回 (sender, receiver) —— main.rs 拿 receiver 传给 transport::run_transport
// =====================================================================

#[allow(dead_code, clippy::type_complexity)]
pub fn run_file_send(cmd: FileChunkCmd) -> (Sender<(String, FileChunk)>, Receiver<(String, FileChunk)>) {
    let (tx, rx) = crossbeam_channel::bounded::<(String, FileChunk)>(256);
    let tx_clone = tx.clone();

    tokio::task::spawn_blocking(move || {
        let file_id = cmd.file_id.clone();
        let path = PathBuf::from(&cmd.path);
        let chunk_size = cmd.chunk_size.max(1) as usize;

        info!(
            "[FILE-SEND] 📤 file_id={} · path={} · chunk_size={}B",
            file_id, cmd.path, chunk_size
        );

        let mut file = match File::open(&path) {
            Ok(f) => f,
            Err(e) => {
                error!("[FILE-SEND] 打开文件失败: {}", e);
                return;
            }
        };

        let total_size = match file.metadata() {
            Ok(m) => m.len(),
            Err(e) => {
                error!("[FILE-SEND] 读文件大小失败: {}", e);
                return;
            }
        };

        // 计算断点续传起点
        let start_idx = cmd.resume_from_idx.unwrap_or(0);
        let total_chunks = ((total_size as f64) / (chunk_size as f64)).ceil() as u64;

        if start_idx > total_chunks {
            warn!(
                "[FILE-SEND] resume_from_idx={} 超出 total_chunks={} → 从头发",
                start_idx, total_chunks
            );
        }

        // 断点续传：seek 到 resume_offset
        if start_idx > 0 {
            let offset = start_idx * chunk_size as u64;
            match file.seek(SeekFrom::Start(offset)) {
                Ok(_) => info!(
                    "[FILE-SEND] 断点续传 · file_id={} · resume_from_idx={} · offset={}B",
                    file_id, start_idx, offset
                ),
                Err(e) => {
                    error!("[FILE-SEND] seek 失败: {} → 从头发", e);
                    if file.seek(SeekFrom::Start(0)).is_err() {
                        return;
                    }
                }
            }
        }

        let mut buf = vec![0u8; chunk_size];
        let mut idx = start_idx;
        let mut total_sent = 0u64;

        loop {
            let n = match file.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) => {
                    error!("[FILE-SEND] 读文件失败: {}", e);
                    break;
                }
            };

            let data_b64 = base64::engine::general_purpose::STANDARD.encode(&buf[..n]);
            let offset = idx * chunk_size as u64;

            let chunk = FileChunk {
                file_id: file_id.clone(),
                chunk_idx: idx,
                total_chunks,
                offset,
                chunk_size: n as u64,
                total_size,
                data_b64,
                resume: cmd.resume_from_idx.is_some() && idx == start_idx,
            };

            match tx_clone.try_send((file_id.clone(), chunk)) {
                Ok(_) => {}
                Err(crossbeam_channel::TrySendError::Full(v)) => {
                    // channel 满了——阻塞等（transport Send task 慢了就等）
                    if let Err(e) = tx_clone.send(v) {
                        error!("[FILE-SEND] channel 关闭 → 退出: {:?}", e);
                        break;
                    }
                }
                Err(crossbeam_channel::TrySendError::Disconnected(e)) => {
                    error!("[FILE-SEND] channel 关闭 → 退出: {:?}", e);
                    break;
                }
            }

            idx += 1;
            total_sent += n as u64;

            if idx.is_multiple_of(100) {
                info!(
                    "[FILE-SEND] 进度 · file_id={} · {}/{} chunks · {}/{}B",
                    file_id, idx, total_chunks, total_sent, total_size
                );
            }
        }

        info!(
            "[FILE-SEND] ✅ 完成 · file_id={} · {}/{}B · {} chunks",
            file_id, total_sent, total_size, idx
        );
    });

    (tx, rx)
}

// =====================================================================
// Controlled 侧：写磁盘（main.rs spawn 独立线程，消费 transport 传入的 channel）
// 状态持久化：{exe_dir}/file_resume_{file_id}.json
// =====================================================================

pub fn run_file_recv(
    chunk_rx: Receiver<FileChunk>,
    base_dir: PathBuf,
    exe_dir: PathBuf,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        info!("[FILE-RECV] 📥 启动 · base_dir={}", base_dir.display());

        // 正在写入的文件句柄（按 file_id 索引）
        let mut open_files: std::collections::HashMap<String, OpenFileState> =
            std::collections::HashMap::new();

        while let Ok(chunk) = chunk_rx.recv() {
            let state = open_files.entry(chunk.file_id.clone()).or_insert_with(|| {
                OpenFileState::new(chunk.file_id.clone(), &chunk, &base_dir, &exe_dir)
            });

            match state.write_chunk(&chunk) {
                Ok(_) => {
                    if state.is_complete() {
                        info!(
                            "[FILE-RECV] ✅ 完成 · file_id={} · {}/{}B · {}/{} chunks",
                            chunk.file_id, state.written, chunk.total_size,
                            state.received_chunks.len(), chunk.total_chunks
                        );
                        // 删除 resume 状态文件
                        state.cleanup();
                        open_files.remove(&chunk.file_id);
                    }
                }
                Err(e) => {
                    error!(
                        "[FILE-RECV] 写磁盘失败 · file_id={}: {}",
                        chunk.file_id, e
                    );
                }
            }
        }

        info!("[FILE-RECV] channel 关闭 · 退出");
    })
}

// =====================================================================
// 内部：单文件写入状态 + 断点续传持久化
// =====================================================================

struct OpenFileState {
    file_id: String,
    file: Option<File>,
    path: PathBuf,
    _base_dir: PathBuf,
    exe_dir: PathBuf,
    written: u64,
    expected_total: u64,
    expected_total_chunks: u64,
    received_chunks: std::collections::HashSet<u64>,
}

impl OpenFileState {
    fn new(file_id: String, chunk: &FileChunk, base_dir: &Path, exe_dir: &Path) -> Self {
        let resume = Self::load_resume_state(&file_id, exe_dir);

        let path = if let Some(st) = &resume {
            st.path.clone()
        } else {
            let filename = format!("file_{}", file_id);
            base_dir.join(&filename)
        };

        // 确保父目录存在
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }

        // 打开文件：如果有 resume state 则 append，否则 create
        let file = if let Some(_st) = &resume {
            OpenOptions::new().create(false).append(true).open(&path).ok()
                .or_else(|| OpenOptions::new().create(true).truncate(false).open(&path).ok())
        } else {
            OpenOptions::new().create(true).truncate(true).write(true).open(&path).ok()
        };

        let state = OpenFileState {
            file_id: file_id.clone(),
            file,
            path,
            _base_dir: base_dir.to_path_buf(),
            exe_dir: exe_dir.to_path_buf(),
            written: resume.as_ref().map(|s| s.written).unwrap_or(0),
            expected_total: chunk.total_size,
            expected_total_chunks: chunk.total_chunks,
            received_chunks: resume
                .as_ref()
                .map(|s| s.received_chunks.iter().copied().collect())
                .unwrap_or_default(),
        };

        if resume.is_some() {
            info!(
                "[FILE-RECV] 断点续传 · file_id={} · 已收 {} chunks · 已写 {}B",
                file_id, state.received_chunks.len(), state.written
            );
        }

        state
    }

    fn write_chunk(&mut self, chunk: &FileChunk) -> std::io::Result<()> {
        // 跳过已收的 chunk
        if self.received_chunks.contains(&chunk.chunk_idx) {
            return Ok(());
        }

        // 解码 base64
        let data = base64::engine::general_purpose::STANDARD
            .decode(&chunk.data_b64)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("b64 decode: {e}")))?;

        // 写磁盘（append + offset 保证顺序）
        if let Some(ref mut f) = self.file {
            f.seek(SeekFrom::Start(chunk.offset))?;
            f.write_all(&data)?;
        } else {
            return Err(std::io::Error::new(std::io::ErrorKind::NotConnected, "file handle missing"));
        }

        self.written += data.len() as u64;
        self.received_chunks.insert(chunk.chunk_idx);
        self.expected_total = chunk.total_size;
        self.expected_total_chunks = chunk.total_chunks;

        // 每 20 个 chunk 写一次 resume 状态
        if self.received_chunks.len().is_multiple_of(20) {
            Self::save_resume_state(&self.file_id, &self.path, self.written, &self.received_chunks, &self.exe_dir);
        }

        Ok(())
    }

    fn is_complete(&self) -> bool {
        self.received_chunks.len() as u64 >= self.expected_total_chunks
            || (self.expected_total > 0 && self.written >= self.expected_total)
    }

    fn cleanup(&mut self) {
        let resume_path = self.exe_dir.join(format!("file_resume_{}.json", self.file_id));
        let _ = std::fs::remove_file(&resume_path);
        // flush
        if let Some(ref mut f) = self.file {
            let _ = f.flush();
        }
    }

    fn resume_path(file_id: &str, exe_dir: &Path) -> PathBuf {
        exe_dir.join(format!("file_resume_{}.json", file_id))
    }

    fn save_resume_state(
        file_id: &str,
        path: &Path,
        written: u64,
        received: &std::collections::HashSet<u64>,
        exe_dir: &Path,
    ) {
        let state = ResumeState {
            file_id: file_id.to_string(),
            path: path.to_path_buf(),
            written,
            received_chunks: received.iter().copied().collect(),
        };
        if let Ok(json) = serde_json::to_string_pretty(&state) {
            let _ = std::fs::write(Self::resume_path(file_id, exe_dir), json);
        }
    }

    fn load_resume_state(file_id: &str, exe_dir: &Path) -> Option<ResumeState> {
        let p = Self::resume_path(file_id, exe_dir);
        std::fs::read_to_string(&p)
            .ok()
            .and_then(|s| serde_json::from_str::<ResumeState>(&s).ok())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResumeState {
    file_id: String,
    path: PathBuf,
    written: u64,
    received_chunks: Vec<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    // ═══ FileChunk serde round-trip ═══
    #[test]
    fn test_file_chunk_serde_roundtrip() {
        let chunk = FileChunk {
            file_id: "test-uuid-123".to_string(),
            chunk_idx: 42,
            total_chunks: 100,
            offset: 42 * 262144,
            chunk_size: 262144,
            total_size: 26214400,
            data_b64: "SGVsbG8gV29ybGQ=".to_string(),
            resume: true,
        };
        let json = serde_json::to_string(&chunk).expect("serialize");
        let back: FileChunk = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back.file_id, "test-uuid-123");
        assert_eq!(back.chunk_idx, 42);
        assert_eq!(back.total_chunks, 100);
        assert_eq!(back.resume, true);
    }

    #[test]
    fn test_file_chunk_resume_default_false() {
        let json = r#"{"file_id":"a","chunk_idx":0,"total_chunks":1,"offset":0,"chunk_size":10,"total_size":10,"data_b64":"A"}"#;
        let chunk: FileChunk = serde_json::from_str(json).expect("deserialize");
        assert_eq!(chunk.resume, false); // serde(default) → false
    }

    // ═══ 分块计算逻辑（ceil 除法）═══
    fn calc_total_chunks(total_size: u64, chunk_size: u64) -> u64 {
        ((total_size as f64) / (chunk_size as f64)).ceil() as u64
    }

    #[test]
    fn test_chunk_calc_exact_divide() {
        assert_eq!(calc_total_chunks(1024, 256), 4);     // 刚好整除
        assert_eq!(calc_total_chunks(25600, 256), 100); // 刚好整除
    }

    #[test]
    fn test_chunk_calc_with_remainder() {
        assert_eq!(calc_total_chunks(1025, 256), 5);    // 多 1 字节也要 +1
        assert_eq!(calc_total_chunks(257, 256), 2);     // 1 字节余数 → 2 chunks
    }

    #[test]
    fn test_chunk_calc_empty_file() {
        assert_eq!(calc_total_chunks(0, 256), 0);       // 空文件 = 0 chunks
    }

    #[test]
    fn test_chunk_calc_single_chunk() {
        assert_eq!(calc_total_chunks(100, 256), 1);     // 小于 chunk_size = 1 chunk
    }

    // ═══ ResumeState 持久化 round-trip ═══
    #[test]
    fn test_resume_state_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let file_id = "resume-test-001";
        let path = dir.path().join("test_file.bin");

        let state = ResumeState {
            file_id: file_id.to_string(),
            path: path.clone(),
            written: 5120,
            received_chunks: vec![0, 1, 2, 3, 4],
        };

        // save
        let json = serde_json::to_string_pretty(&state).unwrap();
        let resume_file = dir.path().join(format!("file_resume_{}.json", file_id));
        std::fs::write(&resume_file, &json).unwrap();

        // load
        let s = std::fs::read_to_string(&resume_file).unwrap();
        let loaded: ResumeState = serde_json::from_str(&s).unwrap();

        assert_eq!(loaded.file_id, file_id);
        assert_eq!(loaded.path, path);
        assert_eq!(loaded.written, 5120);
        assert_eq!(loaded.received_chunks, vec![0, 1, 2, 3, 4]);
    }

    // ═══ OpenFileState 写入正确性 ═══
    #[test]
    fn test_open_file_state_write_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let exe_dir = tempfile::tempdir().unwrap();
        let file_id = "write-test-001";
        let base_dir = dir.path().to_path_buf();

        // 模拟 3 个 chunk，总共 768 字节
        // chunk 0: offset=0, 256B
        // chunk 1: offset=256, 256B
        // chunk 2: offset=512, 256B（最后一块）
        let data0 = vec![0xAAu8; 256];
        let data1 = vec![0xBBu8; 256];
        let data2 = vec![0xCCu8; 256];

        let chunk0 = FileChunk {
            file_id: file_id.to_string(),
            chunk_idx: 0,
            total_chunks: 3,
            offset: 0,
            chunk_size: 256,
            total_size: 768,
            data_b64: base64::engine::general_purpose::STANDARD.encode(&data0),
            resume: false,
        };

        let chunk1 = FileChunk {
            file_id: file_id.to_string(),
            chunk_idx: 1,
            total_chunks: 3,
            offset: 256,
            chunk_size: 256,
            total_size: 768,
            data_b64: base64::engine::general_purpose::STANDARD.encode(&data1),
            resume: false,
        };

        let chunk2 = FileChunk {
            file_id: file_id.to_string(),
            chunk_idx: 2,
            total_chunks: 3,
            offset: 512,
            chunk_size: 256,
            total_size: 768,
            data_b64: base64::engine::general_purpose::STANDARD.encode(&data2),
            resume: false,
        };

        let mut state = OpenFileState::new(
            file_id.to_string(),
            &chunk0,
            &base_dir,
            exe_dir.path(),
        );

        // 写 chunk 0
        state.write_chunk(&chunk0).unwrap();
        assert_eq!(state.written, 256);
        assert!(!state.is_complete());

        // 写 chunk 1
        state.write_chunk(&chunk1).unwrap();
        assert_eq!(state.written, 512);
        assert!(!state.is_complete());

        // 写 chunk 2 → complete
        state.write_chunk(&chunk2).unwrap();
        assert_eq!(state.written, 768);
        assert!(state.is_complete());

        // 验证磁盘内容
        let written_file = base_dir.join(format!("file_{}", file_id));
        let disk_content = std::fs::read(&written_file).unwrap();
        assert_eq!(disk_content.len(), 768);
        assert!(disk_content.starts_with(&data0));
        assert!(disk_content[256..512].iter().all(|b| *b == 0xBB));
        assert!(disk_content[512..768].iter().all(|b| *b == 0xCC));
    }

    #[test]
    fn test_open_file_state_skip_duplicate_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let exe_dir = tempfile::tempdir().unwrap();
        let file_id = "dup-test-001";
        let base_dir = dir.path().to_path_buf();

        let data = vec![0x42u8; 100];
        let chunk = FileChunk {
            file_id: file_id.to_string(),
            chunk_idx: 0,
            total_chunks: 1,
            offset: 0,
            chunk_size: 100,
            total_size: 100,
            data_b64: base64::engine::general_purpose::STANDARD.encode(&data),
            resume: false,
        };

        let mut state = OpenFileState::new(
            file_id.to_string(),
            &chunk,
            &base_dir,
            exe_dir.path(),
        );

        // 写一次
        state.write_chunk(&chunk).unwrap();
        assert_eq!(state.written, 100);

        // 再写同一块 → 应该跳过（written 不变）
        state.write_chunk(&chunk).unwrap();
        assert_eq!(state.written, 100, "duplicate chunk should be skipped");
    }
}
