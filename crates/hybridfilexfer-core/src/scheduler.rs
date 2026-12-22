use std::collections::VecDeque;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Condvar, Mutex};

use crate::sys_io::{file_mode, file_mtime_ms};

pub const MIN_CHUNK_SIZE: u64 = 256 * 1024;
pub const MAX_CHUNK_SIZE: u64 = 16 * 1024 * 1024;
pub const DEFAULT_SMALL_FILE_THRESHOLD: u64 = 256 * 1024;
pub const DEFAULT_SMALL_PACK_TARGET: u64 = 2 * 1024 * 1024;
pub const DEFAULT_DIR_BATCH_SIZE: usize = 256;

#[derive(Debug, Clone)]
pub struct FileMetaJob {
    pub file_id: u32,
    pub abs_path: PathBuf,
    pub rel_path: String,
    pub size: u64,
    pub mtime_ms: i64,
    pub mode: u32,
}

#[derive(Debug, Clone)]
pub struct DirMetaJob {
    pub rel_path: String,
    pub mtime_ms: i64,
    pub mode: u32,
}

#[derive(Debug, Clone)]
pub struct SmallFileJob {
    pub abs_path: PathBuf,
    pub rel_path: String,
    pub size: u64,
    pub mtime_ms: i64,
    pub mode: u32,
}

#[derive(Debug, Clone)]
pub struct ChunkJob {
    pub meta: FileMetaJob,
    pub offset: u64,
    pub len: u32,
    pub is_last_chunk: bool,
}

#[derive(Debug, Clone)]
pub enum WorkItem {
    DirBatch(Vec<DirMetaJob>),
    EmptyFile(FileMetaJob),
    SmallPack(Vec<SmallFileJob>),
    DataChunk(ChunkJob),
}

struct ActiveLargeFile {
    meta: FileMetaJob,
    next_offset: u64,
}

struct QueueState {
    dirs: VecDeque<DirMetaJob>,
    empty_files: VecDeque<FileMetaJob>,
    small_files: VecDeque<SmallFileJob>,
    large_files: VecDeque<ActiveLargeFile>,
    remaining_large_bytes: u64,
    walk_done: bool,
    walk_error: Option<String>,
    aborted: bool,
    next_file_id: u32,
    num_channels: usize,
    small_file_threshold: u64,
    small_pack_target: u64,
}

pub struct WorkQueue {
    inner: Mutex<QueueState>,
    cv: Condvar,
}

impl WorkQueue {
    pub fn new(num_channels: usize) -> Self {
        Self {
            inner: Mutex::new(QueueState {
                dirs: VecDeque::new(),
                empty_files: VecDeque::new(),
                small_files: VecDeque::new(),
                large_files: VecDeque::new(),
                remaining_large_bytes: 0,
                walk_done: false,
                walk_error: None,
                aborted: false,
                next_file_id: 1,
                num_channels: num_channels.max(1),
                small_file_threshold: DEFAULT_SMALL_FILE_THRESHOLD,
                small_pack_target: DEFAULT_SMALL_PACK_TARGET,
            }),
            cv: Condvar::new(),
        }
    }

    pub fn push_dir(&self, rel_path: String, mtime_ms: i64, mode: u32) {
        let mut st = self.inner.lock().unwrap();
        if st.aborted {
            return;
        }
        st.dirs.push_back(DirMetaJob {
            rel_path,
            mtime_ms,
            mode,
        });
        if st.dirs.len() >= DEFAULT_DIR_BATCH_SIZE {
            self.cv.notify_all();
        }
    }

    pub fn push_file(&self, abs_path: PathBuf, rel_path: String, size: u64, mtime_ms: i64, mode: u32) {
        let mut st = self.inner.lock().unwrap();
        if st.aborted {
            return;
        }
        if size == 0 {
            let file_id = st.next_file_id;
            st.next_file_id += 1;
            st.empty_files.push_back(FileMetaJob {
                file_id,
                abs_path,
                rel_path,
                size: 0,
                mtime_ms,
                mode,
            });
            self.cv.notify_one();
        } else if size <= st.small_file_threshold {
            st.small_files.push_back(SmallFileJob {
                abs_path,
                rel_path,
                size,
                mtime_ms,
                mode,
            });
            self.cv.notify_one();
        } else {
            let file_id = st.next_file_id;
            st.next_file_id += 1;
            st.remaining_large_bytes = st.remaining_large_bytes.saturating_add(size);
            st.large_files.push_back(ActiveLargeFile {
                meta: FileMetaJob {
                    file_id,
                    abs_path,
                    rel_path,
                    size,
                    mtime_ms,
                    mode,
                },
                next_offset: 0,
            });
            self.cv.notify_all();
        }
    }

    pub fn finish_walk(&self, error: Option<String>) {
        let mut st = self.inner.lock().unwrap();
        st.walk_done = true;
        if error.is_some() {
            st.walk_error = error;
        }
        self.cv.notify_all();
    }

    pub fn abort(&self) {
        let mut st = self.inner.lock().unwrap();
        st.aborted = true;
        self.cv.notify_all();
    }

    pub fn walk_error(&self) -> Option<String> {
        self.inner.lock().unwrap().walk_error.clone()
    }

    /// Adaptive chunk size: targets ~150ms per chunk for channel `ema_bps`,
    /// clamped to [256KB, 16MB], shrinking near the end so slow and fast tracks finish together.
    #[inline]
    pub fn compute_chunk_size(ema_bps: u64, remaining_total: u64, num_channels: usize) -> u64 {
        let target = if ema_bps == 0 {
            1024 * 1024
        } else {
            // 150ms worth of link bandwidth, rounded up to 64KB alignment.
            let raw = (ema_bps as u128 * 150 / 1000) as u64;
            ((raw + 65535) & !65535).clamp(MIN_CHUNK_SIZE, MAX_CHUNK_SIZE)
        };
        if num_channels > 1 && remaining_total > 0 {
            let fair_tail = (remaining_total / num_channels as u64).max(MIN_CHUNK_SIZE);
            target.min(fair_tail).max(MIN_CHUNK_SIZE)
        } else {
            target
        }
    }

    pub fn next_work(&self, ema_bps: u64) -> Option<WorkItem> {
        let mut st = self.inner.lock().unwrap();
        loop {
            if st.aborted {
                return None;
            }

            // 1. Prioritize directories so receivers create hierarchy early.
            if !st.dirs.is_empty() && (st.dirs.len() >= DEFAULT_DIR_BATCH_SIZE || st.walk_done || st.large_files.is_empty()) {
                let take = st.dirs.len().min(DEFAULT_DIR_BATCH_SIZE);
                let batch: Vec<_> = st.dirs.drain(..take).collect();
                return Some(WorkItem::DirBatch(batch));
            }

            // 2. Drain empty files immediately (zero payload).
            if let Some(empty) = st.empty_files.pop_front() {
                return Some(WorkItem::EmptyFile(empty));
            }

            // 3. Pull a dynamic slice of a large file for zero-copy sendfile streaming.
            if !st.large_files.is_empty() {
                let chunk_sz = Self::compute_chunk_size(
                    ema_bps,
                    st.remaining_large_bytes,
                    st.num_channels,
                );
                let mut front = st.large_files.pop_front().unwrap();
                let remaining_in_file = front.meta.size - front.next_offset;
                let len = remaining_in_file.min(chunk_sz);
                let offset = front.next_offset;
                front.next_offset += len;
                st.remaining_large_bytes = st.remaining_large_bytes.saturating_sub(len);
                let is_last_chunk = front.next_offset >= front.meta.size;
                let meta = front.meta.clone();
                if !is_last_chunk {
                    // Put back at front for contiguous multi-track chunk numbering,
                    // while all channels share the same file_id concurrently.
                    st.large_files.push_front(front);
                }
                return Some(WorkItem::DataChunk(ChunkJob {
                    meta,
                    offset,
                    len: len as u32,
                    is_last_chunk,
                }));
            }

            // 4. Pack small files into a single SMALL_PACK batch to crush syscall overhead.
            if !st.small_files.is_empty() {
                let target = st.small_pack_target;
                let mut pack = Vec::new();
                let mut acc = 0u64;
                while let Some(sf) = st.small_files.front() {
                    if !pack.is_empty() && acc + sf.size > target {
                        break;
                    }
                    acc += sf.size;
                    pack.push(st.small_files.pop_front().unwrap());
                    if acc >= target || pack.len() >= 512 {
                        break;
                    }
                }
                return Some(WorkItem::SmallPack(pack));
            }

            if !st.dirs.is_empty() {
                let take = st.dirs.len().min(DEFAULT_DIR_BATCH_SIZE);
                let batch: Vec<_> = st.dirs.drain(..take).collect();
                return Some(WorkItem::DirBatch(batch));
            }

            if st.walk_done {
                return None;
            }

            st = self.cv.wait(st).unwrap();
        }
    }
}

/// Lazily walks `sources` relative to `base_dir` (or using each source's file name when `base_dir` is None).
pub fn walk_sources(queue: &WorkQueue, sources: &[PathBuf]) {
    for src in sources {
        let meta = match fs::symlink_metadata(src) {
            Ok(m) => m,
            Err(e) => {
                queue.finish_walk(Some(format!("stat {}: {e}", src.display())));
                return;
            }
        };
        // Skip symlinks to avoid cycles and escaping root.
        if meta.file_type().is_symlink() {
            continue;
        }
        let name = match src.file_name() {
            Some(n) => n.to_string_lossy().into_owned(),
            None => continue,
        };
        if meta.is_dir() {
            queue.push_dir(name.clone(), file_mtime_ms(&meta), file_mode(&meta));
            if let Err(e) = walk_dir_recursive(queue, src, &name) {
                queue.finish_walk(Some(format!("walk {}: {e}", src.display())));
                return;
            }
        } else if meta.is_file() {
            queue.push_file(
                src.clone(),
                name,
                meta.len(),
                file_mtime_ms(&meta),
                file_mode(&meta),
            );
        }
    }
    queue.finish_walk(None);
}

fn walk_dir_recursive(queue: &WorkQueue, dir: &Path, rel_prefix: &str) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let ft = entry.file_type()?;
        if ft.is_symlink() {
            continue;
        }
        let name = entry.file_name();
        let rel = format!("{rel_prefix}/{}", name.to_string_lossy());
        let meta = entry.metadata()?;
        if ft.is_dir() {
            queue.push_dir(rel.clone(), file_mtime_ms(&meta), file_mode(&meta));
            walk_dir_recursive(queue, &path, &rel)?;
        } else if ft.is_file() {
            queue.push_file(path, rel, meta.len(), file_mtime_ms(&meta), file_mode(&meta));
        }
    }
    Ok(())
}

/// Validates and joins a protocol relative path onto `dest_root`, rejecting traversal (`..`) and absolute paths.
pub fn safe_join(dest_root: &Path, rel_path: &str) -> io::Result<PathBuf> {
    if rel_path.is_empty() || rel_path.starts_with('/') || rel_path.starts_with('\\') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid relative path: {rel_path}"),
        ));
    }
    let normalized = rel_path.replace('\\', "/");
    let mut out = dest_root.to_path_buf();
    let mut pushed = false;
    for comp in Path::new(&normalized).components() {
        match comp {
            Component::Normal(part) => {
                out.push(part);
                pushed = true;
            }
            Component::CurDir => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unsafe path component in: {rel_path}"),
                ));
            }
        }
    }
    if !pushed {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("empty relative path: {rel_path}"),
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_join_rejects_traversal() {
        let root = Path::new("/tmp/hfx");
        assert!(safe_join(root, "../etc/passwd").is_err());
        assert!(safe_join(root, "/etc/passwd").is_err());
        assert!(safe_join(root, "a/../../b").is_err());
        assert_eq!(safe_join(root, "a/b/c.bin").unwrap(), PathBuf::from("/tmp/hfx/a/b/c.bin"));
    }

    #[test]
    fn chunk_sizing_bounds_and_tail() {
        assert_eq!(WorkQueue::compute_chunk_size(100_000, 100_000_000, 1), MIN_CHUNK_SIZE);
        assert_eq!(WorkQueue::compute_chunk_size(500_000_000, 500_000_000, 1), MAX_CHUNK_SIZE);
        // Fair tail shrinking across 2 channels with 1MB left -> 512KB max
        assert_eq!(
            WorkQueue::compute_chunk_size(200_000_000, 1024 * 1024, 2),
            512 * 1024
        );
    }
}
