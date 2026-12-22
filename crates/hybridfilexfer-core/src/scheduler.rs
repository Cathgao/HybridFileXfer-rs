use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Condvar, Mutex};

use crate::resume::{missing_ranges, FileResumeState, ResumeCandidate};
use crate::sys_io::{file_mode, file_mtime_ms};

pub type ResumeMap = HashMap<String, FileResumeState>;
pub const MAX_RESUME_CANDIDATES: usize = 4096;
/// Upper bound on total directory entries / files stat'd during pre-transfer resume
/// discovery so folders packed with tens of thousands of small files never stall startup.
pub const MAX_RESUME_SCAN_ENTRIES: usize = 8192;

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
    remaining_ranges: VecDeque<(u64, u64)>,
}

struct QueueState {
    dirs: VecDeque<DirMetaJob>,
    empty_files: VecDeque<FileMetaJob>,
    small_files: VecDeque<SmallFileJob>,
    large_files: VecDeque<ActiveLargeFile>,
    retry_dirs: VecDeque<Vec<DirMetaJob>>,
    retry_empty: VecDeque<FileMetaJob>,
    retry_small: VecDeque<Vec<SmallFileJob>>,
    retry_chunks: VecDeque<ChunkJob>,
    remaining_large_bytes: u64,
    walk_done: bool,
    walk_error: Option<String>,
    aborted: bool,
    next_file_id: u32,
    num_channels: usize,
    active_workers: usize,
    in_flight_count: usize,
    finished_files: HashSet<u32>,
    resume_map: ResumeMap,
    small_file_threshold: u64,
    small_pack_target: u64,
}

pub struct WorkQueue {
    inner: Mutex<QueueState>,
    cv: Condvar,
}

impl WorkQueue {
    pub fn new(num_channels: usize) -> Self {
        Self::new_with_resume(num_channels, ResumeMap::new())
    }

    pub fn new_with_resume(num_channels: usize, resume_map: ResumeMap) -> Self {
        let nc = num_channels.max(1);
        Self {
            inner: Mutex::new(QueueState {
                dirs: VecDeque::new(),
                empty_files: VecDeque::new(),
                small_files: VecDeque::new(),
                large_files: VecDeque::new(),
                retry_dirs: VecDeque::new(),
                retry_empty: VecDeque::new(),
                retry_small: VecDeque::new(),
                retry_chunks: VecDeque::new(),
                remaining_large_bytes: 0,
                walk_done: false,
                walk_error: None,
                aborted: false,
                next_file_id: 1,
                num_channels: nc,
                active_workers: nc,
                in_flight_count: 0,
                finished_files: HashSet::new(),
                resume_map,
                small_file_threshold: DEFAULT_SMALL_FILE_THRESHOLD,
                small_pack_target: DEFAULT_SMALL_PACK_TARGET,
            }),
            cv: Condvar::new(),
        }
    }

    /// Overrides the worker count used for failover liveness tracking (e.g. when one
    /// WinUSB TX loop drives multiple virtual streams).
    pub fn set_worker_count(&self, workers: usize) {
        let mut st = self.inner.lock().unwrap();
        st.active_workers = workers.max(1);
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
            let resume_state = st.resume_map.remove(&rel_path).unwrap_or(FileResumeState::None);
            let remaining: VecDeque<(u64, u64)> = match resume_state {
                FileResumeState::Complete => return,
                FileResumeState::Partial(done) => {
                    let miss = missing_ranges(size, &done);
                    if miss.is_empty() {
                        return;
                    }
                    miss.into_iter().collect()
                }
                FileResumeState::None => VecDeque::from([(0, size)]),
            };
            let rem_bytes: u64 = remaining.iter().map(|&(s, e)| e - s).sum();
            let file_id = st.next_file_id;
            st.next_file_id += 1;
            st.remaining_large_bytes = st.remaining_large_bytes.saturating_add(rem_bytes);
            st.large_files.push_back(ActiveLargeFile {
                meta: FileMetaJob {
                    file_id,
                    abs_path,
                    rel_path,
                    size,
                    mtime_ms,
                    mode,
                },
                remaining_ranges: remaining,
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

    /// Marks one popped work item as successfully transmitted.
    pub fn mark_item_done(&self) {
        let mut st = self.inner.lock().unwrap();
        st.in_flight_count = st.in_flight_count.saturating_sub(1);
        if st.in_flight_count == 0 && st.walk_done {
            self.cv.notify_all();
        }
    }

    /// Marks a file_id as counted finished for stats (returns true only the first time).
    pub fn mark_file_finished(&self, file_id: u32) -> bool {
        self.inner.lock().unwrap().finished_files.insert(file_id)
    }

    /// Called when a worker channel disconnects: requeues the in-flight item (if any) plus
    /// recent replay chunks from the dead channel's socket buffer, decrements worker/track
    /// counts, and returns the number of remaining active workers.
    pub fn requeue_worker_items(
        &self,
        failed: Option<WorkItem>,
        replay_chunks: Vec<ChunkJob>,
        lost_tracks: usize,
    ) -> usize {
        let mut st = self.inner.lock().unwrap();
        st.active_workers = st.active_workers.saturating_sub(1);
        st.num_channels = st.num_channels.saturating_sub(lost_tracks).max(1);

        let mut seen_chunks: HashSet<(u32, u64, u32)> = st
            .retry_chunks
            .iter()
            .map(|c| (c.meta.file_id, c.offset, c.len))
            .collect();

        if let Some(item) = failed {
            st.in_flight_count = st.in_flight_count.saturating_sub(1);
            match item {
                WorkItem::DirBatch(b) => st.retry_dirs.push_front(b),
                WorkItem::EmptyFile(m) => st.retry_empty.push_front(m),
                WorkItem::SmallPack(p) => st.retry_small.push_front(p),
                WorkItem::DataChunk(c) => {
                    if seen_chunks.insert((c.meta.file_id, c.offset, c.len)) {
                        st.remaining_large_bytes =
                            st.remaining_large_bytes.saturating_add(c.len as u64);
                        st.retry_chunks.push_front(c);
                    }
                }
            }
        }

        // Push replay chunks in reverse order so the oldest missing chunk goes first.
        for c in replay_chunks.into_iter().rev() {
            if seen_chunks.insert((c.meta.file_id, c.offset, c.len)) {
                st.remaining_large_bytes = st.remaining_large_bytes.saturating_add(c.len as u64);
                st.retry_chunks.push_front(c);
            }
        }

        if st.active_workers == 0 {
            st.aborted = true;
        }
        self.cv.notify_all();
        st.active_workers
    }

    /// Marks an idle worker as disconnected (no in-flight item to requeue).
    pub fn fail_idle_worker(&self, lost_tracks: usize) -> usize {
        self.requeue_worker_items(None, Vec::new(), lost_tracks)
    }

    /// Returns true when walking is finished, nothing is pending/retrying, and nothing is in flight.
    pub fn all_done(&self) -> bool {
        let st = self.inner.lock().unwrap();
        st.walk_done
            && st.in_flight_count == 0
            && st.dirs.is_empty()
            && st.empty_files.is_empty()
            && st.small_files.is_empty()
            && st.large_files.is_empty()
            && st.retry_dirs.is_empty()
            && st.retry_empty.is_empty()
            && st.retry_small.is_empty()
            && st.retry_chunks.is_empty()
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

            // 0. Always drain failover retry queues first so surviving channels recover gaps promptly.
            if let Some(batch) = st.retry_dirs.pop_front() {
                st.in_flight_count += 1;
                return Some(WorkItem::DirBatch(batch));
            }
            if let Some(empty) = st.retry_empty.pop_front() {
                st.in_flight_count += 1;
                return Some(WorkItem::EmptyFile(empty));
            }
            if let Some(chunk) = st.retry_chunks.pop_front() {
                st.remaining_large_bytes =
                    st.remaining_large_bytes.saturating_sub(chunk.len as u64);
                st.in_flight_count += 1;
                return Some(WorkItem::DataChunk(chunk));
            }
            if let Some(pack) = st.retry_small.pop_front() {
                st.in_flight_count += 1;
                return Some(WorkItem::SmallPack(pack));
            }

            // 1. Prioritize directories so receivers create hierarchy early.
            if !st.dirs.is_empty() && (st.dirs.len() >= DEFAULT_DIR_BATCH_SIZE || st.walk_done || st.large_files.is_empty()) {
                let take = st.dirs.len().min(DEFAULT_DIR_BATCH_SIZE);
                let batch: Vec<_> = st.dirs.drain(..take).collect();
                st.in_flight_count += 1;
                return Some(WorkItem::DirBatch(batch));
            }

            // 2. Drain empty files immediately (zero payload).
            if let Some(empty) = st.empty_files.pop_front() {
                st.in_flight_count += 1;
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
                let (range_start, range_end) = front.remaining_ranges.pop_front().unwrap();
                let remaining_in_range = range_end - range_start;
                let len = remaining_in_range.min(chunk_sz);
                let offset = range_start;
                let next_start = range_start + len;
                if next_start < range_end {
                    front.remaining_ranges.push_front((next_start, range_end));
                }
                st.remaining_large_bytes = st.remaining_large_bytes.saturating_sub(len);
                let is_last_chunk = front.remaining_ranges.is_empty();
                let meta = front.meta.clone();
                if !is_last_chunk {
                    // Put back at front for contiguous multi-track chunk numbering,
                    // while all channels share the same file_id concurrently.
                    st.large_files.push_front(front);
                }
                st.in_flight_count += 1;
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
                st.in_flight_count += 1;
                return Some(WorkItem::SmallPack(pack));
            }

            if !st.dirs.is_empty() {
                let take = st.dirs.len().min(DEFAULT_DIR_BATCH_SIZE);
                let batch: Vec<_> = st.dirs.drain(..take).collect();
                st.in_flight_count += 1;
                return Some(WorkItem::DirBatch(batch));
            }

            // Only exit when walk is done AND no other worker holds an in-flight item
            // (prevents exiting right before a failing peer requeues the last chunk).
            if st.walk_done && st.in_flight_count == 0 {
                return None;
            }

            st = self.cv.wait(st).unwrap();
        }
    }
}

/// Walks `sources` to collect large-file resume candidates (`size > DEFAULT_SMALL_FILE_THRESHOLD`)
/// capped at `max_entries` candidates and `MAX_RESUME_SCAN_ENTRIES` total stat'd entries.
pub fn collect_resume_candidates(sources: &[PathBuf], max_entries: usize) -> Vec<ResumeCandidate> {
    let mut out = Vec::new();
    let mut scanned = 0usize;
    for src in sources {
        if out.len() >= max_entries || scanned >= MAX_RESUME_SCAN_ENTRIES {
            break;
        }
        scanned += 1;
        let Ok(meta) = fs::symlink_metadata(src) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        let Some(name) = src.file_name().map(|n| n.to_string_lossy().into_owned()) else {
            continue;
        };
        if meta.is_dir() {
            collect_resume_dir(src, &name, max_entries, &mut scanned, &mut out);
        } else if meta.is_file() && meta.len() > DEFAULT_SMALL_FILE_THRESHOLD {
            out.push(ResumeCandidate {
                rel_path: name,
                size: meta.len(),
                mtime_ms: file_mtime_ms(&meta),
            });
        }
    }
    out
}

fn collect_resume_dir(
    dir: &Path,
    rel_prefix: &str,
    max_entries: usize,
    scanned: &mut usize,
    out: &mut Vec<ResumeCandidate>,
) {
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        if out.len() >= max_entries || *scanned >= MAX_RESUME_SCAN_ENTRIES {
            return;
        }
        *scanned += 1;
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        let path = entry.path();
        let rel = format!("{rel_prefix}/{}", entry.file_name().to_string_lossy());
        if ft.is_dir() {
            collect_resume_dir(&path, &rel, max_entries, scanned, out);
        } else if ft.is_file() {
            if let Ok(meta) = entry.metadata() {
                if meta.len() > DEFAULT_SMALL_FILE_THRESHOLD {
                    out.push(ResumeCandidate {
                        rel_path: rel,
                        size: meta.len(),
                        mtime_ms: file_mtime_ms(&meta),
                    });
                }
            }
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
