use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use crate::protocol::{
    chunk_checksum32, fast_checksum32, ChecksumMode, DataFrameHeader, FileMetaPayload, FrameType,
    StorageType, FLAG_HAS_CHECKSUM, FLAG_LAST_CHUNK,
};
use crate::resume::{cleanup_meta, part_path, IntervalSet, ResumeMeta};
use crate::scheduler::{
    safe_join, walk_sources, ChunkJob, FileMetaJob, ResumeMap, WorkItem, WorkQueue,
};
use crate::stats::TransferStats;
use crate::sys_io::{
    configure_data_timeouts, fadvise_dontneed, fadvise_sequential, read_at_all,
    send_header_and_file_chunk, send_header_and_slice, set_file_mtime_fd, write_at_all,
};

const HDD_REORDER_MEM_BUDGET: usize = 64 * 1024 * 1024;
/// Per-channel replay window covering TCP SO_SNDBUF + SO_RCVBUF + in-flight packets so chunks
/// lost in a dead socket buffer are seamlessly retransmitted over surviving channels.
const TCP_REPLAY_WINDOW_BYTES: u64 = 16 * 1024 * 1024;
const META_FLUSH_INTERVAL: Duration = Duration::from_secs(2);

pub struct DataChannel {
    pub label: String,
    pub stream: TcpStream,
}

enum WorkerOutcome {
    Finished,
    Disconnected(io::Error),
    Cancelled,
    Fatal(io::Error),
}

pub fn run_sender(
    channels: Vec<DataChannel>,
    sources: Vec<PathBuf>,
    checksum_mode: ChecksumMode,
    stats: Arc<TransferStats>,
) -> io::Result<()> {
    run_sender_with_resume(channels, sources, checksum_mode, stats, None, ResumeMap::new())
}

pub fn run_sender_cancellable(
    channels: Vec<DataChannel>,
    sources: Vec<PathBuf>,
    checksum_mode: ChecksumMode,
    stats: Arc<TransferStats>,
    cancel: Option<Arc<AtomicBool>>,
) -> io::Result<()> {
    run_sender_with_resume(channels, sources, checksum_mode, stats, cancel, ResumeMap::new())
}

pub fn run_sender_with_resume(
    channels: Vec<DataChannel>,
    sources: Vec<PathBuf>,
    checksum_mode: ChecksumMode,
    stats: Arc<TransferStats>,
    cancel: Option<Arc<AtomicBool>>,
    resume_map: ResumeMap,
) -> io::Result<()> {
    if channels.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "no data channels"));
    }
    let total_channels = channels.len();
    let queue = Arc::new(WorkQueue::new_with_resume(total_channels, resume_map));
    let walk_q = Arc::clone(&queue);
    let walker = thread::Builder::new()
        .name("hfx-walk".into())
        .spawn(move || walk_sources(&walk_q, &sources))?;

    let mut finished_workers = 0usize;
    let mut disconnected_count = 0usize;
    let mut first_disconnect_err: Option<io::Error> = None;
    let mut fatal_err: Option<io::Error> = None;

    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(channels.len());
        for (idx, mut ch) in channels.into_iter().enumerate() {
            let q = Arc::clone(&queue);
            let st = Arc::clone(&stats);
            let c = cancel.clone();
            let lbl = ch.label.clone();
            let h = scope.spawn(move || -> WorkerOutcome {
                let outcome =
                    sender_worker(idx, &lbl, &mut ch.stream, &q, checksum_mode, &st, c.as_deref());
                if matches!(outcome, WorkerOutcome::Fatal(_) | WorkerOutcome::Cancelled) {
                    q.abort();
                }
                outcome
            });
            handles.push(h);
        }
        for h in handles {
            match h.join() {
                Ok(WorkerOutcome::Finished) => finished_workers += 1,
                Ok(WorkerOutcome::Disconnected(e)) => {
                    disconnected_count += 1;
                    if first_disconnect_err.is_none() {
                        first_disconnect_err = Some(e);
                    }
                }
                Ok(WorkerOutcome::Cancelled) => {}
                Ok(WorkerOutcome::Fatal(e)) => {
                    if fatal_err.is_none() {
                        fatal_err = Some(e);
                    }
                }
                Err(_) => {
                    if fatal_err.is_none() {
                        fatal_err = Some(io::Error::new(
                            io::ErrorKind::Other,
                            "sender thread panicked",
                        ));
                    }
                }
            }
        }
    });

    let _ = walker.join();
    if cancel
        .as_deref()
        .map(|f| f.load(Ordering::Relaxed))
        .unwrap_or(false)
    {
        return Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "transfer cancelled",
        ));
    }
    if let Some(err_msg) = queue.walk_error() {
        return Err(io::Error::new(io::ErrorKind::Other, err_msg));
    }
    if let Some(e) = fatal_err {
        return Err(e);
    }
    if finished_workers > 0 && queue.all_done() {
        if disconnected_count > 0 {
            eprintln!(
                "transfer completed with failover ({disconnected_count}/{total_channels} channel(s) disconnected)"
            );
        }
        return Ok(());
    }
    if let Some(e) = first_disconnect_err {
        return Err(e);
    }
    Err(io::Error::new(
        io::ErrorKind::BrokenPipe,
        "all sender channels stopped before completion",
    ))
}

fn sender_worker(
    channel_idx: usize,
    label: &str,
    stream: &mut TcpStream,
    queue: &WorkQueue,
    checksum_mode: ChecksumMode,
    stats: &TransferStats,
    cancel: Option<&AtomicBool>,
) -> WorkerOutcome {
    configure_data_timeouts(stream);
    let mut announced_files: HashSet<u32> = HashSet::new();
    let mut open_file_cache: Option<(u32, Arc<File>)> = None;
    let mut reusable_buf: Vec<u8> = Vec::new();
    let mut pack_buf: Vec<u8> = Vec::new();
    let mut replay_ring: VecDeque<ChunkJob> = VecDeque::new();
    let mut replay_bytes: u64 = 0;

    let fail_channel = |failed_item: WorkItem,
                        replay_ring: &VecDeque<ChunkJob>,
                        err: io::Error|
     -> WorkerOutcome {
        let replay: Vec<ChunkJob> = replay_ring.iter().cloned().collect();
        let rem = queue.requeue_worker_items(Some(failed_item), replay, 1);
        eprintln!(
            "sender channel {label} disconnected ({err}); {rem} worker(s) remaining"
        );
        WorkerOutcome::Disconnected(err)
    };

    while let Some(item) = queue.next_work(stats.channels[channel_idx].ema_bps()) {
        if cancel.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
            let _ = queue.requeue_worker_items(Some(item), Vec::new(), 1);
            queue.abort();
            return WorkerOutcome::Cancelled;
        }
        match item {
            WorkItem::DirBatch(dirs) => {
                pack_buf.clear();
                pack_buf.extend_from_slice(&(dirs.len() as u32).to_le_bytes());
                for d in &dirs {
                    pack_buf.extend_from_slice(&d.mtime_ms.to_le_bytes());
                    pack_buf.extend_from_slice(&d.mode.to_le_bytes());
                    let pb = d.rel_path.as_bytes();
                    pack_buf.extend_from_slice(&(pb.len() as u32).to_le_bytes());
                    pack_buf.extend_from_slice(pb);
                }
                let hdr = DataFrameHeader::new(
                    FrameType::DirBatch,
                    0,
                    0,
                    0,
                    pack_buf.len() as u32,
                    0,
                );
                if let Err(e) = send_header_and_slice(stream, &hdr.encode(), &pack_buf) {
                    return fail_channel(WorkItem::DirBatch(dirs), &replay_ring, e);
                }
                stats.total_dirs.fetch_add(dirs.len() as u64, Ordering::Relaxed);
                queue.mark_item_done();
            }
            WorkItem::EmptyFile(meta) => {
                if let Err(e) = send_file_meta(stream, &meta) {
                    return fail_channel(WorkItem::EmptyFile(meta), &replay_ring, e);
                }
                if queue.mark_file_finished(meta.file_id) {
                    stats.add_file();
                }
                queue.mark_item_done();
            }
            WorkItem::SmallPack(files) => {
                pack_buf.clear();
                pack_buf.extend_from_slice(&(files.len() as u32).to_le_bytes());
                let start = Instant::now();
                let mut total_payload = 0u64;
                for sf in &files {
                    pack_buf.extend_from_slice(&(sf.size as u32).to_le_bytes());
                    pack_buf.extend_from_slice(&sf.mtime_ms.to_le_bytes());
                    pack_buf.extend_from_slice(&sf.mode.to_le_bytes());
                    let pb = sf.rel_path.as_bytes();
                    pack_buf.extend_from_slice(&(pb.len() as u32).to_le_bytes());
                    pack_buf.extend_from_slice(pb);

                    let start_pos = pack_buf.len();
                    pack_buf.resize(start_pos + sf.size as usize, 0);
                    let mut f = match File::open(&sf.abs_path) {
                        Ok(f) => f,
                        Err(e) => {
                            let _ = queue.requeue_worker_items(None, Vec::new(), 1);
                            queue.mark_item_done();
                            return WorkerOutcome::Fatal(e);
                        }
                    };
                    if let Err(e) = f.read_exact(&mut pack_buf[start_pos..]) {
                        let _ = queue.requeue_worker_items(None, Vec::new(), 1);
                        queue.mark_item_done();
                        return WorkerOutcome::Fatal(e);
                    }
                    fadvise_dontneed(&f, 0, sf.size);
                    total_payload += sf.size;
                }
                let (flags, csum) = match checksum_mode {
                    ChecksumMode::None => (0, 0),
                    ChecksumMode::Fast32 => (FLAG_HAS_CHECKSUM, fast_checksum32(&pack_buf)),
                };
                let hdr = DataFrameHeader::new(
                    FrameType::SmallPack,
                    flags,
                    0,
                    0,
                    pack_buf.len() as u32,
                    csum,
                );
                if let Err(e) = send_header_and_slice(stream, &hdr.encode(), &pack_buf) {
                    return fail_channel(WorkItem::SmallPack(files), &replay_ring, e);
                }
                stats.channels[channel_idx].record_chunk(total_payload, start.elapsed());
                stats.add_bytes(total_payload);
                stats.total_files.fetch_add(files.len() as u64, Ordering::Relaxed);
                queue.mark_item_done();
            }
            WorkItem::DataChunk(chunk) => {
                if !announced_files.contains(&chunk.meta.file_id) {
                    if let Err(e) = send_file_meta(stream, &chunk.meta) {
                        return fail_channel(WorkItem::DataChunk(chunk), &replay_ring, e);
                    }
                    announced_files.insert(chunk.meta.file_id);
                }
                let file = match &open_file_cache {
                    Some((id, f)) if *id == chunk.meta.file_id => Arc::clone(f),
                    _ => {
                        let f = match File::open(&chunk.meta.abs_path) {
                            Ok(f) => f,
                            Err(e) => {
                                let _ = queue.requeue_worker_items(None, Vec::new(), 1);
                                queue.mark_item_done();
                                return WorkerOutcome::Fatal(e);
                            }
                        };
                        fadvise_sequential(&f, 0, chunk.meta.size);
                        let arc = Arc::new(f);
                        open_file_cache = Some((chunk.meta.file_id, Arc::clone(&arc)));
                        arc
                    }
                };
                let start = Instant::now();
                let mut flags = if chunk.is_last_chunk {
                    FLAG_LAST_CHUNK
                } else {
                    0
                };
                let send_res = match checksum_mode {
                    ChecksumMode::None => {
                        let hdr = DataFrameHeader::new(
                            FrameType::DataChunk,
                            flags,
                            chunk.meta.file_id,
                            chunk.offset,
                            chunk.len,
                            0,
                        );
                        send_header_and_file_chunk(
                            stream,
                            &hdr.encode(),
                            &file,
                            chunk.offset,
                            chunk.len as usize,
                        )
                    }
                    ChecksumMode::Fast32 => {
                        flags |= FLAG_HAS_CHECKSUM;
                        if reusable_buf.len() < chunk.len as usize {
                            reusable_buf.resize(chunk.len as usize, 0);
                        }
                        let slice = &mut reusable_buf[..chunk.len as usize];
                        if let Err(e) = read_at_all(&file, chunk.offset, slice) {
                            let _ = queue.requeue_worker_items(None, Vec::new(), 1);
                            queue.mark_item_done();
                            return WorkerOutcome::Fatal(e);
                        }
                        let csum = chunk_checksum32(slice, chunk.meta.file_id, chunk.offset);
                        let hdr = DataFrameHeader::new(
                            FrameType::DataChunk,
                            flags,
                            chunk.meta.file_id,
                            chunk.offset,
                            chunk.len,
                            csum,
                        );
                        send_header_and_slice(stream, &hdr.encode(), slice)
                    }
                };
                if let Err(e) = send_res {
                    return fail_channel(WorkItem::DataChunk(chunk), &replay_ring, e);
                }
                // Drop only the exact range we finished so other channels' reads aren't disturbed.
                fadvise_dontneed(&file, chunk.offset, chunk.len as u64);
                stats.channels[channel_idx].record_chunk(chunk.len as u64, start.elapsed());
                stats.add_bytes(chunk.len as u64);
                if chunk.is_last_chunk && queue.mark_file_finished(chunk.meta.file_id) {
                    stats.add_file();
                }
                replay_bytes = replay_bytes.saturating_add(chunk.len as u64);
                replay_ring.push_back(chunk);
                while replay_bytes > TCP_REPLAY_WINDOW_BYTES && replay_ring.len() > 1 {
                    if let Some(old) = replay_ring.pop_front() {
                        replay_bytes = replay_bytes.saturating_sub(old.len as u64);
                    }
                }
                queue.mark_item_done();
            }
        }
    }

    let eos = DataFrameHeader::new(FrameType::EndOfStream, 0, 0, 0, 0, 0);
    if let Err(e) = send_header_and_slice(stream, &eos.encode(), &[]) {
        let replay: Vec<ChunkJob> = replay_ring.into_iter().collect();
        let rem = queue.requeue_worker_items(None, replay, 1);
        eprintln!(
            "sender channel {label} disconnected sending EOS ({e}); {rem} worker(s) remaining"
        );
        return WorkerOutcome::Disconnected(e);
    }
    WorkerOutcome::Finished
}

fn send_file_meta(stream: &mut TcpStream, meta: &FileMetaJob) -> io::Result<()> {
    let payload = FileMetaPayload {
        size: meta.size,
        mtime_ms: meta.mtime_ms,
        mode: meta.mode,
        rel_path: meta.rel_path.clone(),
    }
    .encode()?;
    let hdr = DataFrameHeader::new(
        FrameType::FileMeta,
        0,
        meta.file_id,
        0,
        payload.len() as u32,
        0,
    );
    send_header_and_slice(stream, &hdr.encode(), &payload)
}

struct OpenFileEntry {
    file: RwLock<Option<File>>,
    part_path: PathBuf,
    final_path: PathBuf,
    total_size: u64,
    mtime_ms: i64,
    ranges: Mutex<IntervalSet>,
    last_meta_flush: Mutex<Instant>,
    finalized: AtomicBool,
}

impl OpenFileEntry {
    /// Writes `data` at `offset` into the `.part` file, records `[offset, offset + len)` in
    /// the interval tracker, and atomically finalizes (close handle + rename `.part` -> final
    /// + delete `.part.hfx`) once `[0, total_size)` is completely covered.
    /// Returns `Ok(true)` only for the single thread that finalized the file.
    fn write_chunk(&self, offset: u64, data: &[u8]) -> io::Result<bool> {
        {
            let guard = self.file.read().unwrap();
            let Some(f) = guard.as_ref() else {
                // Already finalized and renamed by another channel (harmless failover replay).
                return Ok(false);
            };
            if !data.is_empty() {
                write_at_all(f, offset, data)?;
            }
        }
        let end = offset.saturating_add(data.len() as u64);
        let complete = {
            let mut ranges = self.ranges.lock().unwrap();
            ranges.add(offset, end);
            ranges.is_complete(self.total_size)
        };
        if complete {
            return self.finalize();
        }
        let should_flush = {
            let mut last = self.last_meta_flush.lock().unwrap();
            if last.elapsed() >= META_FLUSH_INTERVAL {
                *last = Instant::now();
                true
            } else {
                false
            }
        };
        if should_flush {
            self.flush_meta();
        }
        Ok(false)
    }

    fn finalize(&self) -> io::Result<bool> {
        if self
            .finalized
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return Ok(false);
        }
        // Take and close the OS file handle BEFORE renaming (mandatory on Windows).
        {
            let mut guard = self.file.write().unwrap();
            if let Some(f) = guard.take() {
                set_file_mtime_fd(&f, self.mtime_ms);
                fadvise_dontneed(&f, 0, self.total_size);
                drop(f);
            }
        }
        if let Err(e) = fs::rename(&self.part_path, &self.final_path) {
            self.finalized.store(false, Ordering::Release);
            return Err(e);
        }
        cleanup_meta(&self.final_path);
        Ok(true)
    }

    fn flush_meta(&self) {
        if self.finalized.load(Ordering::Acquire) {
            return;
        }
        let snapshot: Vec<(u64, u64)> = {
            let ranges = self.ranges.lock().unwrap();
            ranges.ranges().to_vec()
        };
        if !snapshot.is_empty() {
            let _ = ResumeMeta::save_atomic(
                &self.final_path,
                self.total_size,
                self.mtime_ms,
                &snapshot,
            );
        }
    }
}

impl Drop for OpenFileEntry {
    fn drop(&mut self) {
        if !self.finalized.load(Ordering::Acquire) {
            self.flush_meta();
        }
    }
}

enum RegisterResult {
    Open(Arc<OpenFileEntry>),
    EmptyCreated,
    AlreadyCompleted,
}

struct FileTable {
    dest_root: PathBuf,
    files: Mutex<HashMap<u32, Arc<OpenFileEntry>>>,
    completed_ids: Mutex<HashSet<u32>>,
    dirs: Mutex<HashSet<PathBuf>>,
}

impl FileTable {
    fn new(dest_root: PathBuf) -> Self {
        Self {
            dest_root,
            files: Mutex::new(HashMap::new()),
            completed_ids: Mutex::new(HashSet::new()),
            dirs: Mutex::new(HashSet::new()),
        }
    }

    fn ensure_dir(&self, path: &Path) -> io::Result<()> {
        let mut cache = self.dirs.lock().unwrap();
        if cache.contains(path) {
            return Ok(());
        }
        fs::create_dir_all(path)?;
        cache.insert(path.to_path_buf());
        Ok(())
    }

    fn ensure_parent(&self, path: &Path) -> io::Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                self.ensure_dir(parent)?;
            }
        }
        Ok(())
    }

    fn register_file(&self, file_id: u32, meta: &FileMetaPayload) -> io::Result<RegisterResult> {
        let abs = safe_join(&self.dest_root, &meta.rel_path)?;
        if self.completed_ids.lock().unwrap().contains(&file_id) {
            return Ok(RegisterResult::AlreadyCompleted);
        }
        {
            let map = self.files.lock().unwrap();
            if let Some(existing) = map.get(&file_id) {
                return Ok(RegisterResult::Open(Arc::clone(existing)));
            }
        }
        self.ensure_parent(&abs)?;
        if meta.size == 0 {
            let f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&abs)?;
            set_file_mtime_fd(&f, meta.mtime_ms);
            self.completed_ids.lock().unwrap().insert(file_id);
            return Ok(RegisterResult::EmptyCreated);
        }
        // Hold lock across insert so parallel FILE_META announcements share one FD cleanly.
        let mut map = self.files.lock().unwrap();
        if self.completed_ids.lock().unwrap().contains(&file_id) {
            return Ok(RegisterResult::AlreadyCompleted);
        }
        if let Some(existing) = map.get(&file_id) {
            return Ok(RegisterResult::Open(Arc::clone(existing)));
        }
        let part = part_path(&abs);
        let resumed_ranges = ResumeMeta::load_valid(&abs, meta.size, meta.mtime_ms);
        let (f, initial_set) = if let Some(ranges) = resumed_ranges {
            let set = IntervalSet::from_ranges(ranges);
            if set.is_complete(meta.size) {
                fs::rename(&part, &abs)?;
                cleanup_meta(&abs);
                self.completed_ids.lock().unwrap().insert(file_id);
                return Ok(RegisterResult::AlreadyCompleted);
            }
            let f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&part)?;
            (f, set)
        } else {
            cleanup_meta(&abs);
            let f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&part)?;
            (f, IntervalSet::new())
        };
        let entry = Arc::new(OpenFileEntry {
            file: RwLock::new(Some(f)),
            part_path: part,
            final_path: abs,
            total_size: meta.size,
            mtime_ms: meta.mtime_ms,
            ranges: Mutex::new(initial_set),
            last_meta_flush: Mutex::new(Instant::now()),
            finalized: AtomicBool::new(false),
        });
        map.insert(file_id, Arc::clone(&entry));
        Ok(RegisterResult::Open(entry))
    }

    fn get(&self, file_id: u32) -> Option<Arc<OpenFileEntry>> {
        self.files.lock().unwrap().get(&file_id).cloned()
    }

    fn is_completed(&self, file_id: u32) -> bool {
        self.completed_ids.lock().unwrap().contains(&file_id)
    }

    fn mark_completed(&self, file_id: u32) {
        self.files.lock().unwrap().remove(&file_id);
        self.completed_ids.lock().unwrap().insert(file_id);
    }

    fn has_incomplete_files(&self) -> bool {
        !self.files.lock().unwrap().is_empty()
    }

    fn flush_all_meta(&self) {
        let entries: Vec<Arc<OpenFileEntry>> = self.files.lock().unwrap().values().cloned().collect();
        for e in entries {
            e.flush_meta();
        }
    }
}

struct PendingChunk {
    entry: Arc<OpenFileEntry>,
    data: Vec<u8>,
}

struct HddState {
    pending: BTreeMap<(u32, u64), PendingChunk>,
    cursors: HashMap<u32, u64>,
    buffered_bytes: usize,
    done: bool,
    error: Option<io::Error>,
}

struct HddReorderWriter {
    inner: Mutex<HddState>,
    cv: Condvar,
}

impl HddReorderWriter {
    fn new() -> Self {
        Self {
            inner: Mutex::new(HddState {
                pending: BTreeMap::new(),
                cursors: HashMap::new(),
                buffered_bytes: 0,
                done: false,
                error: None,
            }),
            cv: Condvar::new(),
        }
    }

    fn push(&self, file_id: u32, offset: u64, entry: Arc<OpenFileEntry>, data: Vec<u8>) -> io::Result<()> {
        let len = data.len();
        let mut st = self.inner.lock().unwrap();
        while st.buffered_bytes + len > HDD_REORDER_MEM_BUDGET && !st.pending.is_empty() && st.error.is_none() {
            st = self.cv.wait(st).unwrap();
        }
        if let Some(e) = &st.error {
            return Err(io::Error::new(e.kind(), e.to_string()));
        }
        st.buffered_bytes += len;
        st.pending.insert((file_id, offset), PendingChunk { entry, data });
        self.cv.notify_all();
        Ok(())
    }

    fn finish(&self) {
        let mut st = self.inner.lock().unwrap();
        st.done = true;
        self.cv.notify_all();
    }

    fn run_loop(&self, table: &FileTable, stats: &TransferStats) {
        loop {
            let next = {
                let mut st = self.inner.lock().unwrap();
                loop {
                    // 1. Prefer any exact sequential continuation (zero seek).
                    let seq_key = st
                        .pending
                        .keys()
                        .copied()
                        .find(|(fid, off)| st.cursors.get(fid).copied().unwrap_or(0) == *off);
                    // 2. Otherwise flush the lowest key when closing or under memory pressure.
                    let key = seq_key.or_else(|| {
                        if st.done || st.buffered_bytes >= HDD_REORDER_MEM_BUDGET * 3 / 4 {
                            st.pending.keys().next().copied()
                        } else {
                            None
                        }
                    });
                    if let Some(k) = key {
                        let chunk = st.pending.remove(&k).unwrap();
                        st.buffered_bytes = st.buffered_bytes.saturating_sub(chunk.data.len());
                        self.cv.notify_all();
                        break Some((k.0, k.1, chunk));
                    }
                    if st.done {
                        break None;
                    }
                    st = self.cv.wait(st).unwrap();
                }
            };

            let Some((fid, off, chunk)) = next else {
                break;
            };
            let len = chunk.data.len() as u64;
            match chunk.entry.write_chunk(off, &chunk.data) {
                Ok(true) => {
                    table.mark_completed(fid);
                    let mut st = self.inner.lock().unwrap();
                    st.cursors.remove(&fid);
                    stats.add_file();
                }
                Ok(false) => {
                    let mut st = self.inner.lock().unwrap();
                    st.cursors.insert(fid, off + len);
                }
                Err(e) => {
                    let mut st = self.inner.lock().unwrap();
                    st.error = Some(e);
                    self.cv.notify_all();
                    break;
                }
            }
        }
    }

    fn take_error(&self) -> Option<io::Error> {
        self.inner.lock().unwrap().error.take()
    }
}

pub fn run_receiver(
    channels: Vec<DataChannel>,
    dest_root: PathBuf,
    storage_type: StorageType,
    stats: Arc<TransferStats>,
) -> io::Result<()> {
    run_receiver_cancellable(channels, dest_root, storage_type, stats, None)
}

pub fn run_receiver_cancellable(
    channels: Vec<DataChannel>,
    dest_root: PathBuf,
    storage_type: StorageType,
    stats: Arc<TransferStats>,
    cancel: Option<Arc<AtomicBool>>,
) -> io::Result<()> {
    if channels.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "no data channels"));
    }
    fs::create_dir_all(&dest_root)?;
    let total_channels = channels.len();
    let table = Arc::new(FileTable::new(dest_root));
    let hdd_writer = if storage_type == StorageType::Hdd {
        Some(Arc::new(HddReorderWriter::new()))
    } else {
        None
    };

    let mut finished_workers = 0usize;
    let mut disconnected_count = 0usize;
    let mut first_disconnect_err: Option<io::Error> = None;
    let mut fatal_err: Option<io::Error> = None;

    thread::scope(|scope| {
        let writer_handle = hdd_writer.as_ref().map(|w| {
            let w = Arc::clone(w);
            let t = Arc::clone(&table);
            let st = Arc::clone(&stats);
            scope.spawn(move || w.run_loop(&t, &st))
        });

        let mut handles = Vec::with_capacity(channels.len());
        for (idx, mut ch) in channels.into_iter().enumerate() {
            let t = Arc::clone(&table);
            let st = Arc::clone(&stats);
            let hw = hdd_writer.clone();
            let c = cancel.clone();
            let lbl = ch.label.clone();
            handles.push(scope.spawn(move || {
                recv_worker(idx, &lbl, &mut ch.stream, &t, hw.as_deref(), &st, c.as_deref())
            }));
        }
        for h in handles {
            match h.join() {
                Ok(WorkerOutcome::Finished) => finished_workers += 1,
                Ok(WorkerOutcome::Disconnected(e)) => {
                    disconnected_count += 1;
                    if first_disconnect_err.is_none() {
                        first_disconnect_err = Some(e);
                    }
                }
                Ok(WorkerOutcome::Cancelled) => {}
                Ok(WorkerOutcome::Fatal(e)) => {
                    if fatal_err.is_none() {
                        fatal_err = Some(e);
                    }
                }
                Err(_) => {
                    if fatal_err.is_none() {
                        fatal_err = Some(io::Error::new(
                            io::ErrorKind::Other,
                            "receiver thread panicked",
                        ));
                    }
                }
            }
        }
        if let Some(hw) = &hdd_writer {
            hw.finish();
        }
        if let Some(wh) = writer_handle {
            let _ = wh.join();
        }
    });

    // Always flush resume metadata for any files that remain incomplete.
    table.flush_all_meta();

    if cancel
        .as_deref()
        .map(|f| f.load(Ordering::Relaxed))
        .unwrap_or(false)
    {
        return Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "transfer cancelled",
        ));
    }
    if let Some(e) = fatal_err {
        return Err(e);
    }
    if let Some(hw) = hdd_writer {
        if let Some(e) = hw.take_error() {
            return Err(e);
        }
    }
    if !table.has_incomplete_files() && finished_workers > 0 {
        if disconnected_count > 0 {
            eprintln!(
                "receive completed with failover ({disconnected_count}/{total_channels} channel(s) disconnected)"
            );
        }
        return Ok(());
    }
    if let Some(e) = first_disconnect_err {
        return Err(e);
    }
    Err(io::Error::new(
        io::ErrorKind::UnexpectedEof,
        "incomplete transfer: no active channels remaining",
    ))
}

fn recv_worker(
    channel_idx: usize,
    label: &str,
    stream: &mut TcpStream,
    table: &FileTable,
    hdd_writer: Option<&HddReorderWriter>,
    stats: &TransferStats,
    cancel: Option<&AtomicBool>,
) -> WorkerOutcome {
    configure_data_timeouts(stream);
    let mut reusable_buf: Vec<u8> = Vec::new();
    let mut local_file_cache: HashMap<u32, Arc<OpenFileEntry>> = HashMap::new();

    let disconnect = |err: io::Error| -> WorkerOutcome {
        table.flush_all_meta();
        eprintln!("receiver channel {label} disconnected ({err}); keeping remaining channel(s) alive");
        WorkerOutcome::Disconnected(err)
    };

    loop {
        if cancel.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
            return WorkerOutcome::Cancelled;
        }
        let hdr = match DataFrameHeader::read_from(stream) {
            Ok(h) => h,
            Err(e) => {
                if e.kind() == io::ErrorKind::InvalidData {
                    return WorkerOutcome::Fatal(e);
                }
                return disconnect(e);
            }
        };
        let len = hdr.payload_len as usize;
        if hdr.hdr_ext_len > 0 {
            let mut skip = vec![0u8; hdr.hdr_ext_len as usize];
            if let Err(e) = stream.read_exact(&mut skip) {
                return disconnect(e);
            }
        }

        match hdr.frame_type {
            FrameType::EndOfStream => return WorkerOutcome::Finished,
            FrameType::Error => {
                let mut msg = vec![0u8; len];
                if len > 0 {
                    let _ = stream.read_exact(&mut msg);
                }
                return WorkerOutcome::Fatal(io::Error::new(
                    io::ErrorKind::Other,
                    format!("remote error: {}", String::from_utf8_lossy(&msg)),
                ));
            }
            FrameType::FileMeta => {
                if reusable_buf.len() < len {
                    reusable_buf.resize(len, 0);
                }
                if let Err(e) = stream.read_exact(&mut reusable_buf[..len]) {
                    return disconnect(e);
                }
                let meta = match FileMetaPayload::decode(&reusable_buf[..len]) {
                    Ok(m) => m,
                    Err(e) => return WorkerOutcome::Fatal(e),
                };
                match table.register_file(hdr.file_id, &meta) {
                    Ok(RegisterResult::Open(entry)) => {
                        local_file_cache.insert(hdr.file_id, entry);
                    }
                    Ok(RegisterResult::EmptyCreated) => {
                        stats.add_file();
                    }
                    Ok(RegisterResult::AlreadyCompleted) => {}
                    Err(e) => return WorkerOutcome::Fatal(e),
                }
            }
            FrameType::DirBatch => {
                if reusable_buf.len() < len {
                    reusable_buf.resize(len, 0);
                }
                if let Err(e) = stream.read_exact(&mut reusable_buf[..len]) {
                    return disconnect(e);
                }
                match decode_dir_batch(&reusable_buf[..len], table) {
                    Ok(count) => {
                        stats.total_dirs.fetch_add(count, Ordering::Relaxed);
                    }
                    Err(e) => return WorkerOutcome::Fatal(e),
                }
            }
            FrameType::SmallPack => {
                if reusable_buf.len() < len {
                    reusable_buf.resize(len, 0);
                }
                let start = Instant::now();
                if let Err(e) = stream.read_exact(&mut reusable_buf[..len]) {
                    return disconnect(e);
                }
                let slice = &reusable_buf[..len];
                if (hdr.flags & FLAG_HAS_CHECKSUM) != 0 && fast_checksum32(slice) != hdr.checksum {
                    return WorkerOutcome::Fatal(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "SMALL_PACK checksum mismatch",
                    ));
                }
                match decode_small_pack(slice, table) {
                    Ok((files, bytes)) => {
                        stats.channels[channel_idx].record_chunk(bytes, start.elapsed());
                        stats.add_bytes(bytes);
                        stats.total_files.fetch_add(files, Ordering::Relaxed);
                    }
                    Err(e) => return WorkerOutcome::Fatal(e),
                }
            }
            FrameType::DataChunk => {
                let entry_opt = match local_file_cache.get(&hdr.file_id) {
                    Some(e) => Some(Arc::clone(e)),
                    None => {
                        if let Some(e) = table.get(hdr.file_id) {
                            local_file_cache.insert(hdr.file_id, Arc::clone(&e));
                            Some(e)
                        } else if table.is_completed(hdr.file_id) {
                            None
                        } else {
                            // Wait briefly in case a peer channel's FILE_META is in flight.
                            let mut found = None;
                            let mut done = false;
                            for _ in 0..500 {
                                if let Some(e) = table.get(hdr.file_id) {
                                    found = Some(e);
                                    break;
                                }
                                if table.is_completed(hdr.file_id) {
                                    done = true;
                                    break;
                                }
                                thread::sleep(Duration::from_millis(1));
                            }
                            if let Some(e) = found {
                                local_file_cache.insert(hdr.file_id, Arc::clone(&e));
                                Some(e)
                            } else if done {
                                None
                            } else {
                                return WorkerOutcome::Fatal(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    format!("DATA_CHUNK for unknown file_id {}", hdr.file_id),
                                ));
                            }
                        }
                    }
                };
                // Harmless replay of a chunk for an already-finalized file: drain and ignore.
                let Some(entry) = entry_opt else {
                    if reusable_buf.len() < len {
                        reusable_buf.resize(len, 0);
                    }
                    if len > 0 {
                        if let Err(e) = stream.read_exact(&mut reusable_buf[..len]) {
                            return disconnect(e);
                        }
                    }
                    continue;
                };
                let start = Instant::now();
                if let Some(hw) = hdd_writer {
                    let mut chunk_buf = vec![0u8; len];
                    if len > 0 {
                        if let Err(e) = stream.read_exact(&mut chunk_buf) {
                            return disconnect(e);
                        }
                    }
                    if (hdr.flags & FLAG_HAS_CHECKSUM) != 0
                        && chunk_checksum32(&chunk_buf, hdr.file_id, hdr.offset) != hdr.checksum
                    {
                        return WorkerOutcome::Fatal(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "DATA_CHUNK checksum mismatch for file_id {} offset {}",
                                hdr.file_id, hdr.offset
                            ),
                        ));
                    }
                    if let Err(e) = hw.push(hdr.file_id, hdr.offset, entry, chunk_buf) {
                        return WorkerOutcome::Fatal(e);
                    }
                } else {
                    if reusable_buf.len() < len {
                        reusable_buf.resize(len, 0);
                    }
                    let slice = &mut reusable_buf[..len];
                    if len > 0 {
                        if let Err(e) = stream.read_exact(slice) {
                            return disconnect(e);
                        }
                    }
                    if (hdr.flags & FLAG_HAS_CHECKSUM) != 0
                        && chunk_checksum32(slice, hdr.file_id, hdr.offset) != hdr.checksum
                    {
                        return WorkerOutcome::Fatal(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "DATA_CHUNK checksum mismatch for file_id {} offset {}",
                                hdr.file_id, hdr.offset
                            ),
                        ));
                    }
                    match entry.write_chunk(hdr.offset, slice) {
                        Ok(true) => {
                            local_file_cache.remove(&hdr.file_id);
                            table.mark_completed(hdr.file_id);
                            stats.add_file();
                        }
                        Ok(false) => {}
                        Err(e) => return WorkerOutcome::Fatal(e),
                    }
                }
                stats.channels[channel_idx].record_chunk(len as u64, start.elapsed());
                stats.add_bytes(len as u64);
            }
        }
    }
}

fn decode_dir_batch(buf: &[u8], table: &FileTable) -> io::Result<u64> {
    if buf.len() < 4 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated DIR_BATCH"));
    }
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let mut cur = 4usize;
    for _ in 0..count {
        if cur + 16 > buf.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated dir entry"));
        }
        let _mtime_ms = i64::from_le_bytes(buf[cur..cur + 8].try_into().unwrap());
        let _mode = u32::from_le_bytes(buf[cur + 8..cur + 12].try_into().unwrap());
        let plen = u32::from_le_bytes(buf[cur + 12..cur + 16].try_into().unwrap()) as usize;
        cur += 16;
        if cur + plen > buf.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated dir path"));
        }
        let rel = std::str::from_utf8(&buf[cur..cur + plen])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid dir utf8"))?;
        cur += plen;
        let abs = safe_join(&table.dest_root, rel)?;
        table.ensure_dir(&abs)?;
    }
    Ok(count as u64)
}

fn decode_small_pack(buf: &[u8], table: &FileTable) -> io::Result<(u64, u64)> {
    if buf.len() < 4 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated SMALL_PACK"));
    }
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let mut cur = 4usize;
    let mut total_bytes = 0u64;
    for _ in 0..count {
        if cur + 20 > buf.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated small file hdr"));
        }
        let size = u32::from_le_bytes(buf[cur..cur + 4].try_into().unwrap()) as usize;
        let mtime_ms = i64::from_le_bytes(buf[cur + 4..cur + 12].try_into().unwrap());
        let _mode = u32::from_le_bytes(buf[cur + 12..cur + 16].try_into().unwrap());
        let plen = u32::from_le_bytes(buf[cur + 16..cur + 20].try_into().unwrap()) as usize;
        cur += 20;
        if cur + plen + size > buf.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated small file body"));
        }
        let rel = std::str::from_utf8(&buf[cur..cur + plen])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid small file utf8"))?;
        cur += plen;
        let data = &buf[cur..cur + size];
        cur += size;
        let abs = safe_join(&table.dest_root, rel)?;
        table.ensure_parent(&abs)?;
        let part = part_path(&abs);
        {
            let f = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&part)?;
            write_at_all(&f, 0, data)?;
            set_file_mtime_fd(&f, mtime_ms);
            fadvise_dontneed(&f, 0, size as u64);
        }
        fs::rename(&part, &abs)?;
        total_bytes += size as u64;
    }
    Ok((count as u64, total_bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::TcpListener;

    #[test]
    fn loopback_transfer_verifies_chunk_checksums_and_catches_corruption() {
        let base = std::env::temp_dir().join(format!("hfx2-csum-test-{}", std::process::id()));
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&src_dir).unwrap();
        fs::create_dir_all(&dst_dir).unwrap();

        let big = src_dir.join("big.bin");
        let payload: Vec<u8> = (0usize..(2 * 1024 * 1024 + 137))
            .map(|i| (i.wrapping_mul(73) ^ 0x5A) as u8)
            .collect();
        fs::write(&big, &payload).unwrap();
        let small = src_dir.join("small.txt");
        fs::write(&small, b"hello chunk checksum!").unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = TcpStream::connect(addr).unwrap();
        let (s, _) = listener.accept().unwrap();

        let tx_stats = Arc::new(TransferStats::new(vec!["tx0".into()]));
        let rx_stats = Arc::new(TransferStats::new(vec!["rx0".into()]));
        let rx_dst = dst_dir.clone();
        let rx_stats_c = Arc::clone(&rx_stats);
        let rx = thread::spawn(move || {
            run_receiver(
                vec![DataChannel {
                    label: "rx0".into(),
                    stream: s,
                }],
                rx_dst,
                StorageType::Ssd,
                rx_stats_c,
            )
        });
        run_sender(
            vec![DataChannel {
                label: "tx0".into(),
                stream: c,
            }],
            vec![big, small],
            ChecksumMode::Fast32,
            tx_stats,
        )
        .unwrap();
        rx.join().unwrap().unwrap();
        assert_eq!(fs::read(dst_dir.join("big.bin")).unwrap(), payload);
        assert_eq!(
            fs::read(dst_dir.join("small.txt")).unwrap(),
            b"hello chunk checksum!"
        );

        // Now send a single DATA_CHUNK with a flipped byte and verify receiver rejects it
        // BEFORE writing corrupted data to disk.
        let (mut c2, s2) = {
            let c2 = TcpStream::connect(addr).unwrap();
            let (s2, _) = listener.accept().unwrap();
            (c2, s2)
        };
        let rx_stats2 = Arc::new(TransferStats::new(vec!["rx0".into()]));
        let rx_dst2 = base.join("dst_bad");
        let rx2 = thread::spawn(move || {
            run_receiver(
                vec![DataChannel {
                    label: "rx0".into(),
                    stream: s2,
                }],
                rx_dst2,
                StorageType::Ssd,
                rx_stats2,
            )
        });
        let mp = FileMetaPayload {
            size: 16,
            mtime_ms: 0,
            mode: 0o644,
            rel_path: "corrupt.bin".into(),
        }
        .encode()
        .unwrap();
        let mhdr = DataFrameHeader::new(FrameType::FileMeta, 0, 1, 0, mp.len() as u32, 0);
        c2.write_all(&mhdr.encode()).unwrap();
        c2.write_all(&mp).unwrap();

        let good_data = b"0123456789abcdef";
        let good_csum = chunk_checksum32(good_data, 1, 0);
        let mut bad_data = *good_data;
        bad_data[5] ^= 0x80;
        let dhdr = DataFrameHeader::new(
            FrameType::DataChunk,
            FLAG_LAST_CHUNK | FLAG_HAS_CHECKSUM,
            1,
            0,
            bad_data.len() as u32,
            good_csum,
        );
        c2.write_all(&dhdr.encode()).unwrap();
        c2.write_all(&bad_data).unwrap();
        drop(c2);

        let err = rx2.join().unwrap().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("checksum mismatch"));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn incomplete_transfer_leaves_part_and_meta_then_resumes_only_missing_ranges() {
        use crate::resume::{inspect_resume_states, meta_path, part_path, FileResumeState};
        use crate::scheduler::collect_resume_candidates;

        let base = std::env::temp_dir().join(format!("hfx2-resume-test-{}", std::process::id()));
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&src_dir).unwrap();
        fs::create_dir_all(&dst_dir).unwrap();

        let big = src_dir.join("movie.bin");
        let total_size = 3 * 1024 * 1024 + 513;
        let payload: Vec<u8> = (0usize..total_size)
            .map(|i| (i.wrapping_mul(131) ^ 0x3C) as u8)
            .collect();
        fs::write(&big, &payload).unwrap();
        let src_meta = fs::metadata(&big).unwrap();
        let src_mtime = crate::sys_io::file_mtime_ms(&src_meta);

        // 1. Send only the first chunk [0, 1MB) and disconnect abruptly (no EndOfStream).
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut c1 = TcpStream::connect(addr).unwrap();
        let (s1, _) = listener.accept().unwrap();

        let rx_dst = dst_dir.clone();
        let rx_stats1 = Arc::new(TransferStats::new(vec!["rx0".into()]));
        let rx1 = thread::spawn(move || {
            run_receiver(
                vec![DataChannel {
                    label: "rx0".into(),
                    stream: s1,
                }],
                rx_dst,
                StorageType::Ssd,
                rx_stats1,
            )
        });

        let mp = FileMetaPayload {
            size: total_size as u64,
            mtime_ms: src_mtime,
            mode: 0o644,
            rel_path: "movie.bin".into(),
        }
        .encode()
        .unwrap();
        let mhdr = DataFrameHeader::new(FrameType::FileMeta, 0, 1, 0, mp.len() as u32, 0);
        c1.write_all(&mhdr.encode()).unwrap();
        c1.write_all(&mp).unwrap();

        let first_len = 1024 * 1024;
        let csum = chunk_checksum32(&payload[..first_len], 1, 0);
        let dhdr = DataFrameHeader::new(
            FrameType::DataChunk,
            FLAG_HAS_CHECKSUM,
            1,
            0,
            first_len as u32,
            csum,
        );
        c1.write_all(&dhdr.encode()).unwrap();
        c1.write_all(&payload[..first_len]).unwrap();
        drop(c1);

        assert!(rx1.join().unwrap().is_err());

        let final_p = dst_dir.join("movie.bin");
        let part_p = part_path(&final_p);
        let meta_p = meta_path(&final_p);
        assert!(!final_p.exists(), "final file must not exist while incomplete");
        assert!(part_p.exists(), ".part file must exist while incomplete");
        assert!(meta_p.exists(), ".part.hfx sidecar must exist while incomplete");

        // 2. Inspect resume state and resume only the remaining bytes.
        let cands = collect_resume_candidates(&[big.clone()], 16);
        assert_eq!(cands.len(), 1);
        let states = inspect_resume_states(&dst_dir, &cands);
        assert_eq!(
            states[0],
            FileResumeState::Partial(vec![(0, first_len as u64)])
        );
        let mut resume_map = ResumeMap::new();
        resume_map.insert(cands[0].rel_path.clone(), states[0].clone());

        let c2 = TcpStream::connect(addr).unwrap();
        let (s2, _) = listener.accept().unwrap();
        let tx_stats2 = Arc::new(TransferStats::new(vec!["tx0".into()]));
        let rx_stats2 = Arc::new(TransferStats::new(vec!["rx0".into()]));
        let rx_dst2 = dst_dir.clone();
        let rx2 = thread::spawn(move || {
            run_receiver(
                vec![DataChannel {
                    label: "rx0".into(),
                    stream: s2,
                }],
                rx_dst2,
                StorageType::Ssd,
                rx_stats2,
            )
        });
        run_sender_with_resume(
            vec![DataChannel {
                label: "tx0".into(),
                stream: c2,
            }],
            vec![big],
            ChecksumMode::Fast32,
            Arc::clone(&tx_stats2),
            None,
            resume_map,
        )
        .unwrap();
        rx2.join().unwrap().unwrap();

        // Only the remaining ~2MB+513B should have been sent.
        assert_eq!(
            tx_stats2.snapshot().total_bytes,
            (total_size - first_len) as u64
        );
        assert!(final_p.exists());
        assert!(!part_p.exists());
        assert!(!meta_p.exists());
        assert_eq!(fs::read(&final_p).unwrap(), payload);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn dual_channel_failover_completes_when_one_channel_drops() {
        use crate::resume::{meta_path, part_path};

        let base = std::env::temp_dir().join(format!("hfx2-failover-test-{}", std::process::id()));
        let src_dir = base.join("src");
        let dst_dir = base.join("dst");
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&src_dir).unwrap();
        fs::create_dir_all(&dst_dir).unwrap();

        let big = src_dir.join("archive.bin");
        let total_size = 8 * 1024 * 1024 + 777;
        let payload: Vec<u8> = (0usize..total_size)
            .map(|i| (i.wrapping_mul(17) ^ 0xA5) as u8)
            .collect();
        fs::write(&big, &payload).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        // Channel 0: healthy. Channel 1: receiver closes immediately after connect to simulate drop.
        let c0 = TcpStream::connect(addr).unwrap();
        let (s0, _) = listener.accept().unwrap();
        let c1 = TcpStream::connect(addr).unwrap();
        let (s1, _) = listener.accept().unwrap();
        // Shut down s1 so channel 1 disconnects during transfer while channel 0 stays healthy.
        let _ = s1.shutdown(std::net::Shutdown::Both);

        let rx_dst = dst_dir.clone();
        let rx_stats = Arc::new(TransferStats::new(vec!["usb".into(), "wifi".into()]));
        let rx = thread::spawn(move || {
            run_receiver(
                vec![
                    DataChannel {
                        label: "usb".into(),
                        stream: s0,
                    },
                    DataChannel {
                        label: "wifi".into(),
                        stream: s1,
                    },
                ],
                rx_dst,
                StorageType::Hdd,
                rx_stats,
            )
        });

        let tx_stats = Arc::new(TransferStats::new(vec!["usb".into(), "wifi".into()]));
        run_sender(
            vec![
                DataChannel {
                    label: "usb".into(),
                    stream: c0,
                },
                DataChannel {
                    label: "wifi".into(),
                    stream: c1,
                },
            ],
            vec![big],
            ChecksumMode::Fast32,
            tx_stats,
        )
        .unwrap();
        rx.join().unwrap().unwrap();

        let final_p = dst_dir.join("archive.bin");
        assert!(final_p.exists());
        assert!(!part_path(&final_p).exists());
        assert!(!meta_path(&final_p).exists());
        assert_eq!(fs::read(&final_p).unwrap(), payload);
        let _ = fs::remove_dir_all(&base);
    }
}
