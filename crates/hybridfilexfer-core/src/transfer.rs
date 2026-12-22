use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Instant;

use crate::protocol::{
    chunk_checksum32, fast_checksum32, ChecksumMode, DataFrameHeader, FileMetaPayload, FrameType,
    StorageType, FLAG_HAS_CHECKSUM, FLAG_LAST_CHUNK,
};
use crate::scheduler::{safe_join, walk_sources, FileMetaJob, WorkItem, WorkQueue};
use crate::stats::TransferStats;
use crate::sys_io::{
    fadvise_dontneed, fadvise_sequential, read_at_all, send_header_and_file_chunk,
    send_header_and_slice, set_file_mtime_fd, write_at_all,
};

const HDD_REORDER_MEM_BUDGET: usize = 64 * 1024 * 1024;

pub struct DataChannel {
    pub label: String,
    pub stream: TcpStream,
}

pub fn run_sender(
    channels: Vec<DataChannel>,
    sources: Vec<PathBuf>,
    checksum_mode: ChecksumMode,
    stats: Arc<TransferStats>,
) -> io::Result<()> {
    run_sender_cancellable(channels, sources, checksum_mode, stats, None)
}

pub fn run_sender_cancellable(
    channels: Vec<DataChannel>,
    sources: Vec<PathBuf>,
    checksum_mode: ChecksumMode,
    stats: Arc<TransferStats>,
    cancel: Option<Arc<AtomicBool>>,
) -> io::Result<()> {
    if channels.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "no data channels"));
    }
    let queue = Arc::new(WorkQueue::new(channels.len()));
    let walk_q = Arc::clone(&queue);
    let walker = thread::Builder::new()
        .name("hfx-walk".into())
        .spawn(move || walk_sources(&walk_q, &sources))?;

    let mut first_err: Option<io::Error> = None;
    thread::scope(|scope| {
        let mut handles = Vec::with_capacity(channels.len());
        for (idx, mut ch) in channels.into_iter().enumerate() {
            let q = Arc::clone(&queue);
            let st = Arc::clone(&stats);
            let c = cancel.clone();
            let h = scope.spawn(move || -> io::Result<()> {
                let res = sender_worker(idx, &mut ch.stream, &q, checksum_mode, &st, c.as_deref());
                if res.is_err() {
                    q.abort();
                }
                res
            });
            handles.push(h);
        }
        for h in handles {
            match h.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some(io::Error::new(io::ErrorKind::Other, "sender thread panicked"));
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
    if let Some(e) = first_err {
        return Err(e);
    }
    Ok(())
}

fn sender_worker(
    channel_idx: usize,
    stream: &mut TcpStream,
    queue: &WorkQueue,
    checksum_mode: ChecksumMode,
    stats: &TransferStats,
    cancel: Option<&AtomicBool>,
) -> io::Result<()> {
    let mut announced_files: HashSet<u32> = HashSet::new();
    let mut open_file_cache: Option<(u32, Arc<File>)> = None;
    let mut reusable_buf: Vec<u8> = Vec::new();
    let mut pack_buf: Vec<u8> = Vec::new();

    while let Some(item) = queue.next_work(stats.channels[channel_idx].ema_bps()) {
        if cancel.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
            queue.abort();
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "transfer cancelled",
            ));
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
                send_header_and_slice(stream, &hdr.encode(), &pack_buf)?;
                stats.total_dirs.fetch_add(dirs.len() as u64, Ordering::Relaxed);
            }
            WorkItem::EmptyFile(meta) => {
                send_file_meta(stream, &meta)?;
                stats.add_file();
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
                    let mut f = File::open(&sf.abs_path)?;
                    f.read_exact(&mut pack_buf[start_pos..])?;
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
                send_header_and_slice(stream, &hdr.encode(), &pack_buf)?;
                stats.channels[channel_idx].record_chunk(total_payload, start.elapsed());
                stats.add_bytes(total_payload);
                stats.total_files.fetch_add(files.len() as u64, Ordering::Relaxed);
            }
            WorkItem::DataChunk(chunk) => {
                if announced_files.insert(chunk.meta.file_id) {
                    send_file_meta(stream, &chunk.meta)?;
                }
                let file = match &open_file_cache {
                    Some((id, f)) if *id == chunk.meta.file_id => Arc::clone(f),
                    _ => {
                        let f = File::open(&chunk.meta.abs_path)?;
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
                match checksum_mode {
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
                        )?;
                    }
                    ChecksumMode::Fast32 => {
                        flags |= FLAG_HAS_CHECKSUM;
                        if reusable_buf.len() < chunk.len as usize {
                            reusable_buf.resize(chunk.len as usize, 0);
                        }
                        let slice = &mut reusable_buf[..chunk.len as usize];
                        read_at_all(&file, chunk.offset, slice)?;
                        let csum = chunk_checksum32(slice, chunk.meta.file_id, chunk.offset);
                        let hdr = DataFrameHeader::new(
                            FrameType::DataChunk,
                            flags,
                            chunk.meta.file_id,
                            chunk.offset,
                            chunk.len,
                            csum,
                        );
                        send_header_and_slice(stream, &hdr.encode(), slice)?;
                    }
                }
                // Drop only the exact range we finished so other channels' reads aren't disturbed.
                fadvise_dontneed(&file, chunk.offset, chunk.len as u64);
                stats.channels[channel_idx].record_chunk(chunk.len as u64, start.elapsed());
                stats.add_bytes(chunk.len as u64);
                if chunk.is_last_chunk {
                    stats.add_file();
                }
            }
        }
    }

    let eos = DataFrameHeader::new(FrameType::EndOfStream, 0, 0, 0, 0, 0);
    send_header_and_slice(stream, &eos.encode(), &[])?;
    Ok(())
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
    file: File,
    total_size: u64,
    mtime_ms: i64,
    received: AtomicU64,
    finalized: AtomicBool,
}

impl OpenFileEntry {
    fn mark_written(&self, n: u64) -> bool {
        let now = self.received.fetch_add(n, Ordering::Relaxed) + n;
        if now >= self.total_size
            && self
                .finalized
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            set_file_mtime_fd(&self.file, self.mtime_ms);
            fadvise_dontneed(&self.file, 0, self.total_size);
            return true;
        }
        false
    }
}

struct FileTable {
    dest_root: PathBuf,
    files: Mutex<HashMap<u32, Arc<OpenFileEntry>>>,
    dirs: Mutex<HashSet<PathBuf>>,
}

impl FileTable {
    fn new(dest_root: PathBuf) -> Self {
        Self {
            dest_root,
            files: Mutex::new(HashMap::new()),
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

    fn register_file(&self, file_id: u32, meta: &FileMetaPayload) -> io::Result<Option<Arc<OpenFileEntry>>> {
        let abs = safe_join(&self.dest_root, &meta.rel_path)?;
        {
            let map = self.files.lock().unwrap();
            if let Some(existing) = map.get(&file_id) {
                return Ok(Some(Arc::clone(existing)));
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
            return Ok(None);
        }
        // Hold lock across insert so parallel FILE_META announcements share one FD cleanly.
        let mut map = self.files.lock().unwrap();
        if let Some(existing) = map.get(&file_id) {
            return Ok(Some(Arc::clone(existing)));
        }
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&abs)?;
        let entry = Arc::new(OpenFileEntry {
            file: f,
            total_size: meta.size,
            mtime_ms: meta.mtime_ms,
            received: AtomicU64::new(0),
            finalized: AtomicBool::new(false),
        });
        map.insert(file_id, Arc::clone(&entry));
        Ok(Some(entry))
    }

    fn get(&self, file_id: u32) -> Option<Arc<OpenFileEntry>> {
        self.files.lock().unwrap().get(&file_id).cloned()
    }

    fn remove(&self, file_id: u32) {
        self.files.lock().unwrap().remove(&file_id);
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
            if let Err(e) = write_at_all(&chunk.entry.file, off, &chunk.data) {
                let mut st = self.inner.lock().unwrap();
                st.error = Some(e);
                self.cv.notify_all();
                break;
            }
            {
                let mut st = self.inner.lock().unwrap();
                st.cursors.insert(fid, off + len);
            }
            if chunk.entry.mark_written(len) {
                table.remove(fid);
                let mut st = self.inner.lock().unwrap();
                st.cursors.remove(&fid);
                stats.add_file();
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
    let table = Arc::new(FileTable::new(dest_root));
    let hdd_writer = if storage_type == StorageType::Hdd {
        Some(Arc::new(HddReorderWriter::new()))
    } else {
        None
    };

    let mut first_err: Option<io::Error> = None;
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
            handles.push(scope.spawn(move || {
                recv_worker(idx, &mut ch.stream, &t, hw.as_deref(), &st, c.as_deref())
            }));
        }
        for h in handles {
            match h.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some(io::Error::new(io::ErrorKind::Other, "receiver thread panicked"));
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
    if let Some(hw) = hdd_writer {
        if let Some(e) = hw.take_error() {
            return Err(e);
        }
    }
    if let Some(e) = first_err {
        return Err(e);
    }
    Ok(())
}

fn recv_worker(
    channel_idx: usize,
    stream: &mut TcpStream,
    table: &FileTable,
    hdd_writer: Option<&HddReorderWriter>,
    stats: &TransferStats,
    cancel: Option<&AtomicBool>,
) -> io::Result<()> {
    let mut reusable_buf: Vec<u8> = Vec::new();
    let mut local_file_cache: HashMap<u32, Arc<OpenFileEntry>> = HashMap::new();

    loop {
        if cancel.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "transfer cancelled",
            ));
        }
        let hdr = DataFrameHeader::read_from(stream)?;
        let len = hdr.payload_len as usize;
        if hdr.hdr_ext_len > 0 {
            let mut skip = vec![0u8; hdr.hdr_ext_len as usize];
            stream.read_exact(&mut skip)?;
        }

        match hdr.frame_type {
            FrameType::EndOfStream => return Ok(()),
            FrameType::Error => {
                let mut msg = vec![0u8; len];
                if len > 0 {
                    stream.read_exact(&mut msg)?;
                }
                return Err(io::Error::new(
                    io::ErrorKind::Other,
                    format!("remote error: {}", String::from_utf8_lossy(&msg)),
                ));
            }
            FrameType::FileMeta => {
                if reusable_buf.len() < len {
                    reusable_buf.resize(len, 0);
                }
                stream.read_exact(&mut reusable_buf[..len])?;
                let meta = FileMetaPayload::decode(&reusable_buf[..len])?;
                if let Some(entry) = table.register_file(hdr.file_id, &meta)? {
                    local_file_cache.insert(hdr.file_id, entry);
                } else {
                    stats.add_file();
                }
            }
            FrameType::DirBatch => {
                if reusable_buf.len() < len {
                    reusable_buf.resize(len, 0);
                }
                stream.read_exact(&mut reusable_buf[..len])?;
                let count = decode_dir_batch(&reusable_buf[..len], table)?;
                stats.total_dirs.fetch_add(count, Ordering::Relaxed);
            }
            FrameType::SmallPack => {
                if reusable_buf.len() < len {
                    reusable_buf.resize(len, 0);
                }
                let start = Instant::now();
                stream.read_exact(&mut reusable_buf[..len])?;
                let slice = &reusable_buf[..len];
                if (hdr.flags & FLAG_HAS_CHECKSUM) != 0 && fast_checksum32(slice) != hdr.checksum {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "SMALL_PACK checksum mismatch",
                    ));
                }
                let (files, bytes) = decode_small_pack(slice, table)?;
                stats.channels[channel_idx].record_chunk(bytes, start.elapsed());
                stats.add_bytes(bytes);
                stats.total_files.fetch_add(files, Ordering::Relaxed);
            }
            FrameType::DataChunk => {
                let entry = match local_file_cache.get(&hdr.file_id) {
                    Some(e) => Arc::clone(e),
                    None => match table.get(hdr.file_id) {
                        Some(e) => {
                            local_file_cache.insert(hdr.file_id, Arc::clone(&e));
                            e
                        }
                        None => {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                format!("DATA_CHUNK for unknown file_id {}", hdr.file_id),
                            ));
                        }
                    },
                };
                let start = Instant::now();
                if let Some(hw) = hdd_writer {
                    let mut chunk_buf = vec![0u8; len];
                    if len > 0 {
                        stream.read_exact(&mut chunk_buf)?;
                    }
                    if (hdr.flags & FLAG_HAS_CHECKSUM) != 0
                        && chunk_checksum32(&chunk_buf, hdr.file_id, hdr.offset) != hdr.checksum
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "DATA_CHUNK checksum mismatch for file_id {} offset {}",
                                hdr.file_id, hdr.offset
                            ),
                        ));
                    }
                    hw.push(hdr.file_id, hdr.offset, entry, chunk_buf)?;
                } else {
                    if reusable_buf.len() < len {
                        reusable_buf.resize(len, 0);
                    }
                    let slice = &mut reusable_buf[..len];
                    if len > 0 {
                        stream.read_exact(slice)?;
                    }
                    if (hdr.flags & FLAG_HAS_CHECKSUM) != 0
                        && chunk_checksum32(slice, hdr.file_id, hdr.offset) != hdr.checksum
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "DATA_CHUNK checksum mismatch for file_id {} offset {}",
                                hdr.file_id, hdr.offset
                            ),
                        ));
                    }
                    write_at_all(&entry.file, hdr.offset, slice)?;
                    if entry.mark_written(len as u64) {
                        local_file_cache.remove(&hdr.file_id);
                        table.remove(hdr.file_id);
                        stats.add_file();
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
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&abs)?;
        write_at_all(&f, 0, data)?;
        set_file_mtime_fd(&f, mtime_ms);
        fadvise_dontneed(&f, 0, size as u64);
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
}
