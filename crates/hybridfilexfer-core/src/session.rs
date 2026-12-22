use std::fs;
use std::io;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::protocol::{
    get_str_u32, put_str_u32, read_ctrl_frame, write_ctrl_frame, ChecksumMode, ControlOp,
    FileEntry, StorageType, CAP_RESUME,
};
use crate::resume::{
    decode_resume_query, decode_resume_resp, encode_resume_query, encode_resume_resp,
    inspect_resume_states,
};
use crate::scheduler::{collect_resume_candidates, ResumeMap, MAX_RESUME_CANDIDATES};
use crate::stats::TransferStats;
use crate::sys_io::file_mtime_ms;
use crate::transfer::{run_receiver, run_sender_with_resume, DataChannel};

pub fn encode_list_dir_resp(entries: &[FileEntry]) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(4 + entries.len() * 32);
    buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for e in entries {
        put_str_u32(&mut buf, &e.name)?;
        buf.extend_from_slice(&e.size.to_le_bytes());
        buf.extend_from_slice(&e.mtime_ms.to_le_bytes());
        buf.push(if e.is_dir { 1 } else { 0 });
    }
    Ok(buf)
}

pub fn decode_list_dir_resp(buf: &[u8]) -> io::Result<Vec<FileEntry>> {
    if buf.len() < 4 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated LIST_DIR_RESP"));
    }
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let mut cur = 4usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let name = get_str_u32(buf, &mut cur)?;
        if cur + 17 > buf.len() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated list entry"));
        }
        let size = u64::from_le_bytes(buf[cur..cur + 8].try_into().unwrap());
        let mtime_ms = i64::from_le_bytes(buf[cur + 8..cur + 16].try_into().unwrap());
        let is_dir = buf[cur + 16] != 0;
        cur += 17;
        out.push(FileEntry {
            name,
            size,
            mtime_ms,
            is_dir,
        });
    }
    Ok(out)
}

pub fn list_local_dir(path: &Path) -> io::Result<Vec<FileEntry>> {
    let mut entries = Vec::new();
    for item in fs::read_dir(path)? {
        let item = item?;
        let meta = item.metadata()?;
        entries.push(FileEntry {
            name: item.file_name().to_string_lossy().into_owned(),
            size: if meta.is_dir() { 0 } else { meta.len() },
            mtime_ms: file_mtime_ms(&meta),
            is_dir: meta.is_dir(),
        });
    }
    entries.sort_by(|a, b| b.is_dir.cmp(&a.is_dir).then_with(|| a.name.cmp(&b.name)));
    Ok(entries)
}

pub fn encode_push_request(dest_dir: &str) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(4 + dest_dir.len());
    put_str_u32(&mut buf, dest_dir)?;
    Ok(buf)
}

pub fn decode_push_request(buf: &[u8]) -> io::Result<String> {
    let mut cur = 0usize;
    get_str_u32(buf, &mut cur)
}

pub fn encode_pull_request(sources: &[String]) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(4 + sources.len() * 32);
    buf.extend_from_slice(&(sources.len() as u32).to_le_bytes());
    for s in sources {
        put_str_u32(&mut buf, s)?;
    }
    Ok(buf)
}

pub fn decode_pull_request(buf: &[u8]) -> io::Result<Vec<String>> {
    if buf.len() < 4 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated PULL request"));
    }
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let mut cur = 4usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        out.push(get_str_u32(buf, &mut cur)?);
    }
    Ok(out)
}

pub fn encode_transfer_done(total_bytes: u64, elapsed_ms: u64, err: Option<&str>) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(20 + err.map(|e| e.len()).unwrap_or(0));
    buf.extend_from_slice(&total_bytes.to_le_bytes());
    buf.extend_from_slice(&elapsed_ms.to_le_bytes());
    match err {
        None => buf.push(0),
        Some(msg) => {
            buf.push(1);
            put_str_u32(&mut buf, msg)?;
        }
    }
    Ok(buf)
}

pub fn decode_transfer_done(buf: &[u8]) -> io::Result<(u64, u64, Option<String>)> {
    if buf.len() < 17 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated TRANSFER_DONE"));
    }
    let total_bytes = u64::from_le_bytes(buf[0..8].try_into().unwrap());
    let elapsed_ms = u64::from_le_bytes(buf[8..16].try_into().unwrap());
    if buf[16] == 0 {
        Ok((total_bytes, elapsed_ms, None))
    } else {
        let mut cur = 17usize;
        let msg = get_str_u32(buf, &mut cur)?;
        Ok((total_bytes, elapsed_ms, Some(msg)))
    }
}

/// Client-side helper: queries the server for resumable `.part` / completed states before PUSH.
pub fn client_query_push_resume(
    ctrl: &mut TcpStream,
    sources: &[PathBuf],
    dest_dir: &str,
) -> io::Result<ResumeMap> {
    let candidates = collect_resume_candidates(sources, MAX_RESUME_CANDIDATES);
    if candidates.is_empty() {
        return Ok(ResumeMap::new());
    }
    let req = encode_resume_query(dest_dir, &candidates)?;
    write_ctrl_frame(ctrl, ControlOp::ResumeQuery, &req)?;
    let (op, payload) = read_ctrl_frame(ctrl)?;
    if op != ControlOp::ResumeResp {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected ResumeResp, got {op:?}"),
        ));
    }
    let states = decode_resume_resp(&payload)?;
    let mut map = ResumeMap::new();
    for (cand, st) in candidates.into_iter().zip(states.into_iter()) {
        map.insert(cand.rel_path, st);
    }
    Ok(map)
}

/// Client-side helper: waits for `TransferReady` during PULL while answering any `ResumeQuery`
/// sent by the server so the sender can skip already-received byte ranges.
pub fn client_await_pull_ready(ctrl: &mut TcpStream, dest_root: &Path) -> io::Result<()> {
    client_await_pull_ready_with_opts(ctrl, dest_root, false, None)
}

pub fn client_await_pull_ready_with_opts(
    ctrl: &mut TcpStream,
    dest_root: &Path,
    overwrite: bool,
    skipped_out: Option<&std::sync::atomic::AtomicU64>,
) -> io::Result<()> {
    loop {
        let (op, payload) = read_ctrl_frame(ctrl)?;
        match op {
            ControlOp::ResumeQuery => {
                let (_dir, candidates) = decode_resume_query(&payload)?;
                let states = if overwrite {
                    vec![crate::resume::FileResumeState::None; candidates.len()]
                } else {
                    let st = inspect_resume_states(dest_root, &candidates);
                    if let Some(counter) = skipped_out {
                        let n = st
                            .iter()
                            .filter(|s| matches!(s, crate::resume::FileResumeState::Complete))
                            .count() as u64;
                        counter.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
                    }
                    st
                };
                let resp = encode_resume_resp(&states)?;
                write_ctrl_frame(ctrl, ControlOp::ResumeResp, &resp)?;
            }
            ControlOp::TransferReady => return Ok(()),
            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "server not ready: {other:?} {}",
                        String::from_utf8_lossy(&payload)
                    ),
                ));
            }
        }
    }
}

/// Server-side loop handling one connected client session until Shutdown or disconnect.
/// For each transfer, `data_channels` are temporarily borrowed from the caller's pool.
pub fn serve_session(
    ctrl: &mut TcpStream,
    data_channels: &mut Option<Vec<DataChannel>>,
    root_dir: &Path,
    storage_type: StorageType,
    checksum_mode: ChecksumMode,
) -> io::Result<()> {
    serve_session_with_caps(ctrl, data_channels, root_dir, storage_type, checksum_mode, CAP_RESUME)
}

pub fn serve_session_with_caps(
    ctrl: &mut TcpStream,
    data_channels: &mut Option<Vec<DataChannel>>,
    root_dir: &Path,
    storage_type: StorageType,
    checksum_mode: ChecksumMode,
    negotiated_caps: u32,
) -> io::Result<()> {
    loop {
        let (op, payload) = match read_ctrl_frame(ctrl) {
            Ok(v) => v,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        };
        match op {
            ControlOp::Ping => {
                write_ctrl_frame(ctrl, ControlOp::Pong, &payload)?;
            }
            ControlOp::ListDir => {
                let mut cur = 0usize;
                let req = get_str_u32(&payload, &mut cur)?;
                let target = if req.is_empty() { root_dir.to_path_buf() } else { PathBuf::from(req) };
                match list_local_dir(&target) {
                    Ok(list) => {
                        let resp = encode_list_dir_resp(&list)?;
                        write_ctrl_frame(ctrl, ControlOp::ListDirResp, &resp)?;
                    }
                    Err(e) => {
                        write_ctrl_frame(ctrl, ControlOp::Error, e.to_string().as_bytes())?;
                    }
                }
            }
            ControlOp::Mkdir => {
                let mut cur = 0usize;
                let req = get_str_u32(&payload, &mut cur)?;
                let ok = fs::create_dir_all(Path::new(&req)).is_ok();
                write_ctrl_frame(ctrl, ControlOp::BoolResp, &[u8::from(ok)])?;
            }
            ControlOp::Delete => {
                let mut cur = 0usize;
                let req = get_str_u32(&payload, &mut cur)?;
                let p = Path::new(&req);
                let ok = if p.is_dir() {
                    fs::remove_dir_all(p).is_ok()
                } else {
                    fs::remove_file(p).is_ok()
                };
                write_ctrl_frame(ctrl, ControlOp::BoolResp, &[u8::from(ok)])?;
            }
            ControlOp::ResumeQuery => {
                let (dest_dir, candidates) = decode_resume_query(&payload)?;
                let target = if dest_dir.is_empty() {
                    root_dir.to_path_buf()
                } else {
                    PathBuf::from(dest_dir)
                };
                let states = inspect_resume_states(&target, &candidates);
                let resp = encode_resume_resp(&states)?;
                write_ctrl_frame(ctrl, ControlOp::ResumeResp, &resp)?;
            }
            ControlOp::RequestPush => {
                let dest_dir = decode_push_request(&payload)?;
                let chans = data_channels.take().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "no active data channels")
                })?;
                let labels: Vec<_> = chans.iter().map(|c| c.label.clone()).collect();
                let stats = Arc::new(TransferStats::new(labels));
                write_ctrl_frame(ctrl, ControlOp::TransferReady, &[])?;
                let res = run_receiver(chans, PathBuf::from(dest_dir), storage_type, Arc::clone(&stats));
                let snap = stats.snapshot();
                let done_payload = match &res {
                    Ok(()) => encode_transfer_done(
                        snap.total_bytes,
                        snap.elapsed.as_millis() as u64,
                        None,
                    )?,
                    Err(e) => encode_transfer_done(
                        snap.total_bytes,
                        snap.elapsed.as_millis() as u64,
                        Some(&e.to_string()),
                    )?,
                };
                let _ = write_ctrl_frame(ctrl, ControlOp::TransferDone, &done_payload);
                // Data streams are single-transfer unless re-established; clean return.
                return res;
            }
            ControlOp::RequestPull => {
                let sources = decode_pull_request(&payload)?;
                let paths: Vec<PathBuf> = sources.into_iter().map(PathBuf::from).collect();
                let chans = data_channels.take().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "no active data channels")
                })?;
                let labels: Vec<_> = chans.iter().map(|c| c.label.clone()).collect();
                let stats = Arc::new(TransferStats::new(labels));

                let mut resume_map = ResumeMap::new();
                if (negotiated_caps & CAP_RESUME) != 0 {
                    let candidates = collect_resume_candidates(&paths, MAX_RESUME_CANDIDATES);
                    if !candidates.is_empty() {
                        let q = encode_resume_query("", &candidates)?;
                        if write_ctrl_frame(ctrl, ControlOp::ResumeQuery, &q).is_ok() {
                            if let Ok((ControlOp::ResumeResp, resp_payload)) = read_ctrl_frame(ctrl)
                            {
                                if let Ok(states) = decode_resume_resp(&resp_payload) {
                                    for (cand, st) in candidates.into_iter().zip(states.into_iter())
                                    {
                                        resume_map.insert(cand.rel_path, st);
                                    }
                                }
                            }
                        }
                    }
                }

                write_ctrl_frame(ctrl, ControlOp::TransferReady, &[])?;
                let res =
                    run_sender_with_resume(chans, paths, checksum_mode, Arc::clone(&stats), None, resume_map);
                let snap = stats.snapshot();
                let done_payload = match &res {
                    Ok(()) => encode_transfer_done(
                        snap.total_bytes,
                        snap.elapsed.as_millis() as u64,
                        None,
                    )?,
                    Err(e) => encode_transfer_done(
                        snap.total_bytes,
                        snap.elapsed.as_millis() as u64,
                        Some(&e.to_string()),
                    )?,
                };
                let _ = write_ctrl_frame(ctrl, ControlOp::TransferDone, &done_payload);
                return res;
            }
            ControlOp::Shutdown => return Ok(()),
            other => {
                let msg = format!("unexpected control op: {other:?}");
                write_ctrl_frame(ctrl, ControlOp::Error, msg.as_bytes())?;
            }
        }
    }
}
