//! Resumable transfer primitives: `.part` / `.part.hfx` path naming, coalesced byte-range
//! tracking (`IntervalSet`), atomic sidecar persistence, and HFX2 resume negotiation messages.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::protocol::{get_str_u32, put_str_u32};
use crate::scheduler::safe_join;
use crate::sys_io::file_mtime_ms;

pub const PART_SUFFIX: &str = ".part";
pub const META_SUFFIX: &str = ".part.hfx";
pub const RESUME_META_MAGIC: &[u8; 4] = b"HFXP";
pub const RESUME_META_VERSION: u16 = 1;
const MAX_RESUME_RANGES: usize = 65_536;

/// Appends `.part` to the full path (preserving the original extension, e.g. `a.mp4` -> `a.mp4.part`).
pub fn part_path(final_path: &Path) -> PathBuf {
    let mut os = final_path.as_os_str().to_os_string();
    os.push(PART_SUFFIX);
    PathBuf::from(os)
}

/// Appends `.part.hfx` to the full path for the resumable state sidecar.
pub fn meta_path(final_path: &Path) -> PathBuf {
    let mut os = final_path.as_os_str().to_os_string();
    os.push(META_SUFFIX);
    PathBuf::from(os)
}

fn meta_tmp_path(final_path: &Path) -> PathBuf {
    let mut os = final_path.as_os_str().to_os_string();
    os.push(META_SUFFIX);
    os.push(".tmp");
    PathBuf::from(os)
}

/// Sorted, non-overlapping, merged half-open byte intervals `[start, end)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IntervalSet {
    ranges: Vec<(u64, u64)>,
}

impl IntervalSet {
    pub fn new() -> Self {
        Self { ranges: Vec::new() }
    }

    pub fn from_ranges(raw: Vec<(u64, u64)>) -> Self {
        let mut set = Self::new();
        for (s, e) in raw {
            if s < e {
                set.add(s, e);
            }
        }
        set
    }

    /// Inserts `[start, end)` and merges any overlapping or adjacent intervals.
    pub fn add(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        // Find first interval whose end >= start (could merge or overlap).
        let mut idx = self.ranges.partition_point(|&(_, e)| e < start);
        let mut new_s = start;
        let mut new_e = end;
        let start_idx = idx;
        while idx < self.ranges.len() && self.ranges[idx].0 <= new_e {
            new_s = new_s.min(self.ranges[idx].0);
            new_e = new_e.max(self.ranges[idx].1);
            idx += 1;
        }
        if start_idx == idx {
            self.ranges.insert(start_idx, (new_s, new_e));
        } else {
            self.ranges[start_idx] = (new_s, new_e);
            if idx > start_idx + 1 {
                self.ranges.drain(start_idx + 1..idx);
            }
        }
    }

    #[inline]
    pub fn is_complete(&self, total_size: u64) -> bool {
        if total_size == 0 {
            return true;
        }
        self.ranges.len() == 1 && self.ranges[0].0 == 0 && self.ranges[0].1 >= total_size
    }

    pub fn covered_bytes(&self) -> u64 {
        self.ranges.iter().map(|&(s, e)| e - s).sum()
    }

    pub fn max_end(&self) -> u64 {
        self.ranges.last().map(|&(_, e)| e).unwrap_or(0)
    }

    pub fn ranges(&self) -> &[(u64, u64)] {
        &self.ranges
    }

    pub fn missing_ranges(&self, total_size: u64) -> Vec<(u64, u64)> {
        missing_ranges(total_size, &self.ranges)
    }
}

/// Computes the complement of `done` within `[0, total_size)`.
pub fn missing_ranges(total_size: u64, done: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut normalized = IntervalSet::from_ranges(done.to_vec());
    let mut out = Vec::new();
    let mut cursor = 0u64;
    for &(s, e) in normalized.ranges() {
        let cs = s.min(total_size);
        let ce = e.min(total_size);
        if cursor < cs {
            out.push((cursor, cs));
        }
        if ce > cursor {
            cursor = ce;
        }
        if cursor >= total_size {
            break;
        }
    }
    if cursor < total_size {
        out.push((cursor, total_size));
    }
    // Suppress unused-mut lint on normalized if optimized away.
    let _ = &mut normalized;
    out
}

/// On-disk resume sidecar stored at `<final_path>.part.hfx`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeMeta {
    pub total_size: u64,
    pub mtime_ms: i64,
    pub ranges: Vec<(u64, u64)>,
}

impl ResumeMeta {
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        if self.ranges.len() > MAX_RESUME_RANGES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "too many resume ranges",
            ));
        }
        let mut buf = Vec::with_capacity(26 + self.ranges.len() * 16);
        buf.extend_from_slice(RESUME_META_MAGIC);
        buf.extend_from_slice(&RESUME_META_VERSION.to_le_bytes());
        buf.extend_from_slice(&self.total_size.to_le_bytes());
        buf.extend_from_slice(&self.mtime_ms.to_le_bytes());
        buf.extend_from_slice(&(self.ranges.len() as u32).to_le_bytes());
        for &(s, e) in &self.ranges {
            buf.extend_from_slice(&s.to_le_bytes());
            buf.extend_from_slice(&e.to_le_bytes());
        }
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < 26 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated resume meta",
            ));
        }
        if &bytes[0..4] != RESUME_META_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bad resume meta magic",
            ));
        }
        let version = u16::from_le_bytes([bytes[4], bytes[5]]);
        if version != RESUME_META_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unsupported resume meta version: {version}"),
            ));
        }
        let total_size = u64::from_le_bytes(bytes[6..14].try_into().unwrap());
        let mtime_ms = i64::from_le_bytes(bytes[14..22].try_into().unwrap());
        let count = u32::from_le_bytes(bytes[22..26].try_into().unwrap()) as usize;
        if count > MAX_RESUME_RANGES || bytes.len() != 26 + count * 16 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid resume meta range count/length",
            ));
        }
        let mut ranges = Vec::with_capacity(count);
        let mut cur = 26usize;
        for _ in 0..count {
            let s = u64::from_le_bytes(bytes[cur..cur + 8].try_into().unwrap());
            let e = u64::from_le_bytes(bytes[cur + 8..cur + 16].try_into().unwrap());
            cur += 16;
            if s < e && e <= total_size {
                ranges.push((s, e));
            }
        }
        let set = IntervalSet::from_ranges(ranges);
        Ok(Self {
            total_size,
            mtime_ms,
            ranges: set.ranges().to_vec(),
        })
    }

    /// Atomically writes `<final_path>.part.hfx` via temp file + rename.
    pub fn save_atomic(final_path: &Path, total_size: u64, mtime_ms: i64, ranges: &[(u64, u64)]) -> io::Result<()> {
        if ranges.is_empty() || total_size == 0 {
            return Ok(());
        }
        let meta = Self {
            total_size,
            mtime_ms,
            ranges: ranges.to_vec(),
        };
        let bytes = meta.encode()?;
        let tmp = meta_tmp_path(final_path);
        let dst = meta_path(final_path);
        if let Some(parent) = dst.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        {
            let mut f = File::create(&tmp)?;
            f.write_all(&bytes)?;
            let _ = f.flush();
        }
        fs::rename(&tmp, &dst)?;
        Ok(())
    }

    /// Loads and validates resume intervals against the existing `.part` file and expected `(size, mtime_ms)`.
    pub fn load_valid(
        final_path: &Path,
        expected_size: u64,
        expected_mtime_ms: i64,
    ) -> Option<Vec<(u64, u64)>> {
        if expected_size == 0 {
            return None;
        }
        let part = part_path(final_path);
        let part_meta = fs::metadata(&part).ok()?;
        if !part_meta.is_file() {
            return None;
        }
        let raw = fs::read(meta_path(final_path)).ok()?;
        let parsed = Self::decode(&raw).ok()?;
        if parsed.total_size != expected_size {
            return None;
        }
        // Only reject on mtime mismatch when both sides carry a valid positive mtime.
        if parsed.mtime_ms > 0 && expected_mtime_ms > 0 && parsed.mtime_ms != expected_mtime_ms {
            return None;
        }
        if parsed.ranges.is_empty() {
            return None;
        }
        let max_end = parsed.ranges.last().map(|&(_, e)| e).unwrap_or(0);
        if part_meta.len() < max_end {
            return None;
        }
        Some(parsed.ranges)
    }
}

/// Removes `<final_path>.part.hfx` and any leftover `.tmp` file.
pub fn cleanup_meta(final_path: &Path) {
    let _ = fs::remove_file(meta_path(final_path));
    let _ = fs::remove_file(meta_tmp_path(final_path));
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumeCandidate {
    pub rel_path: String,
    pub size: u64,
    pub mtime_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileResumeState {
    None,
    Complete,
    Partial(Vec<(u64, u64)>),
}

pub fn encode_resume_query(dest_dir: &str, candidates: &[ResumeCandidate]) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(8 + dest_dir.len() + candidates.len() * 32);
    put_str_u32(&mut buf, dest_dir)?;
    buf.extend_from_slice(&(candidates.len() as u32).to_le_bytes());
    for c in candidates {
        put_str_u32(&mut buf, &c.rel_path)?;
        buf.extend_from_slice(&c.size.to_le_bytes());
        buf.extend_from_slice(&c.mtime_ms.to_le_bytes());
    }
    Ok(buf)
}

pub fn decode_resume_query(buf: &[u8]) -> io::Result<(String, Vec<ResumeCandidate>)> {
    let mut cur = 0usize;
    let dest_dir = get_str_u32(buf, &mut cur)?;
    if cur + 4 > buf.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "truncated RESUME_QUERY count",
        ));
    }
    let count = u32::from_le_bytes(buf[cur..cur + 4].try_into().unwrap()) as usize;
    cur += 4;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let rel_path = get_str_u32(buf, &mut cur)?;
        if cur + 16 > buf.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated RESUME_QUERY entry",
            ));
        }
        let size = u64::from_le_bytes(buf[cur..cur + 8].try_into().unwrap());
        let mtime_ms = i64::from_le_bytes(buf[cur + 8..cur + 16].try_into().unwrap());
        cur += 16;
        out.push(ResumeCandidate {
            rel_path,
            size,
            mtime_ms,
        });
    }
    Ok((dest_dir, out))
}

pub fn encode_resume_resp(states: &[FileResumeState]) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(4 + states.len() * 8);
    buf.extend_from_slice(&(states.len() as u32).to_le_bytes());
    for st in states {
        match st {
            FileResumeState::None => buf.push(0),
            FileResumeState::Complete => buf.push(1),
            FileResumeState::Partial(ranges) => {
                buf.push(2);
                let cnt = u32::try_from(ranges.len()).map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidInput, "too many resume ranges")
                })?;
                buf.extend_from_slice(&cnt.to_le_bytes());
                for &(s, e) in ranges {
                    buf.extend_from_slice(&s.to_le_bytes());
                    buf.extend_from_slice(&e.to_le_bytes());
                }
            }
        }
    }
    Ok(buf)
}

pub fn decode_resume_resp(buf: &[u8]) -> io::Result<Vec<FileResumeState>> {
    if buf.len() < 4 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "truncated RESUME_RESP",
        ));
    }
    let count = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
    let mut cur = 4usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if cur >= buf.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated RESUME_RESP tag",
            ));
        }
        let tag = buf[cur];
        cur += 1;
        match tag {
            0 => out.push(FileResumeState::None),
            1 => out.push(FileResumeState::Complete),
            2 => {
                if cur + 4 > buf.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "truncated RESUME_RESP range count",
                    ));
                }
                let rcnt = u32::from_le_bytes(buf[cur..cur + 4].try_into().unwrap()) as usize;
                cur += 4;
                if rcnt > MAX_RESUME_RANGES || cur + rcnt * 16 > buf.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid RESUME_RESP ranges",
                    ));
                }
                let mut ranges = Vec::with_capacity(rcnt);
                for _ in 0..rcnt {
                    let s = u64::from_le_bytes(buf[cur..cur + 8].try_into().unwrap());
                    let e = u64::from_le_bytes(buf[cur + 8..cur + 16].try_into().unwrap());
                    cur += 16;
                    if s < e {
                        ranges.push((s, e));
                    }
                }
                out.push(FileResumeState::Partial(ranges));
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown RESUME_RESP tag: {tag}"),
                ));
            }
        }
    }
    Ok(out)
}

/// Checks `dest_root` for each candidate to report whether it is already complete,
/// partially received in `.part` + `.part.hfx`, or needs a full transfer.
pub fn inspect_resume_states(dest_root: &Path, candidates: &[ResumeCandidate]) -> Vec<FileResumeState> {
    candidates
        .iter()
        .map(|c| {
            let Ok(abs) = safe_join(dest_root, &c.rel_path) else {
                return FileResumeState::None;
            };
            // First check if a valid partial file exists.
            if let Some(ranges) = ResumeMeta::load_valid(&abs, c.size, c.mtime_ms) {
                let set = IntervalSet::from_ranges(ranges);
                if set.is_complete(c.size) {
                    // Self-heal an interrupted rename if `.part` actually has every byte.
                    let part = part_path(&abs);
                    if fs::rename(&part, &abs).is_ok() {
                        cleanup_meta(&abs);
                        return FileResumeState::Complete;
                    }
                    return FileResumeState::None;
                }
                return FileResumeState::Partial(set.ranges().to_vec());
            }
            // Otherwise check if final file already exists with identical size and mtime.
            if let Ok(meta) = fs::metadata(&abs) {
                if meta.is_file() && meta.len() == c.size {
                    let dst_mtime = file_mtime_ms(&meta);
                    // Only treat as complete when mtime matches (both > 0), preventing
                    // false skips of same-size modified files.
                    if c.mtime_ms > 0 && dst_mtime > 0 && (dst_mtime - c.mtime_ms).abs() <= 2000 {
                        return FileResumeState::Complete;
                    }
                }
            }
            FileResumeState::None
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn part_and_meta_paths_preserve_extension() {
        let p = Path::new("/sdcard/Download/video.mp4");
        assert_eq!(part_path(p), PathBuf::from("/sdcard/Download/video.mp4.part"));
        assert_eq!(
            meta_path(p),
            PathBuf::from("/sdcard/Download/video.mp4.part.hfx")
        );
    }

    #[test]
    fn interval_set_merges_and_computes_missing() {
        let mut s = IntervalSet::new();
        s.add(10, 20);
        s.add(0, 5);
        s.add(5, 10);
        s.add(15, 30);
        assert_eq!(s.ranges(), &[(0, 30)]);
        assert_eq!(s.covered_bytes(), 30);
        assert!(!s.is_complete(40));
        assert_eq!(s.missing_ranges(40), vec![(30, 40)]);
        s.add(30, 40);
        assert!(s.is_complete(40));
        assert!(s.missing_ranges(40).is_empty());

        // Out-of-order hole
        let h = IntervalSet::from_ranges(vec![(0, 10), (20, 30), (40, 50)]);
        assert_eq!(h.missing_ranges(60), vec![(10, 20), (30, 40), (50, 60)]);
    }

    #[test]
    fn resume_meta_atomic_roundtrip_and_validation() {
        let base = std::env::temp_dir().join(format!("hfx-resume-meta-{}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        fs::create_dir_all(&base).unwrap();
        let final_p = base.join("movie.mkv");
        let part_p = part_path(&final_p);
        fs::write(&part_p, vec![0u8; 1024]).unwrap();

        ResumeMeta::save_atomic(&final_p, 2048, 1_700_000_000_000, &[(0, 512), (768, 1024)])
            .unwrap();
        assert_eq!(
            ResumeMeta::load_valid(&final_p, 2048, 1_700_000_000_000),
            Some(vec![(0, 512), (768, 1024)])
        );
        // Size mismatch invalidates
        assert_eq!(
            ResumeMeta::load_valid(&final_p, 4096, 1_700_000_000_000),
            None
        );
        // Mtime mismatch invalidates
        assert_eq!(
            ResumeMeta::load_valid(&final_p, 2048, 1_700_000_005_000),
            None
        );
        // Truncated .part invalidates
        fs::write(&part_p, vec![0u8; 512]).unwrap();
        assert_eq!(
            ResumeMeta::load_valid(&final_p, 2048, 1_700_000_000_000),
            None
        );

        cleanup_meta(&final_p);
        assert!(!meta_path(&final_p).exists());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn resume_wire_roundtrip() {
        let cands = vec![
            ResumeCandidate {
                rel_path: "a.bin".into(),
                size: 100,
                mtime_ms: 1234,
            },
            ResumeCandidate {
                rel_path: "sub/b.bin".into(),
                size: 5000,
                mtime_ms: 5678,
            },
        ];
        let q = encode_resume_query("/sdcard/dl", &cands).unwrap();
        let (dir, dec_cands) = decode_resume_query(&q).unwrap();
        assert_eq!(dir, "/sdcard/dl");
        assert_eq!(dec_cands, cands);

        let states = vec![
            FileResumeState::Complete,
            FileResumeState::Partial(vec![(0, 1024), (2048, 3072)]),
        ];
        let r = encode_resume_resp(&states).unwrap();
        let dec_states = decode_resume_resp(&r).unwrap();
        assert_eq!(dec_states, states);
    }
}
