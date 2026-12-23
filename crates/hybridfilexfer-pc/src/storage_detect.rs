use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use hybridfilexfer_core::protocol::StorageType;

const CACHE_TTL_KNOWN: Duration = Duration::from_secs(300);
const CACHE_TTL_UNKNOWN: Duration = Duration::from_secs(60);

struct CacheEntry {
    value: Option<StorageType>,
    expires_at: Instant,
}

fn cache_lookup<K, F>(
    cache: &Mutex<HashMap<K, CacheEntry>>,
    key: K,
    now: Instant,
    probe: F,
) -> Option<StorageType>
where
    K: Eq + std::hash::Hash,
    F: FnOnce() -> Option<StorageType>,
{
    {
        let map = cache.lock().unwrap();
        if let Some(entry) = map.get(&key) {
            if now < entry.expires_at {
                return entry.value;
            }
        }
    }
    let value = probe();
    let ttl = if value.is_some() {
        CACHE_TTL_KNOWN
    } else {
        CACHE_TTL_UNKNOWN
    };
    let mut map = cache.lock().unwrap();
    map.insert(
        key,
        CacheEntry {
            value,
            expires_at: now + ttl,
        },
    );
    value
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageMode {
    Auto,
    Ssd,
    Hdd,
}

impl StorageMode {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "ssd" | "nvme" | "ufs" => Ok(Self::Ssd),
            "hdd" => Ok(Self::Hdd),
            _ => Err(format!("invalid storage type: {s}")),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Ssd => "ssd",
            Self::Hdd => "hdd",
        }
    }

    pub fn resolve(self, path: &Path) -> StorageType {
        match self {
            Self::Auto => detect_storage_type(path).unwrap_or(StorageType::Ssd),
            Self::Ssd => StorageType::Ssd,
            Self::Hdd => StorageType::Hdd,
        }
    }
}

/// Best-effort detection of whether `path` resides on a rotational HDD or solid-state SSD.
/// Returns `None` if the underlying device cannot be queried (e.g., network share, virtual disk).
pub fn detect_storage_type(path: &Path) -> Option<StorageType> {
    #[cfg(windows)]
    {
        return win::detect_windows(path);
    }
    #[cfg(target_os = "linux")]
    {
        return linux::detect_linux(path);
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = path;
        None
    }
}

#[cfg(windows)]
mod win {
    use std::ffi::c_void;
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    use std::path::Path;
    use std::ptr::{null, null_mut};

    use hybridfilexfer_core::protocol::StorageType;

    type Handle = *mut c_void;
    type Bool = i32;

    const INVALID_HANDLE_VALUE: Handle = -1isize as Handle;
    const FILE_SHARE_READ: u32 = 0x0000_0001;
    const FILE_SHARE_WRITE: u32 = 0x0000_0002;
    const OPEN_EXISTING: u32 = 3;
    const IOCTL_STORAGE_QUERY_PROPERTY: u32 = 0x002D_1400;
    const STORAGE_DEVICE_SEEK_PENALTY_PROPERTY: u32 = 7;
    const PROPERTY_STANDARD_QUERY: u32 = 0;

    #[repr(C)]
    struct StoragePropertyQuery {
        property_id: u32,
        query_type: u32,
        additional_parameters: [u8; 4],
    }

    #[repr(C)]
    struct DeviceSeekPenaltyDescriptor {
        version: u32,
        size: u32,
        incurs_seek_penalty: u8,
        _pad: [u8; 3],
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetVolumePathNameW(
            file_name: *const u16,
            volume_path_name: *mut u16,
            buffer_length: u32,
        ) -> Bool;
        fn GetVolumeNameForVolumeMountPointW(
            volume_mount_point: *const u16,
            volume_name: *mut u16,
            buffer_length: u32,
        ) -> Bool;
        fn CreateFileW(
            name: *const u16,
            access: u32,
            share_mode: u32,
            sec_attr: *const c_void,
            creation: u32,
            flags: u32,
            template: Handle,
        ) -> Handle;
        fn DeviceIoControl(
            device: Handle,
            io_control_code: u32,
            in_buffer: *const c_void,
            in_buffer_size: u32,
            out_buffer: *mut c_void,
            out_buffer_size: u32,
            bytes_returned: *mut u32,
            overlapped: *mut c_void,
        ) -> Bool;
        fn CloseHandle(h: Handle) -> Bool;
    }

    fn to_wide_nul(s: &std::ffi::OsStr) -> Vec<u16> {
        let mut v: Vec<u16> = s.encode_wide().collect();
        v.push(0);
        v
    }

    fn from_wide_nul(buf: &[u16]) -> String {
        let len = buf.iter().position(|&c| c == 0).unwrap_or(buf.len());
        std::ffi::OsString::from_wide(&buf[..len])
            .to_string_lossy()
            .into_owned()
    }

    fn existing_anchor(path: &Path) -> Option<std::path::PathBuf> {
        if path.as_os_str().is_empty() {
            return None;
        }
        let mut cur = Some(path);
        while let Some(p) = cur {
            if p.exists() {
                return Some(p.to_path_buf());
            }
            cur = p.parent();
        }
        // Fallback: preserve drive prefix like "G:\" even if folder doesn't exist yet.
        let s = path.to_string_lossy();
        let bytes = s.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            return Some(std::path::PathBuf::from(format!(
                "{}:\\",
                bytes[0] as char
            )));
        }
        None
    }

    fn volume_device_path(anchor: &Path) -> Option<String> {
        let wide = to_wide_nul(anchor.as_os_str());
        let mut vol_buf = vec![0u16; 512];
        let ok = unsafe {
            GetVolumePathNameW(wide.as_ptr(), vol_buf.as_mut_ptr(), vol_buf.len() as u32)
        };
        if ok == 0 {
            return None;
        }
        let vol_mount = from_wide_nul(&vol_buf);
        let bytes = vol_mount.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' && vol_mount.len() <= 3 {
            return Some(format!("\\\\.\\{}:", (bytes[0] as char).to_ascii_uppercase()));
        }
        // Handle mounted volume folders (e.g., C:\mnt\hdd\) via volume GUID name.
        let mount_w = to_wide_nul(std::ffi::OsStr::new(&vol_mount));
        let mut name_buf = vec![0u16; 128];
        let ok2 = unsafe {
            GetVolumeNameForVolumeMountPointW(
                mount_w.as_ptr(),
                name_buf.as_mut_ptr(),
                name_buf.len() as u32,
            )
        };
        if ok2 == 0 {
            return None;
        }
        let guid = from_wide_nul(&name_buf);
        let trimmed = guid.trim_end_matches('\\');
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    }

    pub(super) fn detect_windows(path: &Path) -> Option<StorageType> {
        use std::collections::HashMap;
        use std::sync::{Mutex, OnceLock};
        use std::time::Instant;

        static CACHE: OnceLock<Mutex<HashMap<String, super::CacheEntry>>> = OnceLock::new();

        let anchor = existing_anchor(path)?;
        let dev_path = volume_device_path(&anchor)?;
        let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
        super::cache_lookup(cache, dev_path.clone(), Instant::now(), || {
            query_seek_penalty(&dev_path)
        })
    }

    fn query_seek_penalty(dev_path: &str) -> Option<StorageType> {
        let dev_w = to_wide_nul(std::ffi::OsStr::new(dev_path));
        let handle = unsafe {
            CreateFileW(
                dev_w.as_ptr(),
                0,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                null(),
                OPEN_EXISTING,
                0,
                null_mut(),
            )
        };
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
            return None;
        }
        let query = StoragePropertyQuery {
            property_id: STORAGE_DEVICE_SEEK_PENALTY_PROPERTY,
            query_type: PROPERTY_STANDARD_QUERY,
            additional_parameters: [0; 4],
        };
        let mut desc = DeviceSeekPenaltyDescriptor {
            version: 0,
            size: 0,
            incurs_seek_penalty: 0,
            _pad: [0; 3],
        };
        let mut returned: u32 = 0;
        let ok = unsafe {
            DeviceIoControl(
                handle,
                IOCTL_STORAGE_QUERY_PROPERTY,
                &query as *const _ as *const c_void,
                std::mem::size_of::<StoragePropertyQuery>() as u32,
                &mut desc as *mut _ as *mut c_void,
                std::mem::size_of::<DeviceSeekPenaltyDescriptor>() as u32,
                &mut returned,
                null_mut(),
            )
        };
        unsafe {
            CloseHandle(handle);
        }
        if ok == 0 || (returned as usize) < 9 {
            return None;
        }
        if desc.incurs_seek_penalty != 0 {
            Some(StorageType::Hdd)
        } else {
            Some(StorageType::Ssd)
        }
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs;
    use std::os::unix::fs::MetadataExt;
    use std::path::{Path, PathBuf};

    use hybridfilexfer_core::protocol::StorageType;

    fn existing_anchor(path: &Path) -> Option<PathBuf> {
        if path.as_os_str().is_empty() {
            return None;
        }
        let mut cur = Some(path);
        while let Some(p) = cur {
            if p.exists() {
                return Some(p.to_path_buf());
            }
            cur = p.parent();
        }
        None
    }

    pub(super) fn detect_linux(path: &Path) -> Option<StorageType> {
        use std::collections::HashMap;
        use std::sync::{Mutex, OnceLock};
        use std::time::Instant;

        static CACHE: OnceLock<Mutex<HashMap<u64, super::CacheEntry>>> = OnceLock::new();

        let anchor = existing_anchor(path)?;
        let dev = fs::metadata(anchor).ok()?.dev();
        let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
        super::cache_lookup(cache, dev, Instant::now(), || query_rotational(dev))
    }

    fn query_rotational(dev: u64) -> Option<StorageType> {
        let major = ((dev >> 8) & 0xfff) | ((dev >> 32) & !0xfff);
        let minor = (dev & 0xff) | ((dev >> 12) & !0xff);
        let direct = PathBuf::from(format!("/sys/dev/block/{major}:{minor}/queue/rotational"));
        let parent = PathBuf::from(format!("/sys/dev/block/{major}:{minor}/../queue/rotational"));
        let raw = fs::read_to_string(&direct)
            .or_else(|_| fs::read_to_string(&parent))
            .ok()?;
        match raw.trim() {
            "1" => Some(StorageType::Hdd),
            "0" => Some(StorageType::Ssd),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_mode_parse_and_roundtrip() {
        assert_eq!(StorageMode::parse("auto").unwrap(), StorageMode::Auto);
        assert_eq!(StorageMode::parse("AUTO").unwrap(), StorageMode::Auto);
        assert_eq!(StorageMode::parse("ssd").unwrap(), StorageMode::Ssd);
        assert_eq!(StorageMode::parse("nvme").unwrap(), StorageMode::Ssd);
        assert_eq!(StorageMode::parse("hdd").unwrap(), StorageMode::Hdd);
        assert!(StorageMode::parse("tape").is_err());

        assert_eq!(StorageMode::Auto.as_str(), "auto");
        assert_eq!(StorageMode::Ssd.as_str(), "ssd");
        assert_eq!(StorageMode::Hdd.as_str(), "hdd");
    }

    #[test]
    fn explicit_modes_ignore_path() {
        assert_eq!(StorageMode::Ssd.resolve(Path::new("nonexistent")), StorageType::Ssd);
        assert_eq!(StorageMode::Hdd.resolve(Path::new("nonexistent")), StorageType::Hdd);
    }

    #[test]
    fn cache_reuses_entries_and_respects_ttl() {
        let cache: Mutex<HashMap<String, CacheEntry>> = Mutex::new(HashMap::new());
        let t0 = Instant::now();
        let mut calls = 0usize;

        let v1 = cache_lookup(&cache, "C:".to_string(), t0, || {
            calls += 1;
            Some(StorageType::Ssd)
        });
        let v2 = cache_lookup(&cache, "C:".to_string(), t0 + Duration::from_secs(10), || {
            calls += 1;
            Some(StorageType::Hdd)
        });
        assert_eq!(v1, Some(StorageType::Ssd));
        assert_eq!(v2, Some(StorageType::Ssd));
        assert_eq!(calls, 1);

        // Unknown results expire sooner than known results.
        let u1 = cache_lookup(&cache, "Z:".to_string(), t0, || {
            calls += 1;
            None
        });
        assert_eq!(u1, None);
        assert_eq!(calls, 2);
        let u2 = cache_lookup(
            &cache,
            "Z:".to_string(),
            t0 + CACHE_TTL_UNKNOWN + Duration::from_secs(1),
            || {
                calls += 1;
                Some(StorageType::Hdd)
            },
        );
        assert_eq!(u2, Some(StorageType::Hdd));
        assert_eq!(calls, 3);
        // Known C: is still cached before CACHE_TTL_KNOWN expires.
        let v3 = cache_lookup(
            &cache,
            "C:".to_string(),
            t0 + CACHE_TTL_UNKNOWN + Duration::from_secs(1),
            || {
                calls += 1;
                Some(StorageType::Hdd)
            },
        );
        assert_eq!(v3, Some(StorageType::Ssd));
        assert_eq!(calls, 3);
        // After CACHE_TTL_KNOWN expires, C: re-probes.
        let v4 = cache_lookup(
            &cache,
            "C:".to_string(),
            t0 + CACHE_TTL_KNOWN + Duration::from_secs(1),
            || {
                calls += 1;
                Some(StorageType::Hdd)
            },
        );
        assert_eq!(v4, Some(StorageType::Hdd));
        assert_eq!(calls, 4);
    }

    #[cfg(windows)]
    #[test]
    fn windows_detect_system_and_nonexistent_child() {
        let sys_drive = std::env::var("SystemDrive").unwrap_or_else(|_| "C:".into());
        let root = format!("{sys_drive}\\");
        let root_det = detect_storage_type(Path::new(&root));
        let child = Path::new(&root).join("hfx_nonexistent_subdir_for_detect_test");
        let child_det = detect_storage_type(&child);
        eprintln!("detect({root}) = {root_det:?}, detect({child:?}) = {child_det:?}");
        assert_eq!(root_det, child_det);
    }
}
