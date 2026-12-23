//! Direct Windows WinUSB ADB transport (`--usb-mode winusb`).
//!
//! Talks straight to Android `adbd` over the existing Windows WinUSB ADB device interface
//! (`{F72FE0D4-CBCB-407D-8814-9ED673D0DD6B}`) with:
//! - Zero external crates, zero `adb.exe`, zero root, zero driver replacement (no Zadig).
//! - RSA-2048 token signing via Windows CryptoAPI using `~/.android/adbkey`.
//! - `RAW_IO = 1` + pipelined `OVERLAPPED` async TX ring (`tx_depth = 32`).
//! - ADB `delayed_ack` (32 MiB initial burst window per virtual stream).
//! - ZLP-free write payload sizing (`max_data - 512`).
//! - Decoupled USB RX thread -> bounded recycled buffer pool -> disk writer thread,
//!   eliminating disk write stalls from the USB receive loop.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

/// Extracts the top-level basename from a local or remote source path string.
pub fn source_basename(src: &str) -> Option<&str> {
    let trimmed = src.trim_end_matches(['/', '\\']);
    if trimmed.is_empty() {
        return None;
    }
    let name = trimmed.rsplit(['/', '\\']).next()?;
    if name.is_empty() || name == "." || name == ".." {
        None
    } else {
        Some(name)
    }
}

/// Splits a protocol relative path into `(top_level_root, is_top_level_file)`.
#[cfg_attr(not(windows), allow(dead_code))]
#[inline]
pub fn split_rel_root(rel_path: &str) -> (&str, bool) {
    match rel_path.find(['/', '\\']) {
        Some(idx) => (&rel_path[..idx], false),
        None => (rel_path, true),
    }
}

#[derive(Debug, Clone)]
pub struct BatchItemSnapshot {
    pub job_id: u64,
    pub started: bool,
    pub single_file_done: bool,
    pub single_file_skipped: bool,
    pub bytes: u64,
    pub files: u64,
    pub dirs: u64,
    pub skipped_files: u64,
    pub elapsed_ms: u64,
}

#[derive(Debug)]
struct BatchItemState {
    job_id: u64,
    started_at: Option<Instant>,
    finished_at: Option<Instant>,
    single_file_done: bool,
    single_file_skipped: bool,
    bytes: u64,
    files: u64,
    dirs: u64,
    skipped_files: u64,
}

/// Thread-safe per-item progress tracker allowing a multi-item batch to share one
/// reused WinUSB/HFX2 session while still updating each item's row in the history table.
pub struct BatchProgress {
    inner: Mutex<HashMap<String, BatchItemState>>,
    order: Vec<String>,
}

#[cfg_attr(not(windows), allow(dead_code))]
impl BatchProgress {
    pub fn new(entries: Vec<(String, u64)>) -> Self {
        let mut map = HashMap::with_capacity(entries.len());
        let mut order = Vec::with_capacity(entries.len());
        for (name, job_id) in entries {
            order.push(name.clone());
            map.insert(
                name,
                BatchItemState {
                    job_id,
                    started_at: None,
                    finished_at: None,
                    single_file_done: false,
                    single_file_skipped: false,
                    bytes: 0,
                    files: 0,
                    dirs: 0,
                    skipped_files: 0,
                },
            );
        }
        Self {
            inner: Mutex::new(map),
            order,
        }
    }

    pub fn record_bytes(&self, rel_root: &str, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let now = Instant::now();
        let mut map = self.inner.lock().unwrap();
        if let Some(st) = map.get_mut(rel_root) {
            st.started_at.get_or_insert(now);
            st.bytes = st.bytes.saturating_add(bytes);
        }
    }

    pub fn record_file_done(&self, rel_root: &str, is_top_level_file: bool) {
        let now = Instant::now();
        let mut map = self.inner.lock().unwrap();
        if let Some(st) = map.get_mut(rel_root) {
            st.started_at.get_or_insert(now);
            st.files = st.files.saturating_add(1);
            if is_top_level_file {
                st.single_file_done = true;
                st.finished_at.get_or_insert(now);
            }
        }
    }

    pub fn record_bytes_and_file_done(&self, rel_root: &str, bytes: u64, is_top_level_file: bool) {
        let now = Instant::now();
        let mut map = self.inner.lock().unwrap();
        if let Some(st) = map.get_mut(rel_root) {
            st.started_at.get_or_insert(now);
            st.bytes = st.bytes.saturating_add(bytes);
            st.files = st.files.saturating_add(1);
            if is_top_level_file {
                st.single_file_done = true;
                st.finished_at.get_or_insert(now);
            }
        }
    }

    pub fn record_dir(&self, rel_root: &str) {
        let now = Instant::now();
        let mut map = self.inner.lock().unwrap();
        if let Some(st) = map.get_mut(rel_root) {
            st.started_at.get_or_insert(now);
            st.dirs = st.dirs.saturating_add(1);
        }
    }

    pub fn record_skipped(&self, rel_root: &str, is_top_level_file: bool) {
        let now = Instant::now();
        let mut map = self.inner.lock().unwrap();
        if let Some(st) = map.get_mut(rel_root) {
            st.skipped_files = st.skipped_files.saturating_add(1);
            if is_top_level_file {
                st.single_file_skipped = true;
                st.finished_at.get_or_insert(now);
            }
        }
    }

    pub fn snapshot(&self) -> Vec<BatchItemSnapshot> {
        let now = Instant::now();
        let map = self.inner.lock().unwrap();
        let mut out = Vec::with_capacity(self.order.len());
        for key in &self.order {
            if let Some(st) = map.get(key) {
                let elapsed_ms = match (st.started_at, st.finished_at) {
                    (Some(s), Some(e)) => e.saturating_duration_since(s).as_millis() as u64,
                    (Some(s), None) => now.saturating_duration_since(s).as_millis() as u64,
                    _ => 0,
                };
                out.push(BatchItemSnapshot {
                    job_id: st.job_id,
                    started: st.started_at.is_some(),
                    single_file_done: st.single_file_done,
                    single_file_skipped: st.single_file_skipped,
                    bytes: st.bytes,
                    files: st.files,
                    dirs: st.dirs,
                    skipped_files: st.skipped_files,
                    elapsed_ms,
                });
            }
        }
        out
    }
}

#[cfg(not(windows))]
pub fn run_winusb_push_or_pull(
    _is_push: bool,
    _wifi_addrs: &[String],
    _wifi_streams: usize,
    _usb_streams: usize,
    _port: u16,
    _sources: &[String],
    _dest: &str,
    _storage_type: hybridfilexfer_core::protocol::StorageType,
    _checksum_mode: hybridfilexfer_core::protocol::ChecksumMode,
    _token: &str,
) -> Result<(), String> {
    Err("--usb-mode winusb is only supported on Windows".into())
}

#[cfg(not(windows))]
pub fn run_winusb_push_or_pull_with_stats(
    _is_push: bool,
    _wifi_addrs: &[String],
    _wifi_streams: usize,
    _usb_streams: usize,
    _port: u16,
    _sources: &[String],
    _dest: &str,
    _storage_type: hybridfilexfer_core::protocol::StorageType,
    _checksum_mode: hybridfilexfer_core::protocol::ChecksumMode,
    _token: &str,
    _stats_slot: Option<
        std::sync::Arc<std::sync::Mutex<Option<std::sync::Arc<hybridfilexfer_core::stats::TransferStats>>>>,
    >,
    _cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    _overwrite: bool,
    _skipped_counter: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
) -> Result<(), String> {
    Err("--usb-mode winusb is only supported on Windows".into())
}

#[cfg(not(windows))]
#[allow(clippy::too_many_arguments)]
pub fn run_winusb_push_or_pull_batch(
    _is_push: bool,
    _wifi_addrs: &[String],
    _wifi_streams: usize,
    _usb_streams: usize,
    _port: u16,
    _sources: &[String],
    _dest: &str,
    _storage_type: hybridfilexfer_core::protocol::StorageType,
    _checksum_mode: hybridfilexfer_core::protocol::ChecksumMode,
    _token: &str,
    _stats_slot: Option<
        std::sync::Arc<std::sync::Mutex<Option<std::sync::Arc<hybridfilexfer_core::stats::TransferStats>>>>,
    >,
    _cancel: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    _overwrite: bool,
    _skipped_counter: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    _batch_progress: Option<std::sync::Arc<BatchProgress>>,
) -> Result<(), String> {
    Err("--usb-mode winusb is only supported on Windows".into())
}

#[cfg(windows)]
pub use imp::{
    run_winusb_push_or_pull, run_winusb_push_or_pull_batch, run_winusb_push_or_pull_with_stats,
    winusb_connect_and_launch, winusb_delete, winusb_delete_batch, winusb_list_dir, winusb_mkdir,
};

#[cfg(windows)]
mod imp {
    use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
    use std::ffi::c_void;
    use std::fs::{self, File};
    use std::io::{self, Cursor, Read, Write};
    use std::net::{Shutdown, TcpStream};
    use std::os::windows::fs::FileExt;
    use std::path::{Path, PathBuf};
    use std::ptr::{null, null_mut};
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
    use std::thread;
    use std::time::{Duration, Instant};

    use hybridfilexfer_core::protocol::{
        chunk_checksum32, fast_checksum32, ChecksumMode, ChunkHasher32, ClientHello, ControlOp,
        DataFrameHeader, FileMetaPayload, FrameType, HandshakeStatus, ServerHello, StorageType,
        CAPS_DEFAULT, CAP_RESUME, DATA_HEADER_SIZE, DATA_MAGIC, FLAG_HAS_CHECKSUM,
        FLAG_LAST_CHUNK, PROTOCOL_VERSION,
    };
    use hybridfilexfer_core::resume::{
        cleanup_meta, decode_resume_query, decode_resume_resp, encode_resume_query,
        encode_resume_resp, inspect_resume_states, meta_path, part_path, IntervalSet, ResumeMeta,
    };
    use hybridfilexfer_core::scheduler::{
        collect_resume_candidates, safe_join, walk_sources, ChunkJob, ResumeMap, WorkItem,
        WorkQueue, MAX_RESUME_CANDIDATES,
    };
    use hybridfilexfer_core::session::{
        decode_transfer_done, encode_pull_request, encode_push_request,
    };
    use hybridfilexfer_core::stats::{format_bytes, format_speed, TransferStats};
    use hybridfilexfer_core::sys_io::{
        configure_data_timeouts, send_header_and_file_chunk, send_header_and_slice,
        set_file_mtime_fd, tune_data_socket, DEFAULT_SOCKET_BUF_BYTES,
    };

    // --- ADB Protocol Constants ---
    const A_CNXN: u32 = 0x4e58_4e43;
    const A_AUTH: u32 = 0x4854_5541;
    const A_OPEN: u32 = 0x4e45_504f;
    const A_OKAY: u32 = 0x5941_4b4f;
    const A_CLSE: u32 = 0x4553_4c43;
    const A_WRTE: u32 = 0x4554_5257;
    const A_VERSION_SKIP_CHECKSUM: u32 = 0x0100_0001;
    const ADB_AUTH_TOKEN: u32 = 1;
    const ADB_AUTH_SIGNATURE: u32 = 2;
    const ADB_AUTH_RSAPUBLICKEY: u32 = 3;
    const HOST_MAX_DATA: u32 = 1024 * 1024;
    const INITIAL_DELAYED_ACK_BYTES: u32 = 32 * 1024 * 1024;
    const DELAYED_ACK_BATCH_BYTES: u32 = 2 * 1024 * 1024;
    const RX_POOL_BUFFERS: usize = 96;
    const RX_RING_DEPTH: usize = 8;
    const RX_RING_BUF_SIZE: usize = 1024 * 1024;
    const TX_RING_DEPTH: usize = 32;
    const USB_REPLAY_WINDOW_BYTES: u64 = 32 * 1024 * 1024;
    const WIFI_REPLAY_WINDOW_BYTES: u64 = 16 * 1024 * 1024;
    const META_FLUSH_INTERVAL: Duration = Duration::from_secs(2);
    const USB_ACK_STALL_TIMEOUT: Duration = Duration::from_secs(10);
    /// Files up to 16 MiB are buffered in memory and written once directly to their final path.
    const SMALL_FILE_MEM_THRESHOLD: u64 = 16 * 1024 * 1024;
    /// Global cap across all concurrently in-flight in-memory files.
    const SMALL_FILE_MEM_BUDGET: u64 = 128 * 1024 * 1024;
    /// Only persist `.part.hfx` byte-range resume sidecars for files >= 256 MiB.
    const RESUME_MIN_SIZE: u64 = 256 * 1024 * 1024;
    /// Reorder window budget for HDD sequential chunk merging.
    const HDD_REORDER_MEM_BUDGET: usize = 64 * 1024 * 1024;
    /// Bounded queue depth for serialized HDD write jobs (SmallPack, <16 MiB files, empty files, dirs).
    const HDD_JOB_QUEUE_DEPTH: usize = 64;

    // --- Win32 / WinUSB / SetupAPI / CryptoAPI FFI ---
    type Handle = *mut c_void;
    type Bool = i32;
    const INVALID_HANDLE_VALUE: Handle = -1isize as Handle;
    const GENERIC_READ: u32 = 0x8000_0000;
    const GENERIC_WRITE: u32 = 0x4000_0000;
    const OPEN_EXISTING: u32 = 3;
    const FILE_ATTRIBUTE_NORMAL: u32 = 0x80;
    const FILE_FLAG_OVERLAPPED: u32 = 0x4000_0000;
    const DIGCF_PRESENT: u32 = 0x02;
    const DIGCF_DEVICEINTERFACE: u32 = 0x10;
    const ERROR_IO_PENDING: u32 = 997;
    const WAIT_TIMEOUT: u32 = 0x0000_0102;

    const SHORT_PACKET_TERMINATE: u32 = 0x01;
    const AUTO_CLEAR_STALL: u32 = 0x02;
    const PIPE_TRANSFER_TIMEOUT: u32 = 0x03;
    const RAW_IO: u32 = 0x07;
    const MAXIMUM_TRANSFER_SIZE: u32 = 0x08;
    const USBD_PIPE_TYPE_BULK: i32 = 2;

    const CRYPT_STRING_BASE64HEADER: u32 = 0;
    const X509_ASN_ENCODING: u32 = 1;
    const PKCS_7_ASN_ENCODING: u32 = 0x10000;
    const PKCS_PRIVATE_KEY_INFO: *const u8 = 44 as *const u8;
    const PKCS_RSA_PRIVATE_KEY: *const u8 = 43 as *const u8;
    const CRYPT_DECODE_ALLOC_FLAG: u32 = 0x8000;
    const PROV_RSA_FULL: u32 = 1;
    const CRYPT_VERIFYCONTEXT: u32 = 0xF000_0000;
    const CALG_SHA1: u32 = 0x0000_8004;
    const HP_HASHVAL: u32 = 2;
    const AT_KEYEXCHANGE: u32 = 1;
    const AT_SIGNATURE: u32 = 2;

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Guid {
        data1: u32,
        data2: u16,
        data3: u16,
        data4: [u8; 8],
    }

    // {F72FE0D4-CBCB-407D-8814-9ED673D0DD6B}
    const GUID_DEVINTERFACE_ADB: Guid = Guid {
        data1: 0xF72F_E0D4,
        data2: 0xCBCB,
        data3: 0x407D,
        data4: [0x88, 0x14, 0x9E, 0xD6, 0x73, 0xD0, 0xDD, 0x6B],
    };

    #[repr(C)]
    struct SpDeviceInterfaceData {
        cb_size: u32,
        interface_class_guid: Guid,
        flags: u32,
        reserved: usize,
    }

    #[repr(C)]
    struct UsbInterfaceDescriptor {
        b_length: u8,
        b_descriptor_type: u8,
        b_interface_number: u8,
        b_alternate_setting: u8,
        b_num_endpoints: u8,
        b_interface_class: u8,
        b_interface_sub_class: u8,
        b_interface_protocol: u8,
        i_interface: u8,
    }

    #[repr(C)]
    struct WinUsbPipeInformation {
        pipe_type: i32,
        pipe_id: u8,
        maximum_packet_size: u16,
        interval: u8,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Overlapped {
        internal: usize,
        internal_high: usize,
        offset: u32,
        offset_high: u32,
        h_event: Handle,
    }

    #[repr(C)]
    struct CryptDataBlob {
        cb_data: u32,
        pb_data: *mut u8,
    }

    #[repr(C)]
    struct CryptAlgorithmIdentifier {
        psz_obj_id: *mut i8,
        parameters: CryptDataBlob,
    }

    #[repr(C)]
    struct CryptPrivateKeyInfo {
        version: u32,
        algorithm: CryptAlgorithmIdentifier,
        private_key: CryptDataBlob,
        p_attributes: *mut c_void,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn CreateFileW(
            name: *const u16,
            access: u32,
            share_mode: u32,
            sec_attr: *const c_void,
            creation: u32,
            flags: u32,
            template: Handle,
        ) -> Handle;
        fn CloseHandle(h: Handle) -> Bool;
        fn GetLastError() -> u32;
        fn CreateEventW(
            sec_attr: *const c_void,
            manual_reset: Bool,
            initial_state: Bool,
            name: *const u16,
        ) -> Handle;
        fn ResetEvent(h: Handle) -> Bool;
        fn WaitForSingleObject(h: Handle, ms: u32) -> u32;
        fn LocalFree(p: *mut c_void) -> *mut c_void;
    }

    #[link(name = "setupapi")]
    extern "system" {
        fn SetupDiGetClassDevsW(
            class_guid: *const Guid,
            enumerator: *const u16,
            hwnd: Handle,
            flags: u32,
        ) -> Handle;
        fn SetupDiEnumDeviceInterfaces(
            dev_info: Handle,
            dev_data: *const c_void,
            interface_class_guid: *const Guid,
            member_index: u32,
            interface_data: *mut SpDeviceInterfaceData,
        ) -> Bool;
        fn SetupDiGetDeviceInterfaceDetailW(
            dev_info: Handle,
            interface_data: *mut SpDeviceInterfaceData,
            detail: *mut c_void,
            detail_size: u32,
            required_size: *mut u32,
            dev_data: *mut c_void,
        ) -> Bool;
        fn SetupDiDestroyDeviceInfoList(dev_info: Handle) -> Bool;
    }

    #[link(name = "winusb")]
    extern "system" {
        fn WinUsb_Initialize(device_handle: Handle, iface_handle: *mut Handle) -> Bool;
        fn WinUsb_Free(iface_handle: Handle) -> Bool;
        fn WinUsb_QueryInterfaceSettings(
            iface_handle: Handle,
            alt_setting: u8,
            desc: *mut UsbInterfaceDescriptor,
        ) -> Bool;
        fn WinUsb_QueryPipe(
            iface_handle: Handle,
            alt_setting: u8,
            pipe_index: u8,
            pipe_info: *mut WinUsbPipeInformation,
        ) -> Bool;
        fn WinUsb_SetPipePolicy(
            iface_handle: Handle,
            pipe_id: u8,
            policy_type: u32,
            value_length: u32,
            value: *const c_void,
        ) -> Bool;
        fn WinUsb_GetPipePolicy(
            iface_handle: Handle,
            pipe_id: u8,
            policy_type: u32,
            value_length: *mut u32,
            value: *mut c_void,
        ) -> Bool;
        fn WinUsb_ReadPipe(
            iface_handle: Handle,
            pipe_id: u8,
            buffer: *mut u8,
            buffer_length: u32,
            length_transferred: *mut u32,
            overlapped: *mut Overlapped,
        ) -> Bool;
        fn WinUsb_WritePipe(
            iface_handle: Handle,
            pipe_id: u8,
            buffer: *const u8,
            buffer_length: u32,
            length_transferred: *mut u32,
            overlapped: *mut Overlapped,
        ) -> Bool;
        fn WinUsb_GetOverlappedResult(
            iface_handle: Handle,
            overlapped: *mut Overlapped,
            transferred: *mut u32,
            wait: Bool,
        ) -> Bool;
        fn WinUsb_FlushPipe(iface_handle: Handle, pipe_id: u8) -> Bool;
        fn WinUsb_AbortPipe(iface_handle: Handle, pipe_id: u8) -> Bool;
    }

    #[link(name = "crypt32")]
    extern "system" {
        fn CryptStringToBinaryA(
            psz: *const u8,
            cch: u32,
            flags: u32,
            pb_binary: *mut u8,
            pcb_binary: *mut u32,
            pdw_skip: *mut u32,
            pdw_flags: *mut u32,
        ) -> Bool;
        fn CryptDecodeObjectEx(
            cert_encoding: u32,
            struct_type: *const u8,
            encoded: *const u8,
            encoded_len: u32,
            flags: u32,
            para: *const c_void,
            struct_info: *mut c_void,
            struct_info_len: *mut u32,
        ) -> Bool;
    }

    #[link(name = "advapi32")]
    extern "system" {
        fn CryptAcquireContextW(
            ph_prov: *mut usize,
            container: *const u16,
            provider: *const u16,
            prov_type: u32,
            flags: u32,
        ) -> Bool;
        fn CryptReleaseContext(h_prov: usize, flags: u32) -> Bool;
        fn CryptImportKey(
            h_prov: usize,
            pb_data: *const u8,
            dw_data_len: u32,
            h_pub_key: usize,
            dw_flags: u32,
            ph_key: *mut usize,
        ) -> Bool;
        fn CryptDestroyKey(h_key: usize) -> Bool;
        fn CryptCreateHash(
            h_prov: usize,
            algid: u32,
            h_key: usize,
            dw_flags: u32,
            ph_hash: *mut usize,
        ) -> Bool;
        fn CryptSetHashParam(
            h_hash: usize,
            dw_param: u32,
            pb_data: *const u8,
            dw_flags: u32,
        ) -> Bool;
        fn CryptSignHashW(
            h_hash: usize,
            dw_key_spec: u32,
            s_desc: *const u16,
            dw_flags: u32,
            pb_sig: *mut u8,
            pdw_sig_len: *mut u32,
        ) -> Bool;
        fn CryptDestroyHash(h_hash: usize) -> Bool;
    }

    fn last_err(ctx: &str) -> io::Error {
        let code = unsafe { GetLastError() };
        io::Error::new(
            io::ErrorKind::Other,
            format!("{ctx} failed (win32 err={code})"),
        )
    }

    fn default_adb_key_paths() -> (PathBuf, PathBuf) {
        let home = std::env::var_os("USERPROFILE")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(r"C:\Users\Default"));
        let dir = home.join(".android");
        (dir.join("adbkey"), dir.join("adbkey.pub"))
    }

    fn sign_adb_token(priv_pem_path: &Path, token: &[u8]) -> io::Result<Vec<u8>> {
        let pem = fs::read(priv_pem_path).map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("read adbkey {}: {e}", priv_pem_path.display()),
            )
        })?;
        unsafe {
            let mut der_len: u32 = 0;
            if CryptStringToBinaryA(
                pem.as_ptr(),
                pem.len() as u32,
                CRYPT_STRING_BASE64HEADER,
                null_mut(),
                &mut der_len,
                null_mut(),
                null_mut(),
            ) == 0
            {
                return Err(last_err("CryptStringToBinaryA(size)"));
            }
            let mut der = vec![0u8; der_len as usize];
            if CryptStringToBinaryA(
                pem.as_ptr(),
                pem.len() as u32,
                CRYPT_STRING_BASE64HEADER,
                der.as_mut_ptr(),
                &mut der_len,
                null_mut(),
                null_mut(),
            ) == 0
            {
                return Err(last_err("CryptStringToBinaryA(data)"));
            }
            der.truncate(der_len as usize);

            let mut pki_ptr: *mut CryptPrivateKeyInfo = null_mut();
            let mut pki_len: u32 = 0;
            if CryptDecodeObjectEx(
                X509_ASN_ENCODING | PKCS_7_ASN_ENCODING,
                PKCS_PRIVATE_KEY_INFO,
                der.as_ptr(),
                der.len() as u32,
                CRYPT_DECODE_ALLOC_FLAG,
                null(),
                &mut pki_ptr as *mut _ as *mut c_void,
                &mut pki_len,
            ) == 0
            {
                return Err(last_err("CryptDecodeObjectEx(PKCS_PRIVATE_KEY_INFO)"));
            }
            let pk_bytes = std::slice::from_raw_parts(
                (*pki_ptr).private_key.pb_data,
                (*pki_ptr).private_key.cb_data as usize,
            )
            .to_vec();
            LocalFree(pki_ptr as *mut c_void);

            let mut blob_ptr: *mut u8 = null_mut();
            let mut blob_len: u32 = 0;
            if CryptDecodeObjectEx(
                X509_ASN_ENCODING | PKCS_7_ASN_ENCODING,
                PKCS_RSA_PRIVATE_KEY,
                pk_bytes.as_ptr(),
                pk_bytes.len() as u32,
                CRYPT_DECODE_ALLOC_FLAG,
                null(),
                &mut blob_ptr as *mut _ as *mut c_void,
                &mut blob_len,
            ) == 0
            {
                return Err(last_err("CryptDecodeObjectEx(PKCS_RSA_PRIVATE_KEY)"));
            }
            let blob = std::slice::from_raw_parts(blob_ptr, blob_len as usize).to_vec();
            LocalFree(blob_ptr as *mut c_void);

            let ai_key_alg = u32::from_le_bytes([blob[4], blob[5], blob[6], blob[7]]);
            let key_spec = if ai_key_alg == 0x0000_2400 {
                AT_SIGNATURE
            } else {
                AT_KEYEXCHANGE
            };

            let mut h_prov: usize = 0;
            if CryptAcquireContextW(
                &mut h_prov,
                null(),
                null(),
                PROV_RSA_FULL,
                CRYPT_VERIFYCONTEXT,
            ) == 0
            {
                return Err(last_err("CryptAcquireContextW"));
            }
            let mut h_key: usize = 0;
            let res = (|| -> io::Result<Vec<u8>> {
                if CryptImportKey(h_prov, blob.as_ptr(), blob.len() as u32, 0, 0, &mut h_key) == 0 {
                    return Err(last_err("CryptImportKey"));
                }
                let mut h_hash: usize = 0;
                if CryptCreateHash(h_prov, CALG_SHA1, 0, 0, &mut h_hash) == 0 {
                    return Err(last_err("CryptCreateHash"));
                }
                let r = (|| -> io::Result<Vec<u8>> {
                    if CryptSetHashParam(h_hash, HP_HASHVAL, token.as_ptr(), 0) == 0 {
                        return Err(last_err("CryptSetHashParam(HP_HASHVAL)"));
                    }
                    let mut sig_len: u32 = 0;
                    if CryptSignHashW(h_hash, key_spec, null(), 0, null_mut(), &mut sig_len) == 0 {
                        return Err(last_err("CryptSignHashW(size)"));
                    }
                    let mut sig = vec![0u8; sig_len as usize];
                    if CryptSignHashW(h_hash, key_spec, null(), 0, sig.as_mut_ptr(), &mut sig_len)
                        == 0
                    {
                        return Err(last_err("CryptSignHashW(data)"));
                    }
                    sig.truncate(sig_len as usize);
                    sig.reverse(); // CAPI little-endian -> big-endian RSA signature
                    Ok(sig)
                })();
                CryptDestroyHash(h_hash);
                r
            })();
            if h_key != 0 {
                CryptDestroyKey(h_key);
            }
            CryptReleaseContext(h_prov, 0);
            res
        }
    }

    fn find_adb_device_path() -> io::Result<Vec<u16>> {
        unsafe {
            let h_info = SetupDiGetClassDevsW(
                &GUID_DEVINTERFACE_ADB,
                null(),
                null_mut(),
                DIGCF_PRESENT | DIGCF_DEVICEINTERFACE,
            );
            if h_info == INVALID_HANDLE_VALUE || h_info.is_null() {
                return Err(last_err("SetupDiGetClassDevsW"));
            }
            let mut iface_data = SpDeviceInterfaceData {
                cb_size: std::mem::size_of::<SpDeviceInterfaceData>() as u32,
                interface_class_guid: GUID_DEVINTERFACE_ADB,
                flags: 0,
                reserved: 0,
            };
            if SetupDiEnumDeviceInterfaces(
                h_info,
                null(),
                &GUID_DEVINTERFACE_ADB,
                0,
                &mut iface_data,
            ) == 0
            {
                SetupDiDestroyDeviceInfoList(h_info);
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "no WinUSB ADB device found (ensure phone is connected and adb.exe is stopped)",
                ));
            }
            let mut required: u32 = 0;
            SetupDiGetDeviceInterfaceDetailW(
                h_info,
                &mut iface_data,
                null_mut(),
                0,
                &mut required,
                null_mut(),
            );
            let mut buf = vec![0u8; required as usize];
            let cb_size: u32 = if cfg!(target_pointer_width = "64") {
                8
            } else {
                6
            };
            buf[0..4].copy_from_slice(&cb_size.to_le_bytes());
            if SetupDiGetDeviceInterfaceDetailW(
                h_info,
                &mut iface_data,
                buf.as_mut_ptr() as *mut c_void,
                required,
                &mut required,
                null_mut(),
            ) == 0
            {
                SetupDiDestroyDeviceInfoList(h_info);
                return Err(last_err("SetupDiGetDeviceInterfaceDetailW"));
            }
            SetupDiDestroyDeviceInfoList(h_info);
            let path_bytes = &buf[4..required as usize];
            let mut wide = Vec::with_capacity(path_bytes.len() / 2);
            for chunk in path_bytes.chunks_exact(2) {
                let w = u16::from_le_bytes([chunk[0], chunk[1]]);
                wide.push(w);
                if w == 0 {
                    break;
                }
            }
            Ok(wide)
        }
    }

    struct WinUsbAdb {
        file: Handle,
        iface: Handle,
        pipe_in: u8,
        pipe_out: u8,
        max_packet_in: u16,
        max_packet_out: u16,
        max_transfer_in: usize,
        max_transfer_out: usize,
        write_mu: Mutex<()>,
    }

    unsafe impl Send for WinUsbAdb {}
    unsafe impl Sync for WinUsbAdb {}

    impl WinUsbAdb {
        fn open() -> io::Result<Self> {
            let path = find_adb_device_path()?;
            unsafe {
                let file = CreateFileW(
                    path.as_ptr(),
                    GENERIC_READ | GENERIC_WRITE,
                    0,
                    null(),
                    OPEN_EXISTING,
                    FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OVERLAPPED,
                    null_mut(),
                );
                if file == INVALID_HANDLE_VALUE || file.is_null() {
                    return Err(last_err(
                        "CreateFileW (stop adb.exe first, e.g. `adb kill-server`)",
                    ));
                }
                let mut iface: Handle = null_mut();
                if WinUsb_Initialize(file, &mut iface) == 0 {
                    let e = last_err("WinUsb_Initialize");
                    CloseHandle(file);
                    return Err(e);
                }
                let mut desc = std::mem::zeroed::<UsbInterfaceDescriptor>();
                if WinUsb_QueryInterfaceSettings(iface, 0, &mut desc) == 0 {
                    let e = last_err("WinUsb_QueryInterfaceSettings");
                    WinUsb_Free(iface);
                    CloseHandle(file);
                    return Err(e);
                }
                let mut pipe_in = 0u8;
                let mut pipe_out = 0u8;
                let mut max_packet_in = 0u16;
                let mut max_packet_out = 0u16;
                for i in 0..desc.b_num_endpoints {
                    let mut p = std::mem::zeroed::<WinUsbPipeInformation>();
                    if WinUsb_QueryPipe(iface, 0, i, &mut p) != 0
                        && p.pipe_type == USBD_PIPE_TYPE_BULK
                    {
                        if (p.pipe_id & 0x80) != 0 {
                            pipe_in = p.pipe_id;
                            max_packet_in = p.maximum_packet_size;
                        } else {
                            pipe_out = p.pipe_id;
                            max_packet_out = p.maximum_packet_size;
                        }
                    }
                }
                if pipe_in == 0 || pipe_out == 0 {
                    WinUsb_Free(iface);
                    CloseHandle(file);
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "bulk pipes not found",
                    ));
                }
                let zero_u8: u8 = 0;
                let one_u8: u8 = 1;
                let timeout_ms: u32 = 0;
                let _ = WinUsb_SetPipePolicy(
                    iface,
                    pipe_in,
                    AUTO_CLEAR_STALL,
                    1,
                    &zero_u8 as *const _ as *const c_void,
                );
                let _ = WinUsb_SetPipePolicy(
                    iface,
                    pipe_out,
                    AUTO_CLEAR_STALL,
                    1,
                    &zero_u8 as *const _ as *const c_void,
                );
                let _ = WinUsb_SetPipePolicy(
                    iface,
                    pipe_in,
                    PIPE_TRANSFER_TIMEOUT,
                    4,
                    &timeout_ms as *const _ as *const c_void,
                );
                let _ = WinUsb_SetPipePolicy(
                    iface,
                    pipe_out,
                    PIPE_TRANSFER_TIMEOUT,
                    4,
                    &timeout_ms as *const _ as *const c_void,
                );
                let _ = WinUsb_SetPipePolicy(
                    iface,
                    pipe_out,
                    SHORT_PACKET_TERMINATE,
                    1,
                    &zero_u8 as *const _ as *const c_void,
                );
                let _ = WinUsb_SetPipePolicy(
                    iface,
                    pipe_in,
                    RAW_IO,
                    1,
                    &one_u8 as *const _ as *const c_void,
                );
                let mut mti: u32 = 0;
                let mut mti_len: u32 = 4;
                let _ = WinUsb_GetPipePolicy(
                    iface,
                    pipe_in,
                    MAXIMUM_TRANSFER_SIZE,
                    &mut mti_len,
                    &mut mti as *mut _ as *mut c_void,
                );
                let mut mto: u32 = 0;
                let mut mto_len: u32 = 4;
                let _ = WinUsb_GetPipePolicy(
                    iface,
                    pipe_out,
                    MAXIMUM_TRANSFER_SIZE,
                    &mut mto_len,
                    &mut mto as *mut _ as *mut c_void,
                );
                let _ = WinUsb_FlushPipe(iface, pipe_in);

                Ok(Self {
                    file,
                    iface,
                    pipe_in,
                    pipe_out,
                    max_packet_in,
                    max_packet_out,
                    max_transfer_in: (mti as usize).max(1024 * 1024),
                    max_transfer_out: (mto as usize).max(1024 * 1024),
                    write_mu: Mutex::new(()),
                })
            }
        }

        fn write_all_sync(&self, data: &[u8], send_zlp: bool) -> io::Result<()> {
            let mut off = 0usize;
            while off < data.len() {
                let chunk = (data.len() - off).min(self.max_transfer_out);
                let mut ov = Overlapped {
                    internal: 0,
                    internal_high: 0,
                    offset: 0,
                    offset_high: 0,
                    h_event: unsafe { CreateEventW(null(), 1, 0, null()) },
                };
                let mut xfer: u32 = 0;
                let ok = unsafe {
                    WinUsb_WritePipe(
                        self.iface,
                        self.pipe_out,
                        data[off..off + chunk].as_ptr(),
                        chunk as u32,
                        &mut xfer,
                        &mut ov,
                    )
                };
                if ok == 0 {
                    let err = unsafe { GetLastError() };
                    if err != ERROR_IO_PENDING {
                        unsafe { CloseHandle(ov.h_event) };
                        return Err(io::Error::new(
                            io::ErrorKind::Other,
                            format!("WinUsb_WritePipe err={err}"),
                        ));
                    }
                    if unsafe { WinUsb_GetOverlappedResult(self.iface, &mut ov, &mut xfer, 1) } == 0
                    {
                        let e = last_err("WinUsb_GetOverlappedResult(write)");
                        unsafe { CloseHandle(ov.h_event) };
                        return Err(e);
                    }
                }
                unsafe { CloseHandle(ov.h_event) };
                off += xfer as usize;
            }
            if send_zlp && !data.is_empty() && data.len() % self.max_packet_out as usize == 0 {
                let mut ov = Overlapped {
                    internal: 0,
                    internal_high: 0,
                    offset: 0,
                    offset_high: 0,
                    h_event: unsafe { CreateEventW(null(), 1, 0, null()) },
                };
                let mut xfer: u32 = 0;
                let ok = unsafe {
                    WinUsb_WritePipe(self.iface, self.pipe_out, null(), 0, &mut xfer, &mut ov)
                };
                if ok == 0 && unsafe { GetLastError() } == ERROR_IO_PENDING {
                    let _ =
                        unsafe { WinUsb_GetOverlappedResult(self.iface, &mut ov, &mut xfer, 1) };
                }
                unsafe { CloseHandle(ov.h_event) };
            }
            Ok(())
        }

        fn set_pipe_timeouts(&self, pipe_in_ms: u32, pipe_out_ms: u32) {
            unsafe {
                let _ = WinUsb_SetPipePolicy(
                    self.iface,
                    self.pipe_in,
                    PIPE_TRANSFER_TIMEOUT,
                    4,
                    &pipe_in_ms as *const _ as *const c_void,
                );
                let _ = WinUsb_SetPipePolicy(
                    self.iface,
                    self.pipe_out,
                    PIPE_TRANSFER_TIMEOUT,
                    4,
                    &pipe_out_ms as *const _ as *const c_void,
                );
            }
        }

        fn abort_pipe_in(&self) {
            unsafe {
                let _ = WinUsb_AbortPipe(self.iface, self.pipe_in);
            }
        }

        fn abort_pipe_out(&self) {
            unsafe {
                let _ = WinUsb_AbortPipe(self.iface, self.pipe_out);
            }
        }

        fn send_msg(&self, cmd: u32, arg0: u32, arg1: u32, data: &[u8]) -> io::Result<()> {
            let _guard = self.write_mu.lock().unwrap();
            let hdr = encode_adb_header(cmd, arg0, arg1, data.len());
            self.write_all_sync(&hdr, false)?;
            if !data.is_empty() {
                self.write_all_sync(data, true)?;
            }
            Ok(())
        }
    }

    impl Drop for WinUsbAdb {
        fn drop(&mut self) {
            unsafe {
                let _ = WinUsb_Free(self.iface);
                let _ = CloseHandle(self.file);
            }
        }
    }

    #[inline]
    fn encode_adb_header(cmd: u32, arg0: u32, arg1: u32, data_len: usize) -> [u8; 24] {
        let mut h = [0u8; 24];
        h[0..4].copy_from_slice(&cmd.to_le_bytes());
        h[4..8].copy_from_slice(&arg0.to_le_bytes());
        h[8..12].copy_from_slice(&arg1.to_le_bytes());
        h[12..16].copy_from_slice(&(data_len as u32).to_le_bytes());
        h[16..20].copy_from_slice(&0u32.to_le_bytes());
        h[20..24].copy_from_slice(&(cmd ^ 0xFFFF_FFFF).to_le_bytes());
        h
    }

    #[inline]
    fn decode_adb_header(h: &[u8; 24]) -> io::Result<(u32, u32, u32, usize)> {
        let cmd = u32::from_le_bytes([h[0], h[1], h[2], h[3]]);
        let arg0 = u32::from_le_bytes([h[4], h[5], h[6], h[7]]);
        let arg1 = u32::from_le_bytes([h[8], h[9], h[10], h[11]]);
        let len = u32::from_le_bytes([h[12], h[13], h[14], h[15]]) as usize;
        let magic = u32::from_le_bytes([h[20], h[21], h[22], h[23]]);
        if (cmd ^ 0xFFFF_FFFF) != magic {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("bad ADB magic: cmd=0x{cmd:08x} magic=0x{magic:08x} len={len}"),
            ));
        }
        Ok((cmd, arg0, arg1, len))
    }

    struct ExactUsbReader {
        usb: Arc<WinUsbAdb>,
        hdr_buf: Vec<u8>,
        ov: Overlapped,
    }

    unsafe impl Send for ExactUsbReader {}

    impl Drop for ExactUsbReader {
        fn drop(&mut self) {
            unsafe {
                if !self.ov.h_event.is_null() {
                    CloseHandle(self.ov.h_event);
                }
            }
        }
    }

    impl ExactUsbReader {
        fn new(usb: Arc<WinUsbAdb>) -> Self {
            let mps = usb.max_packet_in as usize;
            Self {
                usb,
                hdr_buf: vec![0u8; mps],
                ov: Overlapped {
                    internal: 0,
                    internal_high: 0,
                    offset: 0,
                    offset_high: 0,
                    h_event: unsafe { CreateEventW(null(), 1, 0, null()) },
                },
            }
        }

        fn read_once(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            unsafe {
                ResetEvent(self.ov.h_event);
                self.ov.internal = 0;
                self.ov.internal_high = 0;
                self.ov.offset = 0;
                self.ov.offset_high = 0;
                let mut xfer: u32 = 0;
                let ok = WinUsb_ReadPipe(
                    self.usb.iface,
                    self.usb.pipe_in,
                    buf.as_mut_ptr(),
                    buf.len() as u32,
                    &mut xfer,
                    &mut self.ov,
                );
                if ok == 0 {
                    let err = GetLastError();
                    if err != ERROR_IO_PENDING {
                        return Err(io::Error::new(
                            io::ErrorKind::Other,
                            format!("WinUsb_ReadPipe err={err}"),
                        ));
                    }
                    if WinUsb_GetOverlappedResult(self.usb.iface, &mut self.ov, &mut xfer, 1) == 0 {
                        return Err(last_err("GetOverlappedResult(read)"));
                    }
                }
                Ok(xfer as usize)
            }
        }

        fn read_msg(&mut self, payload_sink: &mut Vec<u8>) -> io::Result<(u32, u32, u32, usize)> {
            let mps = self.usb.max_packet_in as usize;
            let mut h_off = 0usize;
            let mut hdr = [0u8; 24];
            let mut h_tmp = std::mem::take(&mut self.hdr_buf);
            let mut extra_len = 0usize;
            while h_off < 24 {
                let n = self.read_once(&mut h_tmp)?;
                if n == 0 {
                    continue;
                }
                let take = (24 - h_off).min(n);
                hdr[h_off..h_off + take].copy_from_slice(&h_tmp[..take]);
                h_off += take;
                if n > take {
                    extra_len = n - take;
                    h_tmp.copy_within(take..n, 0);
                }
            }
            let (cmd, arg0, arg1, len) = decode_adb_header(&hdr)?;
            payload_sink.clear();
            if len == 0 {
                self.hdr_buf = h_tmp;
                return Ok((cmd, arg0, arg1, 0));
            }
            let need = len + mps;
            if payload_sink.capacity() < need {
                payload_sink.reserve(need - payload_sink.capacity());
            }
            let mut rem = len;
            if extra_len > 0 {
                let take = extra_len.min(rem);
                payload_sink.extend_from_slice(&h_tmp[..take]);
                rem -= take;
            }
            self.hdr_buf = h_tmp;
            while rem > 0 {
                let aligned = ((rem + mps - 1) / mps) * mps;
                let want = aligned.min(self.usb.max_transfer_in);
                let cur_len = payload_sink.len();
                payload_sink.reserve(want);
                // SAFETY: `reserve(want)` guarantees `want` bytes of valid writable spare
                // capacity, and `WinUsb_ReadPipe` writes `xfer` bytes into it before `set_len`.
                let spare = payload_sink.spare_capacity_mut();
                let dst = unsafe {
                    std::slice::from_raw_parts_mut(spare.as_mut_ptr() as *mut u8, want)
                };
                let n = self.read_once(dst)?;
                let take = n.min(rem);
                unsafe {
                    payload_sink.set_len(cur_len + take);
                }
                rem -= take;
            }
            Ok((cmd, arg0, arg1, len))
        }
    }

    /// Pipelined OVERLAPPED async bulk-IN ring for high-throughput PULL.
    /// Keeps `RX_RING_DEPTH` 1 MiB reads continuously queued in xHCI so the USB 10Gbps
    /// bus never stalls between packets, and eliminates per-header syscalls & memset.
    struct PipelinedUsbRx {
        usb: Arc<WinUsbAdb>,
        slots: Vec<OvSlot>,
        cur_slot: usize,
        cur_pos: usize,
        cur_len: usize,
        has_cur: bool,
    }

    impl PipelinedUsbRx {
        fn new(usb: Arc<WinUsbAdb>) -> io::Result<Self> {
            let mps = (usb.max_packet_in as usize).max(512);
            let slot_len = (RX_RING_BUF_SIZE.min(usb.max_transfer_in) / mps) * mps;
            let slot_len = slot_len.max(mps);
            let mut slots = Vec::with_capacity(RX_RING_DEPTH);
            for _ in 0..RX_RING_DEPTH {
                slots.push(OvSlot {
                    buf: vec![0u8; slot_len].into_boxed_slice(),
                    ov: Overlapped {
                        internal: 0,
                        internal_high: 0,
                        offset: 0,
                        offset_high: 0,
                        h_event: unsafe { CreateEventW(null(), 1, 0, null()) },
                    },
                    submitted: false,
                });
            }
            let mut rx = Self {
                usb,
                slots,
                cur_slot: 0,
                cur_pos: 0,
                cur_len: 0,
                has_cur: false,
            };
            for i in 0..rx.slots.len() {
                rx.submit(i)?;
            }
            Ok(rx)
        }

        fn submit(&mut self, idx: usize) -> io::Result<()> {
            let slot = &mut self.slots[idx];
            unsafe {
                ResetEvent(slot.ov.h_event);
                slot.ov.internal = 0;
                slot.ov.internal_high = 0;
                slot.ov.offset = 0;
                slot.ov.offset_high = 0;
                let mut xfer: u32 = 0;
                let ok = WinUsb_ReadPipe(
                    self.usb.iface,
                    self.usb.pipe_in,
                    slot.buf.as_mut_ptr(),
                    slot.buf.len() as u32,
                    &mut xfer,
                    &mut slot.ov,
                );
                if ok == 0 {
                    let err = GetLastError();
                    if err != ERROR_IO_PENDING {
                        return Err(io::Error::new(
                            io::ErrorKind::Other,
                            format!("WinUsb_ReadPipe(async rx) err={err}"),
                        ));
                    }
                }
                slot.submitted = true;
            }
            Ok(())
        }

        fn ensure_data<F: Fn() -> bool>(&mut self, should_stop: &F) -> io::Result<()> {
            loop {
                if self.has_cur && self.cur_pos < self.cur_len {
                    return Ok(());
                }
                if self.has_cur {
                    let done_idx = self.cur_slot;
                    self.has_cur = false;
                    self.cur_pos = 0;
                    self.cur_len = 0;
                    self.submit(done_idx)?;
                    self.cur_slot = (done_idx + 1) % self.slots.len();
                }
                let idx = self.cur_slot;
                let mut xfer: u32 = 0;
                loop {
                    let wr = unsafe { WaitForSingleObject(self.slots[idx].ov.h_event, 200) };
                    if wr == WAIT_TIMEOUT {
                        if should_stop() {
                            return Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "async rx stopped",
                            ));
                        }
                        continue;
                    }
                    break;
                }
                let slot = &mut self.slots[idx];
                let ok = unsafe {
                    WinUsb_GetOverlappedResult(self.usb.iface, &mut slot.ov, &mut xfer, 1)
                };
                slot.submitted = false;
                if ok == 0 {
                    return Err(last_err("GetOverlappedResult(async rx)"));
                }
                if xfer == 0 {
                    self.submit(idx)?;
                    self.cur_slot = (idx + 1) % self.slots.len();
                    continue;
                }
                self.cur_pos = 0;
                self.cur_len = xfer as usize;
                self.has_cur = true;
                return Ok(());
            }
        }

        fn read_msg<F: Fn() -> bool>(
            &mut self,
            payload_sink: &mut Vec<u8>,
            should_stop: F,
        ) -> io::Result<(u32, u32, u32, usize)> {
            let mut hdr = [0u8; 24];
            let mut h_off = 0usize;
            while h_off < 24 {
                self.ensure_data(&should_stop)?;
                let avail = self.cur_len - self.cur_pos;
                let take = (24 - h_off).min(avail);
                let src = &self.slots[self.cur_slot].buf[self.cur_pos..self.cur_pos + take];
                hdr[h_off..h_off + take].copy_from_slice(src);
                self.cur_pos += take;
                h_off += take;
            }
            let (cmd, arg0, arg1, len) = decode_adb_header(&hdr)?;
            payload_sink.clear();
            if len == 0 {
                return Ok((cmd, arg0, arg1, 0));
            }
            payload_sink.reserve(len);
            let mut rem = len;
            while rem > 0 {
                self.ensure_data(&should_stop)?;
                let avail = self.cur_len - self.cur_pos;
                let take = rem.min(avail);
                let src = &self.slots[self.cur_slot].buf[self.cur_pos..self.cur_pos + take];
                payload_sink.extend_from_slice(src);
                self.cur_pos += take;
                rem -= take;
            }
            Ok((cmd, arg0, arg1, len))
        }

        /// Cancels pending host-side WinUSB reads and reaps every submitted OVERLAPPED slot
        /// before buffers are freed (prevents dangling kernel DMA pointers).
        fn shutdown(&mut self) {
            self.usb.abort_pipe_in();
            for slot in &mut self.slots {
                if slot.submitted {
                    let mut xfer: u32 = 0;
                    unsafe {
                        let _ = WinUsb_GetOverlappedResult(
                            self.usb.iface,
                            &mut slot.ov,
                            &mut xfer,
                            1,
                        );
                    }
                    slot.submitted = false;
                }
            }
            self.has_cur = false;
        }
    }

    impl Drop for PipelinedUsbRx {
        fn drop(&mut self) {
            if self.slots.iter().any(|s| s.submitted) {
                self.shutdown();
            }
        }
    }

    struct OvSlot {
        buf: Box<[u8]>,
        ov: Overlapped,
        submitted: bool,
    }

    impl Drop for OvSlot {
        fn drop(&mut self) {
            unsafe {
                if !self.ov.h_event.is_null() {
                    CloseHandle(self.ov.h_event);
                }
            }
        }
    }

    fn adb_handshake(usb: &WinUsbAdb, reader: &mut ExactUsbReader) -> io::Result<(u32, bool)> {
        // Use a finite timeout during handshake so a wedged/offline adbd fails fast
        // with a clear error instead of hanging the GUI indefinitely.
        usb.set_pipe_timeouts(3_000, 3_000);
        let res = adb_handshake_inner(usb, reader);
        usb.set_pipe_timeouts(0, 0);
        res
    }

    fn adb_handshake_inner(usb: &WinUsbAdb, reader: &mut ExactUsbReader) -> io::Result<(u32, bool)> {
        let (key_path, pub_path) = default_adb_key_paths();
        // NOTE: Do NOT include trailing NUL in CNXN banner so adbd recognizes `delayed_ack`.
        let features =
            "host::features=shell_v2,cmd,stat_v2,ls_v2,fixed_push_mkdir,sendrecv_v2,delayed_ack";
        usb.send_msg(
            A_CNXN,
            A_VERSION_SKIP_CHECKSUM,
            HOST_MAX_DATA,
            features.as_bytes(),
        )?;
        let mut buf = Vec::with_capacity(4096);
        let mut sent_pubkey = false;
        loop {
            let (cmd, arg0, arg1, _len) = match reader.read_msg(&mut buf) {
                Ok(v) => v,
                Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                    // Stale unaligned packet from a prior interrupted session; flush and retry once.
                    let _ = unsafe { WinUsb_FlushPipe(usb.iface, usb.pipe_in) };
                    continue;
                }
                Err(e) => return Err(e),
            };
            match cmd {
                A_AUTH if arg0 == ADB_AUTH_TOKEN => {
                    if !sent_pubkey {
                        let sig = sign_adb_token(&key_path, &buf)?;
                        usb.send_msg(A_AUTH, ADB_AUTH_SIGNATURE, 0, &sig)?;
                        sent_pubkey = true;
                    } else {
                        let mut pubk = fs::read(&pub_path)?;
                        pubk.push(0);
                        usb.send_msg(A_AUTH, ADB_AUTH_RSAPUBLICKEY, 0, &pubk)?;
                    }
                }
                A_CNXN => {
                    let banner = String::from_utf8_lossy(&buf);
                    let has_dack = banner.contains("delayed_ack");
                    return Ok((arg1, has_dack));
                }
                A_CLSE | A_WRTE | A_OKAY => continue,
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected ADB handshake cmd=0x{other:08x}"),
                    ));
                }
            }
        }
    }

    fn open_winusb_tcp_stream(
        usb: &WinUsbAdb,
        reader: &mut ExactUsbReader,
        rbuf: &mut Vec<u8>,
        local_id: u32,
        port: u16,
        delayed_ack: bool,
        peer_max: u32,
    ) -> io::Result<(u32, i64)> {
        let mut target = format!("tcp:{port}").into_bytes();
        target.push(0);
        let init_credit = if delayed_ack {
            INITIAL_DELAYED_ACK_BYTES
        } else {
            0
        };
        usb.send_msg(A_OPEN, local_id, init_credit, &target)?;
        loop {
            let (cmd, arg0, arg1, len) = reader.read_msg(rbuf)?;
            if cmd == A_OKAY && arg1 == local_id {
                let budget = if delayed_ack && len == 4 {
                    u32::from_le_bytes([rbuf[0], rbuf[1], rbuf[2], rbuf[3]]) as i64
                } else {
                    peer_max as i64
                };
                return Ok((arg0, budget));
            } else if cmd == A_CLSE && arg1 == local_id {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionReset,
                    format!("tcp:{port} closed by adbd on open"),
                ));
            }
        }
    }

    fn run_winusb_shell_cmd(
        usb: &WinUsbAdb,
        reader: &mut ExactUsbReader,
        rbuf: &mut Vec<u8>,
        local_id: u32,
        delayed_ack: bool,
        cmd_str: &str,
    ) -> io::Result<()> {
        let mut target = format!("shell:{cmd_str}").into_bytes();
        target.push(0);
        let init_credit = if delayed_ack {
            INITIAL_DELAYED_ACK_BYTES
        } else {
            0
        };
        usb.send_msg(A_OPEN, local_id, init_credit, &target)?;
        let mut remote_id = 0u32;
        loop {
            let (cmd, arg0, arg1, len) = reader.read_msg(rbuf)?;
            if arg1 != local_id {
                continue;
            }
            if cmd == A_OKAY {
                remote_id = arg0;
            } else if cmd == A_WRTE {
                if delayed_ack {
                    usb.send_msg(A_OKAY, local_id, arg0, &(len as u32).to_le_bytes())?;
                } else {
                    usb.send_msg(A_OKAY, local_id, remote_id, &[])?;
                }
            } else if cmd == A_CLSE {
                return Ok(());
            }
        }
    }

    fn winusb_ctrl_rpc(
        usb: &WinUsbAdb,
        reader: &mut ExactUsbReader,
        rbuf: &mut Vec<u8>,
        ctrl_local: u32,
        ctrl_remote: u32,
        delayed_ack: bool,
        op: ControlOp,
        payload: &[u8],
    ) -> io::Result<(ControlOp, Vec<u8>)> {
        let mut frame = Vec::with_capacity(5 + payload.len());
        hybridfilexfer_core::protocol::write_ctrl_frame(&mut frame, op, payload)?;
        usb.send_msg(A_WRTE, ctrl_local, ctrl_remote, &frame)?;
        let mut acc = Vec::new();
        loop {
            let chunk = recv_usb_stream_msg(usb, reader, rbuf, ctrl_local, ctrl_remote, delayed_ack, None)?;
            acc.extend_from_slice(&chunk);
            if acc.len() >= 5 {
                let len = u32::from_le_bytes([acc[1], acc[2], acc[3], acc[4]]) as usize;
                if acc.len() >= 5 + len {
                    let mut cur = Cursor::new(&acc);
                    return hybridfilexfer_core::protocol::read_ctrl_frame(&mut cur);
                }
            }
        }
    }

    fn open_hfx_ctrl_session(
        usb: &WinUsbAdb,
        reader: &mut ExactUsbReader,
        rbuf: &mut Vec<u8>,
        ctrl_local: u32,
        port: u16,
        delayed_ack: bool,
        peer_max: u32,
        storage_type: StorageType,
        checksum_mode: ChecksumMode,
        token: &str,
    ) -> io::Result<(u32, ServerHello)> {
        let (ctrl_remote, _) =
            open_winusb_tcp_stream(usb, reader, rbuf, ctrl_local, port, delayed_ack, peer_max)?;
        let hello = ClientHello {
            version: PROTOCOL_VERSION,
            caps: CAPS_DEFAULT,
            storage_type,
            checksum_mode,
            token: token.to_string(),
        };
        let mut hb = Vec::new();
        hello.write_to(&mut hb)?;
        usb.send_msg(A_WRTE, ctrl_local, ctrl_remote, &hb)?;
        let mut acc = Vec::new();
        let sh = loop {
            let chunk = recv_usb_stream_msg(usb, reader, rbuf, ctrl_local, ctrl_remote, delayed_ack, None)?;
            acc.extend_from_slice(&chunk);
            let mut cur = Cursor::new(&acc);
            match ServerHello::read_from(&mut cur) {
                Ok(s) => break s,
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => continue,
                Err(e) => return Err(e),
            }
        };
        if sh.status != HandshakeStatus::Ok {
            let _ = usb.send_msg(A_CLSE, ctrl_local, ctrl_remote, &[]);
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("handshake failed: {:?}", sh.status),
            ));
        }
        Ok((ctrl_remote, sh))
    }

    struct CachedUsbSession {
        usb: Arc<WinUsbAdb>,
        reader: ExactUsbReader,
        rbuf: Vec<u8>,
        peer_max: u32,
        has_dack: bool,
        next_local_id: u32,
        /// Reused HFX2 control TCP stream `(port, local_id, remote_id)` so browse/mkdir/delete
        /// never drop/reopen the WinUSB handle or trigger composite MTP disconnects.
        ctrl_stream: Option<(u16, u32, u32)>,
    }

    impl CachedUsbSession {
        fn new(usb: Arc<WinUsbAdb>, peer_max: u32, has_dack: bool) -> Self {
            let reader = ExactUsbReader::new(Arc::clone(&usb));
            Self {
                usb,
                reader,
                rbuf: Vec::with_capacity(64 * 1024),
                peer_max,
                has_dack,
                next_local_id: 300,
                ctrl_stream: None,
            }
        }

        fn alloc_local_id(&mut self) -> u32 {
            self.alloc_local_id_block(1)
        }

        fn alloc_local_id_block(&mut self, count: u32) -> u32 {
            let id = self.next_local_id;
            let next = self.next_local_id.saturating_add(count.max(1));
            self.next_local_id = if next >= 50_000 { 300 } else { next };
            id
        }

        fn close_ctrl_stream(&mut self) {
            if let Some((_, lid, rid)) = self.ctrl_stream.take() {
                let _ = self.usb.send_msg(A_CLSE, lid, rid, &[]);
            }
        }

        fn ensure_ctrl_stream(
            &mut self,
            port: u16,
            storage_type: StorageType,
            checksum_mode: ChecksumMode,
            token: &str,
        ) -> io::Result<(u32, u32, Option<ServerHello>)> {
            if let Some((cur_port, lid, rid)) = self.ctrl_stream {
                if cur_port == port {
                    return Ok((lid, rid, None));
                }
                self.close_ctrl_stream();
            }
            let lid = self.alloc_local_id();
            let (rid, sh) = open_hfx_ctrl_session(
                &self.usb,
                &mut self.reader,
                &mut self.rbuf,
                lid,
                port,
                self.has_dack,
                self.peer_max,
                storage_type,
                checksum_mode,
                token,
            )?;
            self.ctrl_stream = Some((port, lid, rid));
            Ok((lid, rid, Some(sh)))
        }
    }

    #[inline]
    fn is_usb_healthy_err(e: &io::Error) -> bool {
        matches!(
            e.kind(),
            io::ErrorKind::ConnectionReset
                | io::ErrorKind::PermissionDenied
                | io::ErrorKind::UnexpectedEof
        )
    }

    fn usb_session_cache() -> &'static Mutex<Option<CachedUsbSession>> {
        static CACHE: OnceLock<Mutex<Option<CachedUsbSession>>> = OnceLock::new();
        CACHE.get_or_init(|| Mutex::new(None))
    }

    fn with_rpc_session<T, F>(
        port: u16,
        storage_type: StorageType,
        checksum_mode: ChecksumMode,
        token: &str,
        mut f: F,
    ) -> Result<T, String>
    where
        F: FnMut(&mut CachedUsbSession, u32, u32, Option<ServerHello>) -> io::Result<Result<T, String>>,
    {
        let mut guard = usb_session_cache().lock().unwrap();
        let mut last_err = String::new();
        for attempt in 0..2 {
            if guard.is_none() {
                let (usb, peer_max, has_dack) =
                    open_with_retry().map_err(|e| format!("WinUSB 打开失败: {e}"))?;
                *guard = Some(CachedUsbSession::new(usb, peer_max, has_dack));
            }
            let sess = guard.as_mut().unwrap();
            let (lid, rid, opt_hello) = match sess.ensure_ctrl_stream(
                port,
                storage_type,
                checksum_mode,
                token,
            ) {
                Ok(v) => v,
                Err(e) => {
                    last_err = format!("WinUSB 连接端口 {port} 失败: {e}");
                    if is_usb_healthy_err(&e) {
                        // adbd replied with A_CLSE (app not running) or handshake rejected
                        // (token/version mismatch): USB handle itself is still healthy.
                        return Err(last_err);
                    }
                    *guard = None;
                    if attempt == 0 {
                        continue;
                    }
                    return Err(last_err);
                }
            };
            match f(sess, lid, rid, opt_hello) {
                Ok(app_res) => return app_res,
                Err(io_err) => {
                    // Close only the stale HFX2 control stream first; keep WinUSB open if possible!
                    sess.close_ctrl_stream();
                    last_err = io_err.to_string();
                    if is_usb_healthy_err(&io_err) {
                        return Err(last_err);
                    }
                    if attempt == 0 {
                        continue;
                    }
                    *guard = None;
                    return Err(last_err);
                }
            }
        }
        Err(last_err)
    }

    pub fn winusb_connect_and_launch(
        port: u16,
        storage_type: StorageType,
        checksum_mode: ChecksumMode,
        token: &str,
    ) -> Result<(ServerHello, u64), String> {
        let mut guard = usb_session_cache().lock().unwrap();
        if guard.is_none() {
            let (usb, peer_max, has_dack) =
                open_with_retry().map_err(|e| format!("WinUSB 打开失败（请确保已关闭 adb.exe）: {e}"))?;
            *guard = Some(CachedUsbSession::new(usb, peer_max, has_dack));
        }
        let t0 = Instant::now();

        // 1. Fast path: reuse cached session (and existing control stream if open).
        if let Some(sess) = guard.as_mut() {
            sess.close_ctrl_stream();
            if let Ok((lid, rid, Some(sh))) =
                sess.ensure_ctrl_stream(port, storage_type, checksum_mode, token)
            {
                if winusb_ctrl_rpc(
                    &sess.usb,
                    &mut sess.reader,
                    &mut sess.rbuf,
                    lid,
                    rid,
                    sess.has_dack,
                    ControlOp::Ping,
                    b"hfx",
                )
                .is_ok()
                {
                    let rtt_ms = t0.elapsed().as_millis() as u64;
                    return Ok((sh, rtt_ms));
                }
                sess.close_ctrl_stream();
            }
        }

        // 2. If fast path failed, reopen once (in case USB handle went stale) and auto-launch app.
        let mut sess = match guard.take() {
            Some(s) => s,
            None => {
                let (usb, peer_max, has_dack) =
                    open_with_retry().map_err(|e| format!("WinUSB 打开失败（请确保已关闭 adb.exe）: {e}"))?;
                CachedUsbSession::new(usb, peer_max, has_dack)
            }
        };
        let mut connected = sess
            .ensure_ctrl_stream(port, storage_type, checksum_mode, token)
            .ok();
        if connected.is_none() {
            // Try auto-launching on the existing USB handle first (no A_CNXN reset).
            let launch_cmd = format!(
                "am start -n com.hybridfilexfer.rs/.MainActivity --ez auto_start true --ei port {port}"
            );
            let shell_lid = sess.alloc_local_id();
            if run_winusb_shell_cmd(
                &sess.usb,
                &mut sess.reader,
                &mut sess.rbuf,
                shell_lid,
                sess.has_dack,
                &launch_cmd,
            )
            .is_err()
            {
                // Release exclusive WinUSB handle BEFORE reopening (otherwise CreateFileW returns err=5).
                drop(sess);
                let (usb, peer_max, has_dack) =
                    open_with_retry().map_err(|e| format!("WinUSB 打开失败（请确保已关闭 adb.exe）: {e}"))?;
                sess = CachedUsbSession::new(usb, peer_max, has_dack);
                let shell_lid = sess.alloc_local_id();
                let _ = run_winusb_shell_cmd(
                    &sess.usb,
                    &mut sess.reader,
                    &mut sess.rbuf,
                    shell_lid,
                    sess.has_dack,
                    &launch_cmd,
                );
            }
            for _ in 0..25 {
                thread::sleep(Duration::from_millis(200));
                if let Ok(v) = sess.ensure_ctrl_stream(port, storage_type, checksum_mode, token) {
                    connected = Some(v);
                    break;
                }
            }
        }

        let Some((lid, rid, Some(sh))) = connected else {
            return Err(format!(
                "已尝试通过 WinUSB 自动拉起手机 App，但 {port} 端口仍未响应（请确认手机已授予权限且端口未被占用）"
            ));
        };
        let _ = winusb_ctrl_rpc(
            &sess.usb,
            &mut sess.reader,
            &mut sess.rbuf,
            lid,
            rid,
            sess.has_dack,
            ControlOp::Ping,
            b"hfx",
        );
        let rtt_ms = t0.elapsed().as_millis() as u64;
        *guard = Some(sess);
        Ok((sh, rtt_ms))
    }

    pub fn winusb_list_dir(
        port: u16,
        dir: &str,
        token: &str,
    ) -> Result<(String, Vec<hybridfilexfer_core::protocol::FileEntry>), String> {
        with_rpc_session(port, StorageType::Ssd, ChecksumMode::None, token, |sess, lid, rid, opt_sh| {
            let mut req = Vec::new();
            if let Err(e) = hybridfilexfer_core::protocol::put_str_u32(&mut req, dir) {
                return Ok(Err(e.to_string()));
            }
            let (op, payload) = winusb_ctrl_rpc(
                &sess.usb,
                &mut sess.reader,
                &mut sess.rbuf,
                lid,
                rid,
                sess.has_dack,
                ControlOp::ListDir,
                &req,
            )?;
            if op == ControlOp::Error {
                return Ok(Err(String::from_utf8_lossy(&payload).into_owned()));
            }
            let entries = match hybridfilexfer_core::session::decode_list_dir_resp(&payload) {
                Ok(e) => e,
                Err(e) => return Ok(Err(e.to_string())),
            };
            let resolved = if dir.trim().is_empty() {
                opt_sh.map(|s| s.root_dir).unwrap_or_else(|| "/sdcard/".into())
            } else {
                dir.to_string()
            };
            Ok(Ok((resolved, entries)))
        })
    }

    pub fn winusb_mkdir(port: u16, path: &str, token: &str) -> Result<bool, String> {
        with_rpc_session(port, StorageType::Ssd, ChecksumMode::None, token, |sess, lid, rid, _| {
            let mut req = Vec::new();
            if let Err(e) = hybridfilexfer_core::protocol::put_str_u32(&mut req, path) {
                return Ok(Err(e.to_string()));
            }
            let (op, payload) = winusb_ctrl_rpc(
                &sess.usb,
                &mut sess.reader,
                &mut sess.rbuf,
                lid,
                rid,
                sess.has_dack,
                ControlOp::Mkdir,
                &req,
            )?;
            if op == ControlOp::BoolResp {
                Ok(Ok(payload.first().copied().unwrap_or(0) != 0))
            } else {
                Ok(Err(String::from_utf8_lossy(&payload).into_owned()))
            }
        })
    }

    pub fn winusb_delete(port: u16, path: &str, token: &str) -> Result<bool, String> {
        with_rpc_session(port, StorageType::Ssd, ChecksumMode::None, token, |sess, lid, rid, _| {
            let mut req = Vec::new();
            if let Err(e) = hybridfilexfer_core::protocol::put_str_u32(&mut req, path) {
                return Ok(Err(e.to_string()));
            }
            let (op, payload) = winusb_ctrl_rpc(
                &sess.usb,
                &mut sess.reader,
                &mut sess.rbuf,
                lid,
                rid,
                sess.has_dack,
                ControlOp::Delete,
                &req,
            )?;
            if op == ControlOp::BoolResp {
                Ok(Ok(payload.first().copied().unwrap_or(0) != 0))
            } else {
                Ok(Err(String::from_utf8_lossy(&payload).into_owned()))
            }
        })
    }

    pub fn winusb_delete_batch(
        port: u16,
        paths: &[String],
        token: &str,
    ) -> Result<usize, String> {
        if paths.is_empty() {
            return Ok(0);
        }
        with_rpc_session(port, StorageType::Ssd, ChecksumMode::None, token, |sess, lid, rid, _| {
            let mut deleted = 0usize;
            for path in paths {
                let mut req = Vec::new();
                if let Err(e) = hybridfilexfer_core::protocol::put_str_u32(&mut req, path) {
                    return Ok(Err(e.to_string()));
                }
                let (op, payload) = winusb_ctrl_rpc(
                    &sess.usb,
                    &mut sess.reader,
                    &mut sess.rbuf,
                    lid,
                    rid,
                    sess.has_dack,
                    ControlOp::Delete,
                    &req,
                )?;
                if op == ControlOp::BoolResp {
                    if payload.first().copied().unwrap_or(0) != 0 {
                        deleted += 1;
                    } else {
                        return Ok(Err(format!("remote delete failed: {path}")));
                    }
                } else {
                    return Ok(Err(String::from_utf8_lossy(&payload).into_owned()));
                }
            }
            Ok(Ok(deleted))
        })
    }

    fn recv_usb_stream_msg(
        usb: &WinUsbAdb,
        reader: &mut ExactUsbReader,
        rbuf: &mut Vec<u8>,
        local_id: u32,
        remote_id: u32,
        delayed_ack: bool,
        budget: Option<&mut i64>,
    ) -> io::Result<Vec<u8>> {
        let mut budget_opt = budget;
        loop {
            let (cmd, arg0, arg1, len) = reader.read_msg(rbuf)?;
            if cmd == A_OKAY && arg1 == local_id && delayed_ack && len == 4 {
                if let Some(b) = budget_opt.as_deref_mut() {
                    *b += u32::from_le_bytes([rbuf[0], rbuf[1], rbuf[2], rbuf[3]]) as i64;
                }
            } else if cmd == A_WRTE && arg1 == local_id {
                let data = rbuf[..len].to_vec();
                if delayed_ack {
                    usb.send_msg(A_OKAY, local_id, arg0, &(len as u32).to_le_bytes())?;
                } else {
                    usb.send_msg(A_OKAY, local_id, remote_id, &[])?;
                }
                return Ok(data);
            } else if cmd == A_CLSE && arg1 == local_id {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "USB ADB stream closed",
                ));
            }
        }
    }

    fn open_with_retry() -> io::Result<(Arc<WinUsbAdb>, u32, bool)> {
        let mut last = None;
        let mut hs_failures = 0usize;
        for attempt in 0..10 {
            match WinUsbAdb::open() {
                Ok(usb) => {
                    let usb = Arc::new(usb);
                    let mut reader = ExactUsbReader::new(Arc::clone(&usb));
                    match adb_handshake(&usb, &mut reader) {
                        Ok((peer_max, has_dack)) => {
                            drop(reader);
                            return Ok((usb, peer_max, has_dack));
                        }
                        Err(e) => {
                            hs_failures += 1;
                            let msg = e.to_string();
                            last = Some(if msg.contains("err=121") {
                                io::Error::new(
                                    io::ErrorKind::TimedOut,
                                    "ADB 握手超时（手机 adbd 可能处于 offline 状态，请在手机上开关一次 USB 调试或重新插拔数据线）",
                                )
                            } else {
                                e
                            });
                            if hs_failures >= 2 {
                                break;
                            }
                        }
                    }
                }
                Err(e) => last = Some(e),
            }
            if attempt < 9 {
                thread::sleep(Duration::from_millis(300));
            }
        }
        Err(last.unwrap_or_else(|| io::Error::new(io::ErrorKind::Other, "WinUSB open failed")))
    }

    // --- Shared Receiver File Table for decoupled PULL (USB writer + WiFi workers) ---
    struct MemReservation {
        used: Arc<AtomicU64>,
        bytes: u64,
    }

    impl Drop for MemReservation {
        fn drop(&mut self) {
            self.used.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }

    struct MemBuffer {
        data: Vec<u8>,
        _reservation: MemReservation,
    }

    struct DiskBacking {
        file: RwLock<Option<File>>,
        part_path: PathBuf,
        use_resume: bool,
    }

    enum EntryBacking {
        Disk(DiskBacking),
        Memory(Mutex<Option<MemBuffer>>),
    }

    enum MarkOutcome {
        Incomplete,
        DiskFinalized,
        MemReady(MemBuffer),
    }

    struct OpenFileEntry {
        backing: EntryBacking,
        final_path: PathBuf,
        rel_root: String,
        is_top_file: bool,
        total_size: u64,
        mtime_ms: i64,
        ranges: Mutex<IntervalSet>,
        last_meta_flush: Mutex<Instant>,
        finalized: AtomicBool,
    }

    impl OpenFileEntry {
        fn is_memory(&self) -> bool {
            matches!(self.backing, EntryBacking::Memory(_))
        }

        fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<bool> {
            match &self.backing {
                EntryBacking::Disk(disk) => {
                    let guard = disk.file.read().unwrap();
                    let Some(f) = guard.as_ref() else {
                        // Already finalized by another channel (harmless failover replay).
                        return Ok(false);
                    };
                    if !data.is_empty() {
                        write_at_win(f, offset, data)?;
                    }
                    Ok(true)
                }
                EntryBacking::Memory(mem_lock) => {
                    let mut guard = mem_lock.lock().unwrap();
                    let Some(buf) = guard.as_mut() else {
                        return Ok(false);
                    };
                    if !data.is_empty() {
                        let end = offset.checked_add(data.len() as u64).ok_or_else(|| {
                            io::Error::new(io::ErrorKind::InvalidData, "chunk offset overflow")
                        })?;
                        if end > buf.data.len() as u64 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "chunk exceeds declared file size",
                            ));
                        }
                        buf.data[offset as usize..end as usize].copy_from_slice(data);
                    }
                    Ok(true)
                }
            }
        }

        /// Marks `[offset, offset + len)` as completely received & checksum-verified.
        /// For disk-backed files, closes handle, sets mtime, renames `.part` -> final, and cleans up
        /// `.part.hfx` (when resume is enabled). For memory-backed files, returns the completed buffer
        /// for a single direct write to the final path.
        fn mark_chunk_complete(&self, offset: u64, len: u64) -> io::Result<MarkOutcome> {
            if len == 0 {
                return Ok(MarkOutcome::Incomplete);
            }
            let complete = {
                let mut ranges = self.ranges.lock().unwrap();
                ranges.add(offset, offset.saturating_add(len));
                ranges.is_complete(self.total_size)
            };
            if complete {
                return self.finalize();
            }
            if let EntryBacking::Disk(disk) = &self.backing {
                if disk.use_resume {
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
                }
            }
            Ok(MarkOutcome::Incomplete)
        }

        fn finalize(&self) -> io::Result<MarkOutcome> {
            if self
                .finalized
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_err()
            {
                return Ok(MarkOutcome::Incomplete);
            }
            match &self.backing {
                EntryBacking::Disk(disk) => {
                    {
                        let mut guard = disk.file.write().unwrap();
                        if let Some(f) = guard.take() {
                            set_file_mtime_fd(&f, self.mtime_ms);
                            drop(f);
                        }
                    }
                    if let Err(e) = fs::rename(&disk.part_path, &self.final_path) {
                        self.finalized.store(false, Ordering::Release);
                        return Err(e);
                    }
                    if disk.use_resume {
                        cleanup_meta(&self.final_path);
                    }
                    Ok(MarkOutcome::DiskFinalized)
                }
                EntryBacking::Memory(mem_lock) => match mem_lock.lock().unwrap().take() {
                    Some(buf) => Ok(MarkOutcome::MemReady(buf)),
                    None => Ok(MarkOutcome::Incomplete),
                },
            }
        }

        fn flush_meta(&self) {
            if self.finalized.load(Ordering::Acquire) {
                return;
            }
            let EntryBacking::Disk(disk) = &self.backing else {
                return;
            };
            if !disk.use_resume {
                return;
            }
            let snapshot: Vec<(u64, u64)> = self.ranges.lock().unwrap().ranges().to_vec();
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

    fn write_file_direct(abs: &Path, mtime_ms: i64, data: &[u8]) -> io::Result<()> {
        SharedFileTable::ensure_parent(abs)?;
        let res = (|| -> io::Result<()> {
            let f = fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(abs)?;
            if !data.is_empty() {
                write_at_win(&f, 0, data)?;
            }
            set_file_mtime_fd(&f, mtime_ms);
            Ok(())
        })();
        if res.is_err() {
            let _ = fs::remove_file(abs);
        }
        res
    }

    enum RegisterResult {
        Open,
        EmptyCreated,
        AlreadyCompleted,
    }

    enum DiskOpenOutcome {
        Ready(EntryBacking, IntervalSet),
        AlreadyCompleted,
    }

    struct SharedFileTable {
        dest_root: PathBuf,
        files: Mutex<HashMap<u32, Arc<OpenFileEntry>>>,
        completed_ids: Mutex<HashSet<u32>>,
        mem_used: Arc<AtomicU64>,
    }

    impl SharedFileTable {
        fn new(dest_root: PathBuf) -> Self {
            Self {
                dest_root,
                files: Mutex::new(HashMap::new()),
                completed_ids: Mutex::new(HashSet::new()),
                mem_used: Arc::new(AtomicU64::new(0)),
            }
        }

        fn try_reserve_mem(&self, bytes: u64) -> Option<MemReservation> {
            let mut cur = self.mem_used.load(Ordering::Relaxed);
            loop {
                let next = cur.checked_add(bytes)?;
                if next > SMALL_FILE_MEM_BUDGET {
                    return None;
                }
                match self.mem_used.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        return Some(MemReservation {
                            used: Arc::clone(&self.mem_used),
                            bytes,
                        });
                    }
                    Err(actual) => cur = actual,
                }
            }
        }

        fn ensure_parent(path: &Path) -> io::Result<()> {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    fs::create_dir_all(parent)?;
                }
            }
            Ok(())
        }

        fn register_file(
            &self,
            file_id: u32,
            meta: &FileMetaPayload,
            hdd_writer: Option<&HddPullWriter>,
        ) -> io::Result<RegisterResult> {
            let abs = safe_join(&self.dest_root, &meta.rel_path)?;
            if self.completed_ids.lock().unwrap().contains(&file_id) {
                return Ok(RegisterResult::AlreadyCompleted);
            }
            {
                let guard = self.files.lock().unwrap();
                if guard.contains_key(&file_id) {
                    return Ok(RegisterResult::Open);
                }
            }
            if meta.size == 0 {
                let (rel_root_s, is_top_file) = super::split_rel_root(&meta.rel_path);
                if let Some(hw) = hdd_writer {
                    self.completed_ids.lock().unwrap().insert(file_id);
                    hw.push_job(HddJob::EmptyFile {
                        abs,
                        mtime_ms: meta.mtime_ms,
                        rel_root: rel_root_s.to_string(),
                        is_top_file,
                    })?;
                    return Ok(RegisterResult::Open);
                }
                Self::ensure_parent(&abs)?;
                let file = fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&abs)?;
                set_file_mtime_fd(&file, meta.mtime_ms);
                self.completed_ids.lock().unwrap().insert(file_id);
                return Ok(RegisterResult::EmptyCreated);
            }
            let mut guard = self.files.lock().unwrap();
            if self.completed_ids.lock().unwrap().contains(&file_id) {
                return Ok(RegisterResult::AlreadyCompleted);
            }
            if guard.contains_key(&file_id) {
                return Ok(RegisterResult::Open);
            }

            let (rel_root_s, is_top_file) = super::split_rel_root(&meta.rel_path);
            let (backing, initial_set) = if meta.size <= SMALL_FILE_MEM_THRESHOLD {
                if let Some(reservation) = self.try_reserve_mem(meta.size) {
                    (
                        EntryBacking::Memory(Mutex::new(Some(MemBuffer {
                            data: vec![0u8; meta.size as usize],
                            _reservation: reservation,
                        }))),
                        IntervalSet::new(),
                    )
                } else {
                    match Self::open_disk_backing(&abs, meta, false)? {
                        DiskOpenOutcome::Ready(b, set) => (b, set),
                        DiskOpenOutcome::AlreadyCompleted => {
                            self.completed_ids.lock().unwrap().insert(file_id);
                            return Ok(RegisterResult::AlreadyCompleted);
                        }
                    }
                }
            } else {
                let use_resume = meta.size >= RESUME_MIN_SIZE;
                match Self::open_disk_backing(&abs, meta, use_resume)? {
                    DiskOpenOutcome::Ready(b, set) => (b, set),
                    DiskOpenOutcome::AlreadyCompleted => {
                        self.completed_ids.lock().unwrap().insert(file_id);
                        return Ok(RegisterResult::AlreadyCompleted);
                    }
                }
            };

            let entry = Arc::new(OpenFileEntry {
                backing,
                final_path: abs,
                rel_root: rel_root_s.to_string(),
                is_top_file,
                total_size: meta.size,
                mtime_ms: meta.mtime_ms,
                ranges: Mutex::new(initial_set),
                last_meta_flush: Mutex::new(Instant::now()),
                finalized: AtomicBool::new(false),
            });
            guard.insert(file_id, Arc::clone(&entry));
            Ok(RegisterResult::Open)
        }

        fn open_disk_backing(
            abs: &Path,
            meta: &FileMetaPayload,
            use_resume: bool,
        ) -> io::Result<DiskOpenOutcome> {
            Self::ensure_parent(abs)?;
            let part = part_path(abs);
            let (file, initial_set) = if use_resume {
                if let Some(ranges) = ResumeMeta::load_valid(abs, meta.size, meta.mtime_ms) {
                    let set = IntervalSet::from_ranges(ranges);
                    if set.is_complete(meta.size) {
                        fs::rename(&part, abs)?;
                        cleanup_meta(abs);
                        return Ok(DiskOpenOutcome::AlreadyCompleted);
                    }
                    let f = fs::OpenOptions::new()
                        .create(true)
                        .write(true)
                        .read(true)
                        .truncate(false)
                        .open(&part)?;
                    (f, set)
                } else {
                    cleanup_meta(abs);
                    let f = fs::OpenOptions::new()
                        .create(true)
                        .write(true)
                        .read(true)
                        .truncate(true)
                        .open(&part)?;
                    f.set_len(meta.size)?;
                    (f, IntervalSet::new())
                }
            } else {
                let f = fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .read(true)
                    .truncate(true)
                    .open(&part)?;
                f.set_len(meta.size)?;
                (f, IntervalSet::new())
            };
            Ok(DiskOpenOutcome::Ready(
                EntryBacking::Disk(DiskBacking {
                    file: RwLock::new(Some(file)),
                    part_path: part,
                    use_resume,
                }),
                initial_set,
            ))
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

        fn incomplete_summary(&self) -> String {
            let map = self.files.lock().unwrap();
            let count = map.len();
            if count == 0 {
                return "0 incomplete".into();
            }
            let mut items: Vec<String> = map
                .values()
                .take(3)
                .map(|e| {
                    let covered = e.ranges.lock().unwrap().covered_bytes();
                    let name = e
                        .final_path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or(&e.rel_root);
                    format!("{name} ({covered}/{})", e.total_size)
                })
                .collect();
            if count > 3 {
                items.push(format!("... +{} more", count - 3));
            }
            format!("{count} file(s) incomplete [{}]", items.join(", "))
        }

        fn flush_all_meta(&self) {
            let entries: Vec<Arc<OpenFileEntry>> =
                self.files.lock().unwrap().values().cloned().collect();
            for e in entries {
                e.flush_meta();
            }
        }
    }

    struct PendingHddChunk {
        entry: Arc<OpenFileEntry>,
        data: Vec<u8>,
    }

    enum HddJob {
        DirectFile {
            abs: PathBuf,
            mtime_ms: i64,
            data: Vec<u8>,
            _reservation: Option<MemReservation>,
            rel_root: String,
            is_top_file: bool,
            count_bytes: bool,
        },
        EmptyFile {
            abs: PathBuf,
            mtime_ms: i64,
            rel_root: String,
            is_top_file: bool,
        },
        CreateDir {
            abs: PathBuf,
            rel_root: String,
        },
    }

    impl HddJob {
        fn data_len(&self) -> usize {
            match self {
                Self::DirectFile { data, .. } => data.len(),
                Self::EmptyFile { .. } | Self::CreateDir { .. } => 0,
            }
        }
    }

    struct HddState {
        pending: BTreeMap<(u32, u64), PendingHddChunk>,
        cursors: HashMap<u32, u64>,
        pending_bytes: usize,
        jobs: VecDeque<HddJob>,
        jobs_bytes: usize,
        done: bool,
        error: Option<io::Error>,
    }

    struct HddPullWriter {
        inner: Mutex<HddState>,
        cv: Condvar,
    }

    impl HddPullWriter {
        fn new() -> Self {
            Self {
                inner: Mutex::new(HddState {
                    pending: BTreeMap::new(),
                    cursors: HashMap::new(),
                    pending_bytes: 0,
                    jobs: VecDeque::new(),
                    jobs_bytes: 0,
                    done: false,
                    error: None,
                }),
                cv: Condvar::new(),
            }
        }

        fn push_chunk(
            &self,
            file_id: u32,
            offset: u64,
            entry: Arc<OpenFileEntry>,
            data: Vec<u8>,
        ) -> io::Result<()> {
            let len = data.len();
            let mut st = self.inner.lock().unwrap();
            while st.pending_bytes + len > HDD_REORDER_MEM_BUDGET
                && !st.pending.is_empty()
                && st.error.is_none()
            {
                st = self.cv.wait(st).unwrap();
            }
            if let Some(e) = &st.error {
                return Err(io::Error::new(e.kind(), e.to_string()));
            }
            st.pending_bytes += len;
            st.pending
                .insert((file_id, offset), PendingHddChunk { entry, data });
            self.cv.notify_all();
            Ok(())
        }

        fn push_job(&self, job: HddJob) -> io::Result<()> {
            let len = job.data_len();
            let mut st = self.inner.lock().unwrap();
            while (st.jobs.len() >= HDD_JOB_QUEUE_DEPTH
                || (st.jobs_bytes + len > HDD_REORDER_MEM_BUDGET && !st.jobs.is_empty()))
                && st.error.is_none()
            {
                st = self.cv.wait(st).unwrap();
            }
            if let Some(e) = &st.error {
                return Err(io::Error::new(e.kind(), e.to_string()));
            }
            st.jobs_bytes += len;
            st.jobs.push_back(job);
            self.cv.notify_all();
            Ok(())
        }

        fn finish(&self) {
            let mut st = self.inner.lock().unwrap();
            st.done = true;
            self.cv.notify_all();
        }

        fn take_error(&self) -> Option<io::Error> {
            self.inner.lock().unwrap().error.take()
        }

        fn record_error(&self, e: io::Error) {
            let mut st = self.inner.lock().unwrap();
            if st.error.is_none() {
                st.error = Some(e);
            }
            self.cv.notify_all();
        }

        fn run_loop(
            &self,
            table: &SharedFileTable,
            stats: &TransferStats,
            batch_progress: Option<&super::BatchProgress>,
        ) {
            enum NextWork {
                Chunk(u32, u64, PendingHddChunk),
                Job(HddJob),
            }

            loop {
                let next = {
                    let mut st = self.inner.lock().unwrap();
                    loop {
                        if st.error.is_some() {
                            break None;
                        }
                        // 1. Prefer exact sequential continuation of an already-open large file.
                        let seq_key = st
                            .pending
                            .keys()
                            .copied()
                            .find(|(fid, off)| st.cursors.get(fid).copied().unwrap_or(0) == *off);
                        if let Some(k) = seq_key {
                            let chunk = st.pending.remove(&k).unwrap();
                            st.pending_bytes = st.pending_bytes.saturating_sub(chunk.data.len());
                            self.cv.notify_all();
                            break Some(NextWork::Chunk(k.0, k.1, chunk));
                        }
                        // 2. Drain queued direct writes (SmallPack, completed <16 MiB files, empty files, dirs).
                        if let Some(job) = st.jobs.pop_front() {
                            st.jobs_bytes = st.jobs_bytes.saturating_sub(job.data_len());
                            self.cv.notify_all();
                            break Some(NextWork::Job(job));
                        }
                        // 3. Flush lowest pending chunk when closing or under reorder memory pressure.
                        if st.done || st.pending_bytes >= HDD_REORDER_MEM_BUDGET * 3 / 4 {
                            if let Some(k) = st.pending.keys().next().copied() {
                                let chunk = st.pending.remove(&k).unwrap();
                                st.pending_bytes =
                                    st.pending_bytes.saturating_sub(chunk.data.len());
                                self.cv.notify_all();
                                break Some(NextWork::Chunk(k.0, k.1, chunk));
                            }
                        }
                        if st.done {
                            break None;
                        }
                        st = self.cv.wait(st).unwrap();
                    }
                };

                let Some(work) = next else {
                    break;
                };
                match work {
                    NextWork::Chunk(fid, off, chunk) => {
                        let len = chunk.data.len() as u64;
                        if let Err(e) = chunk.entry.write_at(off, &chunk.data) {
                            self.record_error(e);
                            break;
                        }
                        match chunk.entry.mark_chunk_complete(off, len) {
                            Ok(MarkOutcome::DiskFinalized) => {
                                table.mark_completed(fid);
                                stats.add_file();
                                if let Some(bp) = batch_progress {
                                    bp.record_file_done(
                                        &chunk.entry.rel_root,
                                        chunk.entry.is_top_file,
                                    );
                                }
                                let mut st = self.inner.lock().unwrap();
                                st.cursors.remove(&fid);
                            }
                            Ok(MarkOutcome::Incomplete) => {
                                let mut st = self.inner.lock().unwrap();
                                st.cursors.insert(fid, off + len);
                            }
                            Ok(MarkOutcome::MemReady(_)) => {}
                            Err(e) => {
                                self.record_error(e);
                                break;
                            }
                        }
                    }
                    NextWork::Job(job) => match job {
                        HddJob::DirectFile {
                            abs,
                            mtime_ms,
                            data,
                            _reservation,
                            rel_root,
                            is_top_file,
                            count_bytes,
                        } => {
                            let sz = data.len() as u64;
                            if let Err(e) = write_file_direct(&abs, mtime_ms, &data) {
                                self.record_error(e);
                                break;
                            }
                            drop(data);
                            drop(_reservation);
                            if count_bytes {
                                stats.add_bytes(sz);
                            }
                            stats.add_file();
                            if let Some(bp) = batch_progress {
                                if count_bytes {
                                    bp.record_bytes_and_file_done(&rel_root, sz, is_top_file);
                                } else {
                                    bp.record_file_done(&rel_root, is_top_file);
                                }
                            }
                        }
                        HddJob::EmptyFile {
                            abs,
                            mtime_ms,
                            rel_root,
                            is_top_file,
                        } => {
                            let res = (|| -> io::Result<()> {
                                SharedFileTable::ensure_parent(&abs)?;
                                let f = fs::OpenOptions::new()
                                    .create(true)
                                    .write(true)
                                    .truncate(true)
                                    .open(&abs)?;
                                set_file_mtime_fd(&f, mtime_ms);
                                Ok(())
                            })();
                            if let Err(e) = res {
                                self.record_error(e);
                                break;
                            }
                            stats.add_file();
                            if let Some(bp) = batch_progress {
                                bp.record_file_done(&rel_root, is_top_file);
                            }
                        }
                        HddJob::CreateDir { abs, rel_root } => {
                            if let Err(e) = fs::create_dir_all(&abs) {
                                self.record_error(e);
                                break;
                            }
                            stats.add_dir();
                            if let Some(bp) = batch_progress {
                                bp.record_dir(&rel_root);
                            }
                        }
                    },
                }
            }
        }
    }

    fn write_at_win(file: &File, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut cur = 0usize;
        while cur < data.len() {
            let n = file.seek_write(&data[cur..], offset + cur as u64)?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "seek_write returned 0",
                ));
            }
            cur += n;
        }
        Ok(())
    }

    struct HfxStreamParser {
        buf: Vec<u8>,
        pos: usize,
        cur_hdr: Option<DataFrameHeader>,
        cur_rem: usize,
        cur_off: u64,
        cur_hasher: Option<ChunkHasher32>,
        meta_acc: Vec<u8>,
        hdd_chunk_buf: Vec<u8>,
        cur_entry: Option<Arc<OpenFileEntry>>,
        skip_chunk: bool,
        done: bool,
    }

    impl HfxStreamParser {
        fn new() -> Self {
            Self {
                buf: Vec::with_capacity(2 * 1024 * 1024),
                pos: 0,
                cur_hdr: None,
                cur_rem: 0,
                cur_off: 0,
                cur_hasher: None,
                meta_acc: Vec::new(),
                hdd_chunk_buf: Vec::new(),
                cur_entry: None,
                skip_chunk: false,
                done: false,
            }
        }

        fn feed(
            &mut self,
            chunk: &[u8],
            table: &SharedFileTable,
            hdd_writer: Option<&HddPullWriter>,
            channel_idx: usize,
            stats: &TransferStats,
            batch_progress: Option<&super::BatchProgress>,
        ) -> io::Result<()> {
            let mut owned_buf: Option<Vec<u8>> = None;
            let (data, owns_buf): (&[u8], bool) = if self.pos >= self.buf.len() {
                // Zero-copy fast path: parse and write directly from the recycled packet slice.
                self.buf.clear();
                self.pos = 0;
                (chunk, false)
            } else {
                // Tiny leftover header fragment buffered from previous packet.
                if self.pos >= 64 * 1024 {
                    self.buf.drain(..self.pos);
                    self.pos = 0;
                }
                self.buf.extend_from_slice(chunk);
                let taken = std::mem::take(&mut self.buf);
                owned_buf = Some(taken);
                (owned_buf.as_deref().unwrap(), true)
            };
            let mut cursor = if owns_buf { self.pos } else { 0 };
            let total_len = data.len();

            loop {
                if self.done {
                    break;
                }
                if self.cur_hdr.is_none() {
                    if total_len - cursor < DATA_HEADER_SIZE {
                        // Save the remaining <24 header bytes for the next packet.
                        if !owns_buf && cursor < total_len {
                            self.buf.clear();
                            self.buf.extend_from_slice(&data[cursor..]);
                            self.pos = 0;
                        } else if owns_buf {
                            self.pos = cursor;
                            self.buf = owned_buf.unwrap();
                        }
                        return Ok(());
                    }
                    let arr: [u8; DATA_HEADER_SIZE] = data[cursor..cursor + DATA_HEADER_SIZE]
                        .try_into()
                        .unwrap();
                    cursor += DATA_HEADER_SIZE;
                    let hdr = DataFrameHeader::decode(&arr)?;
                    if hdr.frame_type == FrameType::EndOfStream {
                        self.done = true;
                        break;
                    }
                    if hdr.frame_type == FrameType::Error {
                        return Err(io::Error::new(
                            io::ErrorKind::Other,
                            "remote sent data error frame",
                        ));
                    }
                    self.cur_rem = hdr.payload_len as usize;
                    self.cur_off = hdr.offset;
                    self.cur_hasher = if (hdr.flags & FLAG_HAS_CHECKSUM) != 0 {
                        match hdr.frame_type {
                            FrameType::DataChunk => {
                                Some(ChunkHasher32::new_for_chunk(hdr.file_id, hdr.offset))
                            }
                            // SmallPack is verified in one shot against `self.meta_acc` when complete.
                            _ => None,
                        }
                    } else {
                        None
                    };
                    if hdr.frame_type == FrameType::FileMeta {
                        self.meta_acc.clear();
                    } else if hdr.frame_type == FrameType::DataChunk {
                        self.cur_entry = table.get(hdr.file_id);
                        self.skip_chunk =
                            self.cur_entry.is_none() && table.is_completed(hdr.file_id);
                        self.hdd_chunk_buf.clear();
                    }
                    self.cur_hdr = Some(hdr);
                }
                let hdr = self.cur_hdr.clone().unwrap();
                let avail = total_len - cursor;
                if self.cur_rem > 0 && avail == 0 {
                    break;
                }
                let take = avail.min(self.cur_rem);
                if take > 0 {
                    match hdr.frame_type {
                        FrameType::FileMeta => {
                            self.meta_acc.extend_from_slice(&data[cursor..cursor + take]);
                        }
                        FrameType::DataChunk => {
                            if !self.skip_chunk {
                                let start = Instant::now();
                                let entry_opt = match &self.cur_entry {
                                    Some(e) => Some(Arc::clone(e)),
                                    None => {
                                        let mut found = None;
                                        let mut completed = false;
                                        for _ in 0..500 {
                                            if let Some(e) = table.get(hdr.file_id) {
                                                found = Some(e);
                                                break;
                                            }
                                            if table.is_completed(hdr.file_id) {
                                                completed = true;
                                                break;
                                            }
                                            thread::sleep(Duration::from_millis(1));
                                        }
                                        if let Some(e) = found {
                                            self.cur_entry = Some(Arc::clone(&e));
                                            Some(e)
                                        } else if completed {
                                            self.skip_chunk = true;
                                            None
                                        } else {
                                            return Err(io::Error::new(
                                                io::ErrorKind::InvalidData,
                                                format!("unknown file_id={}", hdr.file_id),
                                            ));
                                        }
                                    }
                                };
                                if let Some(entry) = entry_opt {
                                    let slice = &data[cursor..cursor + take];
                                    if let Some(h) = self.cur_hasher.as_mut() {
                                        h.update(slice);
                                    }
                                    if hdd_writer.is_some() && !entry.is_memory() {
                                        if self.hdd_chunk_buf.is_empty()
                                            && self.hdd_chunk_buf.capacity() < hdr.payload_len as usize
                                        {
                                            self.hdd_chunk_buf.reserve(hdr.payload_len as usize);
                                        }
                                        self.hdd_chunk_buf.extend_from_slice(slice);
                                    } else {
                                        let _ = entry.write_at(self.cur_off, slice)?;
                                    }
                                    self.cur_off += take as u64;
                                    stats.channels[channel_idx]
                                        .record_chunk(take as u64, start.elapsed());
                                    stats.add_bytes(take as u64);
                                    if let Some(bp) = batch_progress {
                                        bp.record_bytes(&entry.rel_root, take as u64);
                                    }
                                }
                            }
                        }
                        FrameType::DirBatch | FrameType::SmallPack => {
                            self.meta_acc.extend_from_slice(&data[cursor..cursor + take]);
                        }
                        _ => {}
                    }
                    cursor += take;
                    self.cur_rem -= take;
                }
                if self.cur_rem == 0 {
                    if let Some(h) = self.cur_hasher.take() {
                        if !self.skip_chunk {
                            let got = h.finish();
                            if got != hdr.checksum {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    format!(
                                        "{:?} checksum mismatch for file_id {} offset {} (got 0x{got:08x}, expected 0x{:08x})",
                                        hdr.frame_type, hdr.file_id, hdr.offset, hdr.checksum
                                    ),
                                ));
                            }
                        }
                    }
                    match hdr.frame_type {
                        FrameType::FileMeta => {
                            let meta = FileMetaPayload::decode(&self.meta_acc)?;
                            match table.register_file(hdr.file_id, &meta, hdd_writer)? {
                                RegisterResult::EmptyCreated => {
                                    stats.add_file();
                                    if let Some(bp) = batch_progress {
                                        let (root, is_top) = super::split_rel_root(&meta.rel_path);
                                        bp.record_file_done(root, is_top);
                                    }
                                }
                                RegisterResult::Open => {}
                                RegisterResult::AlreadyCompleted => {
                                    if let Some(bp) = batch_progress {
                                        let (root, is_top) = super::split_rel_root(&meta.rel_path);
                                        bp.record_file_done(root, is_top);
                                    }
                                }
                            }
                            self.meta_acc.clear();
                        }
                        FrameType::DataChunk => {
                            if !self.skip_chunk {
                                if let Some(entry) = self.cur_entry.as_ref() {
                                    if let (Some(hw), false) = (hdd_writer, entry.is_memory()) {
                                        let chunk_data = std::mem::take(&mut self.hdd_chunk_buf);
                                        if !chunk_data.is_empty() {
                                            hw.push_chunk(
                                                hdr.file_id,
                                                hdr.offset,
                                                Arc::clone(entry),
                                                chunk_data,
                                            )?;
                                        }
                                    } else {
                                        match entry.mark_chunk_complete(
                                            hdr.offset,
                                            hdr.payload_len as u64,
                                        )? {
                                            MarkOutcome::DiskFinalized => {
                                                table.mark_completed(hdr.file_id);
                                                stats.add_file();
                                                if let Some(bp) = batch_progress {
                                                    bp.record_file_done(
                                                        &entry.rel_root,
                                                        entry.is_top_file,
                                                    );
                                                }
                                            }
                                            MarkOutcome::MemReady(mem) => {
                                                table.mark_completed(hdr.file_id);
                                                if let Some(hw) = hdd_writer {
                                                    hw.push_job(HddJob::DirectFile {
                                                        abs: entry.final_path.clone(),
                                                        mtime_ms: entry.mtime_ms,
                                                        data: mem.data,
                                                        _reservation: Some(mem._reservation),
                                                        rel_root: entry.rel_root.clone(),
                                                        is_top_file: entry.is_top_file,
                                                        count_bytes: false,
                                                    })?;
                                                } else {
                                                    write_file_direct(
                                                        &entry.final_path,
                                                        entry.mtime_ms,
                                                        &mem.data,
                                                    )?;
                                                    drop(mem);
                                                    stats.add_file();
                                                    if let Some(bp) = batch_progress {
                                                        bp.record_file_done(
                                                            &entry.rel_root,
                                                            entry.is_top_file,
                                                        );
                                                    }
                                                }
                                            }
                                            MarkOutcome::Incomplete => {}
                                        }
                                    }
                                }
                            }
                            self.hdd_chunk_buf.clear();
                        }
                        FrameType::DirBatch => {
                            let mut cur = Cursor::new(&self.meta_acc);
                            let mut cnt_b = [0u8; 4];
                            cur.read_exact(&mut cnt_b)?;
                            let cnt = u32::from_le_bytes(cnt_b);
                            for _ in 0..cnt {
                                let mut hdr_b = [0u8; 12];
                                cur.read_exact(&mut hdr_b)?;
                                let _mtime_ms =
                                    i64::from_le_bytes(hdr_b[0..8].try_into().unwrap());
                                let _mode = u32::from_le_bytes(hdr_b[8..12].try_into().unwrap());
                                let rel = hybridfilexfer_core::protocol::read_str_u32(&mut cur)?;
                                let abs = safe_join(&table.dest_root, &rel)?;
                                if let Some(hw) = hdd_writer {
                                    let (root, _) = super::split_rel_root(&rel);
                                    hw.push_job(HddJob::CreateDir {
                                        abs,
                                        rel_root: root.to_string(),
                                    })?;
                                } else {
                                    fs::create_dir_all(abs)?;
                                    stats.add_dir();
                                    if let Some(bp) = batch_progress {
                                        let (root, _) = super::split_rel_root(&rel);
                                        bp.record_dir(root);
                                    }
                                }
                            }
                            self.meta_acc.clear();
                        }
                        FrameType::SmallPack => {
                            if (hdr.flags & FLAG_HAS_CHECKSUM) != 0
                                && fast_checksum32(&self.meta_acc) != hdr.checksum
                            {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "SMALL_PACK checksum mismatch",
                                ));
                            }
                            let mut cur = Cursor::new(&self.meta_acc);
                            let mut cnt_b = [0u8; 4];
                            cur.read_exact(&mut cnt_b)?;
                            let cnt = u32::from_le_bytes(cnt_b);
                            for _ in 0..cnt {
                                let mut meta_b = [0u8; 16];
                                cur.read_exact(&mut meta_b)?;
                                let sz =
                                    u32::from_le_bytes(meta_b[0..4].try_into().unwrap()) as usize;
                                let mtime_ms =
                                    i64::from_le_bytes(meta_b[4..12].try_into().unwrap());
                                let _mode =
                                    u32::from_le_bytes(meta_b[12..16].try_into().unwrap());
                                let rel = hybridfilexfer_core::protocol::read_str_u32(&mut cur)?;
                                let mut fdata = vec![0u8; sz];
                                if sz > 0 {
                                    cur.read_exact(&mut fdata)?;
                                }
                                let abs = safe_join(&table.dest_root, &rel)?;
                                let (root, is_top) = super::split_rel_root(&rel);
                                if let Some(hw) = hdd_writer {
                                    hw.push_job(HddJob::DirectFile {
                                        abs,
                                        mtime_ms,
                                        data: fdata,
                                        _reservation: None,
                                        rel_root: root.to_string(),
                                        is_top_file: is_top,
                                        count_bytes: true,
                                    })?;
                                } else {
                                    write_file_direct(&abs, mtime_ms, &fdata)?;
                                    stats.add_bytes(sz as u64);
                                    stats.add_file();
                                    if let Some(bp) = batch_progress {
                                        bp.record_bytes_and_file_done(root, sz as u64, is_top);
                                    }
                                }
                            }
                            self.meta_acc.clear();
                        }
                        _ => {}
                    }
                    self.cur_hdr = None;
                    self.cur_entry = None;
                    self.skip_chunk = false;
                }
            }

            if owns_buf {
                let mut taken = owned_buf.unwrap();
                if cursor >= total_len {
                    taken.clear();
                    self.pos = 0;
                } else {
                    self.pos = cursor;
                }
                self.buf = taken;
            }
            Ok(())
        }
    }

    fn spawn_progress_reporter(
        stats: Arc<TransferStats>,
    ) -> (Arc<AtomicBool>, thread::JoinHandle<()>) {
        use std::io::IsTerminal;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_c = Arc::clone(&stop);
        let is_tty = io::stderr().is_terminal();
        let handle = thread::spawn(move || {
            let mut printed = false;
            let mut ticks = 0u32;
            while !stop_c.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(50));
                if stop_c.load(Ordering::Relaxed) {
                    break;
                }
                ticks += 1;
                if ticks < 10 {
                    continue;
                }
                ticks = 0;
                let snap = stats.snapshot();
                let ch_summary: Vec<String> = snap
                    .channels
                    .iter()
                    .map(|c| format!("{}:{}", c.label, format_speed(c.ema_bps)))
                    .collect();
                if is_tty {
                    eprint!(
                        "\r[{}] {} ({} files, {} dirs) | {}   ",
                        format_speed(snap.avg_bps),
                        format_bytes(snap.total_bytes),
                        snap.total_files,
                        snap.total_dirs,
                        ch_summary.join(" ")
                    );
                } else {
                    eprintln!(
                        "[{}] {} ({} files, {} dirs) | {}",
                        format_speed(snap.avg_bps),
                        format_bytes(snap.total_bytes),
                        snap.total_files,
                        snap.total_dirs,
                        ch_summary.join(" ")
                    );
                }
                let _ = io::stderr().flush();
                printed = true;
            }
            if printed && is_tty {
                eprintln!();
                let _ = io::stderr().flush();
            }
        });
        (stop, handle)
    }

    fn print_final_snapshot(title: &str, snap: &hybridfilexfer_core::TransferSnapshot) {
        println!(
            "{title}: {} in {:.2}s ({} avg, {} files, {} dirs)",
            format_bytes(snap.total_bytes),
            snap.elapsed.as_secs_f64(),
            format_speed(snap.avg_bps),
            snap.total_files,
            snap.total_dirs
        );
        for c in &snap.channels {
            println!(
                "  - {}: {} ({} chunks)",
                c.label,
                format_bytes(c.bytes),
                c.chunks
            );
        }
    }

    fn connect_wifi_data_channels(
        addrs: &[String],
        streams_per_channel: usize,
        session_id: u64,
        base_cid: u16,
    ) -> io::Result<Vec<(String, TcpStream)>> {
        let mut out = Vec::with_capacity(addrs.len() * streams_per_channel);
        let mut cid = base_cid;
        for (i, addr) in addrs.iter().enumerate() {
            for s_idx in 0..streams_per_channel {
                let mut s = TcpStream::connect(addr)?;
                tune_data_socket(&s, DEFAULT_SOCKET_BUF_BYTES);
                hybridfilexfer_core::protocol::write_data_handshake(&mut s, session_id, cid)?;
                let mut ack = [0u8; 1];
                s.read_exact(&mut ack)?;
                if ack[0] != 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        format!("wifi channel {addr} stream {s_idx} rejected ({})", ack[0]),
                    ));
                }
                let label = if streams_per_channel > 1 {
                    format!("wifi{i}s{s_idx}({addr})")
                } else {
                    format!("wifi{i}({addr})")
                };
                out.push((label, s));
                cid += 1;
            }
        }
        Ok(out)
    }

    pub fn run_winusb_push_or_pull(
        is_push: bool,
        wifi_addrs: &[String],
        wifi_streams: usize,
        usb_streams: usize,
        port: u16,
        sources: &[String],
        dest: &str,
        storage_type: StorageType,
        checksum_mode: ChecksumMode,
        token: &str,
    ) -> Result<(), String> {
        run_winusb_push_or_pull_with_stats(
            is_push,
            wifi_addrs,
            wifi_streams,
            usb_streams,
            port,
            sources,
            dest,
            storage_type,
            checksum_mode,
            token,
            None,
            None,
            false,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn read_winusb_ctrl_frame(
        usb: &WinUsbAdb,
        reader: &mut ExactUsbReader,
        rbuf: &mut Vec<u8>,
        ctrl_acc: &mut Vec<u8>,
        ctrl_local: u32,
        ctrl_remote: u32,
        has_dack: bool,
    ) -> io::Result<(ControlOp, Vec<u8>)> {
        loop {
            if ctrl_acc.len() >= 5 {
                let op = ControlOp::from_u8(ctrl_acc[0])?;
                let plen = u32::from_le_bytes(ctrl_acc[1..5].try_into().unwrap()) as usize;
                if ctrl_acc.len() >= 5 + plen {
                    let payload = ctrl_acc[5..5 + plen].to_vec();
                    ctrl_acc.drain(..5 + plen);
                    return Ok((op, payload));
                }
            }
            let chunk = recv_usb_stream_msg(
                usb,
                reader,
                rbuf,
                ctrl_local,
                ctrl_remote,
                has_dack,
                None,
            )?;
            ctrl_acc.extend_from_slice(&chunk);
        }
    }

    fn send_winusb_ctrl_frame(
        usb: &WinUsbAdb,
        ctrl_local: u32,
        ctrl_remote: u32,
        op: ControlOp,
        payload: &[u8],
    ) -> io::Result<()> {
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(op as u8);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(payload);
        usb.send_msg(A_WRTE, ctrl_local, ctrl_remote, &frame)
    }

    fn filter_winusb_pull_resume_states(
        dest_root: &Path,
        candidates: &[hybridfilexfer_core::resume::ResumeCandidate],
        states: &mut [hybridfilexfer_core::resume::FileResumeState],
    ) {
        use hybridfilexfer_core::resume::FileResumeState;
        for (cand, st) in candidates.iter().zip(states.iter_mut()) {
            // `SharedFileTable::register_file` only resumes disk-backed files >= RESUME_MIN_SIZE.
            // If an older build left `.part` + `.part.hfx` for a smaller file, downgrade `Partial`
            // to `None` so the sender retransmits `[0, size)` instead of leaving the entry stuck
            // incomplete forever.
            if matches!(st, FileResumeState::Partial(_)) && cand.size < RESUME_MIN_SIZE {
                if let Ok(abs) = safe_join(dest_root, &cand.rel_path) {
                    cleanup_meta(&abs);
                    let _ = fs::remove_file(part_path(&abs));
                }
                *st = FileResumeState::None;
            }
        }
    }

    fn pull_dest_has_any_existing(dest_root: &Path, sources: &[String]) -> bool {
        for src in sources {
            let Some(name) = super::source_basename(src) else {
                return true;
            };
            let target = dest_root.join(name);
            if target.exists() || part_path(&target).exists() || meta_path(&target).exists() {
                return true;
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_winusb_push_or_pull_with_stats(
        is_push: bool,
        wifi_addrs: &[String],
        wifi_streams: usize,
        usb_streams: usize,
        port: u16,
        sources: &[String],
        dest: &str,
        storage_type: StorageType,
        checksum_mode: ChecksumMode,
        token: &str,
        stats_slot: Option<Arc<Mutex<Option<Arc<TransferStats>>>>>,
        cancel: Option<Arc<AtomicBool>>,
        overwrite: bool,
        skipped_counter: Option<Arc<AtomicU64>>,
    ) -> Result<(), String> {
        run_winusb_push_or_pull_batch(
            is_push,
            wifi_addrs,
            wifi_streams,
            usb_streams,
            port,
            sources,
            dest,
            storage_type,
            checksum_mode,
            token,
            stats_slot,
            cancel,
            overwrite,
            skipped_counter,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn run_winusb_push_or_pull_batch(
        is_push: bool,
        wifi_addrs: &[String],
        wifi_streams: usize,
        usb_streams: usize,
        port: u16,
        sources: &[String],
        dest: &str,
        storage_type: StorageType,
        checksum_mode: ChecksumMode,
        token: &str,
        stats_slot: Option<Arc<Mutex<Option<Arc<TransferStats>>>>>,
        cancel: Option<Arc<AtomicBool>>,
        overwrite: bool,
        skipped_counter: Option<Arc<AtomicU64>>,
        batch_progress: Option<Arc<super::BatchProgress>>,
    ) -> Result<(), String> {
        let is_cancelled = || {
            cancel
                .as_deref()
                .map(|f| f.load(Ordering::Relaxed))
                .unwrap_or(false)
        };
        if is_cancelled() {
            return Err("transfer cancelled".into());
        }
        // Reuse the cached WinUSB handle so starting a transfer doesn't drop/reopen USB
        // or trigger composite MTP disconnects on the phone.
        let cached = usb_session_cache().lock().unwrap().take();
        let (mut usb, mut reader, mut peer_max, mut has_dack, mut rbuf, reused_cached, mut ctrl_local, mut next_local_id) =
            match cached {
                Some(mut sess) => {
                    sess.close_ctrl_stream();
                    let cl = sess.alloc_local_id_block(1 + usb_streams as u32);
                    let nl = sess.next_local_id;
                    (
                        sess.usb,
                        sess.reader,
                        sess.peer_max,
                        sess.has_dack,
                        Vec::with_capacity(1024 * 1024 + 4096),
                        true,
                        cl,
                        nl,
                    )
                }
                None => {
                    let (u, pm, hd) =
                        open_with_retry().map_err(|e| format!("WinUSB ADB open failed: {e}"))?;
                    eprintln!(
                        "WinUSB ADB connected (peer_max={pm}, delayed_ack={hd}, usb_streams={usb_streams})"
                    );
                    let r = ExactUsbReader::new(Arc::clone(&u));
                    let cl = 300u32;
                    let nl = cl + 1 + usb_streams as u32;
                    (u, r, pm, hd, Vec::with_capacity(1024 * 1024 + 4096), false, cl, nl)
                }
            };

        // 1. Open HFX2 control channel directly over WinUSB ADB using unique local stream IDs
        //    (avoids stale delayed A_CLSE replies from a previous transfer closing the new stream).
        let ctrl_remote = match open_winusb_tcp_stream(
            &usb,
            &mut reader,
            &mut rbuf,
            ctrl_local,
            port,
            has_dack,
            peer_max,
        ) {
            Ok((rid, _)) => rid,
            Err(e) if is_usb_healthy_err(&e) => {
                // adbd explicitly responded with A_CLSE (app not running / port closed);
                // keep the healthy WinUSB session cached instead of reconnecting USB.
                *usb_session_cache().lock().unwrap() = Some(CachedUsbSession {
                    usb,
                    reader,
                    rbuf: Vec::with_capacity(64 * 1024),
                    peer_max,
                    has_dack,
                    next_local_id,
                    ctrl_stream: None,
                });
                return Err(format!("WinUSB ctrl open failed: {e}"));
            }
            Err(e) if reused_cached => {
                // CRITICAL: Drop old `reader` and `usb` BEFORE calling `open_with_retry()`,
                // otherwise our own exclusive CreateFileW(share_mode=0) handle fails with err=5!
                drop(reader);
                drop(usb);
                let (u, pm, hd) =
                    open_with_retry().map_err(|e2| format!("WinUSB ADB open failed: {e2}"))?;
                eprintln!(
                    "WinUSB ADB reconnected (peer_max={pm}, delayed_ack={hd}, usb_streams={usb_streams})"
                );
                let mut r = ExactUsbReader::new(Arc::clone(&u));
                ctrl_local = 300;
                next_local_id = ctrl_local + 1 + usb_streams as u32;
                let (rid, _) =
                    open_winusb_tcp_stream(&u, &mut r, &mut rbuf, ctrl_local, port, hd, pm)
                        .map_err(|e2| {
                            if is_usb_healthy_err(&e2) {
                                *usb_session_cache().lock().unwrap() = Some(CachedUsbSession {
                                    usb: Arc::clone(&u),
                                    reader: ExactUsbReader::new(Arc::clone(&u)),
                                    rbuf: Vec::with_capacity(64 * 1024),
                                    peer_max: pm,
                                    has_dack: hd,
                                    next_local_id,
                                    ctrl_stream: None,
                                });
                            }
                            format!("WinUSB ctrl open failed (prev={e}): {e2}")
                        })?;
                usb = u;
                reader = r;
                peer_max = pm;
                has_dack = hd;
                rid
            }
            Err(e) => return Err(format!("WinUSB ctrl open failed: {e}")),
        };
        let data_local_base = ctrl_local + 1;

        // Guard so any non-USB failure during handshake, data channel open, WiFi connect,
        // resume negotiation, or pre-transfer cancel closes opened streams and returns the
        // healthy WinUSB handle to `usb_session_cache()` without reconnecting USB.
        let mut open_streams: Vec<(u32, u32)> = vec![(ctrl_local, ctrl_remote)];
        let return_cached_if_healthy = |usb: Arc<WinUsbAdb>,
                                            reader: ExactUsbReader,
                                            streams: &[(u32, u32)],
                                            healthy: bool| {
            if healthy {
                for &(lid, rid) in streams {
                    let _ = usb.send_msg(A_CLSE, lid, rid, &[]);
                }
                *usb_session_cache().lock().unwrap() = Some(CachedUsbSession {
                    usb,
                    reader,
                    rbuf: Vec::with_capacity(64 * 1024),
                    peer_max,
                    has_dack,
                    next_local_id,
                    ctrl_stream: None,
                });
            }
        };

        // Skip CAP_RESUME when overwriting, or on PULL when none of the target basenames
        // exist locally yet (prevents the Android daemon from recursively stat()ing large
        // small-file trees before TransferReady, even on older APKs).
        let negotiate_resume = if overwrite {
            false
        } else if !is_push {
            pull_dest_has_any_existing(Path::new(dest), sources)
        } else {
            true
        };
        let hello_caps = if negotiate_resume {
            CAPS_DEFAULT
        } else {
            CAPS_DEFAULT & !CAP_RESUME
        };
        let hello = ClientHello {
            version: PROTOCOL_VERSION,
            caps: hello_caps,
            storage_type,
            checksum_mode,
            token: token.to_string(),
        };
        let mut hello_bytes = Vec::new();
        if let Err(e) = hello.write_to(&mut hello_bytes) {
            return_cached_if_healthy(usb, reader, &open_streams, true);
            return Err(e.to_string());
        }
        if let Err(e) = usb.send_msg(A_WRTE, ctrl_local, ctrl_remote, &hello_bytes) {
            return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
            return Err(e.to_string());
        }

        let mut ctrl_acc = Vec::new();
        let server_hello = loop {
            let data = match recv_usb_stream_msg(
                &usb,
                &mut reader,
                &mut rbuf,
                ctrl_local,
                ctrl_remote,
                has_dack,
                None,
            ) {
                Ok(d) => d,
                Err(e) => {
                    return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                    return Err(format!("WinUSB ctrl handshake failed: {e}"));
                }
            };
            ctrl_acc.extend_from_slice(&data);
            if let Ok(sh) = ServerHello::read_from(&mut Cursor::new(&ctrl_acc)) {
                break sh;
            }
        };
        if server_hello.status != HandshakeStatus::Ok {
            return_cached_if_healthy(usb, reader, &open_streams, true);
            return Err(format!("HFX2 handshake failed: {:?}", server_hello.status));
        }
        let session_id = server_hello.session_id;

        // 2. Open WinUSB data channels
        let mut usb_remote_ids = Vec::with_capacity(usb_streams);
        let mut usb_budgets = Vec::with_capacity(usb_streams);
        let mut labels = Vec::with_capacity(usb_streams + wifi_addrs.len() * wifi_streams);
        for s in 0..usb_streams {
            let lid = data_local_base + s as u32;
            let (rid, mut budget) = match open_winusb_tcp_stream(
                &usb,
                &mut reader,
                &mut rbuf,
                lid,
                port,
                has_dack,
                peer_max,
            ) {
                Ok(v) => v,
                Err(e) => {
                    return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                    return Err(format!("WinUSB data ch {s} open failed: {e}"));
                }
            };
            open_streams.push((lid, rid));
            let mut hs = Vec::with_capacity(14);
            hs.extend_from_slice(DATA_MAGIC);
            hs.extend_from_slice(&session_id.to_le_bytes());
            hs.extend_from_slice(&(s as u16).to_le_bytes());
            if let Err(e) = usb.send_msg(A_WRTE, lid, rid, &hs) {
                return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                return Err(e.to_string());
            }
            let ack = match recv_usb_stream_msg(
                &usb,
                &mut reader,
                &mut rbuf,
                lid,
                rid,
                has_dack,
                Some(&mut budget),
            ) {
                Ok(a) => a,
                Err(e) => {
                    return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                    return Err(format!("WinUSB data ch {s} hs failed: {e}"));
                }
            };
            if ack.first().copied() != Some(0) {
                return_cached_if_healthy(usb, reader, &open_streams, true);
                return Err(format!("WinUSB data ch {s} rejected: {ack:?}"));
            }
            usb_remote_ids.push(rid);
            usb_budgets.push(budget);
            labels.push(format!("winusb{s}"));
        }

        // 3. Optionally open parallel WiFi/TCP data channels in the exact same HFX2 session!
        let wifi_chans = if !wifi_addrs.is_empty() && wifi_streams > 0 {
            match connect_wifi_data_channels(wifi_addrs, wifi_streams, session_id, usb_streams as u16) {
                Ok(ch) => ch,
                Err(e) => {
                    return_cached_if_healthy(usb, reader, &open_streams, true);
                    return Err(format!("WiFi data connect failed: {e}"));
                }
            }
        } else {
            Vec::new()
        };
        for (lbl, _) in &wifi_chans {
            labels.push(lbl.clone());
        }

        // 4. Negotiate resumable transfer states + send RequestPush / RequestPull + wait TransferReady
        let mut post_ctrl_acc = Vec::new();
        let mut resume_map = ResumeMap::new();
        if is_push {
            if !overwrite && (server_hello.caps & CAP_RESUME) != 0 {
                let src_paths: Vec<PathBuf> = sources.iter().map(PathBuf::from).collect();
                let candidates = collect_resume_candidates(&src_paths, MAX_RESUME_CANDIDATES);
                if !candidates.is_empty() {
                    if let Ok(q) = encode_resume_query(dest, &candidates) {
                        if send_winusb_ctrl_frame(
                            &usb,
                            ctrl_local,
                            ctrl_remote,
                            ControlOp::ResumeQuery,
                            &q,
                        )
                        .is_ok()
                        {
                            if let Ok((ControlOp::ResumeResp, resp_payload)) =
                                read_winusb_ctrl_frame(
                                    &usb,
                                    &mut reader,
                                    &mut rbuf,
                                    &mut post_ctrl_acc,
                                    ctrl_local,
                                    ctrl_remote,
                                    has_dack,
                                )
                            {
                                if let Ok(states) = decode_resume_resp(&resp_payload) {
                                    let mut skipped_n = 0u64;
                                    for (cand, st) in candidates.into_iter().zip(states.into_iter())
                                    {
                                        if matches!(
                                            st,
                                            hybridfilexfer_core::resume::FileResumeState::Complete
                                        ) {
                                            skipped_n += 1;
                                            if let Some(bp) = &batch_progress {
                                                let (root, is_top) =
                                                    super::split_rel_root(&cand.rel_path);
                                                bp.record_skipped(root, is_top);
                                            }
                                        }
                                        resume_map.insert(cand.rel_path, st);
                                    }
                                    if let Some(c) = &skipped_counter {
                                        c.fetch_add(skipped_n, Ordering::Relaxed);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            let req = match encode_push_request(dest) {
                Ok(r) => r,
                Err(e) => {
                    return_cached_if_healthy(usb, reader, &open_streams, true);
                    return Err(e.to_string());
                }
            };
            if let Err(e) = send_winusb_ctrl_frame(&usb, ctrl_local, ctrl_remote, ControlOp::RequestPush, &req) {
                return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                return Err(e.to_string());
            }
            let (op, payload) = match read_winusb_ctrl_frame(
                &usb,
                &mut reader,
                &mut rbuf,
                &mut post_ctrl_acc,
                ctrl_local,
                ctrl_remote,
                has_dack,
            ) {
                Ok(v) => v,
                Err(e) => {
                    return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                    return Err(format!("waiting TransferReady failed: {e}"));
                }
            };
            if op != ControlOp::TransferReady {
                return_cached_if_healthy(usb, reader, &open_streams, true);
                return Err(format!("server not ready: {op:?} {payload:?}"));
            }
        } else {
            let req = match encode_pull_request(sources) {
                Ok(r) => r,
                Err(e) => {
                    return_cached_if_healthy(usb, reader, &open_streams, true);
                    return Err(e.to_string());
                }
            };
            if let Err(e) = send_winusb_ctrl_frame(&usb, ctrl_local, ctrl_remote, ControlOp::RequestPull, &req) {
                return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                return Err(e.to_string());
            }
            let dest_root = PathBuf::from(dest);
            loop {
                let (op, payload) = match read_winusb_ctrl_frame(
                    &usb,
                    &mut reader,
                    &mut rbuf,
                    &mut post_ctrl_acc,
                    ctrl_local,
                    ctrl_remote,
                    has_dack,
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                        return Err(format!("waiting TransferReady failed: {e}"));
                    }
                };
                match op {
                    ControlOp::ResumeQuery => {
                        let (_dir, candidates) = match decode_resume_query(&payload) {
                            Ok(v) => v,
                            Err(e) => {
                                return_cached_if_healthy(usb, reader, &open_streams, true);
                                return Err(e.to_string());
                            }
                        };
                        let states = if overwrite {
                            vec![
                                hybridfilexfer_core::resume::FileResumeState::None;
                                candidates.len()
                            ]
                        } else {
                            let mut st = inspect_resume_states(&dest_root, &candidates);
                            filter_winusb_pull_resume_states(&dest_root, &candidates, &mut st);
                            let mut skipped_n = 0u64;
                            for (cand, s) in candidates.iter().zip(st.iter()) {
                                if matches!(
                                    s,
                                    hybridfilexfer_core::resume::FileResumeState::Complete
                                ) {
                                    skipped_n += 1;
                                    if let Some(bp) = &batch_progress {
                                        let (root, is_top) = super::split_rel_root(&cand.rel_path);
                                        bp.record_skipped(root, is_top);
                                    }
                                }
                            }
                            if let Some(c) = &skipped_counter {
                                c.fetch_add(skipped_n, Ordering::Relaxed);
                            }
                            st
                        };
                        let resp = match encode_resume_resp(&states) {
                            Ok(r) => r,
                            Err(e) => {
                                return_cached_if_healthy(usb, reader, &open_streams, true);
                                return Err(e.to_string());
                            }
                        };
                        if let Err(e) = send_winusb_ctrl_frame(
                            &usb,
                            ctrl_local,
                            ctrl_remote,
                            ControlOp::ResumeResp,
                            &resp,
                        ) {
                            return_cached_if_healthy(usb, reader, &open_streams, is_usb_healthy_err(&e));
                            return Err(e.to_string());
                        }
                    }
                    ControlOp::TransferReady => break,
                    other => {
                        return_cached_if_healthy(usb, reader, &open_streams, true);
                        return Err(format!("server not ready: {other:?} {payload:?}"));
                    }
                }
            }
        }

        if is_cancelled() {
            return_cached_if_healthy(usb, reader, &open_streams, true);
            return Err("transfer cancelled".into());
        }

        let stats = Arc::new(TransferStats::new(labels));
        if let Some(slot) = &stats_slot {
            *slot.lock().unwrap() = Some(Arc::clone(&stats));
        }
        let (stop_rep, reporter) = spawn_progress_reporter(Arc::clone(&stats));

        let reader_return: Arc<Mutex<Option<ExactUsbReader>>> = Arc::new(Mutex::new(None));
        let res = if is_push {
            run_winusb_push(
                Arc::clone(&usb),
                reader,
                Arc::clone(&reader_return),
                peer_max,
                has_dack,
                ctrl_local,
                data_local_base,
                &usb_remote_ids,
                &mut usb_budgets,
                wifi_chans,
                sources.iter().map(PathBuf::from).collect(),
                server_hello.checksum_mode,
                Arc::clone(&stats),
                cancel.clone(),
                resume_map,
                batch_progress.clone(),
            )
        } else {
            run_winusb_pull_decoupled(
                Arc::clone(&usb),
                reader,
                Arc::clone(&reader_return),
                has_dack,
                ctrl_local,
                data_local_base,
                ctrl_remote,
                &usb_remote_ids,
                wifi_chans,
                PathBuf::from(dest),
                storage_type,
                Arc::clone(&stats),
                cancel.clone(),
                batch_progress.clone(),
            )
        };

        // Capture exact elapsed time BEFORE waiting for reporter thread sleep!
        let final_snap = stats.snapshot();
        stop_rep.store(true, Ordering::Relaxed);
        let _ = reporter.join();

        if !is_cancelled() {
            for s in 0..usb_streams {
                let _ = usb.send_msg(A_CLSE, data_local_base + s as u32, usb_remote_ids[s], &[]);
            }
            let _ = usb.send_msg(A_CLSE, ctrl_local, ctrl_remote, &[]);
        } else {
            let _ = usb.send_msg(A_CLSE, ctrl_local, ctrl_remote, &[]);
            // Keep healthy WinUSB handle cached on clean cancel so cancelling doesn't
            // force a USB reconnect or composite MTP popup on the phone.
            if let Some(r) = reader_return.lock().unwrap().take() {
                *usb_session_cache().lock().unwrap() = Some(CachedUsbSession {
                    usb: Arc::clone(&usb),
                    reader: r,
                    rbuf: Vec::with_capacity(64 * 1024),
                    peer_max,
                    has_dack,
                    next_local_id,
                    ctrl_stream: None,
                });
            }
            return Err("transfer cancelled".into());
        }

        // Return healthy WinUSB handle to cache even on local/app errors (e.g. disk full,
        // checksum mismatch, remote error) — `reader_return` is only populated when WinUSB
        // itself exited without a USB disconnect error.
        if let Some(r) = reader_return.lock().unwrap().take() {
            *usb_session_cache().lock().unwrap() = Some(CachedUsbSession {
                usb: Arc::clone(&usb),
                reader: r,
                rbuf: Vec::with_capacity(64 * 1024),
                peer_max,
                has_dack,
                next_local_id,
                ctrl_stream: None,
            });
        }

        res.map_err(|e| format!("transfer failed: {e}"))?;
        print_final_snapshot(
            if is_push { "PUSH done" } else { "PULL done" },
            &final_snap,
        );
        Ok(())
    }

    enum RxPacket {
        Data { stream_idx: usize, buf: Vec<u8> },
        StreamClosed,
    }

    /// Decoupled PULL engine:
    /// - `PipelinedUsbRx` keeps an 8-slot `OVERLAPPED` async bulk-IN ring queued in xHCI,
    ///   sending ACKs immediately without stalling on disk I/O.
    /// - One writer thread per WinUSB stream parses HFX2 frames with zero-copy fast path,
    ///   computes `ChunkHasher32`, and writes to disk in parallel using a shared recycled buffer pool.
    /// - Any WiFi TcpStream channels run concurrently in their own threads, writing into the same
    ///   SharedFileTable.
    fn spawn_cancel_watcher(
        usb: Arc<WinUsbAdb>,
        cancel: Option<Arc<AtomicBool>>,
        queue: Option<Arc<WorkQueue>>,
        wifi_shutdown: Vec<TcpStream>,
        pull_close_streams: Option<Vec<(u32, u32)>>,
    ) -> (Arc<AtomicBool>, Option<thread::JoinHandle<()>>) {
        let finished = Arc::new(AtomicBool::new(false));
        let Some(cancel_flag) = cancel else {
            return (finished, None);
        };
        let fin_c = Arc::clone(&finished);
        let handle = thread::Builder::new()
            .name("hfx-winusb-cancel".into())
            .spawn(move || {
                while !fin_c.load(Ordering::Relaxed) {
                    if cancel_flag.load(Ordering::Relaxed) {
                        if let Some(q) = &queue {
                            q.abort();
                        }
                        for s in &wifi_shutdown {
                            let _ = s.shutdown(Shutdown::Both);
                        }
                        if let Some(streams) = &pull_close_streams {
                            // PULL has no overlapped TX ring, so sending A_CLSE immediately is
                            // protocol-safe and stops adbd cleanly without cutting any host->device frame.
                            for &(lid, rid) in streams {
                                let _ = usb.send_msg(A_CLSE, lid, rid, &[]);
                            }
                            let deadline = Instant::now() + Duration::from_millis(1_500);
                            while !fin_c.load(Ordering::Relaxed) && Instant::now() < deadline {
                                thread::sleep(Duration::from_millis(50));
                            }
                            if !fin_c.load(Ordering::Relaxed) {
                                usb.abort_pipe_in();
                            }
                        } else {
                            // PUSH: do NOT abort pipe_out eagerly — cutting an A_WRTE payload in half
                            // permanently wedges adbd in `offline` state! Let in-flight complete frames
                            // drain cleanly (<=16 MiB), only falling back to abort if the link is dead.
                            let deadline = Instant::now() + Duration::from_millis(5_000);
                            while !fin_c.load(Ordering::Relaxed) && Instant::now() < deadline {
                                thread::sleep(Duration::from_millis(50));
                            }
                            if !fin_c.load(Ordering::Relaxed) {
                                usb.abort_pipe_in();
                                usb.abort_pipe_out();
                            }
                        }
                        break;
                    }
                    thread::sleep(Duration::from_millis(50));
                }
            })
            .ok();
        (finished, handle)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_winusb_pull_decoupled(
        usb: Arc<WinUsbAdb>,
        reader: ExactUsbReader,
        reader_return: Arc<Mutex<Option<ExactUsbReader>>>,
        delayed_ack: bool,
        ctrl_local: u32,
        data_local_base: u32,
        ctrl_remote: u32,
        usb_remote_ids: &[u32],
        wifi_chans: Vec<(String, TcpStream)>,
        dest_root: PathBuf,
        storage_type: StorageType,
        stats: Arc<TransferStats>,
        cancel: Option<Arc<AtomicBool>>,
        batch_progress: Option<Arc<super::BatchProgress>>,
    ) -> io::Result<()> {
        let usb_streams = usb_remote_ids.len();
        let table = Arc::new(SharedFileTable::new(dest_root));
        // Signals `rx_handle` to send A_CLSE and cleanly drain in-flight packets on any
        // local/HDD/WiFi/checksum error (e.g. Access Denied on `C:\`) without aborting
        // `pipe_in` mid-frame and forcing a USB reconnect.
        let abort_pull = Arc::new(AtomicBool::new(false));
        let hdd_writer = if storage_type == StorageType::Hdd {
            Some(Arc::new(HddPullWriter::new()))
        } else {
            None
        };
        let hdd_handle = hdd_writer.as_ref().map(|hw| {
            let hw_c = Arc::clone(hw);
            let tbl_c = Arc::clone(&table);
            let st_c = Arc::clone(&stats);
            let bp_c = batch_progress.clone();
            let abort_hdd = Arc::clone(&abort_pull);
            thread::Builder::new()
                .name("hfx-hdd-writer".into())
                .spawn(move || {
                    hw_c.run_loop(&tbl_c, &st_c, bp_c.as_deref());
                    if hw_c.inner.lock().unwrap().error.is_some() {
                        abort_hdd.store(true, Ordering::Release);
                    }
                })
                .expect("spawn hfx-hdd-writer")
        });
        let wifi_shutdown: Vec<TcpStream> = wifi_chans
            .iter()
            .filter_map(|(_, s)| s.try_clone().ok())
            .collect();
        let mut pull_close_streams: Vec<(u32, u32)> = usb_remote_ids
            .iter()
            .enumerate()
            .map(|(s, &rid)| (data_local_base + s as u32, rid))
            .collect();
        pull_close_streams.push((ctrl_local, ctrl_remote));
        let pull_close_streams_rx = pull_close_streams.clone();
        let (watcher_done, watcher_handle) = spawn_cancel_watcher(
            Arc::clone(&usb),
            cancel.clone(),
            None,
            wifi_shutdown,
            Some(pull_close_streams),
        );

        let (free_tx, free_rx) = mpsc::channel::<Vec<u8>>();
        for _ in 0..RX_POOL_BUFFERS {
            let _ = free_tx.send(Vec::with_capacity(1024 * 1024 + 4096));
        }

        // One bounded queue + dedicated writer thread per WinUSB stream so hashing & disk I/O
        // run in parallel across all 4 USB streams instead of bottlenecking on a single thread.
        let per_stream_depth = (RX_POOL_BUFFERS / usb_streams.max(1)).max(8);
        let mut stream_txs = Vec::with_capacity(usb_streams);
        let mut stream_rxs = Vec::with_capacity(usb_streams);
        for _ in 0..usb_streams {
            let (tx, rx) = mpsc::sync_channel::<RxPacket>(per_stream_depth);
            stream_txs.push(tx);
            stream_rxs.push(rx);
        }

        let remote_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let remote_err_rx = Arc::clone(&remote_err);
        let remote_done_ok = Arc::new(AtomicBool::new(false));
        let remote_done_ok_rx = Arc::clone(&remote_done_ok);
        let usb_rx = Arc::clone(&usb);
        let usb_remote_copy = usb_remote_ids.to_vec();
        let cancel_rx = cancel.clone();
        let abort_rx = Arc::clone(&abort_pull);
        let table_rx = Arc::clone(&table);

        // Thread 1: Pipelined OVERLAPPED WinUSB RX reader (zero disk I/O!)
        let free_tx_rx = free_tx.clone();
        let rx_handle = thread::Builder::new()
            .name("hfx-winusb-rx".into())
            .spawn(move || -> io::Result<()> {
                let free_tx = free_tx_rx;
                let mut async_rx = PipelinedUsbRx::new(Arc::clone(&usb_rx))?;
                let mut unacked = vec![0u32; usb_streams];
                let mut closed = vec![false; usb_streams];
                let mut closed_cnt = 0usize;
                let mut ctrl_acc = Vec::new();
                let mut rx_err: Option<io::Error> = None;
                let mut cancel_deadline: Option<Instant> = None;
                let mut abort_clse_sent = false;
                // Resettable idle timer armed once `TransferDone` arrives on the control stream.
                // Never cuts off in-flight data packets or slow-disk `free_rx` backpressure!
                let mut done_idle_since: Option<Instant> = None;
                let done_idle_limit = || {
                    if table_rx.has_incomplete_files() {
                        Duration::from_secs(15)
                    } else {
                        Duration::from_secs(2)
                    }
                };
                let is_stopping = || {
                    cancel_rx
                        .as_deref()
                        .map(|f| f.load(Ordering::Relaxed))
                        .unwrap_or(false)
                        || abort_rx.load(Ordering::Acquire)
                };

                while closed_cnt < usb_streams {
                    let cancelling = is_stopping();
                    if cancelling {
                        if !abort_clse_sent {
                            abort_clse_sent = true;
                            for &(lid, rid) in &pull_close_streams_rx {
                                let _ = usb_rx.send_msg(A_CLSE, lid, rid, &[]);
                            }
                        }
                        let dl = *cancel_deadline
                            .get_or_insert_with(|| Instant::now() + Duration::from_millis(1_500));
                        if Instant::now() >= dl {
                            break;
                        }
                    }
                    let mut buf = free_rx
                        .recv()
                        .unwrap_or_else(|_| Vec::with_capacity(1024 * 1024 + 4096));
                    if done_idle_since.is_some() {
                        // Time spent blocked on disk write backpressure must not count as USB idle.
                        done_idle_since = Some(Instant::now());
                    }
                    let stop_check = || {
                        if let Some(since) = done_idle_since {
                            if since.elapsed() >= done_idle_limit() {
                                return true;
                            }
                        }
                        if is_stopping() {
                            if let Some(dl) = cancel_deadline {
                                if Instant::now() >= dl {
                                    return true;
                                }
                            } else {
                                return true;
                            }
                        }
                        false
                    };
                    let (cmd, arg0, arg1, len) = match async_rx.read_msg(&mut buf, stop_check) {
                        Ok(v) => v,
                        Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                            let _ = free_tx.send(buf);
                            if let Some(since) = done_idle_since {
                                if since.elapsed() >= done_idle_limit() {
                                    break;
                                }
                            }
                            if is_stopping() {
                                if !abort_clse_sent {
                                    abort_clse_sent = true;
                                    for &(lid, rid) in &pull_close_streams_rx {
                                        let _ = usb_rx.send_msg(A_CLSE, lid, rid, &[]);
                                    }
                                }
                                let dl = *cancel_deadline.get_or_insert_with(|| {
                                    Instant::now() + Duration::from_millis(1_500)
                                });
                                if Instant::now() >= dl {
                                    break;
                                }
                            }
                            continue;
                        }
                        Err(e) => {
                            let _ = free_tx.send(buf);
                            let now_stopping = is_stopping();
                            let done_and_complete = done_idle_since.is_some()
                                && !table_rx.has_incomplete_files();
                            if !now_stopping && !done_and_complete {
                                rx_err = Some(e);
                            }
                            break;
                        }
                    };
                    let cancelling = is_stopping();
                    if cancelling && !abort_clse_sent {
                        abort_clse_sent = true;
                        for &(lid, rid) in &pull_close_streams_rx {
                            let _ = usb_rx.send_msg(A_CLSE, lid, rid, &[]);
                        }
                        cancel_deadline
                            .get_or_insert_with(|| Instant::now() + Duration::from_millis(1_500));
                    }
                    match cmd {
                        A_WRTE if arg1 == ctrl_local => {
                            if !cancelling {
                                if delayed_ack {
                                    let _ = usb_rx.send_msg(
                                        A_OKAY,
                                        ctrl_local,
                                        arg0,
                                        &(len as u32).to_le_bytes(),
                                    );
                                } else {
                                    let _ = usb_rx.send_msg(A_OKAY, ctrl_local, ctrl_remote, &[]);
                                }
                                ctrl_acc.extend_from_slice(&buf[..len]);
                                if ctrl_acc.len() >= 5
                                    && ctrl_acc[0] == ControlOp::TransferDone as u8
                                {
                                    let plen = u32::from_le_bytes(
                                        ctrl_acc[1..5].try_into().unwrap(),
                                    ) as usize;
                                    if ctrl_acc.len() >= 5 + plen {
                                        match decode_transfer_done(&ctrl_acc[5..5 + plen]) {
                                            Ok((_b, _ms, Some(err))) => {
                                                *remote_err_rx.lock().unwrap() = Some(err);
                                            }
                                            Ok((_b, _ms, None)) => {
                                                remote_done_ok_rx.store(true, Ordering::Release);
                                            }
                                            Err(_) => {}
                                        }
                                        // Start resettable idle grace period while draining any
                                        // remaining in-flight data packets and A_CLSE replies.
                                        done_idle_since.get_or_insert_with(Instant::now);
                                    }
                                }
                            }
                            let _ = free_tx.send(buf);
                        }
                        A_WRTE if arg1 >= data_local_base && (arg1 - data_local_base) < usb_streams as u32 => {
                            if done_idle_since.is_some() {
                                done_idle_since = Some(Instant::now());
                            }
                            if cancelling {
                                // Discard in-flight data while draining A_CLSE replies so we can
                                // reuse the exact same WinUSB handle without reconnecting USB/MTP.
                                let _ = free_tx.send(buf);
                                continue;
                            }
                            let s = (arg1 - data_local_base) as usize;
                            // ACK IMMEDIATELY so phone adbd/sendfile never stalls on PC disk I/O!
                            if !delayed_ack {
                                let _ = usb_rx.send_msg(A_OKAY, arg1, arg0, &[]);
                            } else {
                                unacked[s] += len as u32;
                                if unacked[s] >= DELAYED_ACK_BATCH_BYTES {
                                    let _ = usb_rx.send_msg(
                                        A_OKAY,
                                        arg1,
                                        arg0,
                                        &unacked[s].to_le_bytes(),
                                    );
                                    unacked[s] = 0;
                                }
                            }
                            if stream_txs[s]
                                .send(RxPacket::Data {
                                    stream_idx: s,
                                    buf,
                                })
                                .is_err()
                            {
                                // Writer exited (e.g. Access Denied / disk full); trigger clean
                                // A_CLSE drain so we don't abort pipe_in mid-frame.
                                abort_rx.store(true, Ordering::Release);
                                if !abort_clse_sent {
                                    abort_clse_sent = true;
                                    for &(lid, rid) in &pull_close_streams_rx {
                                        let _ = usb_rx.send_msg(A_CLSE, lid, rid, &[]);
                                    }
                                    cancel_deadline.get_or_insert_with(|| {
                                        Instant::now() + Duration::from_millis(1_500)
                                    });
                                }
                                continue;
                            }
                        }
                        A_CLSE if arg1 >= data_local_base && (arg1 - data_local_base) < usb_streams as u32 => {
                            if done_idle_since.is_some() {
                                done_idle_since = Some(Instant::now());
                            }
                            let s = (arg1 - data_local_base) as usize;
                            if !closed[s] {
                                closed[s] = true;
                                closed_cnt += 1;
                                let _ = stream_txs[s].send(RxPacket::StreamClosed);
                            }
                            let _ = free_tx.send(buf);
                        }
                        _ => {
                            let _ = free_tx.send(buf);
                        }
                    }
                }
                if !cancel_rx
                    .as_deref()
                    .map(|f| f.load(Ordering::Relaxed))
                    .unwrap_or(false)
                {
                    for (s, &rid) in usb_remote_copy.iter().enumerate() {
                        if delayed_ack && unacked[s] > 0 {
                            let _ = usb_rx.send_msg(
                                A_OKAY,
                                data_local_base + s as u32,
                                rid,
                                &unacked[s].to_le_bytes(),
                            );
                        }
                    }
                }
                // Cancel & reap pre-posted host-side OVERLAPPED reads cleanly before returning.
                async_rx.shutdown();
                drop(stream_txs);
                // Keep the healthy WinUSB handle cached even on cancel as long as USB itself
                // did not encounter a real disconnect error.
                if rx_err.is_none() {
                    *reader_return.lock().unwrap() = Some(reader);
                }
                match rx_err {
                    Some(e) => Err(e),
                    None => Ok(()),
                }
            })
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;

        // Threads 2..(2+usb_streams): Parallel per-stream disk writer + checksum workers
        let clean_eos_count = Arc::new(AtomicUsize::new(0));
        let mut writer_handles = Vec::with_capacity(usb_streams);
        for (s_idx, s_rx) in stream_rxs.into_iter().enumerate() {
            let clean_eos_writer = Arc::clone(&clean_eos_count);
            let table_usb = Arc::clone(&table);
            let stats_usb = Arc::clone(&stats);
            let free_tx_writer = free_tx.clone();
            let cancel_writer = cancel.clone();
            let bp_writer = batch_progress.clone();
            let hw_writer = hdd_writer.clone();
            let abort_writer = Arc::clone(&abort_pull);
            let wh = thread::Builder::new()
                .name(format!("hfx-winusb-w{s_idx}"))
                .spawn(move || -> io::Result<()> {
                    let mut parser = HfxStreamParser::new();
                    let mut stream_dead = false;
                    while let Ok(pkt) = s_rx.recv() {
                        if cancel_writer
                            .as_deref()
                            .map(|f| f.load(Ordering::Relaxed))
                            .unwrap_or(false)
                            || abort_writer.load(Ordering::Acquire)
                        {
                            break;
                        }
                        match pkt {
                            RxPacket::Data { stream_idx, buf } => {
                                if !stream_dead {
                                    let was_done = parser.done;
                                    if let Err(e) = parser.feed(
                                        &buf,
                                        &table_usb,
                                        hw_writer.as_deref(),
                                        stream_idx,
                                        &stats_usb,
                                        bp_writer.as_deref(),
                                    ) {
                                        abort_writer.store(true, Ordering::Release);
                                        let _ = free_tx_writer.send(buf);
                                        return Err(e);
                                    }
                                    if !was_done && parser.done {
                                        clean_eos_writer.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                let _ = free_tx_writer.send(buf);
                            }
                            RxPacket::StreamClosed => {
                                if !parser.done {
                                    stream_dead = true;
                                }
                            }
                        }
                    }
                    Ok(())
                })
                .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
            writer_handles.push(wh);
        }
        drop(free_tx);

        // Thread 3..N: Parallel WiFi TCP receiver threads sharing the same SharedFileTable
        let mut wifi_handles = Vec::with_capacity(wifi_chans.len());
        for (wi, (lbl, mut stream)) in wifi_chans.into_iter().enumerate() {
            let ch_idx = usb_streams + wi;
            let tbl = Arc::clone(&table);
            let st = Arc::clone(&stats);
            let c_wifi = cancel.clone();
            let clean_eos_wifi = Arc::clone(&clean_eos_count);
            let done_ok_wifi = Arc::clone(&remote_done_ok);
            let bp_wifi = batch_progress.clone();
            let hw_wifi = hdd_writer.clone();
            let abort_wifi = Arc::clone(&abort_pull);
            let h = thread::spawn(move || -> (Option<io::Error>, bool) {
                configure_data_timeouts(&stream);
                let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                let mut parser = HfxStreamParser::new();
                let mut tmp = vec![0u8; 512 * 1024];
                let mut idle_since = Instant::now();
                while !parser.done {
                    if c_wifi
                        .as_deref()
                        .map(|f| f.load(Ordering::Relaxed))
                        .unwrap_or(false)
                        || abort_wifi.load(Ordering::Acquire)
                    {
                        break;
                    }
                    let n = match stream.read(&mut tmp) {
                        Ok(n) => {
                            idle_since = Instant::now();
                            n
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                            ) =>
                        {
                            let wifi_idle_limit = if tbl.has_incomplete_files() {
                                Duration::from_secs(15)
                            } else {
                                Duration::from_secs(2)
                            };
                            if done_ok_wifi.load(Ordering::Acquire)
                                && idle_since.elapsed() >= wifi_idle_limit
                            {
                                break;
                            }
                            if idle_since.elapsed() >= Duration::from_secs(20) {
                                tbl.flush_all_meta();
                                eprintln!(
                                    "PULL WiFi channel {lbl} timed out; keeping remaining channel(s) alive"
                                );
                                return (Some(e), false);
                            }
                            continue;
                        }
                        Err(e) => {
                            if c_wifi
                                .as_deref()
                                .map(|f| f.load(Ordering::Relaxed))
                                .unwrap_or(false)
                            {
                                break;
                            }
                            tbl.flush_all_meta();
                            eprintln!(
                                "PULL WiFi channel {lbl} disconnected ({e}); keeping remaining channel(s) alive"
                            );
                            return (Some(e), false);
                        }
                    };
                    if n == 0 {
                        break;
                    }
                    if let Err(e) = parser.feed(
                        &tmp[..n],
                        &tbl,
                        hw_wifi.as_deref(),
                        ch_idx,
                        &st,
                        bp_wifi.as_deref(),
                    ) {
                        abort_wifi.store(true, Ordering::Release);
                        return (Some(e), true);
                    }
                }
                if parser.done {
                    clean_eos_wifi.fetch_add(1, Ordering::Relaxed);
                }
                (None, false)
            });
            wifi_handles.push(h);
        }

        let rx_res = rx_handle.join().unwrap();
        let mut w_res: io::Result<()> = Ok(());
        for wh in writer_handles {
            if let Ok(Err(e)) = wh.join() {
                if w_res.is_ok() {
                    w_res = Err(e);
                }
            }
        }
        let mut wifi_disconnect_err: Option<io::Error> = None;
        let mut wifi_fatal_err: Option<io::Error> = None;
        for h in wifi_handles {
            if let Ok((Some(e), is_fatal)) = h.join() {
                if is_fatal {
                    if wifi_fatal_err.is_none() {
                        wifi_fatal_err = Some(e);
                    }
                } else if wifi_disconnect_err.is_none() {
                    wifi_disconnect_err = Some(e);
                }
            }
        }
        if let Some(hw) = &hdd_writer {
            hw.finish();
        }
        if let Some(hh) = hdd_handle {
            let _ = hh.join();
        }
        watcher_done.store(true, Ordering::Relaxed);
        if let Some(wh) = watcher_handle {
            let _ = wh.join();
        }
        // Flush resume state for any files that remain incomplete.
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
        w_res?;
        if let Some(e) = wifi_fatal_err {
            return Err(e);
        }
        if let Some(hw) = hdd_writer {
            if let Some(e) = hw.take_error() {
                return Err(e);
            }
        }
        if let Some(msg) = remote_err.lock().unwrap().take() {
            return Err(io::Error::new(io::ErrorKind::Other, format!("remote error: {msg}")));
        }
        let had_disconnect = rx_res.is_err() || wifi_disconnect_err.is_some();
        if !table.has_incomplete_files()
            && (clean_eos_count.load(Ordering::Relaxed) > 0
                || remote_done_ok.load(Ordering::Acquire))
        {
            if had_disconnect {
                eprintln!(
                    "PULL completed with failover (remaining channel(s) finished all files)"
                );
            }
            return Ok(());
        }
        rx_res?;
        if let Some(e) = wifi_disconnect_err {
            return Err(e);
        }
        Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "incomplete PULL transfer: no active channels remaining ({})",
                table.incomplete_summary()
            ),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn run_winusb_push(
        usb: Arc<WinUsbAdb>,
        mut reader: ExactUsbReader,
        reader_return: Arc<Mutex<Option<ExactUsbReader>>>,
        peer_max: u32,
        delayed_ack: bool,
        ctrl_local: u32,
        data_local_base: u32,
        usb_remote_ids: &[u32],
        usb_budgets: &mut [i64],
        wifi_chans: Vec<(String, TcpStream)>,
        sources: Vec<PathBuf>,
        checksum_mode: ChecksumMode,
        stats: Arc<TransferStats>,
        cancel: Option<Arc<AtomicBool>>,
        resume_map: ResumeMap,
        batch_progress: Option<Arc<super::BatchProgress>>,
    ) -> io::Result<()> {
        let usb_streams = usb_remote_ids.len();
        let total_channels = usb_streams + wifi_chans.len();
        let queue = Arc::new(WorkQueue::new_with_resume(total_channels, resume_map));
        // One USB loop worker handles all virtual USB streams; each WiFi TCP stream has its own worker.
        queue.set_worker_count(usize::from(usb_streams > 0) + wifi_chans.len());
        let wifi_shutdown: Vec<TcpStream> = wifi_chans
            .iter()
            .filter_map(|(_, s)| s.try_clone().ok())
            .collect();
        let (watcher_done, watcher_handle) = spawn_cancel_watcher(
            Arc::clone(&usb),
            cancel.clone(),
            Some(Arc::clone(&queue)),
            wifi_shutdown,
            None,
        );
        let walk_q = Arc::clone(&queue);
        let walker = thread::Builder::new()
            .name("hfx-walk".into())
            .spawn(move || walk_sources(&walk_q, &sources))?;

        // Async ACK reader thread for WinUSB streams + control TransferDone
        let (ack_tx, ack_rx) = mpsc::channel::<(usize, i64)>();
        let usb_ack = Arc::clone(&usb);
        let remote_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let remote_err_c = Arc::clone(&remote_err);
        let remote_ok = Arc::new(AtomicBool::new(false));
        let remote_ok_c = Arc::clone(&remote_ok);
        // Set on non-USB local/WiFi errors so `ack_handle` keeps the healthy WinUSB reader
        // cached and the TX loop drains complete submitted frames instead of aborting pipe_out.
        let stop_ack = Arc::new(AtomicBool::new(false));
        let stop_ack_c = Arc::clone(&stop_ack);
        let cancel_ack = cancel.clone();
        let ack_handle = thread::Builder::new()
            .name("hfx-winusb-ack".into())
            .spawn(move || {
                let mut buf = Vec::with_capacity(4096);
                let mut ctrl_acc = Vec::new();
                let mut keep_reader = false;
                let ack_stopping = || {
                    cancel_ack
                        .as_deref()
                        .map(|f| f.load(Ordering::Relaxed))
                        .unwrap_or(false)
                        || stop_ack_c.load(Ordering::Acquire)
                };
                loop {
                    if ack_stopping() {
                        keep_reader = true;
                        break;
                    }
                    match reader.read_msg(&mut buf) {
                        Ok((A_OKAY, _arg0, arg1, len))
                            if arg1 >= data_local_base && (arg1 - data_local_base) < usb_streams as u32 =>
                        {
                            let s = (arg1 - data_local_base) as usize;
                            let add = if delayed_ack && len == 4 {
                                u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as i64
                            } else {
                                peer_max as i64
                            };
                            if ack_tx.send((s, add)).is_err() {
                                break;
                            }
                        }
                        Ok((A_WRTE, arg0, arg1, len)) if arg1 == ctrl_local => {
                            if delayed_ack {
                                let _ = usb_ack.send_msg(
                                    A_OKAY,
                                    ctrl_local,
                                    arg0,
                                    &(len as u32).to_le_bytes(),
                                );
                            } else {
                                let _ = usb_ack.send_msg(A_OKAY, ctrl_local, arg0, &[]);
                            }
                            ctrl_acc.extend_from_slice(&buf[..len]);
                            if ctrl_acc.len() >= 5 && ctrl_acc[0] == ControlOp::TransferDone as u8 {
                                let plen =
                                    u32::from_le_bytes(ctrl_acc[1..5].try_into().unwrap()) as usize;
                                if ctrl_acc.len() >= 5 + plen {
                                    match decode_transfer_done(&ctrl_acc[5..5 + plen]) {
                                        Ok((_b, _ms, Some(err))) => {
                                            *remote_err_c.lock().unwrap() = Some(err);
                                        }
                                        Ok((_b, _ms, None)) => {
                                            remote_ok_c.store(true, Ordering::Release);
                                        }
                                        Err(e) => {
                                            *remote_err_c.lock().unwrap() =
                                                Some(format!("invalid TransferDone: {e}"));
                                        }
                                    }
                                    let _ = ack_tx.send((usize::MAX, 0));
                                    keep_reader = true;
                                    break;
                                }
                            }
                        }
                        Ok((A_CLSE, _, arg1, _))
                            if arg1 >= data_local_base && (arg1 - data_local_base) < usb_streams as u32 =>
                        {
                            let _ = ack_tx.send(((arg1 - data_local_base) as usize, -1));
                        }
                        Ok(_) => {}
                        Err(e) => {
                            if ack_stopping() && e.to_string().contains("err=995") {
                                keep_reader = true;
                            }
                            break;
                        }
                    }
                }
                if keep_reader {
                    *reader_return.lock().unwrap() = Some(reader);
                }
            })
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;

        enum PushWorkerOutcome {
            Finished,
            Disconnected(io::Error),
            Fatal(io::Error),
        }

        // Spawn WiFi TCP sender workers sharing the exact same WorkQueue!
        // Each worker maintains its own `announced_files` and a 16 MiB replay ring for seamless failover.
        let mut wifi_handles = Vec::with_capacity(wifi_chans.len());
        for (wi, (lbl, mut stream)) in wifi_chans.into_iter().enumerate() {
            let ch_idx = usb_streams + wi;
            let q = Arc::clone(&queue);
            let st = Arc::clone(&stats);
            let c_wifi = cancel.clone();
            let bp_wifi = batch_progress.clone();
            let h = thread::spawn(move || -> PushWorkerOutcome {
                configure_data_timeouts(&stream);
                let mut announced_files: HashSet<u32> = HashSet::new();
                let mut open_file: Option<(u32, File)> = None;
                let mut buf = vec![0u8; 4 * 1024 * 1024];
                let mut replay_ring: VecDeque<ChunkJob> = VecDeque::new();
                let mut replay_bytes: u64 = 0;

                let fail_wifi = |failed_item: WorkItem,
                                 replay_ring: &VecDeque<ChunkJob>,
                                 e: io::Error|
                 -> PushWorkerOutcome {
                    let replay: Vec<ChunkJob> = replay_ring.iter().cloned().collect();
                    let rem = q.requeue_worker_items(Some(failed_item), replay, 1);
                    eprintln!(
                        "PUSH WiFi channel {lbl} disconnected ({e}); {rem} worker(s) remaining"
                    );
                    PushWorkerOutcome::Disconnected(e)
                };

                while let Some(item) = q.next_work(st.channels[ch_idx].ema_bps()) {
                    if c_wifi
                        .as_deref()
                        .map(|f| f.load(Ordering::Relaxed))
                        .unwrap_or(false)
                    {
                        let _ = q.requeue_worker_items(Some(item), Vec::new(), 1);
                        q.abort();
                        return PushWorkerOutcome::Disconnected(io::Error::new(
                            io::ErrorKind::Interrupted,
                            "transfer cancelled",
                        ));
                    }
                    match item {
                        WorkItem::DirBatch(dirs) => {
                            let mut payload = Vec::new();
                            payload.extend_from_slice(&(dirs.len() as u32).to_le_bytes());
                            for d in &dirs {
                                payload.extend_from_slice(&d.mtime_ms.to_le_bytes());
                                payload.extend_from_slice(&d.mode.to_le_bytes());
                                if let Err(e) = hybridfilexfer_core::protocol::put_str_u32(
                                    &mut payload,
                                    &d.rel_path,
                                ) {
                                    let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                    q.mark_item_done();
                                    q.abort();
                                    return PushWorkerOutcome::Fatal(e);
                                }
                            }
                            let hdr = DataFrameHeader::new(
                                FrameType::DirBatch,
                                0,
                                0,
                                0,
                                payload.len() as u32,
                                0,
                            )
                            .encode();
                            if let Err(e) = send_header_and_slice(&mut stream, &hdr, &payload) {
                                return fail_wifi(WorkItem::DirBatch(dirs), &replay_ring, e);
                            }
                            st.total_dirs.fetch_add(dirs.len() as u64, Ordering::Relaxed);
                            if let Some(bp) = &bp_wifi {
                                for d in &dirs {
                                    let (root, _) = super::split_rel_root(&d.rel_path);
                                    bp.record_dir(root);
                                }
                            }
                            q.mark_item_done();
                        }
                        WorkItem::EmptyFile(meta) => {
                            if !announced_files.contains(&meta.file_id) {
                                let mp = match (FileMetaPayload {
                                    size: 0,
                                    mtime_ms: meta.mtime_ms,
                                    mode: meta.mode,
                                    rel_path: meta.rel_path.clone(),
                                })
                                .encode()
                                {
                                    Ok(v) => v,
                                    Err(e) => {
                                        let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                        q.mark_item_done();
                                        q.abort();
                                        return PushWorkerOutcome::Fatal(e);
                                    }
                                };
                                let hdr = DataFrameHeader::new(
                                    FrameType::FileMeta,
                                    0,
                                    meta.file_id,
                                    0,
                                    mp.len() as u32,
                                    0,
                                )
                                .encode();
                                if let Err(e) = send_header_and_slice(&mut stream, &hdr, &mp) {
                                    return fail_wifi(WorkItem::EmptyFile(meta), &replay_ring, e);
                                }
                                announced_files.insert(meta.file_id);
                            }
                            if q.mark_file_finished(meta.file_id) {
                                st.add_file();
                                if let Some(bp) = &bp_wifi {
                                    let (root, is_top) = super::split_rel_root(&meta.rel_path);
                                    bp.record_file_done(root, is_top);
                                }
                            }
                            q.mark_item_done();
                        }
                        WorkItem::SmallPack(files) => {
                            let mut pack = Vec::new();
                            pack.extend_from_slice(&(files.len() as u32).to_le_bytes());
                            let mut tot = 0u64;
                            for sf in &files {
                                let mut data = match fs::read(&sf.abs_path) {
                                    Ok(d) => d,
                                    Err(e) => {
                                        let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                        q.mark_item_done();
                                        q.abort();
                                        return PushWorkerOutcome::Fatal(e);
                                    }
                                };
                                let sz = match u32::try_from(data.len()) {
                                    Ok(v) => v,
                                    Err(_) => {
                                        let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                        q.mark_item_done();
                                        q.abort();
                                        return PushWorkerOutcome::Fatal(io::Error::new(
                                            io::ErrorKind::InvalidInput,
                                            "small file exceeds u32",
                                        ));
                                    }
                                };
                                pack.extend_from_slice(&sz.to_le_bytes());
                                pack.extend_from_slice(&sf.mtime_ms.to_le_bytes());
                                pack.extend_from_slice(&sf.mode.to_le_bytes());
                                if let Err(e) = hybridfilexfer_core::protocol::put_str_u32(
                                    &mut pack,
                                    &sf.rel_path,
                                ) {
                                    let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                    q.mark_item_done();
                                    q.abort();
                                    return PushWorkerOutcome::Fatal(e);
                                }
                                tot += data.len() as u64;
                                pack.append(&mut data);
                            }
                            let t0 = Instant::now();
                            let (flags, csum) = match checksum_mode {
                                ChecksumMode::None => (0, 0),
                                ChecksumMode::Fast32 => {
                                    (FLAG_HAS_CHECKSUM, fast_checksum32(&pack))
                                }
                            };
                            let hdr = DataFrameHeader::new(
                                FrameType::SmallPack,
                                flags,
                                0,
                                0,
                                pack.len() as u32,
                                csum,
                            )
                            .encode();
                            if let Err(e) = send_header_and_slice(&mut stream, &hdr, &pack) {
                                return fail_wifi(WorkItem::SmallPack(files), &replay_ring, e);
                            }
                            st.channels[ch_idx].record_chunk(tot, t0.elapsed());
                            st.add_bytes(tot);
                            st.total_files.fetch_add(files.len() as u64, Ordering::Relaxed);
                            if let Some(bp) = &bp_wifi {
                                for sf in &files {
                                    let (root, is_top) = super::split_rel_root(&sf.rel_path);
                                    bp.record_bytes_and_file_done(root, sf.size, is_top);
                                }
                            }
                            q.mark_item_done();
                        }
                        WorkItem::DataChunk(chunk) => {
                            if !announced_files.contains(&chunk.meta.file_id) {
                                let mp = match (FileMetaPayload {
                                    size: chunk.meta.size,
                                    mtime_ms: chunk.meta.mtime_ms,
                                    mode: chunk.meta.mode,
                                    rel_path: chunk.meta.rel_path.clone(),
                                })
                                .encode()
                                {
                                    Ok(v) => v,
                                    Err(e) => {
                                        let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                        q.mark_item_done();
                                        q.abort();
                                        return PushWorkerOutcome::Fatal(e);
                                    }
                                };
                                let mh = DataFrameHeader::new(
                                    FrameType::FileMeta,
                                    0,
                                    chunk.meta.file_id,
                                    0,
                                    mp.len() as u32,
                                    0,
                                )
                                .encode();
                                if let Err(e) = send_header_and_slice(&mut stream, &mh, &mp) {
                                    return fail_wifi(WorkItem::DataChunk(chunk), &replay_ring, e);
                                }
                                announced_files.insert(chunk.meta.file_id);
                            }
                            let f = match &mut open_file {
                                Some((id, f)) if *id == chunk.meta.file_id => f,
                                _ => {
                                    let f = match File::open(&chunk.meta.abs_path) {
                                        Ok(f) => f,
                                        Err(e) => {
                                            let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                            q.mark_item_done();
                                            q.abort();
                                            return PushWorkerOutcome::Fatal(e);
                                        }
                                    };
                                    open_file = Some((chunk.meta.file_id, f));
                                    &mut open_file.as_mut().unwrap().1
                                }
                            };
                            let t0 = Instant::now();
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
                                    )
                                    .encode();
                                    send_header_and_file_chunk(
                                        &mut stream,
                                        &hdr,
                                        f,
                                        chunk.offset,
                                        chunk.len as usize,
                                    )
                                }
                                ChecksumMode::Fast32 => {
                                    flags |= FLAG_HAS_CHECKSUM;
                                    if buf.len() < chunk.len as usize {
                                        buf.resize(chunk.len as usize, 0);
                                    }
                                    let slice = &mut buf[..chunk.len as usize];
                                    let mut roff = 0usize;
                                    while roff < slice.len() {
                                        match f.seek_read(&mut slice[roff..], chunk.offset + roff as u64) {
                                            Ok(0) => {
                                                let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                                q.mark_item_done();
                                                q.abort();
                                                return PushWorkerOutcome::Fatal(io::Error::new(
                                                    io::ErrorKind::UnexpectedEof,
                                                    "EOF reading file",
                                                ));
                                            }
                                            Ok(n) => roff += n,
                                            Err(e) => {
                                                let _ = q.requeue_worker_items(None, Vec::new(), 1);
                                                q.mark_item_done();
                                                q.abort();
                                                return PushWorkerOutcome::Fatal(e);
                                            }
                                        }
                                    }
                                    let csum = chunk_checksum32(slice, chunk.meta.file_id, chunk.offset);
                                    let hdr = DataFrameHeader::new(
                                        FrameType::DataChunk,
                                        flags,
                                        chunk.meta.file_id,
                                        chunk.offset,
                                        chunk.len,
                                        csum,
                                    )
                                    .encode();
                                    send_header_and_slice(&mut stream, &hdr, slice)
                                }
                            };
                            if let Err(e) = send_res {
                                return fail_wifi(WorkItem::DataChunk(chunk), &replay_ring, e);
                            }
                            st.channels[ch_idx].record_chunk(chunk.len as u64, t0.elapsed());
                            st.add_bytes(chunk.len as u64);
                            if let Some(bp) = &bp_wifi {
                                let (root, is_top) = super::split_rel_root(&chunk.meta.rel_path);
                                bp.record_bytes(root, chunk.len as u64);
                                if chunk.is_last_chunk && q.mark_file_finished(chunk.meta.file_id) {
                                    st.add_file();
                                    bp.record_file_done(root, is_top);
                                }
                            } else if chunk.is_last_chunk && q.mark_file_finished(chunk.meta.file_id) {
                                st.add_file();
                            }
                            replay_bytes = replay_bytes.saturating_add(chunk.len as u64);
                            replay_ring.push_back(chunk);
                            while replay_bytes > WIFI_REPLAY_WINDOW_BYTES && replay_ring.len() > 1 {
                                if let Some(old) = replay_ring.pop_front() {
                                    replay_bytes = replay_bytes.saturating_sub(old.len as u64);
                                }
                            }
                            q.mark_item_done();
                        }
                    }
                }
                let eos = DataFrameHeader::new(FrameType::EndOfStream, 0, 0, 0, 0, 0).encode();
                if let Err(e) = send_header_and_slice(&mut stream, &eos, &[]) {
                    let replay: Vec<ChunkJob> = replay_ring.into_iter().collect();
                    let rem = q.requeue_worker_items(None, replay, 1);
                    eprintln!(
                        "PUSH WiFi channel {lbl} disconnected sending EOS ({e}); {rem} worker(s) remaining"
                    );
                    return PushWorkerOutcome::Disconnected(e);
                }
                PushWorkerOutcome::Finished
            });
            wifi_handles.push(h);
        }

        // Main WinUSB pipelined OVERLAPPED TX loop pulling from the exact same WorkQueue!
        let max_frame_bytes = ((peer_max as usize).min(1024 * 1024)) - 512; // avoid ZLP
        let max_chunk_payload = max_frame_bytes - DATA_HEADER_SIZE;
        let mut tx_slots: Vec<OvSlot> = (0..TX_RING_DEPTH)
            .map(|_| OvSlot {
                buf: vec![0u8; peer_max as usize].into_boxed_slice(),
                ov: Overlapped {
                    internal: 0,
                    internal_high: 0,
                    offset: 0,
                    offset_high: 0,
                    h_event: unsafe { CreateEventW(null(), 1, 0, null()) },
                },
                submitted: false,
            })
            .collect();
        let mut next_slot = 0usize;
        let mut open_file_cache: Option<(u32, File)> = None;
        let mut rr = 0usize;
        let mut remote_done = false;

        let wait_slot = |slot: &mut OvSlot| -> io::Result<()> {
            if slot.submitted {
                let mut xfer: u32 = 0;
                unsafe {
                    if WinUsb_GetOverlappedResult(usb.iface, &mut slot.ov, &mut xfer, 1) == 0 {
                        return Err(last_err("GetOverlappedResult(winusb tx)"));
                    }
                }
                slot.submitted = false;
            }
            Ok(())
        };

        let submit_slot = |slot: &mut OvSlot, len: usize| -> io::Result<()> {
            unsafe {
                ResetEvent(slot.ov.h_event);
                slot.ov.internal = 0;
                slot.ov.internal_high = 0;
                slot.ov.offset = 0;
                slot.ov.offset_high = 0;
                let mut xfer: u32 = 0;
                let ok = WinUsb_WritePipe(
                    usb.iface,
                    usb.pipe_out,
                    slot.buf.as_ptr(),
                    len as u32,
                    &mut xfer,
                    &mut slot.ov,
                );
                if ok == 0 && GetLastError() != ERROR_IO_PENDING {
                    return Err(last_err("WritePipe(winusb tx)"));
                }
                slot.submitted = true;
            }
            Ok(())
        };

        let is_cancelled = || {
            cancel
                .as_deref()
                .map(|f| f.load(Ordering::Relaxed))
                .unwrap_or(false)
        };
        let send_usb_frame = |usb_ref: &WinUsbAdb,
                              slots: &mut [OvSlot],
                              next: &mut usize,
                              budgets: &mut [i64],
                              rr_ref: &mut usize,
                              remote_ids: &[u32],
                              want_len: usize,
                              fill: &mut dyn FnMut(&mut [u8]) -> io::Result<()>,
                              done_flag: &mut bool|
         -> io::Result<usize> {
            let mut stall_since = Instant::now();
            loop {
                if is_cancelled() {
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "transfer cancelled",
                    ));
                }
                while let Ok((s, add)) = ack_rx.try_recv() {
                    stall_since = Instant::now();
                    if s == usize::MAX {
                        *done_flag = true;
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "remote finished early",
                        ));
                    }
                    if add < 0 {
                        return Err(io::Error::new(io::ErrorKind::ConnectionReset, "USB stream closed"));
                    }
                    budgets[s] += add;
                }
                let mut chosen = None;
                for step in 0..usb_streams {
                    let s = (*rr_ref + step) % usb_streams;
                    if budgets[s] >= want_len as i64 {
                        chosen = Some(s);
                        *rr_ref = (s + 1) % usb_streams;
                        break;
                    }
                }
                let s = match chosen {
                    Some(s) => s,
                    None => {
                        match ack_rx.recv_timeout(Duration::from_millis(100)) {
                            Ok((s, add)) => {
                                stall_since = Instant::now();
                                if s == usize::MAX {
                                    *done_flag = true;
                                    return Err(io::Error::new(
                                        io::ErrorKind::UnexpectedEof,
                                        "remote finished early",
                                    ));
                                }
                                if add < 0 {
                                    return Err(io::Error::new(
                                        io::ErrorKind::ConnectionReset,
                                        "USB stream closed",
                                    ));
                                }
                                budgets[s] += add;
                                continue;
                            }
                            Err(mpsc::RecvTimeoutError::Timeout) => {
                                if stall_since.elapsed() >= USB_ACK_STALL_TIMEOUT {
                                    return Err(io::Error::new(
                                        io::ErrorKind::TimedOut,
                                        "USB ACK stall timeout",
                                    ));
                                }
                                continue;
                            }
                            Err(mpsc::RecvTimeoutError::Disconnected) => {
                                return Err(if is_cancelled() {
                                    io::Error::new(
                                        io::ErrorKind::Interrupted,
                                        "transfer cancelled",
                                    )
                                } else {
                                    io::Error::new(
                                        io::ErrorKind::UnexpectedEof,
                                        "ack chan closed",
                                    )
                                });
                            }
                        }
                    }
                };
                budgets[s] -= want_len as i64;

                // Fill payload slot BEFORE submitting the 24-byte ADB header so a read error
                // or cancellation can never leave a dangling header without its payload on the wire.
                let h_idx = *next;
                *next = (*next + 1) % slots.len();
                let p_idx = *next;
                *next = (*next + 1) % slots.len();
                wait_slot(&mut slots[p_idx])?;
                if let Err(e) = fill(&mut slots[p_idx].buf[..want_len]) {
                    budgets[s] += want_len as i64;
                    return Err(e);
                }
                if is_cancelled() {
                    budgets[s] += want_len as i64;
                    return Err(io::Error::new(
                        io::ErrorKind::Interrupted,
                        "transfer cancelled",
                    ));
                }
                wait_slot(&mut slots[h_idx])?;
                let adb_hdr = encode_adb_header(A_WRTE, data_local_base + s as u32, remote_ids[s], want_len);
                slots[h_idx].buf[..24].copy_from_slice(&adb_hdr);
                submit_slot(&mut slots[h_idx], 24)?;
                submit_slot(&mut slots[p_idx], want_len)?;

                if want_len % usb_ref.max_packet_out as usize == 0 {
                    let z_idx = *next;
                    *next = (*next + 1) % slots.len();
                    wait_slot(&mut slots[z_idx])?;
                    submit_slot(&mut slots[z_idx], 0)?;
                }
                return Ok(s);
            }
        };

        let flush_all = |slots: &mut [OvSlot]| -> io::Result<()> {
            for s in slots.iter_mut() {
                wait_slot(s)?;
            }
            Ok(())
        };

        let mut push_err: Option<io::Error> = None;
        let mut usb_failed = false;
        let mut push_local_err = false;
        let mut usb_finished = false;
        let mut usb_announced: HashSet<u32> = HashSet::new();
        let mut usb_replay_ring: VecDeque<ChunkJob> = VecDeque::new();
        let mut usb_replay_bytes: u64 = 0;
        // Track true wall-clock aggregate USB TX throughput (EMA) so USB 10G stays at
        // max chunk size while USB 2.0 adapts down for smoother pacing and tail balancing.
        let mut usb_rate_bps: u64 = 128 * 1024 * 1024;
        let mut usb_win_start = Instant::now();
        let mut usb_win_bytes: u64 = 0;
        while let Some(item) = queue.next_work(usb_rate_bps) {
            if is_cancelled() {
                let _ = queue.requeue_worker_items(Some(item), Vec::new(), usb_streams);
                queue.abort();
                push_err = Some(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "transfer cancelled",
                ));
                break;
            }
            let item_clone = item.clone();
            let mut is_local_err = false;
            let res: io::Result<()> = (|| match item {
                WorkItem::DirBatch(dirs) => {
                    flush_all(&mut tx_slots)?;
                    let mut payload = Vec::new();
                    payload.extend_from_slice(&(dirs.len() as u32).to_le_bytes());
                    for d in &dirs {
                        payload.extend_from_slice(&d.mtime_ms.to_le_bytes());
                        payload.extend_from_slice(&d.mode.to_le_bytes());
                        hybridfilexfer_core::protocol::put_str_u32(&mut payload, &d.rel_path)
                            .map_err(|e| {
                                is_local_err = true;
                                e
                            })?;
                    }
                    let hdr = DataFrameHeader::new(FrameType::DirBatch, 0, 0, 0, payload.len() as u32, 0).encode();
                    let mut f = Vec::with_capacity(DATA_HEADER_SIZE + payload.len());
                    f.extend_from_slice(&hdr);
                    f.extend_from_slice(&payload);
                    let _ = usb.send_msg(A_WRTE, data_local_base, usb_remote_ids[0], &f)?;
                    usb_budgets[0] -= f.len() as i64;
                    stats.total_dirs.fetch_add(dirs.len() as u64, Ordering::Relaxed);
                    if let Some(bp) = &batch_progress {
                        for d in &dirs {
                            let (root, _) = super::split_rel_root(&d.rel_path);
                            bp.record_dir(root);
                        }
                    }
                    queue.mark_item_done();
                    Ok(())
                }
                WorkItem::EmptyFile(meta) => {
                    let rel_path_for_bp = meta.rel_path.clone();
                    if !usb_announced.contains(&meta.file_id) {
                        flush_all(&mut tx_slots)?;
                        let mp = FileMetaPayload {
                            size: 0,
                            mtime_ms: meta.mtime_ms,
                            mode: meta.mode,
                            rel_path: meta.rel_path,
                        }
                        .encode()?;
                        let hdr = DataFrameHeader::new(FrameType::FileMeta, 0, meta.file_id, 0, mp.len() as u32, 0).encode();
                        let mut f = Vec::with_capacity(DATA_HEADER_SIZE + mp.len());
                        f.extend_from_slice(&hdr);
                        f.extend_from_slice(&mp);
                        let _ = usb.send_msg(A_WRTE, data_local_base, usb_remote_ids[0], &f)?;
                        usb_budgets[0] -= f.len() as i64;
                        usb_announced.insert(meta.file_id);
                    }
                    if queue.mark_file_finished(meta.file_id) {
                        stats.add_file();
                        if let Some(bp) = &batch_progress {
                            let (root, is_top) = super::split_rel_root(&rel_path_for_bp);
                            bp.record_file_done(root, is_top);
                        }
                    }
                    queue.mark_item_done();
                    Ok(())
                }
                WorkItem::SmallPack(files) => {
                    flush_all(&mut tx_slots)?;
                    let mut pack = Vec::new();
                    pack.extend_from_slice(&(files.len() as u32).to_le_bytes());
                    let mut tot = 0u64;
                    for sf in &files {
                        let mut data = fs::read(&sf.abs_path).map_err(|e| {
                            is_local_err = true;
                            e
                        })?;
                        let sz = u32::try_from(data.len()).map_err(|_| {
                            is_local_err = true;
                            io::Error::new(io::ErrorKind::InvalidInput, "small file exceeds u32")
                        })?;
                        pack.extend_from_slice(&sz.to_le_bytes());
                        pack.extend_from_slice(&sf.mtime_ms.to_le_bytes());
                        pack.extend_from_slice(&sf.mode.to_le_bytes());
                        hybridfilexfer_core::protocol::put_str_u32(&mut pack, &sf.rel_path)
                            .map_err(|e| {
                                is_local_err = true;
                                e
                            })?;
                        tot += data.len() as u64;
                        pack.append(&mut data);
                    }
                    let (flags, csum) = match checksum_mode {
                        ChecksumMode::None => (0, 0),
                        ChecksumMode::Fast32 => (FLAG_HAS_CHECKSUM, fast_checksum32(&pack)),
                    };
                    let hdr = DataFrameHeader::new(FrameType::SmallPack, flags, 0, 0, pack.len() as u32, csum).encode();
                    let mut full = Vec::with_capacity(DATA_HEADER_SIZE + pack.len());
                    full.extend_from_slice(&hdr);
                    full.extend_from_slice(&pack);
                    let mut off = 0usize;
                    while off < full.len() {
                        let take = (full.len() - off).min(max_frame_bytes);
                        let slice = &full[off..off + take];
                        let s = send_usb_frame(
                            &usb,
                            &mut tx_slots,
                            &mut next_slot,
                            usb_budgets,
                            &mut rr,
                            usb_remote_ids,
                            take,
                            &mut |dst| {
                                dst.copy_from_slice(slice);
                                Ok(())
                            },
                            &mut remote_done,
                        )?;
                        let _ = s;
                        off += take;
                    }
                    stats.add_bytes(tot);
                    stats.total_files.fetch_add(files.len() as u64, Ordering::Relaxed);
                    if let Some(bp) = &batch_progress {
                        for sf in &files {
                            let (root, is_top) = super::split_rel_root(&sf.rel_path);
                            bp.record_bytes_and_file_done(root, sf.size, is_top);
                        }
                    }
                    queue.mark_item_done();
                    Ok(())
                }
                WorkItem::DataChunk(chunk) => {
                    if !usb_announced.contains(&chunk.meta.file_id) {
                        flush_all(&mut tx_slots)?;
                        let mp = FileMetaPayload {
                            size: chunk.meta.size,
                            mtime_ms: chunk.meta.mtime_ms,
                            mode: chunk.meta.mode,
                            rel_path: chunk.meta.rel_path.clone(),
                        }
                        .encode()?;
                        let mh = DataFrameHeader::new(FrameType::FileMeta, 0, chunk.meta.file_id, 0, mp.len() as u32, 0).encode();
                        let mut f = Vec::with_capacity(DATA_HEADER_SIZE + mp.len());
                        f.extend_from_slice(&mh);
                        f.extend_from_slice(&mp);
                        let _ = usb.send_msg(A_WRTE, data_local_base, usb_remote_ids[0], &f)?;
                        usb_budgets[0] -= f.len() as i64;
                        usb_announced.insert(chunk.meta.file_id);
                    }
                    let file = match &mut open_file_cache {
                        Some((id, f)) if *id == chunk.meta.file_id => f,
                        _ => {
                            let f = File::open(&chunk.meta.abs_path).map_err(|e| {
                                is_local_err = true;
                                e
                            })?;
                            open_file_cache = Some((chunk.meta.file_id, f));
                            &mut open_file_cache.as_mut().unwrap().1
                        }
                    };
                    let mut rem = chunk.len as usize;
                    let mut cur_off = chunk.offset;
                    while rem > 0 {
                        if is_cancelled() {
                            return Err(io::Error::new(
                                io::ErrorKind::Interrupted,
                                "transfer cancelled",
                            ));
                        }
                        let plen = rem.min(max_chunk_payload);
                        let is_last_sub = chunk.is_last_chunk && plen == rem;
                        let mut flags = if is_last_sub { FLAG_LAST_CHUNK } else { 0 };
                        let want = DATA_HEADER_SIZE + plen;
                        let t0 = Instant::now();
                        let s = send_usb_frame(
                            &usb,
                            &mut tx_slots,
                            &mut next_slot,
                            usb_budgets,
                            &mut rr,
                            usb_remote_ids,
                            want,
                            &mut |dst| {
                                let mut roff = 0usize;
                                while roff < plen {
                                    let n = file
                                        .seek_read(
                                            &mut dst[DATA_HEADER_SIZE + roff..DATA_HEADER_SIZE + plen],
                                            cur_off + roff as u64,
                                        )
                                        .map_err(|e| {
                                            is_local_err = true;
                                            e
                                        })?;
                                    if n == 0 {
                                        is_local_err = true;
                                        return Err(io::Error::new(
                                            io::ErrorKind::UnexpectedEof,
                                            "EOF reading file",
                                        ));
                                    }
                                    roff += n;
                                }
                                let csum = match checksum_mode {
                                    ChecksumMode::None => 0,
                                    ChecksumMode::Fast32 => {
                                        flags |= FLAG_HAS_CHECKSUM;
                                        chunk_checksum32(
                                            &dst[DATA_HEADER_SIZE..DATA_HEADER_SIZE + plen],
                                            chunk.meta.file_id,
                                            cur_off,
                                        )
                                    }
                                };
                                let hdr = DataFrameHeader::new(
                                    FrameType::DataChunk,
                                    flags,
                                    chunk.meta.file_id,
                                    cur_off,
                                    plen as u32,
                                    csum,
                                )
                                .encode();
                                dst[..DATA_HEADER_SIZE].copy_from_slice(&hdr);
                                Ok(())
                            },
                            &mut remote_done,
                        )?;
                        stats.channels[s].record_chunk(plen as u64, t0.elapsed());
                        stats.add_bytes(plen as u64);
                        if let Some(bp) = &batch_progress {
                            let (root, _) = super::split_rel_root(&chunk.meta.rel_path);
                            bp.record_bytes(root, plen as u64);
                        }
                        usb_win_bytes += plen as u64;
                        let win_ms = usb_win_start.elapsed().as_millis() as u64;
                        if win_ms >= 200 {
                            let sample_bps = ((usb_win_bytes as u128 * 1000) / win_ms as u128) as u64;
                            usb_rate_bps = ((usb_rate_bps as u128 * 50 + sample_bps as u128 * 50) / 100)
                                .max(1024 * 1024) as u64;
                            usb_win_start = Instant::now();
                            usb_win_bytes = 0;
                        }
                        cur_off += plen as u64;
                        rem -= plen;
                    }
                    if chunk.is_last_chunk && queue.mark_file_finished(chunk.meta.file_id) {
                        stats.add_file();
                        if let Some(bp) = &batch_progress {
                            let (root, is_top) = super::split_rel_root(&chunk.meta.rel_path);
                            bp.record_file_done(root, is_top);
                        }
                    }
                    usb_replay_bytes = usb_replay_bytes.saturating_add(chunk.len as u64);
                    usb_replay_ring.push_back(chunk);
                    while usb_replay_bytes > USB_REPLAY_WINDOW_BYTES && usb_replay_ring.len() > 1 {
                        if let Some(old) = usb_replay_ring.pop_front() {
                            usb_replay_bytes = usb_replay_bytes.saturating_sub(old.len as u64);
                        }
                    }
                    queue.mark_item_done();
                    Ok(())
                }
            })();
            if let Err(e) = res {
                if is_cancelled() {
                    let _ = queue.requeue_worker_items(Some(item_clone), Vec::new(), usb_streams);
                    queue.abort();
                    push_err = Some(e);
                } else if is_local_err || remote_done {
                    // Local file error (e.g. Access Denied / removed mid-transfer) or remote
                    // finished early: keep the WinUSB handle healthy and drain cleanly without
                    // aborting `pipe_out`.
                    stop_ack.store(true, Ordering::Release);
                    queue.abort();
                    push_local_err = true;
                    push_err = Some(e);
                } else {
                    // Fail over the failed item + recent USB replay window to surviving WiFi worker(s).
                    let replay: Vec<ChunkJob> = usb_replay_ring.iter().cloned().collect();
                    let rem = queue.requeue_worker_items(Some(item_clone), replay, usb_streams);
                    eprintln!(
                        "PUSH WinUSB channel disconnected ({e}); {rem} remaining worker(s) continuing"
                    );
                    usb_failed = true;
                    push_err = Some(e);
                }
                break;
            }
        }

        if !is_cancelled() && !usb_failed && !push_local_err {
            if flush_all(&mut tx_slots).is_err() {
                usb_failed = true;
            } else {
                // Send EndOfStream on every WinUSB data stream
                let eos = DataFrameHeader::new(FrameType::EndOfStream, 0, 0, 0, 0, 0).encode();
                let mut eos_ok = true;
                for (s, &rid) in usb_remote_ids.iter().enumerate() {
                    if usb.send_msg(A_WRTE, data_local_base + s as u32, rid, &eos).is_err() {
                        eos_ok = false;
                    }
                }
                if eos_ok {
                    usb_finished = true;
                } else {
                    let replay: Vec<ChunkJob> = usb_replay_ring.iter().cloned().collect();
                    let _ = queue.requeue_worker_items(None, replay, usb_streams);
                    usb_failed = true;
                }
            }
        } else if is_cancelled() || push_local_err {
            // Reap every already-submitted complete (header, payload) pair cleanly so
            // adbd framing stays intact and remains online after cancellation or local error.
            stop_ack.store(true, Ordering::Release);
            for s in tx_slots.iter_mut() {
                let _ = wait_slot(s);
            }
            for (s, &rid) in usb_remote_ids.iter().enumerate() {
                let _ = usb.send_msg(A_CLSE, data_local_base + s as u32, rid, &[]);
            }
            // Wake ack_handle (host-side read only; never corrupts host->device framing).
            usb.abort_pipe_in();
        } else {
            // USB died mid-transfer; abort both pipes and reap any pending OVERLAPPED slots
            // before `tx_slots` drops (avoids dangling kernel buffers) while WiFi finishes.
            usb.abort_pipe_in();
            usb.abort_pipe_out();
            for s in tx_slots.iter_mut() {
                let _ = wait_slot(s);
            }
        }

        let _ = walker.join();
        let mut wifi_finished = 0usize;
        let mut wifi_fatal: Option<io::Error> = None;
        let mut wifi_disconnect: Option<io::Error> = None;
        for h in wifi_handles {
            match h.join() {
                Ok(PushWorkerOutcome::Finished) => wifi_finished += 1,
                Ok(PushWorkerOutcome::Disconnected(e)) => {
                    if wifi_disconnect.is_none() {
                        wifi_disconnect = Some(e);
                    }
                }
                Ok(PushWorkerOutcome::Fatal(e)) => {
                    if wifi_fatal.is_none() {
                        wifi_fatal = Some(e);
                    }
                }
                Err(_) => {
                    if wifi_fatal.is_none() {
                        wifi_fatal = Some(io::Error::new(
                            io::ErrorKind::Other,
                            "wifi sender thread panicked",
                        ));
                    }
                }
            }
        }
        if !usb_failed && !push_local_err && !remote_done && !is_cancelled() {
            while let Ok((s, _)) = ack_rx.recv() {
                if s == usize::MAX || is_cancelled() {
                    break;
                }
            }
        }
        drop(ack_rx);
        let _ = ack_handle.join();
        watcher_done.store(true, Ordering::Relaxed);
        if let Some(wh) = watcher_handle {
            let _ = wh.join();
        }
        if is_cancelled() {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "transfer cancelled",
            ));
        }
        if let Some(msg) = remote_err.lock().unwrap().take() {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("remote error: {msg}"),
            ));
        }
        if let Some(err) = queue.walk_error() {
            return Err(io::Error::new(io::ErrorKind::Other, err));
        }
        if let Some(e) = wifi_fatal {
            return Err(e);
        }
        if !usb_failed && !push_local_err && !remote_ok.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "remote did not confirm TransferDone (connection closed or daemon exited)",
            ));
        }
        if (usb_finished || wifi_finished > 0) && queue.all_done() {
            if usb_failed || wifi_disconnect.is_some() {
                eprintln!("PUSH completed with failover (remaining channel(s) finished all files)");
            }
            return Ok(());
        }
        if let Some(e) = push_err {
            return Err(e);
        }
        if let Some(e) = wifi_disconnect {
            return Err(e);
        }
        Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "all PUSH channels stopped before completion",
        ))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn temp_dir(tag: &str) -> PathBuf {
            let p = std::env::temp_dir().join(format!("hfx-winusb-test-{tag}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&p);
            fs::create_dir_all(&p).unwrap();
            p
        }

        #[test]
        fn small_file_uses_memory_and_direct_write_without_part_or_meta() {
            let base = temp_dir("mem-direct");
            let table = SharedFileTable::new(base.clone());
            let payload: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
            let meta = FileMetaPayload {
                rel_path: "sub/hello.bin".into(),
                size: payload.len() as u64,
                mtime_ms: 1_700_000_000_000,
                mode: 0o644,
            };
            assert!(matches!(
                table.register_file(1, &meta, None).unwrap(),
                RegisterResult::Open
            ));
            let entry = table.get(1).unwrap();
            assert!(entry.is_memory());
            assert_eq!(table.mem_used.load(Ordering::Relaxed), payload.len() as u64);

            let final_p = base.join("sub").join("hello.bin");
            // While incomplete, nothing should be created on disk.
            entry.write_at(5_000, &payload[5_000..]).unwrap();
            assert!(matches!(
                entry.mark_chunk_complete(5_000, 5_000).unwrap(),
                MarkOutcome::Incomplete
            ));
            assert!(!final_p.exists());
            assert!(!part_path(&final_p).exists());
            assert!(!meta_path(&final_p).exists());

            // Completing out of order returns the full buffer and releases budget on drop.
            entry.write_at(0, &payload[..5_000]).unwrap();
            match entry.mark_chunk_complete(0, 5_000).unwrap() {
                MarkOutcome::MemReady(mem) => {
                    write_file_direct(&entry.final_path, entry.mtime_ms, &mem.data).unwrap();
                }
                _ => panic!("expected MemReady"),
            }
            table.mark_completed(1);
            drop(entry);
            assert_eq!(table.mem_used.load(Ordering::Relaxed), 0);
            assert_eq!(fs::read(&final_p).unwrap(), payload);
            assert!(!part_path(&final_p).exists());
            assert!(!meta_path(&final_p).exists());

            let _ = fs::remove_dir_all(&base);
        }

        #[test]
        fn budget_full_falls_back_to_disk_without_resume_meta() {
            let base = temp_dir("mem-fallback");
            let table = SharedFileTable::new(base.clone());
            // Saturate budget so next small file must spill to disk backing.
            table.mem_used.store(SMALL_FILE_MEM_BUDGET, Ordering::Relaxed);
            let payload = vec![0xABu8; 4096];
            let meta = FileMetaPayload {
                rel_path: "spill.bin".into(),
                size: payload.len() as u64,
                mtime_ms: 1_700_000_000_000,
                mode: 0o644,
            };
            table.register_file(7, &meta, None).unwrap();
            let entry = table.get(7).unwrap();
            assert!(!entry.is_memory());
            let final_p = base.join("spill.bin");
            assert!(part_path(&final_p).exists());
            entry.write_at(0, &payload).unwrap();
            assert!(matches!(
                entry.mark_chunk_complete(0, payload.len() as u64).unwrap(),
                MarkOutcome::DiskFinalized
            ));
            table.mark_completed(7);
            assert_eq!(fs::read(&final_p).unwrap(), payload);
            assert!(!part_path(&final_p).exists());
            assert!(!meta_path(&final_p).exists());

            let _ = fs::remove_dir_all(&base);
        }

        #[test]
        fn hdd_writer_handles_out_of_order_chunks_and_small_pack_direct_writes() {
            let base = temp_dir("hdd-writer");
            let table = Arc::new(SharedFileTable::new(base.clone()));
            let stats = Arc::new(TransferStats::new(vec!["usb0".into()]));
            let hw = Arc::new(HddPullWriter::new());
            let hw_t = Arc::clone(&hw);
            let tbl_t = Arc::clone(&table);
            let st_t = Arc::clone(&stats);
            let handle = thread::spawn(move || hw_t.run_loop(&tbl_t, &st_t, None));

            // 1. Create dir + empty file via HddPullWriter.
            let dir_p = base.join("emptydir");
            hw.push_job(HddJob::CreateDir {
                abs: dir_p.clone(),
                rel_root: "emptydir".into(),
            })
            .unwrap();
            let empty_meta = FileMetaPayload {
                rel_path: "emptydir/zero.txt".into(),
                size: 0,
                mtime_ms: 1_700_000_000_000,
                mode: 0o644,
            };
            table.register_file(2, &empty_meta, Some(&hw)).unwrap();

            // 2. Out-of-order disk-backed file (>16 MiB) written through HddPullWriter.
            let big_size = SMALL_FILE_MEM_THRESHOLD + 8192;
            let big_meta = FileMetaPayload {
                rel_path: "big.bin".into(),
                size: big_size,
                mtime_ms: 1_700_000_000_000,
                mode: 0o644,
            };
            table.register_file(3, &big_meta, Some(&hw)).unwrap();
            let big_entry = table.get(3).unwrap();
            assert!(!big_entry.is_memory());
            let mid = big_size / 2;
            let c1 = vec![0x11u8; mid as usize];
            let c2 = vec![0x22u8; (big_size - mid) as usize];
            hw.push_chunk(3, mid, Arc::clone(&big_entry), c2).unwrap();
            hw.push_chunk(3, 0, Arc::clone(&big_entry), c1).unwrap();

            // 3. SmallPack frame parsed through HfxStreamParser into HddPullWriter.
            let mut pack = Vec::new();
            pack.extend_from_slice(&1u32.to_le_bytes()); // count=1
            let sp_data = b"hello small pack!";
            pack.extend_from_slice(&(sp_data.len() as u32).to_le_bytes());
            pack.extend_from_slice(&1_700_000_000_000i64.to_le_bytes());
            pack.extend_from_slice(&0o644u32.to_le_bytes());
            hybridfilexfer_core::protocol::put_str_u32(&mut pack, "sp/note.txt").unwrap();
            pack.extend_from_slice(sp_data);
            let hdr = DataFrameHeader::new(
                FrameType::SmallPack,
                FLAG_HAS_CHECKSUM,
                0,
                0,
                pack.len() as u32,
                fast_checksum32(&pack),
            )
            .encode();
            let mut wire = Vec::with_capacity(hdr.len() + pack.len());
            wire.extend_from_slice(&hdr);
            wire.extend_from_slice(&pack);
            let mut parser = HfxStreamParser::new();
            parser
                .feed(&wire, &table, Some(&hw), 0, &stats, None)
                .unwrap();

            hw.finish();
            handle.join().unwrap();
            assert!(hw.take_error().is_none());
            assert!(dir_p.is_dir());
            assert_eq!(fs::read(base.join("emptydir/zero.txt")).unwrap().len(), 0);
            assert_eq!(fs::read(base.join("sp/note.txt")).unwrap(), sp_data);
            assert!(!part_path(&base.join("sp/note.txt")).exists());
            let big_got = fs::read(base.join("big.bin")).unwrap();
            assert_eq!(big_got.len() as u64, big_size);
            assert!(big_got[..mid as usize].iter().all(|&b| b == 0x11));
            assert!(big_got[mid as usize..].iter().all(|&b| b == 0x22));
            assert!(!part_path(&base.join("big.bin")).exists());
            assert!(!meta_path(&base.join("big.bin")).exists());
            assert!(!table.has_incomplete_files());

            let _ = fs::remove_dir_all(&base);
        }

        #[test]
        fn stale_small_partial_resume_is_downgraded_and_cleaned_up() {
            use hybridfilexfer_core::resume::{FileResumeState, ResumeCandidate};

            let base = temp_dir("stale-partial-resume");
            let small_p = base.join("small.bin");
            let big_p = base.join("big.bin");
            let small_size = 10 * 1024 * 1024u64; // < RESUME_MIN_SIZE (256 MiB)
            let big_size = RESUME_MIN_SIZE + 4096;

            fs::write(&part_path(&small_p), vec![0u8; 4096]).unwrap();
            ResumeMeta::save_atomic(&small_p, small_size, 1_700_000_000_000, &[(0, 4096)]).unwrap();
            fs::write(&part_path(&big_p), vec![0u8; 4096]).unwrap();
            ResumeMeta::save_atomic(&big_p, big_size, 1_700_000_000_000, &[(0, 4096)]).unwrap();

            let cands = vec![
                ResumeCandidate {
                    rel_path: "small.bin".into(),
                    size: small_size,
                    mtime_ms: 1_700_000_000_000,
                },
                ResumeCandidate {
                    rel_path: "big.bin".into(),
                    size: big_size,
                    mtime_ms: 1_700_000_000_000,
                },
            ];
            let mut states = inspect_resume_states(&base, &cands);
            assert!(matches!(states[0], FileResumeState::Partial(_)));
            assert!(matches!(states[1], FileResumeState::Partial(_)));

            filter_winusb_pull_resume_states(&base, &cands, &mut states);
            assert_eq!(states[0], FileResumeState::None);
            assert!(!meta_path(&small_p).exists());
            assert!(!part_path(&small_p).exists());
            assert!(matches!(states[1], FileResumeState::Partial(_)));
            assert!(meta_path(&big_p).exists());
            assert!(part_path(&big_p).exists());

            let _ = fs::remove_dir_all(&base);
        }

        #[test]
        fn usb_healthy_error_classification() {
            assert!(is_usb_healthy_err(&io::Error::new(
                io::ErrorKind::ConnectionReset,
                "tcp:5741 closed by adbd on open"
            )));
            assert!(is_usb_healthy_err(&io::Error::new(
                io::ErrorKind::PermissionDenied,
                "handshake failed"
            )));
            assert!(is_usb_healthy_err(&io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "USB ADB stream closed"
            )));
            assert!(!is_usb_healthy_err(&io::Error::new(
                io::ErrorKind::Other,
                "WinUsb_ReadPipe err=31"
            )));
            assert!(!is_usb_healthy_err(&io::Error::new(
                io::ErrorKind::InvalidData,
                "bad ADB magic"
            )));
        }
    }
}
