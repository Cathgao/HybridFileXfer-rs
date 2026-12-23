//! Application layer for HybridFileXfer-rs:
//! configuration persistence, remote/local file operations, ADB discovery,
//! and multi-track transfer job management with live progress and cancellation.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hybridfilexfer_core::protocol::{
    read_ctrl_frame, write_ctrl_frame, ChecksumMode, ControlOp, FileEntry, ServerHello,
    StorageType, CAP_RESUME, DEFAULT_PORT,
};
#[cfg(not(windows))]
use hybridfilexfer_core::protocol::put_str_u32;
use hybridfilexfer_core::scheduler::ResumeMap;
use hybridfilexfer_core::session::{
    client_await_pull_ready_with_opts, client_query_push_resume, decode_transfer_done,
    encode_pull_request, encode_push_request, list_local_dir,
};
#[cfg(not(windows))]
use hybridfilexfer_core::session::decode_list_dir_resp;
use hybridfilexfer_core::stats::{TransferSnapshot, TransferStats};
use hybridfilexfer_core::transfer::{run_receiver_cancellable, run_sender_with_resume};

use crate::json::{self, escape_str, JsonValue};
use crate::storage_detect::StorageMode;
use crate::{
    adb_command, connect_control, connect_data_channels, parse_checksum, winusb_adb, UsbMode,
    UsbModeGuard,
};

const MAX_HISTORY_JOBS: usize = 50;
const SPEED_WINDOW_MS: u64 = 60_000;
const RATE_SMOOTH_WINDOW_MS: u64 = 1_500;
const STARTUP_WARMUP_MS: u64 = 1_000;
const MIN_FIRST_WINDOW_MS: u64 = 650;
const MAX_SPEED_SAMPLES: usize = 320;

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub ctrl_addr: String,
    pub channels: String,
    pub usb_mode: String,
    pub streams: usize,
    pub usb_streams: usize,
    pub daemon_port: u16,
    pub storage_type: String,
    pub checksum_mode: String,
    pub token: String,
    pub adb_device: String,
    pub adb_port: String,
    pub last_local_dir: String,
    pub last_remote_dir: String,
    pub overwrite_existing: bool,
}

impl Default for AppConfig {
    fn default() -> Self {
        let default_local = default_home_dir().to_string_lossy().into_owned();
        Self {
            ctrl_addr: format!("127.0.0.1:{DEFAULT_PORT}"),
            channels: String::new(),
            usb_mode: "winusb".into(),
            streams: 2,
            usb_streams: 4,
            daemon_port: DEFAULT_PORT,
            storage_type: "auto".into(),
            checksum_mode: "fast32".into(),
            token: String::new(),
            adb_device: String::new(),
            adb_port: String::new(),
            last_local_dir: default_local,
            last_remote_dir: "/sdcard/".into(),
            overwrite_existing: false,
        }
    }
}

impl AppConfig {
    pub fn config_path() -> PathBuf {
        #[cfg(windows)]
        {
            if let Ok(appdata) = std::env::var("APPDATA") {
                return PathBuf::from(appdata).join("HybridFileXfer").join("config.json");
            }
        }
        if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
            if !xdg.is_empty() {
                return PathBuf::from(xdg).join("hybridfilexfer").join("config.json");
            }
        }
        default_home_dir()
            .join(".config")
            .join("hybridfilexfer")
            .join("config.json")
    }

    pub fn load() -> Self {
        let path = Self::config_path();
        let Ok(text) = fs::read_to_string(&path) else {
            return Self::default();
        };
        let Ok(val) = json::parse(&text) else {
            return Self::default();
        };
        let mut cfg = Self::default();
        cfg.apply_json(&val);
        cfg
    }

    pub fn save(&self) -> Result<(), String> {
        let path = Self::config_path();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| format!("create config dir: {e}"))?;
        }
        fs::write(&path, self.to_json()).map_err(|e| format!("write config: {e}"))
    }

    pub fn apply_json(&mut self, val: &JsonValue) {
        if let Some(s) = val.get_str("ctrl_addr") {
            self.ctrl_addr = s.trim().to_string();
        }
        if let Some(s) = val.get_str("channels") {
            self.channels = s.trim().to_string();
        }
        // USB mode is locked to direct WinUSB adbd transport.
        let _ = val.get_str("usb_mode");
        self.usb_mode = "winusb".into();
        if let Some(n) = val.get_u64("streams") {
            self.streams = (n as usize).clamp(1, 16);
        }
        if let Some(n) = val.get_u64("usb_streams") {
            self.usb_streams = (n as usize).clamp(1, 16);
        }
        if let Some(n) = val.get_u64("daemon_port") {
            if n > 0 && n <= u16::MAX as u64 {
                self.daemon_port = n as u16;
            }
        }
        if let Some(s) = val.get_str("storage_type") {
            if StorageMode::parse(s).is_ok() {
                self.storage_type = s.to_ascii_lowercase();
            }
        }
        if let Some(s) = val.get_str("checksum_mode") {
            if parse_checksum(s).is_ok() {
                self.checksum_mode = s.to_ascii_lowercase();
            }
        }
        if let Some(s) = val.get_str("token") {
            self.token = s.to_string();
        }
        if let Some(s) = val.get_str("adb_device") {
            self.adb_device = s.trim().to_string();
        }
        if let Some(s) = val.get_str("adb_port") {
            self.adb_port = s.trim().to_string();
        }
        if let Some(s) = val.get_str("last_local_dir") {
            self.last_local_dir = s.to_string();
        }
        if let Some(s) = val.get_str("last_remote_dir") {
            if !s.trim().is_empty() {
                self.last_remote_dir = s.to_string();
            }
        }
        if let Some(b) = val.get_bool("overwrite_existing") {
            self.overwrite_existing = b;
        }
    }

    pub fn to_json(&self) -> String {
        format!(
            concat!(
                "{{\"ctrl_addr\":{},\"channels\":{},\"usb_mode\":{},",
                "\"streams\":{},\"usb_streams\":{},\"daemon_port\":{},",
                "\"storage_type\":{},\"checksum_mode\":{},\"token\":{},",
                "\"adb_device\":{},\"adb_port\":{},\"last_local_dir\":{},\"last_remote_dir\":{},\"overwrite_existing\":{}}}"
            ),
            escape_str(&self.ctrl_addr),
            escape_str(&self.channels),
            escape_str(&self.usb_mode),
            self.streams,
            self.usb_streams,
            self.daemon_port,
            escape_str(&self.storage_type),
            escape_str(&self.checksum_mode),
            escape_str(&self.token),
            escape_str(&self.adb_device),
            escape_str(&self.adb_port),
            escape_str(&self.last_local_dir),
            escape_str(&self.last_remote_dir),
            if self.overwrite_existing { "true" } else { "false" },
        )
    }

    pub fn parsed_storage_mode(&self) -> StorageMode {
        StorageMode::parse(&self.storage_type).unwrap_or(StorageMode::Auto)
    }

    pub fn parsed_storage_for_path(&self, path: &Path) -> StorageType {
        self.parsed_storage_mode().resolve(path)
    }

    pub fn parsed_storage(&self) -> StorageType {
        self.parsed_storage_for_path(Path::new(&self.last_local_dir))
    }

    pub fn parsed_checksum(&self) -> ChecksumMode {
        parse_checksum(&self.checksum_mode).unwrap_or(ChecksumMode::None)
    }

    pub fn parsed_usb_mode(&self) -> UsbMode {
        UsbMode::WinUsb
    }

    pub fn parsed_adb_port(&self) -> Option<u16> {
        let s = self.adb_port.trim();
        if s.is_empty() {
            None
        } else {
            s.parse::<u16>().ok()
        }
    }

    pub fn parsed_adb_device(&self) -> Option<&str> {
        let s = self.adb_device.trim();
        if s.is_empty() {
            None
        } else {
            Some(s)
        }
    }

    pub fn parsed_channels(&self) -> Vec<String> {
        self.channels
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    }
}

pub fn default_home_dir() -> PathBuf {
    #[cfg(windows)]
    {
        if let Ok(p) = std::env::var("USERPROFILE") {
            return PathBuf::from(p);
        }
    }
    if let Ok(h) = std::env::var("HOME") {
        return PathBuf::from(h);
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

pub fn list_local_roots() -> Vec<String> {
    let mut roots = Vec::new();
    #[cfg(windows)]
    {
        for letter in b'A'..=b'Z' {
            let p = format!("{}:\\", letter as char);
            if Path::new(&p).exists() {
                roots.push(p);
            }
        }
    }
    #[cfg(not(windows))]
    {
        let home = default_home_dir().to_string_lossy().into_owned();
        roots.push(home);
        roots.push("/".into());
    }
    roots
}

/// Strips Windows verbatim prefixes (`\\?\` / `\\?\UNC\`) produced by `fs::canonicalize()`
/// so paths display and copy as standard Windows paths (e.g. `G:\`, `\\server\share\dir`).
pub fn format_display_path(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{rest}")
    } else if let Some(rest) = raw.strip_prefix(r"\\?\") {
        rest.to_string()
    } else {
        raw.to_string()
    }
}

pub fn list_local_dir_resolved(raw_path: &str) -> Result<(String, Option<String>, Vec<FileEntry>), String> {
    let target = if raw_path.trim().is_empty() {
        default_home_dir()
    } else {
        PathBuf::from(raw_path)
    };
    let canonical = fs::canonicalize(&target).unwrap_or_else(|_| target.clone());
    let display = format_display_path(&canonical.to_string_lossy());
    let entries = list_local_dir(&canonical).map_err(|e| format!("{display}: {e}"))?;
    let parent = canonical
        .parent()
        .map(|p| format_display_path(&p.to_string_lossy()));
    Ok((display, parent, entries))
}

pub fn mkdir_local(path: &str) -> Result<(), String> {
    fs::create_dir_all(path).map_err(|e| format!("mkdir {path}: {e}"))
}

pub fn delete_local(path: &str) -> Result<(), String> {
    let p = Path::new(path);
    if p.is_dir() {
        fs::remove_dir_all(p).map_err(|e| format!("rmdir {path}: {e}"))
    } else {
        fs::remove_file(p).map_err(|e| format!("rm {path}: {e}"))
    }
}

pub fn connect_and_ping(cfg: &AppConfig) -> Result<(ServerHello, u64), String> {
    #[cfg(windows)]
    {
        return winusb_adb::winusb_connect_and_launch(
            cfg.daemon_port,
            cfg.parsed_storage(),
            cfg.parsed_checksum(),
            &cfg.token,
        );
    }
    #[cfg(not(windows))]
    {
        if cfg.ctrl_addr.trim().is_empty() {
            return Err("control address is empty".into());
        }
        let t0 = Instant::now();
        let (mut ctrl, hello) = connect_control(
            &cfg.ctrl_addr,
            cfg.parsed_storage(),
            cfg.parsed_checksum(),
            &cfg.token,
        )
        .map_err(|e| format!("connect {}: {e}", cfg.ctrl_addr))?;
        let _ = write_ctrl_frame(&mut ctrl, ControlOp::Ping, b"hfx");
        let _ = read_ctrl_frame(&mut ctrl);
        let rtt_ms = t0.elapsed().as_millis() as u64;
        let _ = write_ctrl_frame(&mut ctrl, ControlOp::Shutdown, &[]);
        Ok((hello, rtt_ms))
    }
}

pub fn remote_list_dir(cfg: &AppConfig, dir: &str) -> Result<(String, Vec<FileEntry>), String> {
    #[cfg(windows)]
    {
        return winusb_adb::winusb_list_dir(cfg.daemon_port, dir, &cfg.token);
    }
    #[cfg(not(windows))]
    {
        let (mut ctrl, hello) = connect_control(
            &cfg.ctrl_addr,
            cfg.parsed_storage(),
            cfg.parsed_checksum(),
            &cfg.token,
        )
        .map_err(|e| format!("connect {}: {e}", cfg.ctrl_addr))?;
        let mut req = Vec::new();
        put_str_u32(&mut req, dir).map_err(|e| e.to_string())?;
        write_ctrl_frame(&mut ctrl, ControlOp::ListDir, &req).map_err(|e| e.to_string())?;
        let (op, payload) = read_ctrl_frame(&mut ctrl).map_err(|e| e.to_string())?;
        let _ = write_ctrl_frame(&mut ctrl, ControlOp::Shutdown, &[]);
        if op == ControlOp::Error {
            return Err(String::from_utf8_lossy(&payload).into_owned());
        }
        let entries = decode_list_dir_resp(&payload).map_err(|e| e.to_string())?;
        let resolved = if dir.trim().is_empty() {
            hello.root_dir
        } else {
            dir.to_string()
        };
        Ok((resolved, entries))
    }
}

pub fn remote_mkdir(cfg: &AppConfig, path: &str) -> Result<bool, String> {
    #[cfg(windows)]
    {
        return winusb_adb::winusb_mkdir(cfg.daemon_port, path, &cfg.token);
    }
    #[cfg(not(windows))]
    {
        let (mut ctrl, _) = connect_control(
            &cfg.ctrl_addr,
            cfg.parsed_storage(),
            cfg.parsed_checksum(),
            &cfg.token,
        )
        .map_err(|e| format!("connect {}: {e}", cfg.ctrl_addr))?;
        let mut req = Vec::new();
        put_str_u32(&mut req, path).map_err(|e| e.to_string())?;
        write_ctrl_frame(&mut ctrl, ControlOp::Mkdir, &req).map_err(|e| e.to_string())?;
        let (op, payload) = read_ctrl_frame(&mut ctrl).map_err(|e| e.to_string())?;
        let _ = write_ctrl_frame(&mut ctrl, ControlOp::Shutdown, &[]);
        if op == ControlOp::BoolResp {
            Ok(payload.first().copied().unwrap_or(0) != 0)
        } else {
            Err(String::from_utf8_lossy(&payload).into_owned())
        }
    }
}

pub fn remote_delete(cfg: &AppConfig, path: &str) -> Result<bool, String> {
    #[cfg(windows)]
    {
        return winusb_adb::winusb_delete(cfg.daemon_port, path, &cfg.token);
    }
    #[cfg(not(windows))]
    {
        let (mut ctrl, _) = connect_control(
            &cfg.ctrl_addr,
            cfg.parsed_storage(),
            cfg.parsed_checksum(),
            &cfg.token,
        )
        .map_err(|e| format!("connect {}: {e}", cfg.ctrl_addr))?;
        let mut req = Vec::new();
        put_str_u32(&mut req, path).map_err(|e| e.to_string())?;
        write_ctrl_frame(&mut ctrl, ControlOp::Delete, &req).map_err(|e| e.to_string())?;
        let (op, payload) = read_ctrl_frame(&mut ctrl).map_err(|e| e.to_string())?;
        let _ = write_ctrl_frame(&mut ctrl, ControlOp::Shutdown, &[]);
        if op == ControlOp::BoolResp {
            Ok(payload.first().copied().unwrap_or(0) != 0)
        } else {
            Err(String::from_utf8_lossy(&payload).into_owned())
        }
    }
}

pub fn remote_delete_batch(cfg: &AppConfig, paths: &[String]) -> Result<usize, String> {
    #[cfg(windows)]
    {
        return winusb_adb::winusb_delete_batch(cfg.daemon_port, paths, &cfg.token);
    }
    #[cfg(not(windows))]
    {
        let mut deleted = 0usize;
        for p in paths {
            if remote_delete(cfg, p)? {
                deleted += 1;
            } else {
                return Err(format!("remote delete failed: {p}"));
            }
        }
        Ok(deleted)
    }
}

pub fn probe_adb_devices(adb_port: Option<u16>) -> Vec<String> {
    let Ok(out) = adb_command(adb_port, None).arg("devices").output() else {
        return Vec::new();
    };
    if !out.status.success() {
        return Vec::new();
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut devs = Vec::new();
    for line in text.lines().skip(1) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        if let (Some(id), Some(state)) = (parts.next(), parts.next()) {
            if state == "device" {
                devs.push(id.to_string());
            }
        }
    }
    devs
}

pub fn run_adb_forward(cfg: &AppConfig) -> Result<String, String> {
    let port = cfg.daemon_port;
    let spec = format!("tcp:{port}");
    let out = adb_command(cfg.parsed_adb_port(), cfg.parsed_adb_device())
        .args(["forward", &spec, &spec])
        .output()
        .map_err(|e| format!("failed to run adb: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "adb forward failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(format!("127.0.0.1:{port}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferDirection {
    Push,
    Pull,
}

impl TransferDirection {
    pub fn as_str(&self) -> &'static str {
        match self {
            TransferDirection::Push => "push",
            TransferDirection::Pull => "pull",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferState {
    Queued,
    Connecting,
    Transferring,
    Completed,
    Skipped,
    Failed,
    Cancelled,
}

impl TransferState {
    pub fn as_str(&self) -> &'static str {
        match self {
            TransferState::Queued => "queued",
            TransferState::Connecting => "connecting",
            TransferState::Transferring => "transferring",
            TransferState::Completed => "completed",
            TransferState::Skipped => "skipped",
            TransferState::Failed => "failed",
            TransferState::Cancelled => "cancelled",
        }
    }

    pub fn is_active(&self) -> bool {
        matches!(
            self,
            TransferState::Queued | TransferState::Connecting | TransferState::Transferring
        )
    }
}

#[derive(Debug, Clone)]
pub struct SpeedSample {
    pub elapsed_ms: u64,
    pub total_bps: u64,
    pub channels: Vec<(String, u64)>,
}

#[derive(Debug, Clone)]
pub struct TransferJobRecord {
    pub id: u64,
    pub batch_id: u64,
    pub direction: TransferDirection,
    pub state: TransferState,
    pub sources: Vec<String>,
    pub dest: String,
    pub started_unix_ms: u64,
    pub elapsed_ms: u64,
    pub total_bytes: u64,
    pub total_files: u64,
    pub total_dirs: u64,
    pub skipped_files: u64,
    pub avg_bps: u64,
    pub instant_bps: u64,
    pub usb_mode: String,
    pub checksum_mode: String,
    pub channels: Vec<(String, u64, u64, u64)>, // (label, bytes, ema_bps, chunks)
    pub speed_history: VecDeque<SpeedSample>,
    raw_samples: VecDeque<(u64, u64, Vec<(String, u64)>)>, // (elapsed_ms, total_bytes, per_ch_bytes)
    pub error: Option<String>,
}

impl TransferJobRecord {
    pub fn to_json(&self) -> String {
        let mut s = String::with_capacity(512);
        let _ = write!(
            s,
            "{{\"id\":{},\"batch_id\":{},\"direction\":{},\"state\":{},\"dest\":{},\"started_unix_ms\":{},\"elapsed_ms\":{},\"total_bytes\":{},\"total_files\":{},\"total_dirs\":{},\"skipped_files\":{},\"avg_bps\":{},\"instant_bps\":{},\"usb_mode\":{},\"checksum_mode\":{},\"error\":{},\"sources\":[",
            self.id,
            self.batch_id,
            escape_str(self.direction.as_str()),
            escape_str(self.state.as_str()),
            escape_str(&self.dest),
            self.started_unix_ms,
            self.elapsed_ms,
            self.total_bytes,
            self.total_files,
            self.total_dirs,
            self.skipped_files,
            self.avg_bps,
            self.instant_bps,
            escape_str(&self.usb_mode),
            escape_str(&self.checksum_mode),
            match &self.error {
                Some(e) => escape_str(e),
                None => "null".to_string(),
            },
        );
        for (i, src) in self.sources.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            s.push_str(&escape_str(src));
        }
        s.push_str("],\"channels\":[");
        for (i, (label, bytes, ema_bps, chunks)) in self.channels.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            let _ = write!(
                s,
                "{{\"label\":{},\"bytes\":{},\"ema_bps\":{},\"chunks\":{}}}",
                escape_str(label),
                bytes,
                ema_bps,
                chunks
            );
        }
        s.push_str("],\"speed_history\":[");
        for (i, sample) in self.speed_history.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            let _ = write!(
                s,
                "{{\"t\":{},\"bps\":{},\"ch\":[",
                sample.elapsed_ms, sample.total_bps
            );
            for (j, (label, bps)) in sample.channels.iter().enumerate() {
                if j > 0 {
                    s.push(',');
                }
                let _ = write!(s, "[{},{}]", escape_str(label), bps);
            }
            s.push_str("]}");
        }
        s.push_str("]}");
        s
    }
}

struct BatchRateState {
    last_elapsed_ms: u64,
    instant_bps: u64,
    channels: Vec<(String, u64, u64, u64)>,
    raw_samples: VecDeque<(u64, u64, Vec<(String, u64)>)>,
}

impl BatchRateState {
    fn new() -> Self {
        Self {
            last_elapsed_ms: 0,
            instant_bps: 0,
            channels: Vec::new(),
            raw_samples: VecDeque::new(),
        }
    }

    fn update(&mut self, snap: &TransferSnapshot) -> Option<SpeedSample> {
        let now_ms = snap.elapsed.as_millis() as u64;
        let dt_ms = now_ms.saturating_sub(self.last_elapsed_ms);
        if dt_ms < 200 {
            return None;
        }
        self.last_elapsed_ms = now_ms;
        if now_ms < STARTUP_WARMUP_MS {
            self.channels = snap
                .channels
                .iter()
                .map(|c| (c.label.clone(), c.bytes, 0, c.chunks))
                .collect();
            return None;
        }
        let cur_ch_bytes: Vec<(String, u64)> = snap
            .channels
            .iter()
            .map(|c| (c.label.clone(), c.bytes))
            .collect();
        self.raw_samples
            .push_back((now_ms, snap.total_bytes, cur_ch_bytes));
        while self.raw_samples.len() > 2 {
            let second_t = self.raw_samples[1].0;
            if now_ms.saturating_sub(second_t) >= RATE_SMOOTH_WINDOW_MS {
                self.raw_samples.pop_front();
            } else {
                break;
            }
        }
        if self.raw_samples.len() < 2
            || now_ms.saturating_sub(self.raw_samples.front().unwrap().0) < MIN_FIRST_WINDOW_MS
        {
            self.channels = snap
                .channels
                .iter()
                .map(|c| {
                    let prev_rate = self
                        .channels
                        .iter()
                        .find(|(lbl, _, _, _)| lbl == &c.label)
                        .map(|(_, _, r, _)| *r)
                        .unwrap_or(0);
                    (c.label.clone(), c.bytes, prev_rate, c.chunks)
                })
                .collect();
            return None;
        }
        let front = self.raw_samples.front().unwrap();
        let win_dt = now_ms.saturating_sub(front.0).max(1);
        let total_delta = snap.total_bytes.saturating_sub(front.1);
        let total_bps = ((total_delta as u128 * 1000) / win_dt as u128) as u64;
        let mut ch_samples = Vec::with_capacity(snap.channels.len());
        let mut new_channels = Vec::with_capacity(snap.channels.len());
        for c in &snap.channels {
            let prev_bytes = front
                .2
                .iter()
                .find(|(lbl, _)| lbl == &c.label)
                .map(|(_, b)| *b)
                .unwrap_or(0);
            let ch_delta = c.bytes.saturating_sub(prev_bytes);
            let ch_bps = ((ch_delta as u128 * 1000) / win_dt as u128) as u64;
            ch_samples.push((c.label.clone(), ch_bps));
            new_channels.push((c.label.clone(), c.bytes, ch_bps, c.chunks));
        }
        self.instant_bps = total_bps;
        self.channels = new_channels;
        Some(SpeedSample {
            elapsed_ms: now_ms,
            total_bps,
            channels: ch_samples,
        })
    }
}

struct ActiveHandle {
    job_id: u64,
    cancel: Arc<AtomicBool>,
    stats: Arc<Mutex<Option<Arc<TransferStats>>>>,
    batch_progress: Option<Arc<winusb_adb::BatchProgress>>,
    batch_rate: Mutex<BatchRateState>,
}

pub struct AppState {
    pub config: Mutex<AppConfig>,
    pub discovered_wifi: Mutex<Vec<String>>,
    next_job_id: AtomicU64,
    next_batch_id: AtomicU64,
    chart_clock: Instant,
    chart_history: Mutex<VecDeque<SpeedSample>>,
    active: Mutex<Option<ActiveHandle>>,
    jobs: Mutex<VecDeque<TransferJobRecord>>,
}

impl AppState {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            config: Mutex::new(AppConfig::load()),
            discovered_wifi: Mutex::new(Vec::new()),
            next_job_id: AtomicU64::new(1),
            next_batch_id: AtomicU64::new(1),
            chart_clock: Instant::now(),
            chart_history: Mutex::new(VecDeque::new()),
            active: Mutex::new(None),
            jobs: Mutex::new(VecDeque::new()),
        })
    }

    pub fn set_discovered_wifi(&self, addrs: Vec<String>) {
        *self.discovered_wifi.lock().unwrap() = addrs;
    }

    pub fn discovered_wifi_snapshot(&self) -> Vec<String> {
        self.discovered_wifi.lock().unwrap().clone()
    }

    pub fn config_snapshot(&self) -> AppConfig {
        self.config.lock().unwrap().clone()
    }

    pub fn update_config(&self, val: &JsonValue) -> Result<AppConfig, String> {
        let cfg = {
            let mut guard = self.config.lock().unwrap();
            guard.apply_json(val);
            guard.clone()
        };
        cfg.save()?;
        Ok(cfg)
    }

    pub fn cancel_active(&self, job_id: Option<u64>) -> bool {
        let guard = self.active.lock().unwrap();
        if let Some(h) = guard.as_ref() {
            if job_id.is_none() || job_id == Some(h.job_id) {
                h.cancel.store(true, Ordering::Relaxed);
                return true;
            }
        }
        false
    }

    pub fn clear_history(&self) {
        let mut jobs = self.jobs.lock().unwrap();
        jobs.retain(|j| j.state.is_active());
    }

    pub fn has_active_transfer(&self) -> bool {
        self.active.lock().unwrap().is_some()
    }

    pub fn state_json(&self) -> String {
        let mut cfg = self.config_snapshot();
        // Auto-attach discovered WiFi IP(s) for dual-track acceleration when user didn't override channels.
        if cfg.channels.trim().is_empty() {
            let wifi = self.discovered_wifi_snapshot();
            if !wifi.is_empty() {
                cfg.channels = wifi.join(",");
            }
        }
        // Refresh live stats for active job (or active reused batch) if present.
        let active_info = self.active.lock().unwrap().as_ref().map(|h| {
            (
                h.job_id,
                h.stats.lock().unwrap().clone(),
                h.batch_progress.clone(),
            )
        });
        if let Some((job_id, opt_stats, opt_bp)) = active_info {
            let mut global_sample: Option<SpeedSample> = None;
            if let Some(bp) = opt_bp {
                let items = bp.snapshot();
                let snap_opt = opt_stats.as_ref().map(|s| s.snapshot());
                let (live_bps, live_channels) = if let Some(snap) = snap_opt.as_ref() {
                    let active_guard = self.active.lock().unwrap();
                    if let Some(h) = active_guard.as_ref() {
                        let mut br = h.batch_rate.lock().unwrap();
                        global_sample = br.update(snap);
                        (br.instant_bps, br.channels.clone())
                    } else {
                        (0, Vec::new())
                    }
                } else {
                    (0, Vec::new())
                };
                let mut jobs = self.jobs.lock().unwrap();
                let mut live_job_id: Option<u64> = None;
                let mut first_queued_id: Option<u64> = None;
                for item in &items {
                    if let Some(j) = jobs.iter_mut().find(|j| j.id == item.job_id) {
                        j.total_bytes = item.bytes;
                        j.total_files = item.files;
                        j.total_dirs = item.dirs;
                        j.skipped_files = item.skipped_files;
                        j.elapsed_ms = item.elapsed_ms;
                        j.avg_bps = if item.bytes > 0 {
                            ((item.bytes as u128 * 1000) / item.elapsed_ms.max(1) as u128) as u64
                        } else {
                            0
                        };
                        if !matches!(
                            j.state,
                            TransferState::Completed
                                | TransferState::Skipped
                                | TransferState::Failed
                                | TransferState::Cancelled
                        ) {
                            if item.single_file_skipped && item.bytes == 0 {
                                j.state = TransferState::Skipped;
                            } else if item.single_file_done {
                                j.state = TransferState::Completed;
                            } else if item.started {
                                j.state = TransferState::Transferring;
                                if live_job_id.is_none() {
                                    live_job_id = Some(j.id);
                                }
                            } else if first_queued_id.is_none() {
                                first_queued_id = Some(j.id);
                            }
                        }
                    }
                }
                let target_id = live_job_id.or(first_queued_id).unwrap_or(job_id);
                if let Some(j) = jobs.iter_mut().find(|j| j.id == target_id) {
                    if !live_channels.is_empty() {
                        if matches!(j.state, TransferState::Connecting | TransferState::Queued) {
                            j.state = TransferState::Transferring;
                        }
                        j.instant_bps = live_bps;
                        j.channels = live_channels;
                    }
                }
            } else if let Some(stats) = opt_stats {
                let snap = stats.snapshot();
                let mut jobs = self.jobs.lock().unwrap();
                global_sample = jobs
                    .iter_mut()
                    .find(|j| j.id == job_id)
                    .and_then(|j| apply_snapshot_to_job(j, &snap, true));
            }
            if let Some(mut s) = global_sample {
                let global_t = self.chart_clock.elapsed().as_millis() as u64;
                s.elapsed_ms = global_t;
                let mut hist = self.chart_history.lock().unwrap();
                hist.push_back(s);
                while let Some(front) = hist.front() {
                    if global_t.saturating_sub(front.elapsed_ms) > SPEED_WINDOW_MS {
                        hist.pop_front();
                    } else {
                        break;
                    }
                }
                while hist.len() > MAX_SPEED_SAMPLES {
                    hist.pop_front();
                }
            }
        }
        let jobs = self.jobs.lock().unwrap();
        let chart = self.chart_history.lock().unwrap();
        let mut out = String::with_capacity(1024);
        let _ = write!(out, "{{\"config\":{},\"chart_history\":[", cfg.to_json());
        for (i, sample) in chart.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{{\"t\":{},\"bps\":{},\"ch\":[",
                sample.elapsed_ms, sample.total_bps
            );
            for (j, (label, bps)) in sample.channels.iter().enumerate() {
                if j > 0 {
                    out.push(',');
                }
                let _ = write!(out, "[{},{}]", escape_str(label), bps);
            }
            out.push_str("]}");
        }
        out.push_str("],\"jobs\":[");
        for (i, j) in jobs.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&j.to_json());
        }
        out.push_str("]}");
        out
    }

    pub fn start_transfer_with_opts(
        self: &Arc<Self>,
        direction: TransferDirection,
        sources: Vec<String>,
        dest: String,
        overwrite_override: Option<bool>,
    ) -> Result<u64, String> {
        if sources.is_empty() {
            return Err("no source paths selected".into());
        }
        if dest.trim().is_empty() {
            return Err("destination directory is empty".into());
        }
        {
            let guard = self.active.lock().unwrap();
            if guard.is_some() {
                return Err("another transfer is already in progress".into());
            }
        }

        let mut cfg = self.config_snapshot();
        if let Some(ov) = overwrite_override {
            cfg.overwrite_existing = ov;
        }
        // Auto-attach discovered WiFi IP(s) for dual-track acceleration when user didn't override channels.
        if cfg.channels.trim().is_empty() {
            let wifi = self.discovered_wifi_snapshot();
            if !wifi.is_empty() {
                cfg.channels = wifi.join(",");
            }
        }

        // Create one TransferJobRecord per selected item so the live monitor and history list
        // display each file individually with its own size, speed, duration, and status.
        let cancel = Arc::new(AtomicBool::new(false));
        let stats_slot = Arc::new(Mutex::new(None));
        let batch_id = self.next_batch_id.fetch_add(1, Ordering::Relaxed);
        let mut batch: Vec<(u64, String)> = Vec::with_capacity(sources.len());
        {
            let mut jobs = self.jobs.lock().unwrap();
            for (idx, src) in sources.into_iter().enumerate() {
                let job_id = self.next_job_id.fetch_add(1, Ordering::Relaxed);
                let record = TransferJobRecord {
                    id: job_id,
                    batch_id,
                    direction,
                    state: if idx == 0 {
                        TransferState::Connecting
                    } else {
                        TransferState::Queued
                    },
                    sources: vec![src.clone()],
                    dest: dest.clone(),
                    started_unix_ms: now_unix_ms(),
                    elapsed_ms: 0,
                    total_bytes: 0,
                    total_files: 0,
                    total_dirs: 0,
                    skipped_files: 0,
                    avg_bps: 0,
                    instant_bps: 0,
                    usb_mode: cfg.usb_mode.clone(),
                    checksum_mode: cfg.checksum_mode.clone(),
                    channels: Vec::new(),
                    speed_history: VecDeque::new(),
                    raw_samples: VecDeque::new(),
                    error: None,
                };
                jobs.push_front(record);
                while jobs.len() > MAX_HISTORY_JOBS {
                    jobs.pop_back();
                }
                batch.push((job_id, src));
            }
        }
        let first_job_id = batch[0].0;
        let batch_entries: Option<Vec<(String, u64)>> =
            if cfg.parsed_usb_mode() == UsbMode::WinUsb && batch.len() > 1 {
                let mut seen = std::collections::HashSet::new();
                let mut entries = Vec::with_capacity(batch.len());
                let mut ok = true;
                for (jid, src) in &batch {
                    let Some(name) = winusb_adb::source_basename(src) else {
                        ok = false;
                        break;
                    };
                    let key = if cfg!(windows) {
                        name.to_ascii_lowercase()
                    } else {
                        name.to_string()
                    };
                    if !seen.insert(key) {
                        ok = false;
                        break;
                    }
                    entries.push((name.to_string(), *jid));
                }
                if ok {
                    Some(entries)
                } else {
                    None
                }
            } else {
                None
            };
        let batch_progress = batch_entries
            .map(|entries| Arc::new(winusb_adb::BatchProgress::new(entries)));
        *self.active.lock().unwrap() = Some(ActiveHandle {
            job_id: first_job_id,
            cancel: Arc::clone(&cancel),
            stats: Arc::clone(&stats_slot),
            batch_progress: batch_progress.clone(),
            batch_rate: Mutex::new(BatchRateState::new()),
        });

        let state = Arc::clone(self);
        thread::Builder::new()
            .name(format!("hfx-batch-{first_job_id}"))
            .spawn(move || {
                if let Some(bp) = batch_progress {
                    // Reuse a single WinUSB/HFX2 session for the entire multi-item batch
                    // (eliminating per-file handshakes, stream teardowns, and 350ms sleeps)
                    // while keeping individual per-item progress rows in the history list.
                    let all_sources: Vec<String> =
                        batch.iter().map(|(_, s)| s.clone()).collect();
                    let is_push = direction == TransferDirection::Push;
                    let storage_mode = cfg.parsed_storage_mode();
                    let storage_type = if is_push {
                        StorageType::Ssd
                    } else {
                        let resolved = storage_mode.resolve(Path::new(&dest));
                        eprintln!(
                            "batch PULL storage mode={} -> {resolved:?} (dest={dest})",
                            storage_mode.as_str()
                        );
                        resolved
                    };
                    let checksum_mode = cfg.parsed_checksum();
                    let overwrite = cfg.overwrite_existing;
                    let channel_addrs = cfg.parsed_channels();
                    let skipped_counter = Arc::new(AtomicU64::new(0));
                    let res = winusb_adb::run_winusb_push_or_pull_batch(
                        is_push,
                        &channel_addrs,
                        cfg.streams,
                        cfg.usb_streams,
                        cfg.daemon_port,
                        &all_sources,
                        &dest,
                        storage_type,
                        checksum_mode,
                        &cfg.token,
                        Some(stats_slot.clone()),
                        Some(cancel.clone()),
                        overwrite,
                        Some(skipped_counter),
                        Some(Arc::clone(&bp)),
                    );
                    let final_stats = stats_slot.lock().unwrap().take();
                    let was_cancelled = cancel.load(Ordering::Relaxed);
                    let final_items = bp.snapshot();
                    let final_snap = final_stats.as_ref().map(|s| s.snapshot());
                    let last_job_id = batch.last().map(|(id, _)| *id);
                    {
                        let mut jobs = state.jobs.lock().unwrap();
                        for item in &final_items {
                            if let Some(j) = jobs.iter_mut().find(|j| j.id == item.job_id) {
                                j.total_bytes = item.bytes;
                                j.total_files = item.files;
                                j.total_dirs = item.dirs;
                                j.skipped_files = item.skipped_files;
                                j.elapsed_ms = item.elapsed_ms;
                                j.avg_bps = if item.bytes > 0 {
                                    ((item.bytes as u128 * 1000) / item.elapsed_ms.max(1) as u128)
                                        as u64
                                } else {
                                    0
                                };
                                if matches!(
                                    j.state,
                                    TransferState::Completed | TransferState::Skipped
                                ) {
                                    continue;
                                }
                                if item.single_file_skipped && item.bytes == 0 {
                                    j.state = TransferState::Skipped;
                                    j.error = None;
                                } else if item.single_file_done {
                                    j.state = TransferState::Completed;
                                    j.error = None;
                                } else {
                                    match &res {
                                        Ok(()) => {
                                            if j.total_bytes == 0
                                                && j.total_files == 0
                                                && j.total_dirs == 0
                                                && j.skipped_files > 0
                                            {
                                                j.state = TransferState::Skipped;
                                            } else {
                                                j.state = TransferState::Completed;
                                            }
                                            j.error = None;
                                        }
                                        Err(e) if was_cancelled => {
                                            j.state = TransferState::Cancelled;
                                            j.error = Some(e.clone());
                                        }
                                        Err(e) => {
                                            j.state = TransferState::Failed;
                                            j.error = Some(e.clone());
                                        }
                                    }
                                }
                            }
                        }
                        if let (Some(snap), Some(lid)) = (final_snap.as_ref(), last_job_id) {
                            let denom_ms = snap.elapsed.as_millis().max(1) as u64;
                            if let Some(j) = jobs.iter_mut().find(|j| j.id == lid) {
                                j.channels = snap
                                    .channels
                                    .iter()
                                    .map(|c| {
                                        let ch_avg = ((c.bytes as u128 * 1000) / denom_ms as u128)
                                            as u64;
                                        (c.label.clone(), c.bytes, ch_avg, c.chunks)
                                    })
                                    .collect();
                            }
                        }
                    }
                    *state.active.lock().unwrap() = None;
                    return;
                }

                for (idx, (job_id, src)) in batch.into_iter().enumerate() {
                    if cancel.load(Ordering::Relaxed) {
                        let mut jobs = state.jobs.lock().unwrap();
                        if let Some(j) = jobs.iter_mut().find(|j| j.id == job_id) {
                            j.state = TransferState::Cancelled;
                            j.error = Some("transfer cancelled".into());
                        }
                        continue;
                    }
                    // Point active handle to the current file so live stats poll this exact job.
                    {
                        let mut active = state.active.lock().unwrap();
                        if let Some(h) = active.as_mut() {
                            h.job_id = job_id;
                        }
                    }
                    *stats_slot.lock().unwrap() = None;
                    set_job_state(&state, job_id, TransferState::Connecting);

                    // Brief settle between consecutive WinUSB sessions so USB tears down cleanly.
                    if idx > 0 && cfg.parsed_usb_mode() == UsbMode::WinUsb {
                        thread::sleep(Duration::from_millis(350));
                    }

                    let skipped_counter = Arc::new(AtomicU64::new(0));
                    let res = run_transfer_job(
                        &state,
                        job_id,
                        direction,
                        cfg.clone(),
                        vec![src],
                        dest.clone(),
                        cancel.clone(),
                        stats_slot.clone(),
                        Arc::clone(&skipped_counter),
                    );
                    let final_stats = stats_slot.lock().unwrap().take();
                    let was_cancelled = cancel.load(Ordering::Relaxed);
                    let skipped = skipped_counter.load(Ordering::Relaxed);
                    {
                        let mut jobs = state.jobs.lock().unwrap();
                        if let Some(j) = jobs.iter_mut().find(|j| j.id == job_id) {
                            if let Some(st) = final_stats {
                                apply_snapshot_to_job(j, &st.snapshot(), false);
                            }
                            j.skipped_files = skipped;
                            match res {
                                Ok(()) => {
                                    if skipped > 0 && j.total_bytes == 0 && j.total_files == 0 {
                                        j.state = TransferState::Skipped;
                                    } else {
                                        j.state = TransferState::Completed;
                                    }
                                    j.error = None;
                                }
                                Err(e) if was_cancelled => {
                                    j.state = TransferState::Cancelled;
                                    j.error = Some(e);
                                }
                                Err(e) => {
                                    j.state = TransferState::Failed;
                                    j.error = Some(e);
                                }
                            }
                        }
                    }
                }
                *state.active.lock().unwrap() = None;
            })
            .map_err(|e| format!("spawn transfer thread: {e}"))?;

        Ok(first_job_id)
    }
}

fn apply_snapshot_to_job(
    j: &mut TransferJobRecord,
    snap: &TransferSnapshot,
    record_sample: bool,
) -> Option<SpeedSample> {
    let now_ms = snap.elapsed.as_millis() as u64;
    let dt_ms = now_ms.saturating_sub(j.elapsed_ms);

    // Compute true wall-clock throughput over a rolling window (RATE_SMOOTH_WINDOW_MS)
    // using cumulative byte counters so async pipelined virtual streams never double-count
    // and large WiFi/USB chunks finishing slightly outside a poll tick don't cause 0 B/s sawtooths.
    let should_sample = record_sample && j.state == TransferState::Transferring && dt_ms >= 200;
    if should_sample {
        j.elapsed_ms = now_ms;
        j.total_bytes = snap.total_bytes;
        j.total_files = snap.total_files;
        j.total_dirs = snap.total_dirs;
        j.avg_bps = snap.avg_bps;

        // Discard polls from the initial kernel TX ring / TCP send-buffer fill phase
        // (up to STARTUP_WARMUP_MS) so our baseline anchor is taken only once all buffers
        // are full and flowing at steady physical wire speed.
        if now_ms < STARTUP_WARMUP_MS {
            j.channels = snap
                .channels
                .iter()
                .map(|c| (c.label.clone(), c.bytes, 0, c.chunks))
                .collect();
            return None;
        }

        let cur_ch_bytes: Vec<(String, u64)> = snap
            .channels
            .iter()
            .map(|c| (c.label.clone(), c.bytes))
            .collect();
        j.raw_samples
            .push_back((now_ms, snap.total_bytes, cur_ch_bytes));
        // Keep one sample at or just before `now_ms - RATE_SMOOTH_WINDOW_MS` as the window anchor.
        while j.raw_samples.len() > 2 {
            let second_t = j.raw_samples[1].0;
            if now_ms.saturating_sub(second_t) >= RATE_SMOOTH_WINDOW_MS {
                j.raw_samples.pop_front();
            } else {
                break;
            }
        }

        if j.raw_samples.len() < 2
            || now_ms.saturating_sub(j.raw_samples.front().unwrap().0) < MIN_FIRST_WINDOW_MS
        {
            j.channels = snap
                .channels
                .iter()
                .map(|c| {
                    let prev_rate = j
                        .channels
                        .iter()
                        .find(|(lbl, _, _, _)| lbl == &c.label)
                        .map(|(_, _, r, _)| *r)
                        .unwrap_or(0);
                    (c.label.clone(), c.bytes, prev_rate, c.chunks)
                })
                .collect();
            return None;
        }

        let front = j.raw_samples.front().unwrap();
        let win_dt = now_ms.saturating_sub(front.0).max(1);
        let total_delta = snap.total_bytes.saturating_sub(front.1);
        let total_bps = ((total_delta as u128 * 1000) / win_dt as u128) as u64;
        let mut ch_samples = Vec::with_capacity(snap.channels.len());
        let mut new_channels = Vec::with_capacity(snap.channels.len());
        for c in &snap.channels {
            let prev_bytes = front
                .2
                .iter()
                .find(|(lbl, _)| lbl == &c.label)
                .map(|(_, b)| *b)
                .unwrap_or(0);
            let ch_delta = c.bytes.saturating_sub(prev_bytes);
            let ch_bps = ((ch_delta as u128 * 1000) / win_dt as u128) as u64;
            ch_samples.push((c.label.clone(), ch_bps));
            new_channels.push((c.label.clone(), c.bytes, ch_bps, c.chunks));
        }
        j.instant_bps = total_bps;
        j.channels = new_channels;
        let sample = SpeedSample {
            elapsed_ms: now_ms,
            total_bps,
            channels: ch_samples,
        };
        j.speed_history.push_back(sample.clone());
        while let Some(front) = j.speed_history.front() {
            if now_ms.saturating_sub(front.elapsed_ms) > SPEED_WINDOW_MS {
                j.speed_history.pop_front();
            } else {
                break;
            }
        }
        while j.speed_history.len() > MAX_SPEED_SAMPLES {
            j.speed_history.pop_front();
        }
        return Some(sample);
    } else if !record_sample {
        // Final snapshot on completion: show true per-channel average over total elapsed time.
        let denom_ms = now_ms.max(1);
        j.elapsed_ms = now_ms;
        j.total_bytes = snap.total_bytes;
        j.total_files = snap.total_files;
        j.total_dirs = snap.total_dirs;
        j.avg_bps = snap.avg_bps;
        j.instant_bps = snap.avg_bps;
        j.channels = snap
            .channels
            .iter()
            .map(|c| {
                let ch_avg = ((c.bytes as u128 * 1000) / denom_ms as u128) as u64;
                (c.label.clone(), c.bytes, ch_avg, c.chunks)
            })
            .collect();
    } else {
        // Poll arrived faster than 200ms window: keep previous instant rates stable.
        j.total_files = snap.total_files;
        j.total_dirs = snap.total_dirs;
        j.avg_bps = snap.avg_bps;
    }
    None
}

fn set_job_state(state: &AppState, job_id: u64, next: TransferState) {
    let mut jobs = state.jobs.lock().unwrap();
    if let Some(j) = jobs.iter_mut().find(|j| j.id == job_id) {
        j.state = next;
    }
}

#[allow(clippy::too_many_arguments)]
fn run_transfer_job(
    state: &AppState,
    job_id: u64,
    direction: TransferDirection,
    cfg: AppConfig,
    sources: Vec<String>,
    dest: String,
    cancel: Arc<AtomicBool>,
    stats_slot: Arc<Mutex<Option<Arc<TransferStats>>>>,
    skipped_counter: Arc<AtomicU64>,
) -> Result<(), String> {
    let is_push = direction == TransferDirection::Push;
    let usb_mode = cfg.parsed_usb_mode();
    let storage_mode = cfg.parsed_storage_mode();
    let storage_type = if is_push {
        StorageType::Ssd
    } else {
        let resolved = storage_mode.resolve(Path::new(&dest));
        eprintln!(
            "PULL storage mode={} -> {resolved:?} (dest={dest})",
            storage_mode.as_str()
        );
        resolved
    };
    let checksum_mode = cfg.parsed_checksum();
    let overwrite = cfg.overwrite_existing;
    let mut channel_addrs = cfg.parsed_channels();
    let mut ctrl_addr = cfg.ctrl_addr.clone();

    if usb_mode == UsbMode::WinUsb {
        set_job_state(state, job_id, TransferState::Transferring);
        return winusb_adb::run_winusb_push_or_pull_with_stats(
            is_push,
            &channel_addrs,
            cfg.streams,
            cfg.usb_streams,
            cfg.daemon_port,
            &sources,
            &dest,
            storage_type,
            checksum_mode,
            &cfg.token,
            Some(stats_slot),
            Some(cancel),
            overwrite,
            Some(skipped_counter),
        );
    }

    let _usb_guard = if usb_mode == UsbMode::Rndis {
        let (guard, rndis_ip) =
            UsbModeGuard::enable_rndis(cfg.parsed_adb_port(), cfg.parsed_adb_device())?;
        let rndis_addr = format!("{rndis_ip}:{}", cfg.daemon_port);
        if ctrl_addr.is_empty() {
            ctrl_addr = rndis_addr.clone();
        }
        if !channel_addrs.iter().any(|a| a == &rndis_addr) {
            channel_addrs.insert(0, rndis_addr);
        }
        Some(guard)
    } else {
        None
    };

    if ctrl_addr.is_empty() {
        return Err("missing control address".into());
    }
    if channel_addrs.is_empty() {
        channel_addrs.push(ctrl_addr.clone());
    }

    let (mut ctrl, server_hello) =
        connect_control(&ctrl_addr, storage_type, checksum_mode, &cfg.token)
            .map_err(|e| format!("control connect failed: {e}"))?;
    let chans = connect_data_channels(&channel_addrs, cfg.streams, server_hello.session_id)
        .map_err(|e| format!("data connect failed: {e}"))?;
    let labels: Vec<_> = chans.iter().map(|c| c.label.clone()).collect();
    let stats = Arc::new(TransferStats::new(labels));
    *stats_slot.lock().unwrap() = Some(Arc::clone(&stats));

    let resume_map = if is_push {
        let paths: Vec<PathBuf> = sources.iter().map(PathBuf::from).collect();
        let map = if !overwrite && (server_hello.caps & CAP_RESUME) != 0 {
            let m = client_query_push_resume(&mut ctrl, &paths, &dest).unwrap_or_default();
            let skipped = m
                .values()
                .filter(|s| matches!(s, hybridfilexfer_core::resume::FileResumeState::Complete))
                .count() as u64;
            skipped_counter.fetch_add(skipped, Ordering::Relaxed);
            m
        } else {
            ResumeMap::new()
        };
        let req = encode_push_request(&dest).map_err(|e| e.to_string())?;
        write_ctrl_frame(&mut ctrl, ControlOp::RequestPush, &req).map_err(|e| e.to_string())?;
        let (op, payload) = read_ctrl_frame(&mut ctrl).map_err(|e| e.to_string())?;
        if op != ControlOp::TransferReady {
            return Err(format!(
                "server not ready: {op:?} {}",
                String::from_utf8_lossy(&payload)
            ));
        }
        map
    } else {
        let req = encode_pull_request(&sources).map_err(|e| e.to_string())?;
        write_ctrl_frame(&mut ctrl, ControlOp::RequestPull, &req).map_err(|e| e.to_string())?;
        client_await_pull_ready_with_opts(
            &mut ctrl,
            Path::new(&dest),
            overwrite,
            Some(&skipped_counter),
        )
        .map_err(|e| e.to_string())?;
        ResumeMap::new()
    };

    set_job_state(state, job_id, TransferState::Transferring);
    let res = if is_push {
        let paths: Vec<PathBuf> = sources.into_iter().map(PathBuf::from).collect();
        run_sender_with_resume(
            chans,
            paths,
            server_hello.checksum_mode,
            Arc::clone(&stats),
            Some(cancel),
            resume_map,
        )
    } else {
        run_receiver_cancellable(
            chans,
            PathBuf::from(dest),
            storage_type,
            Arc::clone(&stats),
            Some(cancel),
        )
    };

    if let Ok((ControlOp::TransferDone, done_payload)) = read_ctrl_frame(&mut ctrl) {
        if let Ok((_b, _ms, Some(err))) = decode_transfer_done(&done_payload) {
            return Err(format!("remote transfer error: {err}"));
        }
    }
    res.map_err(|e| e.to_string())
}

pub fn file_entries_to_json(entries: &[FileEntry]) -> String {
    let mut out = String::with_capacity(entries.len() * 64 + 2);
    out.push('[');
    for (i, e) in entries.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"name\":{},\"size\":{},\"mtime_ms\":{},\"is_dir\":{}}}",
            escape_str(&e.name),
            e.size,
            e.mtime_ms,
            if e.is_dir { "true" } else { "false" }
        );
    }
    out.push(']');
    out
}

pub fn server_hello_to_json(hello: &ServerHello, rtt_ms: u64) -> String {
    let storage = match hello.storage_type {
        StorageType::Ssd => "ssd",
        StorageType::Hdd => "hdd",
    };
    let checksum = match hello.checksum_mode {
        ChecksumMode::None => "none",
        ChecksumMode::Fast32 => "fast32",
    };
    let mut out = String::with_capacity(256);
    let _ = write!(
        out,
        "{{\"version\":{},\"caps\":{},\"storage_type\":{},\"checksum_mode\":{},\"root_dir\":{},\"rtt_ms\":{},\"ifaces\":[",
        hello.version,
        hello.caps,
        escape_str(storage),
        escape_str(checksum),
        escape_str(&hello.root_dir),
        rtt_ms
    );
    for (i, iface) in hello.ifaces.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "{{\"name\":{},\"ip\":{},\"port\":{}}}",
            escape_str(&iface.name),
            escape_str(&iface.ip.to_string()),
            iface.port
        );
    }
    out.push_str("]}");
    out
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as u64
}
