//! Zero-dependency embedded HTTP/1.1 API server serving the HybridFileXfer-rs Web GUI.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::app::{
    connect_and_ping, delete_local, file_entries_to_json, list_local_dir_resolved,
    list_local_roots, mkdir_local, probe_adb_devices, remote_delete, remote_delete_batch,
    remote_list_dir, remote_mkdir, run_adb_forward, server_hello_to_json, AppState,
    TransferDirection,
};
use crate::json::{self, escape_str};

const GUI_HTML: &str = include_str!("gui.html");
const MAX_HTTP_BODY: usize = 4 * 1024 * 1024;
const IDLE_SHUTDOWN_MS: u64 = 12_000;
const BEACON_GRACE_MS: u64 = 2_500;

struct Lifecycle {
    ever_connected: AtomicBool,
    last_ping_ms: AtomicU64,
    shutdown_requested_ms: AtomicU64, // 0 = not requested
}

impl Lifecycle {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            ever_connected: AtomicBool::new(false),
            last_ping_ms: AtomicU64::new(now_ms()),
            shutdown_requested_ms: AtomicU64::new(0),
        })
    }

    fn touch(&self) {
        self.ever_connected.store(true, Ordering::Relaxed);
        self.last_ping_ms.store(now_ms(), Ordering::Relaxed);
        // Any fresh request (e.g. F5 refresh) cancels a pending beacon shutdown.
        self.shutdown_requested_ms.store(0, Ordering::Relaxed);
    }

    fn request_shutdown(&self, immediate: bool) {
        if immediate {
            self.shutdown_requested_ms
                .store(now_ms().saturating_sub(BEACON_GRACE_MS + 1), Ordering::Relaxed);
        } else {
            self.shutdown_requested_ms.store(now_ms(), Ordering::Relaxed);
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as u64
}

pub fn run_web_gui(listen_addr: &str, open_browser: bool) -> Result<(), String> {
    let listener = match TcpListener::bind(listen_addr) {
        Ok(l) => l,
        Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
            // Single-instance behavior: if already running, just focus/open the browser URL.
            if open_browser {
                let url = format!("http://{listen_addr}/");
                let _ = try_open_browser(&url);
            }
            return Ok(());
        }
        Err(e) => {
            return Err(format!("failed to bind GUI server at {listen_addr}: {e}"));
        }
    };
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("failed to read local addr: {e}"))?;
    let url = format!("http://{local_addr}/");
    println!("HybridFileXfer-rs GUI running at {url}");
    println!("Press Ctrl+C to stop.");

    if open_browser {
        let _ = try_open_browser(&url);
    }

    let state = AppState::new();
    let life = Lifecycle::new();

    // Watchdog: cleanly exits once the browser tab is closed (beacon grace or heartbeat timeout)
    // as long as no transfer is actively running.
    {
        let life_w = Arc::clone(&life);
        let state_w = Arc::clone(&state);
        thread::Builder::new()
            .name("hfx-gui-watchdog".into())
            .spawn(move || loop {
                thread::sleep(Duration::from_millis(500));
                if !life_w.ever_connected.load(Ordering::Relaxed) {
                    continue;
                }
                let req_ms = life_w.shutdown_requested_ms.load(Ordering::Relaxed);
                let last_ms = life_w.last_ping_ms.load(Ordering::Relaxed);
                let now = now_ms();
                let beacon_expired = req_ms > 0 && now.saturating_sub(req_ms) >= BEACON_GRACE_MS;
                let heartbeat_expired = now.saturating_sub(last_ms) >= IDLE_SHUTDOWN_MS;
                if (beacon_expired || heartbeat_expired) && !state_w.has_active_transfer() {
                    std::process::exit(0);
                }
            })
            .ok();
    }

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let st = Arc::clone(&state);
                let lf = Arc::clone(&life);
                thread::spawn(move || {
                    let _ = handle_http(stream, st, lf);
                });
            }
            Err(e) => {
                eprintln!("gui accept error: {e}");
            }
        }
    }
    Ok(())
}

fn try_open_browser(url: &str) -> io::Result<()> {
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        Command::new("cmd")
            .args(["/c", "start", "", url])
            .creation_flags(CREATE_NO_WINDOW)
            .spawn()?;
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    {
        Command::new("open").arg(url).spawn()?;
        return Ok(());
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        Command::new("xdg-open").arg(url).spawn()?;
        Ok(())
    }
}

fn handle_http(stream: TcpStream, state: Arc<AppState>, life: Arc<Lifecycle>) -> io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;

    let mut request_line = String::new();
    if reader.read_line(&mut request_line)? == 0 {
        return Ok(());
    }
    let mut parts = request_line.trim_end().split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("/");
    let path = raw_target.split('?').next().unwrap_or("/");

    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse::<usize>().unwrap_or(0);
            }
        }
    }

    if content_length > MAX_HTTP_BODY {
        return send_json(&mut writer, 413, r#"{"ok":false,"error":"payload too large"}"#);
    }

    let mut body = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body)?;
    }
    let body_str = std::str::from_utf8(&body).unwrap_or("");

    if path != "/api/shutdown" {
        life.touch();
    }

    match (method, path) {
        ("GET", "/") | ("GET", "/index.html") => {
            send_response(&mut writer, 200, "OK", "text/html; charset=utf-8", GUI_HTML.as_bytes())
        }
        ("POST", "/api/shutdown") => {
            let immediate = json::parse(body_str)
                .ok()
                .and_then(|v| v.get_bool("immediate"))
                .unwrap_or(false);
            life.request_shutdown(immediate);
            let _ = send_json(&mut writer, 200, "{\"ok\":true}");
            if immediate {
                thread::spawn(|| {
                    thread::sleep(Duration::from_millis(120));
                    std::process::exit(0);
                });
            }
            Ok(())
        }
        ("GET", "/api/state") => {
            let payload = state.state_json();
            send_json(&mut writer, 200, &payload)
        }
        ("GET", "/api/config") => {
            let payload = state.config_snapshot().to_json();
            send_json(&mut writer, 200, &payload)
        }
        ("POST", "/api/config") => {
            let resp = match json::parse(body_str) {
                Ok(val) => match state.update_config(&val) {
                    Ok(cfg) => format!("{{\"ok\":true,\"config\":{}}}", cfg.to_json()),
                    Err(e) => err_json(&e),
                },
                Err(e) => err_json(&format!("invalid json: {e}")),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/connect") => {
            if !body_str.trim().is_empty() {
                if let Ok(val) = json::parse(body_str) {
                    let _ = state.update_config(&val);
                }
            }
            let cfg = state.config_snapshot();
            let resp = match connect_and_ping(&cfg) {
                Ok((hello, rtt_ms)) => {
                    let wifi_addrs: Vec<String> = hello
                        .ifaces
                        .iter()
                        .filter(|i| !i.ip.is_loopback() && i.ip.is_ipv4())
                        .map(|i| format!("{}:{}", i.ip, i.port))
                        .collect();
                    state.set_discovered_wifi(wifi_addrs);
                    if cfg.last_remote_dir.is_empty() && !hello.root_dir.is_empty() {
                        let mut guard = state.config.lock().unwrap();
                        guard.last_remote_dir = hello.root_dir.clone();
                        let _ = guard.save();
                    }
                    format!(
                        "{{\"ok\":true,\"server\":{}}}",
                        server_hello_to_json(&hello, rtt_ms)
                    )
                }
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("GET", "/api/local/roots") => {
            let roots = list_local_roots();
            let mut out = String::from("{\"ok\":true,\"roots\":[");
            for (i, r) in roots.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&escape_str(r));
            }
            out.push_str("]}");
            send_json(&mut writer, 200, &out)
        }
        ("POST", "/api/local/ls") => {
            let target = json::parse(body_str)
                .ok()
                .and_then(|v| v.get_str("path").map(|s| s.to_string()))
                .unwrap_or_default();
            let resp = match list_local_dir_resolved(&target) {
                Ok((resolved, parent, entries)) => {
                    {
                        let mut guard = state.config.lock().unwrap();
                        guard.last_local_dir = resolved.clone();
                        let _ = guard.save();
                    }
                    let detected_storage = match crate::storage_detect::detect_storage_type(Path::new(&resolved)) {
                        Some(hybridfilexfer_core::protocol::StorageType::Hdd) => "\"hdd\"",
                        Some(hybridfilexfer_core::protocol::StorageType::Ssd) => "\"ssd\"",
                        None => "null",
                    };
                    format!(
                        "{{\"ok\":true,\"path\":{},\"parent\":{},\"storage_detected\":{},\"entries\":{}}}",
                        escape_str(&resolved),
                        match parent {
                            Some(p) => escape_str(&p),
                            None => "null".into(),
                        },
                        detected_storage,
                        file_entries_to_json(&entries)
                    )
                }
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/local/mkdir") => {
            let resp = match json::parse(body_str) {
                Ok(v) => match v.get_str("path") {
                    Some(p) if !p.trim().is_empty() => match mkdir_local(p) {
                        Ok(()) => "{\"ok\":true}".into(),
                        Err(e) => err_json(&e),
                    },
                    _ => err_json("missing path"),
                },
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/local/delete") => {
            let resp = match json::parse(body_str) {
                Ok(v) => match v.get_str("path") {
                    Some(p) if !p.trim().is_empty() => match delete_local(p) {
                        Ok(()) => "{\"ok\":true}".into(),
                        Err(e) => err_json(&e),
                    },
                    _ => err_json("missing path"),
                },
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/remote/ls") => {
            if state.has_active_transfer() {
                return send_json(&mut writer, 200, &busy_err_json("传输正在进行中，请等待完成或取消后再操作远端文件"));
            }
            let target = json::parse(body_str)
                .ok()
                .and_then(|v| v.get_str("path").map(|s| s.to_string()))
                .unwrap_or_default();
            let cfg = state.config_snapshot();
            let resp = match remote_list_dir(&cfg, &target) {
                Ok((resolved, entries)) => {
                    {
                        let mut guard = state.config.lock().unwrap();
                        guard.last_remote_dir = resolved.clone();
                        let _ = guard.save();
                    }
                    format!(
                        "{{\"ok\":true,\"path\":{},\"entries\":{}}}",
                        escape_str(&resolved),
                        file_entries_to_json(&entries)
                    )
                }
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/remote/mkdir") => {
            if state.has_active_transfer() {
                return send_json(&mut writer, 200, &busy_err_json("传输正在进行中，请等待完成或取消后再操作远端文件"));
            }
            let cfg = state.config_snapshot();
            let resp = match json::parse(body_str) {
                Ok(v) => match v.get_str("path") {
                    Some(p) if !p.trim().is_empty() => match remote_mkdir(&cfg, p) {
                        Ok(true) => "{\"ok\":true}".into(),
                        Ok(false) => err_json("remote mkdir failed"),
                        Err(e) => err_json(&e),
                    },
                    _ => err_json("missing path"),
                },
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/remote/delete") => {
            if state.has_active_transfer() {
                return send_json(&mut writer, 200, &busy_err_json("传输正在进行中，请等待完成或取消后再操作远端文件"));
            }
            let cfg = state.config_snapshot();
            let resp = match json::parse(body_str) {
                Ok(v) => match v.get_str("path") {
                    Some(p) if !p.trim().is_empty() => match remote_delete(&cfg, p) {
                        Ok(true) => "{\"ok\":true}".into(),
                        Ok(false) => err_json("remote delete failed"),
                        Err(e) => err_json(&e),
                    },
                    _ => err_json("missing path"),
                },
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/remote/delete_batch") => {
            if state.has_active_transfer() {
                return send_json(&mut writer, 200, &busy_err_json("传输正在进行中，请等待完成或取消后再操作远端文件"));
            }
            let cfg = state.config_snapshot();
            let resp = match json::parse(body_str) {
                Ok(v) => {
                    let paths = v.get_string_vec("paths");
                    if paths.is_empty() {
                        err_json("missing paths")
                    } else {
                        match remote_delete_batch(&cfg, &paths) {
                            Ok(n) => format!("{{\"ok\":true,\"deleted\":{n}}}"),
                            Err(e) => err_json(&e),
                        }
                    }
                }
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/adb/devices") => {
            let cfg = state.config_snapshot();
            let devs = probe_adb_devices(cfg.parsed_adb_port());
            let mut out = String::from("{\"ok\":true,\"devices\":[");
            for (i, d) in devs.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&escape_str(d));
            }
            out.push_str("]}");
            send_json(&mut writer, 200, &out)
        }
        ("POST", "/api/adb/forward") => {
            if !body_str.trim().is_empty() {
                if let Ok(val) = json::parse(body_str) {
                    let _ = state.update_config(&val);
                }
            }
            let cfg = state.config_snapshot();
            let resp = match run_adb_forward(&cfg) {
                Ok(addr) => {
                    {
                        let mut guard = state.config.lock().unwrap();
                        guard.ctrl_addr = addr.clone();
                        let _ = guard.save();
                    }
                    format!("{{\"ok\":true,\"ctrl_addr\":{}}}", escape_str(&addr))
                }
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/transfer/start") => {
            let resp = match json::parse(body_str) {
                Ok(v) => {
                    let dir_str = v.get_str("direction").unwrap_or("");
                    let direction = match dir_str {
                        "push" => Some(TransferDirection::Push),
                        "pull" => Some(TransferDirection::Pull),
                        _ => None,
                    };
                    let sources = v.get_string_vec("sources");
                    let dest = v.get_str("dest").unwrap_or("").to_string();
                    let overwrite = v.get_bool("overwrite");
                    match direction {
                        Some(dir) => match state.start_transfer_with_opts(dir, sources, dest, overwrite) {
                            Ok(id) => format!("{{\"ok\":true,\"job_id\":{id}}}"),
                            Err(e) => err_json(&e),
                        },
                        None => err_json("invalid direction (expected push or pull)"),
                    }
                }
                Err(e) => err_json(&e),
            };
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/transfer/cancel") => {
            let job_id = json::parse(body_str).ok().and_then(|v| v.get_u64("job_id"));
            let cancelled = state.cancel_active(job_id);
            let resp = format!("{{\"ok\":true,\"cancelled\":{cancelled}}}");
            send_json(&mut writer, 200, &resp)
        }
        ("POST", "/api/transfer/clear") => {
            state.clear_history();
            send_json(&mut writer, 200, "{\"ok\":true}")
        }
        _ => send_response(&mut writer, 404, "Not Found", "text/plain; charset=utf-8", b"Not Found"),
    }
}

fn err_json(msg: &str) -> String {
    format!("{{\"ok\":false,\"error\":{}}}", escape_str(msg))
}

fn busy_err_json(msg: &str) -> String {
    format!("{{\"ok\":false,\"busy\":true,\"error\":{}}}", escape_str(msg))
}

fn send_json(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
    let reason = if status == 200 { "OK" } else { "Error" };
    send_response(
        stream,
        status,
        reason,
        "application/json; charset=utf-8",
        body.as_bytes(),
    )
}

fn send_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
) -> io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         X-Content-Type-Options: nosniff\r\n\
         Cache-Control: no-store\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    if !body.is_empty() {
        stream.write_all(body)?;
    }
    Ok(())
}
