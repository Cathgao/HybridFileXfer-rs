#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use hybridfilexfer_core::protocol::{
    put_str_u32, read_ctrl_frame, read_data_handshake, write_ctrl_frame, write_data_handshake,
    ChecksumMode, ClientHello, ControlOp, HandshakeStatus, ServerHello, StorageType, CAPS_DEFAULT,
    CAP_RESUME, DEFAULT_PORT, PROTOCOL_VERSION,
};
use hybridfilexfer_core::scheduler::ResumeMap;
use hybridfilexfer_core::session::{
    client_await_pull_ready, client_query_push_resume, decode_list_dir_resp, decode_transfer_done,
    encode_pull_request, encode_push_request,
};
use hybridfilexfer_core::stats::{format_bytes, format_speed, TransferStats};
use hybridfilexfer_core::sys_io::{tune_ctrl_socket, tune_data_socket, DEFAULT_SOCKET_BUF_BYTES};
use hybridfilexfer_core::transfer::{run_receiver, run_sender, run_sender_with_resume, DataChannel};

mod app;
mod json;
mod storage_detect;
mod web_gui;
mod winusb_adb;

fn print_usage() {
    println!(
        "hybridfilexfer-pc (HybridFileXfer-rs CLI & GUI)\n\
         Usage:\n\
         \thybridfilexfer-pc gui  [--listen 127.0.0.1:5742] [--no-open]\n\
         \thybridfilexfer-pc push [--ctrl ADDR:PORT] [--channels A,B] [--streams 2] [--usb-streams 4] [--usb-mode adb|winusb|rndis] [--device ID] [--adb-port PORT] [--storage auto|ssd|hdd] [--checksum none|fast32] [--token TOK] <SRC>... <REMOTE_DEST>\n\
         \thybridfilexfer-pc pull [--ctrl ADDR:PORT] [--channels A,B] [--streams 2] [--usb-streams 4] [--usb-mode adb|winusb|rndis] [--device ID] [--adb-port PORT] [--storage auto|ssd|hdd] [--checksum none|fast32] [--token TOK] <REMOTE_SRC>... <LOCAL_DEST>\n\
         \thybridfilexfer-pc ls   --ctrl ADDR:PORT [--token TOK] [REMOTE_DIR]\n\
         \thybridfilexfer-pc adb-forward [--port {DEFAULT_PORT}] [--device ID] [--adb-port PORT]\n\
         \thybridfilexfer-pc bench [--channels 2] [--size-mb 256] [--small-files 200] [--storage auto|ssd|hdd] [--checksum none|fast32]"
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UsbMode {
    Adb,
    WinUsb,
    Rndis,
}

pub(crate) fn parse_usb_mode(s: &str) -> Result<UsbMode, String> {
    match s.to_ascii_lowercase().as_str() {
        "adb" => Ok(UsbMode::Adb),
        "winusb" => Ok(UsbMode::WinUsb),
        "rndis" => Ok(UsbMode::Rndis),
        _ => Err(format!("invalid --usb-mode: {s} (expected adb, winusb, or rndis)")),
    }
}

pub(crate) fn adb_command(adb_port: Option<u16>, device: Option<&str>) -> Command {
    let mut cmd = Command::new("adb");
    if let Some(p) = adb_port {
        cmd.arg("-P").arg(p.to_string());
    }
    if let Some(dev) = device {
        cmd.arg("-s").arg(dev);
    }
    cmd
}

pub(crate) struct UsbModeGuard {
    adb_port: Option<u16>,
    device: Option<String>,
    original_functions: String,
    active: bool,
}

impl UsbModeGuard {
    pub(crate) fn enable_rndis(adb_port: Option<u16>, device: Option<&str>) -> Result<(Self, String), String> {
        let get_out = adb_command(adb_port, device)
            .args(["shell", "svc", "usb", "getFunctions"])
            .output()
            .map_err(|e| format!("failed to run adb: {e}"))?;
        if !get_out.status.success() {
            return Err(format!(
                "adb svc usb getFunctions failed: {}",
                String::from_utf8_lossy(&get_out.stderr).trim()
            ));
        }
        let original = String::from_utf8_lossy(&get_out.stdout).trim().to_string();

        let set_out = adb_command(adb_port, device)
            .args(["shell", "svc", "usb", "setFunctions", "rndis"])
            .output()
            .map_err(|e| format!("failed to switch to rndis: {e}"))?;
        if !set_out.status.success() {
            return Err(format!(
                "svc usb setFunctions rndis failed: {}",
                String::from_utf8_lossy(&set_out.stderr).trim()
            ));
        }

        let guard = Self {
            adb_port,
            device: device.map(|s| s.to_string()),
            original_functions: original,
            active: true,
        };

        let _ = adb_command(adb_port, device).arg("wait-for-device").status();

        // Poll up to ~8s for rndis0 IPv4 to come up.
        for _ in 0..16 {
            thread::sleep(Duration::from_millis(500));
            if let Ok(ip_out) = adb_command(adb_port, device)
                .args(["shell", "ip", "-4", "addr", "show", "rndis0"])
                .output()
            {
                let text = String::from_utf8_lossy(&ip_out.stdout);
                if let Some(ip) = extract_ipv4(&text) {
                    return Ok((guard, ip));
                }
            }
        }
        // `guard` drops here and restores original USB functions automatically.
        Err("timed out waiting for rndis0 IPv4 address (device may not support rndis via adb)".into())
    }

    fn restore(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let mut cmd = adb_command(self.adb_port, self.device.as_deref());
        cmd.args(["shell", "svc", "usb", "setFunctions"]);
        if !self.original_functions.is_empty() {
            cmd.arg(&self.original_functions);
        }
        match cmd.status() {
            Ok(s) if s.success() => {
                let shown = if self.original_functions.is_empty() {
                    "charging"
                } else {
                    self.original_functions.as_str()
                };
                eprintln!("restored USB functions to: {shown}");
            }
            _ => {
                eprintln!(
                    "warning: failed to restore USB functions (original: {})",
                    self.original_functions
                );
            }
        }
    }
}

impl Drop for UsbModeGuard {
    fn drop(&mut self) {
        self.restore();
    }
}

fn extract_ipv4(ip_addr_output: &str) -> Option<String> {
    for line in ip_addr_output.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("inet ") {
            if let Some(ip) = rest.split('/').next() {
                let ip = ip.trim();
                if !ip.is_empty() {
                    return Some(ip.to_string());
                }
            }
        }
    }
    None
}

#[allow(dead_code)]
pub(crate) fn parse_storage(s: &str) -> Result<StorageType, String> {
    match s.to_ascii_lowercase().as_str() {
        "ssd" | "nvme" | "ufs" => Ok(StorageType::Ssd),
        "hdd" => Ok(StorageType::Hdd),
        _ => Err(format!("invalid storage type: {s}")),
    }
}

pub(crate) fn parse_checksum(s: &str) -> Result<ChecksumMode, String> {
    match s.to_ascii_lowercase().as_str() {
        "none" | "off" => Ok(ChecksumMode::None),
        "fast32" | "on" => Ok(ChecksumMode::Fast32),
        _ => Err(format!("invalid checksum mode: {s}")),
    }
}

pub(crate) fn connect_control(
    ctrl_addr: &str,
    storage_type: StorageType,
    checksum_mode: ChecksumMode,
    token: &str,
) -> io::Result<(TcpStream, ServerHello)> {
    let mut ctrl = TcpStream::connect(ctrl_addr)?;
    tune_ctrl_socket(&ctrl);
    let hello = ClientHello {
        version: PROTOCOL_VERSION,
        caps: CAPS_DEFAULT,
        storage_type,
        checksum_mode,
        token: token.to_string(),
    };
    hello.write_to(&mut ctrl)?;
    let resp = ServerHello::read_from(&mut ctrl)?;
    if resp.status != HandshakeStatus::Ok {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("handshake failed: {:?} (server version {})", resp.status, resp.version),
        ));
    }
    Ok((ctrl, resp))
}

pub(crate) fn connect_data_channels(addrs: &[String], streams_per_channel: usize, session_id: u64) -> io::Result<Vec<DataChannel>> {
    let mut out = Vec::with_capacity(addrs.len() * streams_per_channel);
    let mut cid: u16 = 0;
    for (i, addr) in addrs.iter().enumerate() {
        for s_idx in 0..streams_per_channel {
            let mut s = TcpStream::connect(addr)?;
            tune_data_socket(&s, DEFAULT_SOCKET_BUF_BYTES);
            write_data_handshake(&mut s, session_id, cid)?;
            let mut ack = [0u8; 1];
            s.read_exact(&mut ack)?;
            if ack[0] != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    format!("data channel {addr} stream {s_idx} rejected (status={})", ack[0]),
                ));
            }
            let label = if streams_per_channel > 1 {
                format!("ch{i}s{s_idx}({addr})")
            } else {
                format!("ch{i}({addr})")
            };
            out.push(DataChannel { label, stream: s });
            cid += 1;
        }
    }
    Ok(out)
}

fn spawn_progress_reporter(stats: Arc<TransferStats>) -> (Arc<std::sync::atomic::AtomicBool>, thread::JoinHandle<()>) {
    use std::io::IsTerminal;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_c = Arc::clone(&stop);
    let is_tty = io::stderr().is_terminal();
    let handle = thread::spawn(move || {
        let mut printed = false;
        while !stop_c.load(std::sync::atomic::Ordering::Relaxed) {
            thread::sleep(Duration::from_millis(500));
            if stop_c.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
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

fn cmd_push_or_pull(is_push: bool, args: &[String]) -> Result<(), String> {
    let mut ctrl_addr = String::new();
    let mut channels_arg = String::new();
    let mut streams_per_channel = 2usize;
    let mut usb_streams = 4usize;
    let mut usb_mode = UsbMode::WinUsb;
    let mut device: Option<String> = None;
    let mut adb_port: Option<u16> = None;
    let mut daemon_port: u16 = DEFAULT_PORT;
    let mut storage_mode = storage_detect::StorageMode::Auto;
    let mut checksum_mode = ChecksumMode::None;
    let mut token = String::new();
    let mut positional = Vec::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--ctrl" | "-c" => {
                i += 1;
                ctrl_addr = args.get(i).ok_or("missing --ctrl value")?.clone();
            }
            "--channels" => {
                i += 1;
                channels_arg = args.get(i).ok_or("missing --channels value")?.clone();
            }
            "--streams" => {
                i += 1;
                streams_per_channel = args
                    .get(i)
                    .ok_or("missing --streams value")?
                    .parse::<usize>()
                    .map_err(|_| "invalid --streams value")?;
                if streams_per_channel == 0 || streams_per_channel > 16 {
                    return Err("--streams must be between 1 and 16".into());
                }
            }
            "--usb-streams" => {
                i += 1;
                usb_streams = args
                    .get(i)
                    .ok_or("missing --usb-streams value")?
                    .parse::<usize>()
                    .map_err(|_| "invalid --usb-streams value")?;
                if usb_streams == 0 || usb_streams > 16 {
                    return Err("--usb-streams must be between 1 and 16".into());
                }
            }
            "--usb-mode" => {
                i += 1;
                usb_mode = parse_usb_mode(args.get(i).ok_or("missing --usb-mode value")?)?;
            }
            "--device" | "-s" => {
                i += 1;
                device = Some(args.get(i).ok_or("missing --device value")?.clone());
            }
            "--adb-port" => {
                i += 1;
                adb_port = Some(
                    args.get(i)
                        .ok_or("missing --adb-port value")?
                        .parse::<u16>()
                        .map_err(|e| format!("invalid --adb-port: {e}"))?,
                );
            }
            "--port" | "-p" => {
                i += 1;
                daemon_port = args
                    .get(i)
                    .ok_or("missing --port value")?
                    .parse::<u16>()
                    .map_err(|e| format!("invalid --port: {e}"))?;
            }
            "--storage" => {
                i += 1;
                storage_mode =
                    storage_detect::StorageMode::parse(args.get(i).ok_or("missing --storage value")?)?;
            }
            "--checksum" => {
                i += 1;
                checksum_mode = parse_checksum(args.get(i).ok_or("missing --checksum value")?)?;
            }
            "--token" => {
                i += 1;
                token = args.get(i).ok_or("missing --token value")?.clone();
            }
            other => positional.push(other.to_string()),
        }
        i += 1;
    }

    if positional.len() < 2 {
        return Err("need at least one source path and one destination directory".into());
    }
    let dest = positional.pop().unwrap();
    let sources = positional;
    let storage_type = if is_push {
        StorageType::Ssd
    } else {
        let resolved = storage_mode.resolve(Path::new(&dest));
        eprintln!(
            "storage mode={} -> {resolved:?} (dest={dest})",
            storage_mode.as_str()
        );
        resolved
    };

    let mut channel_addrs: Vec<String> = if channels_arg.is_empty() {
        Vec::new()
    } else {
        channels_arg
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    };

    if usb_mode == UsbMode::WinUsb {
        return winusb_adb::run_winusb_push_or_pull(
            is_push,
            &channel_addrs,
            streams_per_channel,
            usb_streams,
            daemon_port,
            &sources,
            &dest,
            storage_type,
            checksum_mode,
            &token,
        );
    }

    // Optional (non-default) RNDIS USB tethering mode; automatically restores original USB mode on exit/error.
    let _usb_guard = if usb_mode == UsbMode::Rndis {
        eprintln!("enabling optional USB RNDIS tethering via adb...");
        let (guard, rndis_ip) = UsbModeGuard::enable_rndis(adb_port, device.as_deref())?;
        let rndis_addr = format!("{rndis_ip}:{daemon_port}");
        eprintln!("USB RNDIS ready at {rndis_addr} (will restore original USB mode on exit)");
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
        return Err("missing --ctrl ADDR:PORT".into());
    }
    if channel_addrs.is_empty() {
        channel_addrs.push(ctrl_addr.clone());
    }

    let (mut ctrl, server_hello) = connect_control(&ctrl_addr, storage_type, checksum_mode, &token)
        .map_err(|e| format!("control connect failed: {e}"))?;
    let chans = connect_data_channels(&channel_addrs, streams_per_channel, server_hello.session_id)
        .map_err(|e| format!("data connect failed: {e}"))?;
    let labels: Vec<_> = chans.iter().map(|c| c.label.clone()).collect();
    let stats = Arc::new(TransferStats::new(labels));

    let resume_map = if is_push {
        let paths: Vec<PathBuf> = sources.iter().map(PathBuf::from).collect();
        let map = if (server_hello.caps & CAP_RESUME) != 0 {
            client_query_push_resume(&mut ctrl, &paths, &dest).unwrap_or_default()
        } else {
            ResumeMap::new()
        };
        let req = encode_push_request(&dest).map_err(|e| e.to_string())?;
        write_ctrl_frame(&mut ctrl, ControlOp::RequestPush, &req).map_err(|e| e.to_string())?;
        let (op, payload) = read_ctrl_frame(&mut ctrl).map_err(|e| e.to_string())?;
        if op != ControlOp::TransferReady {
            return Err(format!("server not ready: {op:?} {}", String::from_utf8_lossy(&payload)));
        }
        map
    } else {
        let req = encode_pull_request(&sources).map_err(|e| e.to_string())?;
        write_ctrl_frame(&mut ctrl, ControlOp::RequestPull, &req).map_err(|e| e.to_string())?;
        client_await_pull_ready(&mut ctrl, Path::new(&dest)).map_err(|e| e.to_string())?;
        ResumeMap::new()
    };

    let (stop, reporter) = spawn_progress_reporter(Arc::clone(&stats));
    let res = if is_push {
        let paths: Vec<PathBuf> = sources.into_iter().map(PathBuf::from).collect();
        run_sender_with_resume(chans, paths, server_hello.checksum_mode, Arc::clone(&stats), None, resume_map)
    } else {
        run_receiver(chans, PathBuf::from(dest), storage_type, Arc::clone(&stats))
    };
    let final_snap = stats.snapshot();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = reporter.join();

    if let Ok((ControlOp::TransferDone, done_payload)) = read_ctrl_frame(&mut ctrl) {
        if let Ok((_b, _ms, Some(err))) = decode_transfer_done(&done_payload) {
            return Err(format!("remote transfer error: {err}"));
        }
    }
    res.map_err(|e| format!("transfer failed: {e}"))?;
    print_snapshot(if is_push { "PUSH done" } else { "PULL done" }, &final_snap);
    Ok(())
}

fn cmd_ls(args: &[String]) -> Result<(), String> {
    let mut ctrl_addr = String::new();
    let mut token = String::new();
    let mut remote_dir = String::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--ctrl" | "-c" => {
                i += 1;
                ctrl_addr = args.get(i).ok_or("missing --ctrl value")?.clone();
            }
            "--token" => {
                i += 1;
                token = args.get(i).ok_or("missing --token value")?.clone();
            }
            other => remote_dir = other.to_string(),
        }
        i += 1;
    }
    if ctrl_addr.is_empty() {
        return Err("missing --ctrl ADDR:PORT".into());
    }
    let (mut ctrl, _hello) = connect_control(&ctrl_addr, StorageType::Ssd, ChecksumMode::None, &token)
        .map_err(|e| format!("control connect failed: {e}"))?;
    let mut req = Vec::new();
    put_str_u32(&mut req, &remote_dir).map_err(|e| e.to_string())?;
    write_ctrl_frame(&mut ctrl, ControlOp::ListDir, &req).map_err(|e| e.to_string())?;
    let (op, payload) = read_ctrl_frame(&mut ctrl).map_err(|e| e.to_string())?;
    if op == ControlOp::Error {
        return Err(String::from_utf8_lossy(&payload).into_owned());
    }
    let entries = decode_list_dir_resp(&payload).map_err(|e| e.to_string())?;
    for e in entries {
        if e.is_dir {
            println!("DIR   {}/", e.name);
        } else {
            println!("FILE  {:>10}  {}", format_bytes(e.size), e.name);
        }
    }
    let _ = write_ctrl_frame(&mut ctrl, ControlOp::Shutdown, &[]);
    Ok(())
}

fn cmd_adb_forward(args: &[String]) -> Result<(), String> {
    let mut port = DEFAULT_PORT;
    let mut device: Option<String> = None;
    let mut adb_port: Option<u16> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--port" | "-p" => {
                i += 1;
                port = args
                    .get(i)
                    .ok_or("missing --port value")?
                    .parse::<u16>()
                    .map_err(|e| format!("invalid port: {e}"))?;
            }
            "--device" | "-s" => {
                i += 1;
                device = Some(args.get(i).ok_or("missing --device value")?.clone());
            }
            "--adb-port" => {
                i += 1;
                adb_port = Some(
                    args.get(i)
                        .ok_or("missing --adb-port value")?
                        .parse::<u16>()
                        .map_err(|e| format!("invalid --adb-port: {e}"))?,
                );
            }
            other => return Err(format!("unknown arg: {other}")),
        }
        i += 1;
    }
    let mut cmd = adb_command(adb_port, device.as_deref());
    let spec = format!("tcp:{port}");
    cmd.arg("forward").arg(&spec).arg(&spec);
    let status = cmd.status().map_err(|e| format!("failed to run adb: {e}"))?;
    if !status.success() {
        return Err(format!("adb forward exited with {status}"));
    }
    println!("adb forward OK: 127.0.0.1:{port} -> device:{port}");
    Ok(())
}

fn cmd_bench(args: &[String]) -> Result<(), String> {
    let mut num_channels = 2usize;
    let mut size_mb = 256usize;
    let mut small_files = 200usize;
    let mut storage_mode = storage_detect::StorageMode::Auto;
    let mut checksum_mode = ChecksumMode::None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--channels" => {
                i += 1;
                num_channels = args
                    .get(i)
                    .ok_or("missing --channels value")?
                    .parse()
                    .map_err(|_| "invalid --channels")?;
            }
            "--size-mb" => {
                i += 1;
                size_mb = args
                    .get(i)
                    .ok_or("missing --size-mb value")?
                    .parse()
                    .map_err(|_| "invalid --size-mb")?;
            }
            "--small-files" => {
                i += 1;
                small_files = args
                    .get(i)
                    .ok_or("missing --small-files value")?
                    .parse()
                    .map_err(|_| "invalid --small-files")?;
            }
            "--storage" => {
                i += 1;
                storage_mode =
                    storage_detect::StorageMode::parse(args.get(i).ok_or("missing --storage value")?)?;
            }
            "--checksum" => {
                i += 1;
                checksum_mode = parse_checksum(args.get(i).ok_or("missing --checksum value")?)?;
            }
            other => return Err(format!("unknown arg: {other}")),
        }
        i += 1;
    }

    let base = std::env::temp_dir().join(format!("hfx2-bench-{}", std::process::id()));
    let storage_type = storage_mode.resolve(&base);
    let src_dir = base.join("src");
    let dst_dir = base.join("dst");
    let _ = fs::remove_dir_all(&base);
    fs::create_dir_all(src_dir.join("small")).map_err(|e| e.to_string())?;
    fs::create_dir_all(&dst_dir).map_err(|e| e.to_string())?;

    // Generate deterministic test payload.
    let big_src = src_dir.join("big.bin");
    {
        let mut f = File::create(&big_src).map_err(|e| e.to_string())?;
        let mut block = vec![0u8; 1024 * 1024];
        for (idx, b) in block.iter_mut().enumerate() {
            *b = (idx.wrapping_mul(31) ^ 0xA5) as u8;
        }
        for m in 0..size_mb {
            block[0] = m as u8;
            f.write_all(&block).map_err(|e| e.to_string())?;
        }
    }
    let small_dir = src_dir.join("small");
    for k in 0..small_files {
        let mut f = File::create(small_dir.join(format!("f_{k:05}.dat"))).map_err(|e| e.to_string())?;
        let payload = vec![(k % 251) as u8; 4096 + (k % 8) * 1024];
        f.write_all(&payload).map_err(|e| e.to_string())?;
    }

    let listener = TcpListener::bind("127.0.0.1:0").map_err(|e| e.to_string())?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;

    let mut sender_chans = Vec::with_capacity(num_channels);
    let mut recv_chans = Vec::with_capacity(num_channels);
    for c in 0..num_channels {
        let mut client = TcpStream::connect(addr).map_err(|e| e.to_string())?;
        let (mut server, _) = listener.accept().map_err(|e| e.to_string())?;
        tune_data_socket(&client, DEFAULT_SOCKET_BUF_BYTES);
        tune_data_socket(&server, DEFAULT_SOCKET_BUF_BYTES);
        write_data_handshake(&mut client, 1, c as u16).map_err(|e| e.to_string())?;
        let (sid, cid) = read_data_handshake(&mut server).map_err(|e| e.to_string())?;
        assert_eq!((sid, cid), (1, c as u16));
        sender_chans.push(DataChannel {
            label: format!("tx{c}"),
            stream: client,
        });
        recv_chans.push(DataChannel {
            label: format!("rx{c}"),
            stream: server,
        });
    }

    let tx_stats = Arc::new(TransferStats::new(
        sender_chans.iter().map(|c| c.label.clone()).collect(),
    ));
    let rx_stats = Arc::new(TransferStats::new(
        recv_chans.iter().map(|c| c.label.clone()).collect(),
    ));

    let sources = vec![big_src.clone(), small_dir.clone()];
    let rx_dst = dst_dir.clone();
    let rx_stats_c = Arc::clone(&rx_stats);
    let t0 = Instant::now();
    let rx_handle = thread::spawn(move || run_receiver(recv_chans, rx_dst, storage_type, rx_stats_c));
    let tx_res = run_sender(sender_chans, sources, checksum_mode, Arc::clone(&tx_stats));
    let rx_res = rx_handle.join().unwrap();
    let wall = t0.elapsed();

    tx_res.map_err(|e| format!("bench tx failed: {e}"))?;
    rx_res.map_err(|e| format!("bench rx failed: {e}"))?;

    let tx_snap = tx_stats.snapshot();
    let rx_snap = rx_stats.snapshot();

    // Verify integrity of big file + sampled small files.
    verify_file_equal(&big_src, &dst_dir.join("big.bin"))?;
    for k in (0..small_files).step_by((small_files / 20).max(1)) {
        let name = format!("f_{k:05}.dat");
        verify_file_equal(&small_dir.join(&name), &dst_dir.join("small").join(&name))?;
    }

    let _ = fs::remove_dir_all(&base);
    println!(
        "BENCH OK ({num_channels}ch, storage={storage_type:?}, checksum={checksum_mode:?}, wall={:.2}s)",
        wall.as_secs_f64()
    );
    print_snapshot("  TX", &tx_snap);
    print_snapshot("  RX", &rx_snap);
    Ok(())
}

fn print_snapshot(title: &str, snap: &hybridfilexfer_core::TransferSnapshot) {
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

fn verify_file_equal(a: &Path, b: &Path) -> Result<(), String> {
    let mut fa = File::open(a).map_err(|e| format!("open {}: {e}", a.display()))?;
    let mut fb = File::open(b).map_err(|e| format!("open {}: {e}", b.display()))?;
    let mut ba = vec![0u8; 256 * 1024];
    let mut bb = vec![0u8; 256 * 1024];
    loop {
        let na = fa.read(&mut ba).map_err(|e| e.to_string())?;
        let nb = fb.read(&mut bb).map_err(|e| e.to_string())?;
        if na != nb || ba[..na] != bb[..nb] {
            return Err(format!("mismatch between {} and {}", a.display(), b.display()));
        }
        if na == 0 {
            return Ok(());
        }
    }
}

fn cmd_gui(args: &[String]) -> Result<(), String> {
    let mut listen = "127.0.0.1:5742".to_string();
    let mut open_browser = true;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--listen" | "-l" => {
                i += 1;
                listen = args.get(i).ok_or("missing --listen value")?.clone();
            }
            "--no-open" => {
                open_browser = false;
            }
            other => return Err(format!("unknown arg for gui: {other}")),
        }
        i += 1;
    }
    web_gui::run_web_gui(&listen, open_browser)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let res = if args.is_empty() {
        cmd_gui(&[])
    } else if matches!(args[0].as_str(), "--help" | "-h" | "help") {
        print_usage();
        return;
    } else {
        match args[0].as_str() {
            "gui" => cmd_gui(&args[1..]),
            "push" => cmd_push_or_pull(true, &args[1..]),
            "pull" => cmd_push_or_pull(false, &args[1..]),
            "ls" => cmd_ls(&args[1..]),
            "adb-forward" => cmd_adb_forward(&args[1..]),
            "bench" => cmd_bench(&args[1..]),
            other => Err(format!("unknown subcommand: {other}")),
        }
    };
    if let Err(e) = res {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_ipv4_parses_ip_addr_output() {
        let sample = "28: rndis0: <BROADCAST,MULTICAST,UP,LOWER_UP> mtu 1500\n    inet 10.37.194.112/24 brd 10.37.194.255 scope global rndis0\n";
        assert_eq!(extract_ipv4(sample).as_deref(), Some("10.37.194.112"));
        assert_eq!(extract_ipv4("no addr here"), None);
    }

    #[test]
    fn parse_usb_mode_defaults_and_rejects_unknown() {
        assert_eq!(parse_usb_mode("adb").unwrap(), UsbMode::Adb);
        assert_eq!(parse_usb_mode("winusb").unwrap(), UsbMode::WinUsb);
        assert_eq!(parse_usb_mode("RNDIS").unwrap(), UsbMode::Rndis);
        assert!(parse_usb_mode("ncm").is_err());
    }
}
