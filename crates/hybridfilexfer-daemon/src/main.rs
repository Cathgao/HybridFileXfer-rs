use std::collections::HashMap;
use std::io::{self, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use hybridfilexfer_core::protocol::{
    read_data_handshake, ChecksumMode, ClientHello, HandshakeStatus, LinkType, NetIfaceInfo,
    ServerHello, StorageType, CAPS_DEFAULT, CTRL_MAGIC, DATA_MAGIC, DEFAULT_PORT, PROTOCOL_VERSION,
};
use hybridfilexfer_core::session::serve_session_with_caps;
use hybridfilexfer_core::sys_io::{tune_ctrl_socket, tune_data_socket, DEFAULT_SOCKET_BUF_BYTES};
use hybridfilexfer_core::transfer::DataChannel;

struct DaemonConfig {
    listen: String,
    root_dir: PathBuf,
    storage_type: StorageType,
    checksum_mode: ChecksumMode,
    token: String,
}

type SessionMap = Arc<Mutex<HashMap<u64, Arc<Mutex<Option<Vec<DataChannel>>>>>>>;

static SESSION_SEQ: AtomicU64 = AtomicU64::new(1);

/// Discovers the device's primary non-loopback LAN/WiFi IPv4 without sending any packet.
fn detect_lan_ipv4() -> Option<std::net::IpAddr> {
    for probe in ["192.168.31.1:53", "192.168.1.1:53", "10.0.0.1:53", "8.8.8.8:53"] {
        if let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0") {
            if sock.connect(probe).is_ok() {
                if let Ok(addr) = sock.local_addr() {
                    let ip = addr.ip();
                    if ip.is_ipv4() && !ip.is_loopback() && !ip.is_unspecified() {
                        return Some(ip);
                    }
                }
            }
        }
    }
    None
}

fn next_session_id() -> u64 {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let seq = SESSION_SEQ.fetch_add(1, Ordering::Relaxed);
    ts ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

fn parse_args() -> Result<DaemonConfig, String> {
    let mut listen = format!("0.0.0.0:{DEFAULT_PORT}");
    let mut root_dir = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
    let mut storage_type = StorageType::Ssd;
    let mut checksum_mode = ChecksumMode::None;
    let mut token = String::new();

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--listen" | "-l" => {
                listen = args.next().ok_or("missing value for --listen")?;
            }
            "--root" | "-r" => {
                root_dir = PathBuf::from(args.next().ok_or("missing value for --root")?);
            }
            "--storage" => {
                let v = args.next().ok_or("missing value for --storage")?;
                storage_type = match v.to_ascii_lowercase().as_str() {
                    "ssd" | "nvme" | "ufs" => StorageType::Ssd,
                    "hdd" => StorageType::Hdd,
                    _ => return Err(format!("invalid storage type: {v}")),
                };
            }
            "--checksum" => {
                let v = args.next().ok_or("missing value for --checksum")?;
                checksum_mode = match v.to_ascii_lowercase().as_str() {
                    "none" | "off" => ChecksumMode::None,
                    "fast32" | "on" => ChecksumMode::Fast32,
                    _ => return Err(format!("invalid checksum mode: {v}")),
                };
            }
            "--token" => {
                token = args.next().ok_or("missing value for --token")?;
            }
            "--help" | "-h" => {
                println!(
                    "hybridfilexfer-daemon (HFX2)\n\
                     Usage: hybridfilexfer-daemon [OPTIONS]\n\
                     \t-l, --listen <ADDR:PORT>   Listen address (default: 0.0.0.0:{DEFAULT_PORT})\n\
                     \t-r, --root <DIR>           Default root directory\n\
                     \t    --storage <ssd|hdd>    Storage mode (default: ssd)\n\
                     \t    --checksum <none|fast32> Checksum mode (default: none)\n\
                     \t    --token <TOKEN>        Optional pairing token"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    Ok(DaemonConfig {
        listen,
        root_dir,
        storage_type,
        checksum_mode,
        token,
    })
}

fn handle_conn(mut stream: TcpStream, cfg: Arc<DaemonConfig>, sessions: SessionMap) -> io::Result<()> {
    let mut magic = [0u8; 4];
    let n = stream.peek(&mut magic)?;
    if n < 4 {
        stream.read_exact_peek_fallback(&mut magic)?;
    }

    if &magic == DATA_MAGIC {
        tune_data_socket(&stream, DEFAULT_SOCKET_BUF_BYTES);
        let (session_id, channel_id) = read_data_handshake(&mut stream)?;
        let slot = sessions.lock().unwrap().get(&session_id).cloned();
        let Some(slot) = slot else {
            let _ = stream.write_all(&[1]); // unknown session
            return Ok(());
        };
        let label = format!("ch{channel_id}");
        let mut guard = slot.lock().unwrap();
        if let Some(vec) = guard.as_mut() {
            stream.write_all(&[0])?;
            vec.push(DataChannel { label, stream });
        } else {
            let _ = stream.write_all(&[2]); // transfer already started
        }
        return Ok(());
    }

    if &magic != CTRL_MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "unknown protocol magic"));
    }

    tune_ctrl_socket(&stream);
    let hello = ClientHello::read_from(&mut stream)?;
    let port = stream.local_addr().map(|a| a.port()).unwrap_or(DEFAULT_PORT);
    let local_ip = stream.local_addr().map(|a| a.ip()).ok();

    if hello.version != PROTOCOL_VERSION {
        let resp = ServerHello {
            status: HandshakeStatus::VersionMismatch,
            version: PROTOCOL_VERSION,
            caps: 0,
            storage_type: cfg.storage_type,
            checksum_mode: cfg.checksum_mode,
            session_id: 0,
            root_dir: String::new(),
            ifaces: vec![],
        };
        resp.write_to(&mut stream)?;
        return Ok(());
    }

    if !cfg.token.is_empty() && hello.token != cfg.token {
        let resp = ServerHello {
            status: HandshakeStatus::AuthFailed,
            version: PROTOCOL_VERSION,
            caps: 0,
            storage_type: cfg.storage_type,
            checksum_mode: cfg.checksum_mode,
            session_id: 0,
            root_dir: String::new(),
            ifaces: vec![],
        };
        resp.write_to(&mut stream)?;
        return Ok(());
    }

    let session_id = next_session_id();
    let negotiated_caps = hello.caps & CAPS_DEFAULT;
    let negotiated_checksum = if hello.checksum_mode == ChecksumMode::Fast32
        || cfg.checksum_mode == ChecksumMode::Fast32
    {
        ChecksumMode::Fast32
    } else {
        ChecksumMode::None
    };

    let mut ifaces = Vec::new();
    if let Some(ip) = detect_lan_ipv4() {
        ifaces.push(NetIfaceInfo {
            name: "wifi".into(),
            ip,
            link_type: LinkType::Wifi,
            port,
        });
    }
    if let Some(ip) = local_ip {
        if !ifaces.iter().any(|i| i.ip == ip) {
            let link_type = if ip.is_loopback() {
                LinkType::Loopback
            } else {
                LinkType::Unknown
            };
            ifaces.push(NetIfaceInfo {
                name: "ctrl".into(),
                ip,
                link_type,
                port,
            });
        }
    }

    let slot = Arc::new(Mutex::new(Some(Vec::new())));
    sessions.lock().unwrap().insert(session_id, Arc::clone(&slot));

    let resp = ServerHello {
        status: HandshakeStatus::Ok,
        version: PROTOCOL_VERSION,
        caps: negotiated_caps,
        storage_type: cfg.storage_type,
        checksum_mode: negotiated_checksum,
        session_id,
        root_dir: cfg.root_dir.to_string_lossy().into_owned(),
        ifaces,
    };
    resp.write_to(&mut stream)?;

    // Handshake stays open; wait for control commands. When RequestPush/RequestPull arrives,
    // wait briefly if needed and steal registered data channels cleanly.
    let res = serve_session_with_pool(
        &mut stream,
        &slot,
        &cfg.root_dir,
        cfg.storage_type,
        negotiated_checksum,
        negotiated_caps,
    );
    sessions.lock().unwrap().remove(&session_id);
    res
}

fn serve_session_with_pool(
    ctrl: &mut TcpStream,
    slot: &Arc<Mutex<Option<Vec<DataChannel>>>>,
    root_dir: &PathBuf,
    storage_type: StorageType,
    checksum_mode: ChecksumMode,
    negotiated_caps: u32,
) -> io::Result<()> {
    // Wrap control loop so data channels can arrive asynchronously right before RequestPush/Pull.
    loop {
        let mut op_peek = [0u8; 1];
        if ctrl.peek(&mut op_peek)? == 0 {
            return Ok(());
        }
        let op = op_peek[0];
        if op == hybridfilexfer_core::ControlOp::RequestPush as u8
            || op == hybridfilexfer_core::ControlOp::RequestPull as u8
        {
            let mut chans = slot.lock().unwrap().take();
            let res = serve_session_with_caps(
                ctrl,
                &mut chans,
                root_dir,
                storage_type,
                checksum_mode,
                negotiated_caps,
            );
            return res;
        }
        // Handle Ping / ListDir / Mkdir / Delete / ResumeQuery / Shutdown directly here.
        let (ctrl_op, payload) = hybridfilexfer_core::protocol::read_ctrl_frame(ctrl)?;
        match ctrl_op {
            hybridfilexfer_core::ControlOp::ResumeQuery => {
                let (dest_dir, candidates) =
                    hybridfilexfer_core::resume::decode_resume_query(&payload)?;
                let target = if dest_dir.is_empty() {
                    root_dir.clone()
                } else {
                    PathBuf::from(dest_dir)
                };
                let states =
                    hybridfilexfer_core::resume::inspect_resume_states(&target, &candidates);
                let resp = hybridfilexfer_core::resume::encode_resume_resp(&states)?;
                hybridfilexfer_core::protocol::write_ctrl_frame(
                    ctrl,
                    hybridfilexfer_core::ControlOp::ResumeResp,
                    &resp,
                )?;
            }
            hybridfilexfer_core::ControlOp::Ping => {
                hybridfilexfer_core::protocol::write_ctrl_frame(ctrl, hybridfilexfer_core::ControlOp::Pong, &payload)?;
            }
            hybridfilexfer_core::ControlOp::ListDir => {
                let mut cur = 0usize;
                let req = hybridfilexfer_core::protocol::get_str_u32(&payload, &mut cur)?;
                let target = if req.is_empty() {
                    root_dir.clone()
                } else {
                    PathBuf::from(req)
                };
                match hybridfilexfer_core::session::list_local_dir(&target) {
                    Ok(list) => {
                        let resp = hybridfilexfer_core::session::encode_list_dir_resp(&list)?;
                        hybridfilexfer_core::protocol::write_ctrl_frame(
                            ctrl,
                            hybridfilexfer_core::ControlOp::ListDirResp,
                            &resp,
                        )?;
                    }
                    Err(e) => {
                        hybridfilexfer_core::protocol::write_ctrl_frame(
                            ctrl,
                            hybridfilexfer_core::ControlOp::Error,
                            e.to_string().as_bytes(),
                        )?;
                    }
                }
            }
            hybridfilexfer_core::ControlOp::Mkdir => {
                let mut cur = 0usize;
                let req = hybridfilexfer_core::protocol::get_str_u32(&payload, &mut cur)?;
                let ok = std::fs::create_dir_all(&req).is_ok();
                hybridfilexfer_core::protocol::write_ctrl_frame(
                    ctrl,
                    hybridfilexfer_core::ControlOp::BoolResp,
                    &[u8::from(ok)],
                )?;
            }
            hybridfilexfer_core::ControlOp::Delete => {
                let mut cur = 0usize;
                let req = hybridfilexfer_core::protocol::get_str_u32(&payload, &mut cur)?;
                let p = std::path::Path::new(&req);
                let ok = if p.is_dir() {
                    std::fs::remove_dir_all(p).is_ok()
                } else {
                    std::fs::remove_file(p).is_ok()
                };
                hybridfilexfer_core::protocol::write_ctrl_frame(
                    ctrl,
                    hybridfilexfer_core::ControlOp::BoolResp,
                    &[u8::from(ok)],
                )?;
            }
            hybridfilexfer_core::ControlOp::Shutdown => return Ok(()),
            other => {
                let msg = format!("unexpected control op: {other:?}");
                hybridfilexfer_core::protocol::write_ctrl_frame(
                    ctrl,
                    hybridfilexfer_core::ControlOp::Error,
                    msg.as_bytes(),
                )?;
            }
        }
    }
}

trait PeekFallback {
    fn read_exact_peek_fallback(&mut self, buf: &mut [u8]) -> io::Result<()>;
}

impl PeekFallback for TcpStream {
    fn read_exact_peek_fallback(&mut self, buf: &mut [u8]) -> io::Result<()> {
        for _ in 0..50 {
            let n = self.peek(buf)?;
            if n >= buf.len() {
                return Ok(());
            }
            thread::sleep(std::time::Duration::from_millis(2));
        }
        Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "incomplete magic header",
        ))
    }
}

fn main() {
    let cfg = match parse_args() {
        Ok(c) => Arc::new(c),
        Err(e) => {
            eprintln!("error: {e}");
            std::process::exit(2);
        }
    };
    let listener = match TcpListener::bind(&cfg.listen) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("failed to bind {}: {e}", cfg.listen);
            std::process::exit(1);
        }
    };
    eprintln!(
        "hybridfilexfer-daemon listening on {} (root={}, storage={:?}, checksum={:?})",
        cfg.listen,
        cfg.root_dir.display(),
        cfg.storage_type,
        cfg.checksum_mode
    );

    let sessions: SessionMap = Arc::new(Mutex::new(HashMap::new()));
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let c = Arc::clone(&cfg);
                let s = Arc::clone(&sessions);
                thread::spawn(move || {
                    if let Err(e) = handle_conn(stream, c, s) {
                        eprintln!("connection error: {e}");
                    }
                });
            }
            Err(e) => {
                eprintln!("accept error: {e}");
            }
        }
    }
}
