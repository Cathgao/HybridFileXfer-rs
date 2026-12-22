use std::fs::File;
use std::io::{self, Write};
use std::net::TcpStream;

use crate::protocol::DATA_HEADER_SIZE;

pub const DEFAULT_SOCKET_BUF_BYTES: usize = 4 * 1024 * 1024;

pub fn tune_ctrl_socket(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    set_keepalive(stream);
}

pub fn tune_data_socket(stream: &TcpStream, buf_size: usize) {
    // On Unix, keep Nagle enabled (sender uses MSG_MORE). On Windows, disable Nagle to avoid
    // delayed-ACK stalls around frame headers since there is no MSG_MORE flag.
    let _ = stream.set_nodelay(cfg!(windows));
    set_keepalive(stream);
    set_socket_buffers(stream, buf_size);
}

/// Applies bounded read/write timeouts on data sockets so a silently dropped link
/// (e.g. WiFi toggled off without TCP RST) triggers failover instead of stalling forever.
pub fn configure_data_timeouts(stream: &TcpStream) {
    use std::time::Duration;
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_read_timeout(Some(Duration::from_secs(20)));
}

#[cfg(unix)]
fn set_keepalive(stream: &TcpStream) {
    use std::os::unix::io::AsRawFd;
    let fd = stream.as_raw_fd();
    let one: libc::c_int = 1;
    unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_KEEPALIVE,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            let idle: libc::c_int = 5;
            let intvl: libc::c_int = 2;
            let cnt: libc::c_int = 3;
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_KEEPIDLE,
                &idle as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_KEEPINTVL,
                &intvl as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                libc::TCP_KEEPCNT,
                &cnt as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }
}

#[cfg(windows)]
fn set_keepalive(stream: &TcpStream) {
    use std::os::windows::io::AsRawSocket;
    #[link(name = "ws2_32")]
    extern "system" {
        fn setsockopt(
            s: usize,
            level: i32,
            optname: i32,
            optval: *const u8,
            optlen: i32,
        ) -> i32;
    }
    const SOL_SOCKET: i32 = 0xFFFF;
    const SO_KEEPALIVE: i32 = 0x0008;
    let sock = stream.as_raw_socket() as usize;
    let one = 1i32.to_ne_bytes();
    unsafe {
        let _ = setsockopt(sock, SOL_SOCKET, SO_KEEPALIVE, one.as_ptr(), 4);
    }
}

#[cfg(unix)]
fn set_socket_buffers(stream: &TcpStream, buf_size: usize) {
    use std::os::unix::io::AsRawFd;
    let fd = stream.as_raw_fd();
    let val = buf_size.min(i32::MAX as usize) as libc::c_int;
    unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            &val as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            &val as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

#[cfg(windows)]
fn set_socket_buffers(stream: &TcpStream, buf_size: usize) {
    use std::os::windows::io::AsRawSocket;
    #[link(name = "ws2_32")]
    extern "system" {
        fn setsockopt(
            s: usize,
            level: i32,
            optname: i32,
            optval: *const u8,
            optlen: i32,
        ) -> i32;
    }
    const SOL_SOCKET: i32 = 0xFFFF;
    const SO_SNDBUF: i32 = 0x1001;
    const SO_RCVBUF: i32 = 0x1002;
    let sock = stream.as_raw_socket() as usize;
    let val = buf_size.min(i32::MAX as usize) as i32;
    let bytes = val.to_ne_bytes();
    unsafe {
        let _ = setsockopt(sock, SOL_SOCKET, SO_SNDBUF, bytes.as_ptr(), 4);
        let _ = setsockopt(sock, SOL_SOCKET, SO_RCVBUF, bytes.as_ptr(), 4);
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn fadvise_sequential(file: &File, offset: u64, len: u64) {
    use std::os::unix::io::AsRawFd;
    unsafe {
        libc::posix_fadvise(
            file.as_raw_fd(),
            offset as libc::off_t,
            len as libc::off_t,
            libc::POSIX_FADV_SEQUENTIAL,
        );
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub fn fadvise_sequential(_file: &File, _offset: u64, _len: u64) {}

#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn fadvise_dontneed(file: &File, offset: u64, len: u64) {
    use std::os::unix::io::AsRawFd;
    if len == 0 {
        return;
    }
    unsafe {
        libc::posix_fadvise(
            file.as_raw_fd(),
            offset as libc::off_t,
            len as libc::off_t,
            libc::POSIX_FADV_DONTNEED,
        );
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub fn fadvise_dontneed(_file: &File, _offset: u64, _len: u64) {}

/// Sends a fixed 24-byte frame header followed immediately by `len` bytes from `file[offset..]`
/// using `MSG_MORE` + `sendfile()` on Linux/Android (zero userspace file copy).
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn send_header_and_file_chunk(
    stream: &mut TcpStream,
    header: &[u8; DATA_HEADER_SIZE],
    file: &File,
    offset: u64,
    len: usize,
) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let sock_fd = stream.as_raw_fd();
    let file_fd = file.as_raw_fd();

    // Send header with MSG_MORE so kernel coalesces header + first sendfile page into one segment.
    let mut hdr_sent = 0usize;
    while hdr_sent < header.len() {
        let rc = unsafe {
            libc::send(
                sock_fd,
                header[hdr_sent..].as_ptr() as *const libc::c_void,
                header.len() - hdr_sent,
                libc::MSG_MORE,
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "failed to send frame header",
            ));
        }
        hdr_sent += rc as usize;
    }

    let mut off = offset as libc::off_t;
    let mut remaining = len;
    while remaining > 0 {
        let rc = unsafe { libc::sendfile(sock_fd, file_fd, &mut off, remaining) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "file shrunk during sendfile",
            ));
        }
        remaining -= rc as usize;
    }
    Ok(())
}

/// Fallback path for non-Linux targets (macOS/Windows) or when checksum computation requires reading data.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub fn send_header_and_file_chunk(
    stream: &mut TcpStream,
    header: &[u8; DATA_HEADER_SIZE],
    file: &File,
    offset: u64,
    len: usize,
) -> io::Result<()> {
    use std::cell::RefCell;
    const BUF_CAP: usize = 4 * 1024 * 1024;
    thread_local! {
        static TX_BUF: RefCell<Vec<u8>> = RefCell::new(Vec::new());
    }
    TX_BUF.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.len() < BUF_CAP {
            buf.resize(BUF_CAP, 0);
        }
        let mut cur = offset;
        let mut remaining = len;

        // Coalesce 24-byte header + first file slice into a single send() syscall.
        let first_want = remaining.min(BUF_CAP - DATA_HEADER_SIZE);
        buf[..DATA_HEADER_SIZE].copy_from_slice(header);
        if first_want > 0 {
            read_at_all(file, cur, &mut buf[DATA_HEADER_SIZE..DATA_HEADER_SIZE + first_want])?;
            cur += first_want as u64;
            remaining -= first_want;
        }
        stream.write_all(&buf[..DATA_HEADER_SIZE + first_want])?;

        while remaining > 0 {
            let want = remaining.min(BUF_CAP);
            read_at_all(file, cur, &mut buf[..want])?;
            stream.write_all(&buf[..want])?;
            cur += want as u64;
            remaining -= want;
        }
        Ok(())
    })
}

/// Sends a frame header followed by an in-memory payload slice using MSG_MORE when available.
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn send_header_and_slice(
    stream: &mut TcpStream,
    header: &[u8; DATA_HEADER_SIZE],
    payload: &[u8],
) -> io::Result<()> {
    use std::os::unix::io::AsRawFd;
    if payload.is_empty() {
        return stream.write_all(header);
    }
    let sock_fd = stream.as_raw_fd();
    let iov = [
        libc::iovec {
            iov_base: header.as_ptr() as *mut libc::c_void,
            iov_len: header.len(),
        },
        libc::iovec {
            iov_base: payload.as_ptr() as *mut libc::c_void,
            iov_len: payload.len(),
        },
    ];
    let total = header.len() + payload.len();
    let mut sent = 0usize;
    // Fast path: single writev() syscall for header + payload.
    while sent == 0 {
        let rc = unsafe { libc::writev(sock_fd, iov.as_ptr(), 2) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "writev returned 0",
            ));
        }
        sent = rc as usize;
    }
    if sent < header.len() {
        stream.write_all(&header[sent..])?;
        stream.write_all(payload)?;
    } else if sent < total {
        stream.write_all(&payload[sent - header.len()..])?;
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub fn send_header_and_slice(
    stream: &mut TcpStream,
    header: &[u8; DATA_HEADER_SIZE],
    payload: &[u8],
) -> io::Result<()> {
    if payload.is_empty() {
        return stream.write_all(header);
    }
    if payload.len() <= 256 * 1024 {
        let mut combined = Vec::with_capacity(DATA_HEADER_SIZE + payload.len());
        combined.extend_from_slice(header);
        combined.extend_from_slice(payload);
        return stream.write_all(&combined);
    }
    stream.write_all(header)?;
    stream.write_all(payload)
}

#[cfg(unix)]
pub fn read_at_all(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
pub fn read_at_all(file: &File, offset: u64, buf: &mut [u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut cur = 0usize;
    while cur < buf.len() {
        let n = file.seek_read(&mut buf[cur..], offset + cur as u64)?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "unexpected EOF in seek_read",
            ));
        }
        cur += n;
    }
    Ok(())
}

#[cfg(unix)]
pub fn write_at_all(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(windows)]
pub fn write_at_all(file: &File, offset: u64, buf: &[u8]) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut cur = 0usize;
    while cur < buf.len() {
        let n = file.seek_write(&buf[cur..], offset + cur as u64)?;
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

/// Sets file mtime directly on an already-open FD (avoids extra path lookup/Binder IPC).
#[cfg(unix)]
pub fn set_file_mtime_fd(file: &File, mtime_ms: i64) {
    use std::os::unix::io::AsRawFd;
    if mtime_ms <= 0 {
        return;
    }
    let sec = (mtime_ms / 1000) as libc::time_t;
    let nsec = ((mtime_ms % 1000) * 1_000_000) as libc::c_long;
    let times = [
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: sec,
            tv_nsec: nsec,
        },
    ];
    unsafe {
        libc::futimens(file.as_raw_fd(), times.as_ptr());
    }
}

#[cfg(windows)]
pub fn set_file_mtime_fd(file: &File, mtime_ms: i64) {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;
    #[repr(C)]
    struct FileTime {
        dw_low_date_time: u32,
        dw_high_date_time: u32,
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn SetFileTime(
            h_file: *mut c_void,
            creation: *const FileTime,
            last_access: *const FileTime,
            last_write: *const FileTime,
        ) -> i32;
    }
    if mtime_ms <= 0 {
        return;
    }
    const EPOCH_DIFF_100NS: u64 = 116_444_736_000_000_000;
    let ticks = (mtime_ms as u64).saturating_mul(10_000).saturating_add(EPOCH_DIFF_100NS);
    let ft = FileTime {
        dw_low_date_time: ticks as u32,
        dw_high_date_time: (ticks >> 32) as u32,
    };
    unsafe {
        let _ = SetFileTime(file.as_raw_handle() as *mut c_void, std::ptr::null(), std::ptr::null(), &ft);
    }
}

#[cfg(not(any(unix, windows)))]
pub fn set_file_mtime_fd(_file: &File, _mtime_ms: i64) {}

pub fn file_mtime_ms(meta: &std::fs::Metadata) -> i64 {
    meta.modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(unix)]
pub fn file_mode(meta: &std::fs::Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode()
}

#[cfg(not(unix))]
pub fn file_mode(_meta: &std::fs::Metadata) -> u32 {
    0o644
}
