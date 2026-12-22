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
    // Keep Nagle enabled on bulk data channels; sender additionally uses MSG_MORE on Unix.
    let _ = stream.set_nodelay(false);
    set_keepalive(stream);
    set_socket_buffers(stream, buf_size);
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
    }
}

#[cfg(windows)]
fn set_keepalive(_stream: &TcpStream) {}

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
fn set_socket_buffers(_stream: &TcpStream, _buf_size: usize) {}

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
    stream.write_all(header)?;
    let mut buf = vec![0u8; len.min(1024 * 1024)];
    let mut cur = offset;
    let mut remaining = len;
    while remaining > 0 {
        let want = remaining.min(buf.len());
        read_at_all(file, cur, &mut buf[..want])?;
        stream.write_all(&buf[..want])?;
        cur += want as u64;
        remaining -= want;
    }
    Ok(())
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
    stream.write_all(header)?;
    if !payload.is_empty() {
        stream.write_all(payload)?;
    }
    Ok(())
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

#[cfg(not(unix))]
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
