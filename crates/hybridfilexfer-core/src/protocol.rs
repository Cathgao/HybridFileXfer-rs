use std::io::{self, Read, Write};
use std::net::IpAddr;

pub const CTRL_MAGIC: &[u8; 4] = b"HFX2";
pub const DATA_MAGIC: &[u8; 4] = b"HFXD";
pub const PROTOCOL_VERSION: u16 = 1;
pub const DEFAULT_PORT: u16 = 5741;
pub const DATA_HEADER_SIZE: usize = 24;

pub const CAP_SENDFILE: u32 = 1 << 0;
pub const CAP_SMALL_PACK: u32 = 1 << 1;
pub const CAP_CHECKSUM: u32 = 1 << 2;
pub const CAP_RESUME: u32 = 1 << 3;
pub const CAPS_DEFAULT: u32 = CAP_SENDFILE | CAP_SMALL_PACK | CAP_CHECKSUM | CAP_RESUME;

pub const FLAG_LAST_CHUNK: u8 = 1 << 0;
pub const FLAG_HAS_CHECKSUM: u8 = 1 << 1;

pub const MAX_CTRL_PAYLOAD: u32 = 64 * 1024 * 1024;
pub const MAX_DATA_PAYLOAD: u32 = 64 * 1024 * 1024;

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageType {
    Ssd = 0,
    Hdd = 1,
}

impl StorageType {
    pub fn from_u8(v: u8) -> io::Result<Self> {
        match v {
            0 => Ok(Self::Ssd),
            1 => Ok(Self::Hdd),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown storage type: {v}"),
            )),
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumMode {
    None = 0,
    Fast32 = 1,
}

impl ChecksumMode {
    pub fn from_u8(v: u8) -> io::Result<Self> {
        match v {
            0 => Ok(Self::None),
            1 => Ok(Self::Fast32),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown checksum mode: {v}"),
            )),
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkType {
    Unknown = 0,
    UsbAdb = 1,
    UsbTether = 2,
    Wifi = 3,
    Ethernet = 4,
    Loopback = 5,
}

impl LinkType {
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::UsbAdb,
            2 => Self::UsbTether,
            3 => Self::Wifi,
            4 => Self::Ethernet,
            5 => Self::Loopback,
            _ => Self::Unknown,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandshakeStatus {
    Ok = 0,
    VersionMismatch = 1,
    AuthFailed = 2,
    Busy = 3,
}

impl HandshakeStatus {
    pub fn from_u8(v: u8) -> io::Result<Self> {
        match v {
            0 => Ok(Self::Ok),
            1 => Ok(Self::VersionMismatch),
            2 => Ok(Self::AuthFailed),
            3 => Ok(Self::Busy),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown handshake status: {v}"),
            )),
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlOp {
    Ping = 0x01,
    Pong = 0x02,
    ListDir = 0x03,
    ListDirResp = 0x04,
    Mkdir = 0x05,
    BoolResp = 0x06,
    Delete = 0x07,
    RequestPush = 0x10,
    RequestPull = 0x11,
    TransferReady = 0x12,
    TransferDone = 0x13,
    ResumeQuery = 0x14,
    ResumeResp = 0x15,
    Error = 0x7F,
    Shutdown = 0xFF,
}

impl ControlOp {
    pub fn from_u8(v: u8) -> io::Result<Self> {
        match v {
            0x01 => Ok(Self::Ping),
            0x02 => Ok(Self::Pong),
            0x03 => Ok(Self::ListDir),
            0x04 => Ok(Self::ListDirResp),
            0x05 => Ok(Self::Mkdir),
            0x06 => Ok(Self::BoolResp),
            0x07 => Ok(Self::Delete),
            0x10 => Ok(Self::RequestPush),
            0x11 => Ok(Self::RequestPull),
            0x12 => Ok(Self::TransferReady),
            0x13 => Ok(Self::TransferDone),
            0x14 => Ok(Self::ResumeQuery),
            0x15 => Ok(Self::ResumeResp),
            0x7F => Ok(Self::Error),
            0xFF => Ok(Self::Shutdown),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown control op: 0x{v:02x}"),
            )),
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameType {
    FileMeta = 1,
    DataChunk = 2,
    DirBatch = 3,
    SmallPack = 4,
    EndOfStream = 5,
    Error = 6,
}

impl FrameType {
    pub fn from_u8(v: u8) -> io::Result<Self> {
        match v {
            1 => Ok(Self::FileMeta),
            2 => Ok(Self::DataChunk),
            3 => Ok(Self::DirBatch),
            4 => Ok(Self::SmallPack),
            5 => Ok(Self::EndOfStream),
            6 => Ok(Self::Error),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown frame type: {v}"),
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct NetIfaceInfo {
    pub name: String,
    pub ip: IpAddr,
    pub link_type: LinkType,
    pub port: u16,
}

#[derive(Debug, Clone)]
pub struct ClientHello {
    pub version: u16,
    pub caps: u32,
    pub storage_type: StorageType,
    pub checksum_mode: ChecksumMode,
    pub token: String,
}

impl ClientHello {
    pub fn write_to<W: Write>(&self, w: &mut W) -> io::Result<()> {
        let token_bytes = self.token.as_bytes();
        let token_len = u16::try_from(token_bytes.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "token too long"))?;
        let mut buf = Vec::with_capacity(14 + token_bytes.len());
        buf.extend_from_slice(CTRL_MAGIC);
        buf.extend_from_slice(&self.version.to_le_bytes());
        buf.extend_from_slice(&self.caps.to_le_bytes());
        buf.push(self.storage_type as u8);
        buf.push(self.checksum_mode as u8);
        buf.extend_from_slice(&token_len.to_le_bytes());
        buf.extend_from_slice(token_bytes);
        w.write_all(&buf)
    }

    pub fn read_from<R: Read>(r: &mut R) -> io::Result<Self> {
        let mut hdr = [0u8; 14];
        r.read_exact(&mut hdr)?;
        if &hdr[0..4] != CTRL_MAGIC {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "bad HFX2 magic"));
        }
        let version = u16::from_le_bytes([hdr[4], hdr[5]]);
        let caps = u32::from_le_bytes([hdr[6], hdr[7], hdr[8], hdr[9]]);
        let storage_type = StorageType::from_u8(hdr[10])?;
        let checksum_mode = ChecksumMode::from_u8(hdr[11])?;
        let token_len = u16::from_le_bytes([hdr[12], hdr[13]]) as usize;
        let mut token_bytes = vec![0u8; token_len];
        if token_len > 0 {
            r.read_exact(&mut token_bytes)?;
        }
        let token = String::from_utf8(token_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid token utf8"))?;
        Ok(Self {
            version,
            caps,
            storage_type,
            checksum_mode,
            token,
        })
    }
}

#[derive(Debug, Clone)]
pub struct ServerHello {
    pub status: HandshakeStatus,
    pub version: u16,
    pub caps: u32,
    pub storage_type: StorageType,
    pub checksum_mode: ChecksumMode,
    pub session_id: u64,
    pub root_dir: String,
    pub ifaces: Vec<NetIfaceInfo>,
}

impl ServerHello {
    pub fn write_to<W: Write>(&self, w: &mut W) -> io::Result<()> {
        let mut buf = Vec::with_capacity(64 + self.root_dir.len());
        buf.extend_from_slice(CTRL_MAGIC);
        buf.push(self.status as u8);
        buf.extend_from_slice(&self.version.to_le_bytes());
        buf.extend_from_slice(&self.caps.to_le_bytes());
        buf.push(self.storage_type as u8);
        buf.push(self.checksum_mode as u8);
        buf.extend_from_slice(&self.session_id.to_le_bytes());
        put_str_u32(&mut buf, &self.root_dir)?;
        let count = u16::try_from(self.ifaces.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many ifaces"))?;
        buf.extend_from_slice(&count.to_le_bytes());
        for iface in &self.ifaces {
            put_str_u16(&mut buf, &iface.name)?;
            match iface.ip {
                IpAddr::V4(v4) => {
                    buf.push(4);
                    buf.extend_from_slice(&v4.octets());
                }
                IpAddr::V6(v6) => {
                    buf.push(16);
                    buf.extend_from_slice(&v6.octets());
                }
            }
            buf.push(iface.link_type as u8);
            buf.extend_from_slice(&iface.port.to_le_bytes());
        }
        w.write_all(&buf)
    }

    pub fn read_from<R: Read>(r: &mut R) -> io::Result<Self> {
        let mut hdr = [0u8; 21];
        r.read_exact(&mut hdr)?;
        if &hdr[0..4] != CTRL_MAGIC {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "bad HFX2 magic"));
        }
        let status = HandshakeStatus::from_u8(hdr[4])?;
        let version = u16::from_le_bytes([hdr[5], hdr[6]]);
        let caps = u32::from_le_bytes([hdr[7], hdr[8], hdr[9], hdr[10]]);
        let storage_type = StorageType::from_u8(hdr[11])?;
        let checksum_mode = ChecksumMode::from_u8(hdr[12])?;
        let session_id = u64::from_le_bytes([
            hdr[13], hdr[14], hdr[15], hdr[16], hdr[17], hdr[18], hdr[19], hdr[20],
        ]);
        let root_dir = read_str_u32(r)?;
        let count = read_u16(r)? as usize;
        let mut ifaces = Vec::with_capacity(count);
        for _ in 0..count {
            let name = read_str_u16(r)?;
            let ip_len = read_u8(r)?;
            let ip = match ip_len {
                4 => {
                    let mut oct = [0u8; 4];
                    r.read_exact(&mut oct)?;
                    IpAddr::from(oct)
                }
                16 => {
                    let mut oct = [0u8; 16];
                    r.read_exact(&mut oct)?;
                    IpAddr::from(oct)
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("invalid ip len: {ip_len}"),
                    ));
                }
            };
            let link_type = LinkType::from_u8(read_u8(r)?);
            let port = read_u16(r)?;
            ifaces.push(NetIfaceInfo {
                name,
                ip,
                link_type,
                port,
            });
        }
        Ok(Self {
            status,
            version,
            caps,
            storage_type,
            checksum_mode,
            session_id,
            root_dir,
            ifaces,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataFrameHeader {
    pub frame_type: FrameType,
    pub flags: u8,
    pub hdr_ext_len: u16,
    pub file_id: u32,
    pub offset: u64,
    pub payload_len: u32,
    pub checksum: u32,
}

impl DataFrameHeader {
    pub fn new(
        frame_type: FrameType,
        flags: u8,
        file_id: u32,
        offset: u64,
        payload_len: u32,
        checksum: u32,
    ) -> Self {
        Self {
            frame_type,
            flags,
            hdr_ext_len: 0,
            file_id,
            offset,
            payload_len,
            checksum,
        }
    }

    #[inline]
    pub fn encode(&self) -> [u8; DATA_HEADER_SIZE] {
        let mut b = [0u8; DATA_HEADER_SIZE];
        b[0] = self.frame_type as u8;
        b[1] = self.flags;
        b[2..4].copy_from_slice(&self.hdr_ext_len.to_le_bytes());
        b[4..8].copy_from_slice(&self.file_id.to_le_bytes());
        b[8..16].copy_from_slice(&self.offset.to_le_bytes());
        b[16..20].copy_from_slice(&self.payload_len.to_le_bytes());
        b[20..24].copy_from_slice(&self.checksum.to_le_bytes());
        b
    }

    #[inline]
    pub fn decode(b: &[u8; DATA_HEADER_SIZE]) -> io::Result<Self> {
        let payload_len = u32::from_le_bytes([b[16], b[17], b[18], b[19]]);
        if payload_len > MAX_DATA_PAYLOAD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("data payload too large: {payload_len}"),
            ));
        }
        Ok(Self {
            frame_type: FrameType::from_u8(b[0])?,
            flags: b[1],
            hdr_ext_len: u16::from_le_bytes([b[2], b[3]]),
            file_id: u32::from_le_bytes([b[4], b[5], b[6], b[7]]),
            offset: u64::from_le_bytes([b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]]),
            payload_len,
            checksum: u32::from_le_bytes([b[20], b[21], b[22], b[23]]),
        })
    }

    #[inline]
    pub fn read_from<R: Read>(r: &mut R) -> io::Result<Self> {
        let mut buf = [0u8; DATA_HEADER_SIZE];
        r.read_exact(&mut buf)?;
        Self::decode(&buf)
    }
}

#[derive(Debug, Clone)]
pub struct FileEntry {
    pub name: String,
    pub size: u64,
    pub mtime_ms: i64,
    pub is_dir: bool,
}

#[derive(Debug, Clone)]
pub struct FileMetaPayload {
    pub size: u64,
    pub mtime_ms: i64,
    pub mode: u32,
    pub rel_path: String,
}

impl FileMetaPayload {
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let path_bytes = self.rel_path.as_bytes();
        let mut buf = Vec::with_capacity(24 + path_bytes.len());
        buf.extend_from_slice(&self.size.to_le_bytes());
        buf.extend_from_slice(&self.mtime_ms.to_le_bytes());
        buf.extend_from_slice(&self.mode.to_le_bytes());
        let len = u32::try_from(path_bytes.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path too long"))?;
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(path_bytes);
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() < 24 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated FILE_META",
            ));
        }
        let size = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let mtime_ms = i64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let mode = u32::from_le_bytes(bytes[16..20].try_into().unwrap());
        let path_len = u32::from_le_bytes(bytes[20..24].try_into().unwrap()) as usize;
        if bytes.len() != 24 + path_len {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid FILE_META length",
            ));
        }
        let rel_path = String::from_utf8(bytes[24..].to_vec())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid FILE_META utf8"))?;
        Ok(Self {
            size,
            mtime_ms,
            mode,
            rel_path,
        })
    }
}

pub fn write_data_handshake<W: Write>(w: &mut W, session_id: u64, channel_id: u16) -> io::Result<()> {
    let mut b = [0u8; 14];
    b[0..4].copy_from_slice(DATA_MAGIC);
    b[4..12].copy_from_slice(&session_id.to_le_bytes());
    b[12..14].copy_from_slice(&channel_id.to_le_bytes());
    w.write_all(&b)
}

pub fn read_data_handshake<R: Read>(r: &mut R) -> io::Result<(u64, u16)> {
    let mut b = [0u8; 14];
    r.read_exact(&mut b)?;
    if &b[0..4] != DATA_MAGIC {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "bad HFXD magic"));
    }
    let session_id = u64::from_le_bytes(b[4..12].try_into().unwrap());
    let channel_id = u16::from_le_bytes([b[12], b[13]]);
    Ok((session_id, channel_id))
}

pub fn write_ctrl_frame<W: Write>(w: &mut W, op: ControlOp, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "control payload too large"))?;
    let mut hdr = [0u8; 5];
    hdr[0] = op as u8;
    hdr[1..5].copy_from_slice(&len.to_le_bytes());
    w.write_all(&hdr)?;
    if !payload.is_empty() {
        w.write_all(payload)?;
    }
    Ok(())
}

pub fn read_ctrl_frame<R: Read>(r: &mut R) -> io::Result<(ControlOp, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    r.read_exact(&mut hdr)?;
    let op = ControlOp::from_u8(hdr[0])?;
    let len = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    if len > MAX_CTRL_PAYLOAD {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("control payload too large: {len}"),
        ));
    }
    let mut payload = vec![0u8; len as usize];
    if len > 0 {
        r.read_exact(&mut payload)?;
    }
    Ok((op, payload))
}

pub fn put_str_u16(buf: &mut Vec<u8>, s: &str) -> io::Result<()> {
    let b = s.as_bytes();
    let len = u16::try_from(b.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "string exceeds u16"))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(b);
    Ok(())
}

pub fn put_str_u32(buf: &mut Vec<u8>, s: &str) -> io::Result<()> {
    let b = s.as_bytes();
    let len = u32::try_from(b.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "string exceeds u32"))?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(b);
    Ok(())
}

pub fn get_str_u32(buf: &[u8], cursor: &mut usize) -> io::Result<String> {
    if *cursor + 4 > buf.len() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated str len"));
    }
    let len = u32::from_le_bytes(buf[*cursor..*cursor + 4].try_into().unwrap()) as usize;
    *cursor += 4;
    if *cursor + len > buf.len() {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "truncated str bytes"));
    }
    let s = String::from_utf8(buf[*cursor..*cursor + len].to_vec())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid utf8"))?;
    *cursor += len;
    Ok(s)
}

pub fn read_u8<R: Read>(r: &mut R) -> io::Result<u8> {
    let mut b = [0u8; 1];
    r.read_exact(&mut b)?;
    Ok(b[0])
}

pub fn read_u16<R: Read>(r: &mut R) -> io::Result<u16> {
    let mut b = [0u8; 2];
    r.read_exact(&mut b)?;
    Ok(u16::from_le_bytes(b))
}

pub fn read_str_u16<R: Read>(r: &mut R) -> io::Result<String> {
    let len = read_u16(r)? as usize;
    let mut buf = vec![0u8; len];
    if len > 0 {
        r.read_exact(&mut buf)?;
    }
    String::from_utf8(buf).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid utf8"))
}

pub fn read_str_u32<R: Read>(r: &mut R) -> io::Result<String> {
    let mut len_b = [0u8; 4];
    r.read_exact(&mut len_b)?;
    let len = u32::from_le_bytes(len_b) as usize;
    if len > MAX_CTRL_PAYLOAD as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("string too long: {len}"),
        ));
    }
    let mut buf = vec![0u8; len];
    if len > 0 {
        r.read_exact(&mut buf)?;
    }
    String::from_utf8(buf).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid utf8"))
}

const FNV64_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV64_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Streaming 32-bit chunk checksum (FNV-1a 64-bit word variant with avalanche).
/// Produces the exact same digest as `fast_checksum32` / `chunk_checksum32` even when fed
/// across arbitrary packet boundaries (e.g. WinUSB `A_WRTE` segments).
#[derive(Debug, Clone)]
pub struct ChunkHasher32 {
    h: u64,
    rem: [u8; 8],
    rem_len: usize,
}

impl ChunkHasher32 {
    #[inline]
    pub fn new() -> Self {
        Self {
            h: FNV64_OFFSET,
            rem: [0u8; 8],
            rem_len: 0,
        }
    }

    /// Creates a hasher seeded with `(file_id, offset)` so wrong offsets, wrong files,
    /// or reordered/truncated chunks cannot silently pass verification.
    #[inline]
    pub fn new_for_chunk(file_id: u32, offset: u64) -> Self {
        let mut s = Self::new();
        s.h ^= file_id as u64;
        s.h = s.h.wrapping_mul(FNV64_PRIME).rotate_left(13);
        s.h ^= offset;
        s.h = s.h.wrapping_mul(FNV64_PRIME).rotate_left(13);
        s
    }

    #[inline]
    pub fn update(&mut self, mut data: &[u8]) {
        if self.rem_len > 0 {
            let need = 8 - self.rem_len;
            let take = need.min(data.len());
            self.rem[self.rem_len..self.rem_len + take].copy_from_slice(&data[..take]);
            self.rem_len += take;
            data = &data[take..];
            if self.rem_len == 8 {
                let word = u64::from_le_bytes(self.rem);
                self.h ^= word;
                self.h = self.h.wrapping_mul(FNV64_PRIME).rotate_left(13);
                self.rem_len = 0;
            }
        }
        let mut chunks = data.chunks_exact(8);
        for c in &mut chunks {
            let word = u64::from_le_bytes(c.try_into().unwrap());
            self.h ^= word;
            self.h = self.h.wrapping_mul(FNV64_PRIME).rotate_left(13);
        }
        let tail = chunks.remainder();
        if !tail.is_empty() {
            self.rem[..tail.len()].copy_from_slice(tail);
            self.rem_len = tail.len();
        }
    }

    #[inline]
    pub fn finish(self) -> u32 {
        let mut h = self.h;
        for &b in &self.rem[..self.rem_len] {
            h ^= b as u64;
            h = h.wrapping_mul(FNV64_PRIME);
        }
        (h ^ (h >> 32)) as u32
    }
}

impl Default for ChunkHasher32 {
    fn default() -> Self {
        Self::new()
    }
}

/// Fast lightweight non-cryptographic 32-bit checksum (FNV-1a variant with avalanche).
/// Used for `SmallPack` frames when `ChecksumMode::Fast32` is negotiated.
#[inline]
pub fn fast_checksum32(data: &[u8]) -> u32 {
    let mut hasher = ChunkHasher32::new();
    hasher.update(data);
    hasher.finish()
}

/// Fast metadata-bound 32-bit chunk checksum incorporating `(file_id, offset)` into the seed.
/// Used for `DataChunk` frames when `ChecksumMode::Fast32` is negotiated.
#[inline]
pub fn chunk_checksum32(data: &[u8], file_id: u32, offset: u64) -> u32 {
    let mut hasher = ChunkHasher32::new_for_chunk(file_id, offset);
    hasher.update(data);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn data_header_roundtrip() {
        let hdr = DataFrameHeader::new(
            FrameType::DataChunk,
            FLAG_LAST_CHUNK | FLAG_HAS_CHECKSUM,
            42,
            123_456_789_012,
            4 * 1024 * 1024,
            0xDEAD_BEEF,
        );
        let enc = hdr.encode();
        assert_eq!(enc.len(), DATA_HEADER_SIZE);
        let dec = DataFrameHeader::decode(&enc).unwrap();
        assert_eq!(hdr, dec);
    }

    #[test]
    fn handshake_roundtrip() {
        let ch = ClientHello {
            version: PROTOCOL_VERSION,
            caps: CAPS_DEFAULT,
            storage_type: StorageType::Ssd,
            checksum_mode: ChecksumMode::Fast32,
            token: "secret123".to_string(),
        };
        let mut buf = Vec::new();
        ch.write_to(&mut buf).unwrap();
        let dec = ClientHello::read_from(&mut Cursor::new(buf)).unwrap();
        assert_eq!(dec.version, PROTOCOL_VERSION);
        assert_eq!(dec.token, "secret123");
        assert_eq!(dec.checksum_mode, ChecksumMode::Fast32);

        let sh = ServerHello {
            status: HandshakeStatus::Ok,
            version: PROTOCOL_VERSION,
            caps: CAPS_DEFAULT,
            storage_type: StorageType::Hdd,
            checksum_mode: ChecksumMode::None,
            session_id: 999,
            root_dir: "/tmp/test".to_string(),
            ifaces: vec![NetIfaceInfo {
                name: "wlan0".to_string(),
                ip: "192.168.1.10".parse().unwrap(),
                link_type: LinkType::Wifi,
                port: DEFAULT_PORT,
            }],
        };
        let mut sbuf = Vec::new();
        sh.write_to(&mut sbuf).unwrap();
        let sdec = ServerHello::read_from(&mut Cursor::new(sbuf)).unwrap();
        assert_eq!(sdec.session_id, 999);
        assert_eq!(sdec.storage_type, StorageType::Hdd);
        assert_eq!(sdec.ifaces.len(), 1);
        assert_eq!(sdec.ifaces[0].name, "wlan0");
    }

    #[test]
    fn chunk_checksum_streaming_and_metadata_binding() {
        let data = b"HybridFileXfer-rs streaming chunk verification payload 0123456789!";
        let one_shot = chunk_checksum32(data, 7, 1024);

        // Streaming across arbitrary unaligned boundaries must match one-shot exactly.
        let mut h = ChunkHasher32::new_for_chunk(7, 1024);
        h.update(&data[..3]);
        h.update(&data[3..11]);
        h.update(&data[11..29]);
        h.update(&data[29..]);
        assert_eq!(h.finish(), one_shot);

        // Changing file_id, offset, or any byte must change the checksum.
        assert_ne!(chunk_checksum32(data, 8, 1024), one_shot);
        assert_ne!(chunk_checksum32(data, 7, 2048), one_shot);
        let mut flipped = data.to_vec();
        flipped[17] ^= 0x01;
        assert_ne!(chunk_checksum32(&flipped, 7, 1024), one_shot);

        // SmallPack fast_checksum32 also matches streaming ChunkHasher32::new().
        let mut sh = ChunkHasher32::new();
        sh.update(&data[..5]);
        sh.update(&data[5..]);
        assert_eq!(sh.finish(), fast_checksum32(data));
    }
}
