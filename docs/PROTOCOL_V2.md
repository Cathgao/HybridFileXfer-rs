# HFX2 (HybridFileXfer Protocol v2) 规范

目标：**效率最高、耗电最少、充分榨干 USB 与 WiFi/以太网带宽**。

## 1. 设计原则

1. **内核快路径优先**：基于裸内核 TCP（支持 TSO/GSO/GRO、硬件校验和、`sendfile` / `MSG_MORE` / `TCP_CORK`），避免用户态 QUIC/强制 TLS 带来的高 CPU 和高功耗。
2. **数据面零 Binder / 零 GC / 零重复路径**：
   - Android 高权限模式（Shizuku / Root）直接运行 `hybridfilexfer-daemon`（原生 Rust 进程），文件和 socket 全在同一进程内完成。
   - 文件在传输前/首次出现时注册 `file_id: u32`，后续数据帧不再重复发送完整 UTF-8 路径。
3. **小端序（Little-Endian）与定长对齐头**：匹配 ARM64 Android 和 x86_64 PC，消除字节序转换开销。
4. **按链路吞吐动态分片 + 无锁工作窃取**：每个通道按自身 EMA 吞吐动态决定块大小（`clamp(B_i * 0.15s, 256KB, 16MB)`），尾段自动缩块，避免慢通道（如 USB 2.0）拖住快通道（如 WiFi 6/7）。
5. **按存储介质自适应写盘**：
   - `SSD / NVMe / UFS`：各接收通道直接 `pwrite(fd, buf, offset)` 并行直写，无需重排队列与大缓冲池。
   - `HDD`：启用受内存上限约束的顺序写合并窗口。
6. **小文件流式打包 (`SMALL_PACK`)**：目录遍历边扫边传，小文件打包为 2~4MB 批次连续传输，大幅减少系统调用和 TCP 帧头开销。

## 2. 通道模型

- **控制通道（Control Channel）**：1 条 TCP 连接（默认端口 `5741`，`TCP_NODELAY = true`），负责握手、认证、能力协商、目录操作、文件清单/ID 分配、错误汇总和优雅关闭。
- **数据通道（Data Channel）**：1~N 条 TCP 连接（关闭 `TCP_NODELAY`，发送端使用 `MSG_MORE` / `TCP_CORK` 合并帧头与载荷），可绑定不同网卡（ADB forward、USB RNDIS、WiFi 5G/2.4G/6G、以太网、热点）。实测在 USB 3.0 + WiFi 6（1GbE）下，**每轨默认 `2` 条并行 TCP 流**为最佳速度/功耗甜点（4 流无额外收益）。

## 3. 握手流程（Control Channel）

### Client -> Server (`ClientHello`)
| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `magic` | `[u8; 4]` | `b"HFX2"` |
| `version` | `u16` | `1` (little-endian) |
| `caps` | `u32` | 能力位图（见下） |
| `storage_type` | `u8` | `0 = SSD/UFS/NVMe`, `1 = HDD` |
| `checksum_mode` | `u8` | `0 = None`, `1 = XXH3-32 (per chunk)` |
| `token_len` | `u16` | 可选配对码长度（0 表示免密/USB 直连） |
| `token` | `[u8; token_len]` | UTF-8 token |

### Server -> Client (`ServerHello`)
| 字段 | 类型 | 说明 |
| :--- | :--- | :--- |
| `magic` | `[u8; 4]` | `b"HFX2"` |
| `status` | `u8` | `0 = OK`, `1 = VersionMismatch`, `2 = AuthFailed`, `3 = Busy` |
| `version` | `u16` | 服务端协议版本 |
| `caps` | `u32` | 双方协商后的能力交集 |
| `storage_type` | `u8` | 服务端存储类型 |
| `checksum_mode` | `u8` | 协商后的校验模式 |
| `session_id` | `u64` | 会话 ID（数据通道建立时回传校验） |
| `root_dir` | `u32 + utf8` | 服务端默认根目录 |
| `iface_count` | `u16` | 服务端推荐的数据通道网卡列表数量 |
| `ifaces` | 列表 | `[name: u16+utf8, ip_len: u8(4/16), ip: bytes, link_type: u8, port: u16]` |

### Data Channel 握手（每条连接）
Client -> Server:
- `magic: [u8; 4]` = `b"HFXD"`
- `session_id: u64`
- `channel_id: u16`

Server -> Client:
- `status: u8` (`0 = OK`, 非 0 拒绝)

## 4. 能力位图 (`caps: u32`)

| 位 | 名称 | 说明 |
| :--- | :--- | :--- |
| `1 << 0` | `CAP_SENDFILE` | 支持零拷贝发送 |
| `1 << 1` | `CAP_SMALL_PACK` | 支持小文件打包 (`SMALL_PACK`) |
| `1 << 2` | `CAP_CHECKSUM_FNV_OR_XXH3` | 支持分块校验（当前内置轻量 FNV-1a/可选 XXH3 预留） |
| `1 << 3` | `CAP_RESUME` | 预留：断点续传 |

## 5. 控制帧格式

```text
+-----------+---------------+------------------------+
| op: u8    | len: u32 (LE) | payload: [u8; len]     |
+-----------+---------------+------------------------+
```

主要操作码 (`op`)：
- `0x01 PING` / `0x02 PONG`
- `0x03 LIST_DIR` / `0x04 LIST_DIR_RESP`
- `0x05 MKDIR` / `0x06 BOOL_RESP`
- `0x07 DELETE` / `0x06 BOOL_RESP`
- `0x10 REQUEST_PUSH`（Client -> Server 推送文件）
- `0x11 REQUEST_PULL`（Client -> Server 拉取文件）
- `0x12 TRANSFER_READY`（接收端就绪）
- `0x13 TRANSFER_DONE`（附带总字节数、耗时、错误码/消息）
- `0xFF SHUTDOWN`

## 6. 数据帧格式（定长 24 字节头，LE）

```text
offset  size  field
0       1     frame_type: u8
1       1     flags: u8
2       2     hdr_ext_len: u16
4       4     file_id: u32
8       8     offset: u64
16      4     payload_len: u32
20      4     checksum: u32
```

- `frame_type`:
  - `1 = FILE_META`：payload 为 `[size: u64, mtime_ms: i64, mode: u32, path_len: u32, rel_path: utf8]`，用于注册 `file_id`（首次或空文件）。
  - `2 = DATA_CHUNK`：payload 为文件 `[offset, offset + payload_len)` 的原始字节；发送端可用 `MSG_MORE` + `sendfile()` 零拷贝直发。
  - `3 = DIR_BATCH`：payload 为 `[count: u32, {mtime_ms: i64, mode: u32, path_len: u32, rel_path: utf8}...]`。
  - `4 = SMALL_PACK`：payload 为 `[count: u32, {size: u32, mtime_ms: i64, mode: u32, path_len: u32, rel_path: utf8, data: [u8; size]}...]`。
  - `5 = END_OF_STREAM`：当前数据通道发送完毕。
  - `6 = ERROR`：payload 为 `[code: u32, msg_len: u32, msg: utf8]`。

- `flags`:
  - `1 << 0`：`FLAG_LAST_CHUNK`（该文件最后一块）
  - `1 << 1`：`FLAG_HAS_CHECKSUM`（`checksum` 字段有效）

## 7. 功耗与内存预算控制

- 默认开启 `posix_fadvise(SEQUENTIAL)` 预读，并在读/写完成后按需调用 `posix_fadvise(DONTNEED)` 避免污染手机 Page Cache。
- 发送端零拷贝路径不需要大缓冲池；接收端缓冲池默认限制为每通道 1 个工作缓冲（默认上限 16MB），总 RAM 占用远低于旧版的 256MB/512MB。
- UI 进度统计使用原子计数，建议上层按 **2~4 Hz** 节流读取，避免主线程和通知栏风暴。
