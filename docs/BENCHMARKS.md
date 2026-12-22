# HybridFileXfer-rs (HFX2) 基准测试记录

测试日期：`2026-12-22`

本文档仅记录最新架构（`--usb-mode winusb` 免 Root 直连 `adbd` + PULL 读写线程解耦 + Windows TCP 发送合并优化 + 精确计时）的最终测试结果。

---

## 1. 测试环境

### 手机端
- **机型**：Xiaomi 15 Pro（`2410DPN6CC` / `haotian`），Android 17，`arm64-v8a`
- **内核**：`6.6.118-android15-8-gf72a02f47f4b-abogki551678766-4k`
- **存储（UFS 4.0，实测）**：
  - 顺序写（1 GiB `conv=fsync`）：**`1.7 GB/s`**（`0.569s`）
  - 顺序读（4 GiB `rand_4g.bin`）：**`3.5 GB/s`**（`1.119s`）
- **USB**：`super-speed-plus`（**10 Gbps**），`WinUSB` 接口 GUID `{F72FE0D4-CBCB-407D-8814-9ED673D0DD6B}`，`peer_maxdata=1048576`，`delayed_ack=true`
- **WiFi 7**：`Xiaomi_6500Pro_5G`（`11be`），5320 MHz，RSSI `-40` ~ `-41 dBm`，协商速率 `2882 / 2882 Mbps`，IP `192.168.31.53`
- **服务端**：`/data/local/tmp/hfx_test/hybridfilexfer-daemon`（NDK `arm64-v8a`，`MSG_MORE` + `sendfile` / `pwrite`）

### 电脑端
- **系统**：Windows 11 专业版（`10.0.26300`）
- **有线网卡**：`Realtek Gaming 2.5GbE Family Controller`（**2.5 Gbps**，`192.168.31.3`，TCP 拥塞控制：`cubic`）
- **内存盘**：`R:` RamDisk（`Arsenal Virtual`，40 GB，排除磁盘瓶颈）
- **客户端产物**：`hybridfilexfer-pc.exe`（`x86_64-pc-windows-msvc` `--release`，零第三方依赖，**589 KB**）

---

## 2. 最新架构特性

1. **免 Root `WinUSB` 直连 `adbd`（`--usb-mode winusb`）**：
   - 直接打开 Windows 现有 `WinUSB` ADB 接口（免换驱动、免 Zadig、免 `adb.exe`、免 `127.0.0.1` loopback TCP），通过 Windows CryptoAPI 使用 `~/.android/adbkey` 完成 RSA-2048 鉴权；
   - 开启 `RAW_IO=1`、32 槽 `OVERLAPPED` 异步发送环、`delayed_ack` 32 MiB 突发窗口、无 ZLP 包长（`1 MiB - 512 B`）。
2. **PULL 读写解耦与零分配缓冲池**：
   - 独立 USB RX 线程收到 `A_WRTE` 后立即回 ACK（不被写盘阻塞），通过 64×1 MiB 复用缓冲池投递给独立写盘线程，并与 WiFi `TcpStream` 共享 `SharedFileTable`。
3. **Windows TCP 发送路径优化（`sys_io.rs`）**：
   - 启用 `TCP_NODELAY=true`、线程局部 `4 MiB` 复用缓冲、24B 帧头与首批数据合并单次 `send()`，设置 `SO_SNDBUF`/`SO_RCVBUF = 4 MiB`。
4. **计时修复**：在 `reporter.join()` 前采集 `stats.snapshot()`，消除最多 0.5s 的向上取整误差。

---

## 3. 测试文件与 XXH3 一致性校验

- 测试文件：`rand_4g.bin`（`4294967296` bytes / **4.00 GiB** 随机数据，官方 `xxHash v0.8.3`）：

| 位置 | 大小 (Bytes) | `XXH3_64` | `XXH3_128` | 结果 |
| :--- | ---: | :--- | :--- | :---: |
| 源端 `R:\hfx_test\rand_4g.bin` | `4294967296` | `01de70507c9f5f35` | `a908eb1c1e7abc2801de70507c9f5f35` | 基准 |
| 双轨 PUSH 后手机端 | `4294967296` | `01de70507c9f5f35` | `a908eb1c1e7abc2801de70507c9f5f35` | 一致 |
| 双轨 PULL 后 `R:\hfx_test\rx\rand_4g.bin` | `4294967296` | `01de70507c9f5f35` | `a908eb1c1e7abc2801de70507c9f5f35` | 一致 |

---

## 4. 4.00 GiB 最终架构实测结果

| 方向 | 通道方案 | 耗时 | 平均速度 | 稳态 / 峰值 | 分流明细 |
| :--- | :--- | ---: | ---: | ---: | :--- |
| PUSH | WiFi 7（2 流，优化后） | `33.74s` | `121.41 MB/s` | — | — |
| PULL | WiFi 7（2 流，优化后） | `33.51s` | `122.25 MB/s` | — | — |
| PUSH | USB 10G WinUSB（4 流） | `5.76s` | **`710.83 MB/s`** | — | `1023.39` / `1024` / `1023.71` / `1024 MB` |
| PULL | USB 10G WinUSB（4 流，解耦） | `8.16s` | **`502.24 MB/s`** | 较同步写盘 `+24.2%` | `1024` / `1015.57` / `1024` / `1022.87 MB` |
| **PUSH** | **USB 10G WinUSB (4) + WiFi 7 (2)** | **`5.42s`** | **`756.24 MB/s`** | 传输期 **`818.61–831.96 MB/s`** | USB `3553.66 MB` / WiFi `542.34 MB` |
| **PULL** | **USB 10G WinUSB (4) + WiFi 7 (2)** | **`6.71s`** | **`610.52 MB/s`** | 线性叠加效率 **`97.4%`** | USB `3311.82 MB` / WiFi `784.19 MB` |

*注：双轨 PUSH 在 `~4.99s` 已完成 `4.00 GB` 传输（`818.61 MB/s`），随后 `~0.43s` 为等待 `EndOfStream` 与 `TransferDone` 回包收尾，短文件下均速显示为 `756.24 MB/s`。*

### 1.00 GiB Windows TCP 优化复测（2.5GbE → WiFi 7，2 流）

| 方向 | 耗时 | 平均速度 | 对比优化前 |
| :--- | ---: | ---: | :--- |
| PUSH | `8.34s` | `122.71 MB/s` | `120.33 MB/s` |
| PULL | `8.18s` | `125.22 MB/s` | `123.88 MB/s` |

---

## 5. 同环境参考基线

- **原生 `adb`（1 GiB，USB 10G）**：`adb push` **`41.3 MB/s`**（`24.82s`），`adb pull` **`217.9 MB/s`**（`4.70s`）。
- **`adb.exe` 转发（4 GiB，8 流，USB 10G）**：PUSH **`412.40 MB/s`**（`9.93s`），PULL **`355.86–389.81 MB/s`**（`adb.exe` 单核占用 `91%`）。
- **WSL2 Linux 对照（同一 2.5GbE 网卡 → WiFi 7，内核 `bbr`，1 GiB，2 流）**：同信号 A/B 测试 PUSH **`157.32 MB/s`**（最高 `170.52 MB/s`），PULL `113.69 MB/s`（最高 `157.37 MB/s`）。Windows 侧因系统 TCP 默认使用 `cubic`，WiFi 7 PUSH 较 Linux `bbr` 低约 `35–48 MB/s`。

---

## 6. 使用示例

```powershell
# WinUSB 模式需先释放 adb.exe 对接口的占用
adb kill-server

# USB 10G WinUSB (4 流) + WiFi 7 (2 流) 双轨 PUSH
.\hybridfilexfer-pc.exe push --usb-mode winusb --usb-streams 4 --channels 192.168.31.53:5741 --streams 2 R:\hfx_test\rand_4g.bin /data/local/tmp/hfx_test

# USB 10G WinUSB (4 流) + WiFi 7 (2 流) 双轨 PULL
.\hybridfilexfer-pc.exe pull --usb-mode winusb --usb-streams 4 --channels 192.168.31.53:5741 --streams 2 /data/local/tmp/hfx_test/rand_4g.bin R:\hfx_test\rx
```

---

## 7. 结论

1. **免 Root 下自研 `WinUSB` 直连 `adbd` 已逼近天花板**：消除 `adb.exe` 单核瓶颈后，USB 10G 实测 PUSH 较原生 `adb push` 提升 **17–18×**、较 `adb.exe` 8 流转发提升 **~1.7–1.9×**；PULL 解耦写盘后稳定突破 **`502 MB/s`**。
2. **双轨叠加接近线性**：UFS 4.0 读写（`1.7 / 3.5 GB/s`）远未触顶，双轨 PULL 达 **`610.52 MB/s`**（效率 `97.4%`），双轨 PUSH 传输期稳态 **`818.61–831.96 MB/s`**（含收尾均速 `756.24 MB/s`）。
3. **后续空间**：
   - Windows 侧可将 TCP 拥塞控制切换为 `bbr2` 验证 `2.5GbE → WiFi 7` PUSH 提升（目标 `~155–170 MB/s`）；
   - 如放开 Root，可通过 `configfs` + `FunctionFS` 或 `USB NCM` 彻底绕过手机端单线程 `adbd` 冲击 **1.0+ GB/s**。
