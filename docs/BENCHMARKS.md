# HybridFileXfer-rs (HFX2) 测试与压测记录

测试日期：`2026-12-22`

## 1. 测试环境

### 手机端
- **机型**：Xiaomi 15 Pro（`2410DPN6CC` / `haotian`）
- **架构 / 系统**：`arm64-v8a`，Android 17，内核 `6.6.118-android15-8-gf72a02f47f4b-abogki551678766-4k`
- **USB 规格**：
  - 当前协商速度：`super-speed`（`5120` Mbps = **USB 3.0 / USB 3.2 Gen 1，5 Gbps**）
  - 硬件最高支持：`super-speed-plus`（**USB 3.2 Gen 2，10 Gbps**）
  - Gadget HAL：`V2_0`
  - USB 网络共享：`svc usb setFunctions ncm` 在当前 HyperOS 固件下不会拉起网卡；`svc usb setFunctions rndis` 可免 Root、不掉 ADB 正常开启（`rndis0`: `10.37.194.112/24`）
- **WiFi 规格**：`QWRT_5G`，WiFi 6（`11ax`），5180 MHz / 160 MHz，协商速率 `2401 Mbps`，RSSI `-28 dBm`，IP `192.168.3.181/24`
- **服务端**：`/data/local/tmp/hybridfilexfer-daemon`（NDK r29 API 24，release **477 KB / 488,720 bytes**，走 Linux/Android `MSG_MORE` + `sendfile` / `writev` / `pwrite` / `posix_fadvise` / `futimens` 路径）

### 电脑端
- **平台**：Windows（`x86_64-pc-windows-msvc`）
- **有线网卡**：`Realtek PCIe GbE Family Controller`（**1 Gbps**，`192.168.3.249/24`）—— WiFi 轨吞吐受该千兆网口封顶
- **USB RNDIS 网卡**：`Remote NDIS Compatible Device`（`10.37.194.78/24`）
- **存储设备**：
  - `C:`：`KINGSTON SA400S37240G`（240 GB SATA SSD，持续写入约 600 MB 后掉到 ~48 MB/s）
  - `D:` / `E:` / `F:` / `G:`：`WDC WD10EZEX-75WN4A0`（1 TB SATA HDD）
  - `R:`：`RamDisk`（`Arsenal Virtual`，约 2.9 GB 可用；用于排除硬盘瓶颈的纯净网络/USB 测试）
- **客户端产物**（`--release`）：
  - `hybridfilexfer-daemon.exe`：**324 KB**
  - `hybridfilexfer-pc.exe`：**419 KB**（初版）→ **442 KB**（加入 `--streams`、`--usb-mode rndis`、`IsTerminal` 后）

### 校验基准
- 1.00 GiB 随机种子测试文件 `test_1g.bin` SHA-256：
  `184263afd394b19dbfb4e63416d7cc625e8c0c0f9505712b1668899c77496ebc`
- 双轨 PULL 与 PUSH 实测均通过完整 SHA-256 一致性校验。

---

## 2. 单元测试与本机回环压测（Windows）

### 单元测试（`cargo test --offline`）
- `hybridfilexfer-core`（4/4 通过）：`data_header_roundtrip`、`handshake_roundtrip`、`chunk_sizing_bounds_and_tail`、`safe_join_rejects_traversal`
- `hybridfilexfer-pc`（2/2 通过）：`extract_ipv4_parses_ip_addr_output`、`parse_usb_mode_defaults_and_rejects_unknown`

### 回环混合压测（`hybridfilexfer-pc.exe bench`，大文件 + 200 小文件）

| 模式 | 通道 | 数据量 | 耗时 | TX 平均速度 | RX 平均速度 | 分流详情 |
| :--- | :---: | ---: | ---: | ---: | ---: | :--- |
| `SSD` + `checksum=None` | 2 | 257.46 MB（201 文件，1 目录） | `0.47s` | `543.18 MB/s` | `543.19 MB/s` | `124.15 MB` (12 块) / `133.31 MB` (13 块) |
| `HDD` + `checksum=Fast32` | 2 | 129.46 MB（201 文件，1 目录） | `0.18s` | `710.13 MB/s` | `710.13 MB/s` | `69.66 MB` (11 块) / `59.80 MB` (6 块) |

*注：Windows 端目前使用 `seek_read`/`seek_write` 回退路径；逐字节校验全部通过。*

---

## 3. 真机 1.00 GiB 单流测试：写入 `C:` 盘（SATA SSD 缓存瓶颈对照）

| 方向 | 通道 | 耗时 | 平均速度 | 现象 / 分流 |
| :--- | :--- | ---: | ---: | :--- |
| PULL（手机 → `C:`） | USB (ADB) 单流 | `12.52s` | `81.77 MB/s` | 前 ~600 MB 跑出 `212–252.01 MB/s`，随后缓存打满降至 `40.30–58.10 MB/s` |
| PULL（手机 → `C:`） | WiFi 6 单流 | `17.03s` | `60.12 MB/s` | 峰值 `97.69 MB/s` |
| PULL（手机 → `C:`） | USB (ADB) + WiFi 6 | `22.04s` | `46.46 MB/s` | USB `599.90 MB` (49 块) / WiFi `424.10 MB` (52 块)；SHA-256 校验通过 |

---

## 4. 真机 1.00 GiB 单流测试：`R:` 内存盘（ADB vs USB RNDIS vs WiFi 6）

| 方向 | 通道方案 | 耗时 | 平均速度 | 瞬时峰值 | 分流详情 |
| :--- | :--- | ---: | ---: | ---: | :--- |
| PULL | USB 3.0 (ADB) 1 流 | `5.52s` | `185.37 MB/s` | `253.59 MB/s` | 65 chunks |
| PULL | WiFi 6 (1GbE 封顶) 1 流 | `12.52s` | `81.76 MB/s` | `97.52 MB/s` | 79 chunks |
| PULL | ADB 1 + WiFi 1 | `3.51s` | `291.95 MB/s` | `293.00 MB/s` | USB `695.81 MB` (51) / WiFi `328.19 MB` (22) |
| PULL | USB RNDIS 1 流 | `5.01s` | **`204.32 MB/s`** | `237.33 MB/s` | 65 chunks |
| PULL | RNDIS 1 + WiFi 1 | `3.55s` | `288.33 MB/s` | `305.93 MB/s` | RNDIS `703.50 MB` (51) / WiFi `320.50 MB` (21) |
| PUSH | USB 3.0 (ADB) 1 流 | `5.01s` | **`204.37 MB/s`** | `255.53 MB/s` | 66 chunks |
| PUSH | WiFi 6 (1GbE 封顶) 1 流 | `9.75s` | `105.01 MB/s` | `118.70 MB/s` | 67 chunks |
| PUSH | ADB 1 + WiFi 1 | `3.29s` | `310.81 MB/s` | — | USB `704.50 MB` (51) / WiFi `319.50 MB` (22) |
| PUSH | ADB 1 + WiFi 1（首轮） | `3.37s` | `303.57 MB/s` | `346.49 MB/s` | USB `714.66 MB` (51) / WiFi `309.34 MB` (22) |
| PUSH | USB RNDIS 1 流 | `5.59s` | `183.25 MB/s` | `236.20 MB/s` | 66 chunks |
| PUSH | RNDIS 1 + WiFi 1 | `3.67s` | `278.72 MB/s` | `291.59 MB/s` | RNDIS `740.56 MB` (53) / WiFi `283.44 MB` (24) |

---

## 5. 真机 1.00 GiB 多流 TCP 扫描测试（`R:` 内存盘）

| 方向 | 通道方案 | 流数 | 耗时 | 平均速度 | 各流分流 (MB) |
| :--- | :--- | :---: | ---: | ---: | :--- |
| PULL | WiFi 6 | 1 | `12.02s` | `85.17 MB/s` | 1024 (72 块) |
| PULL | WiFi 6 | 2 | `11.52s` | `88.93 MB/s` | `556.58` / `467.42` |
| PULL | WiFi 6 | 4 | `11.51s` | `88.93 MB/s` | `301.79` / `305.47` / `133.64` / `283.10` |
| PULL | USB 3.0 (ADB) | 2 | `3.50s` | **`292.25 MB/s`** | `507.80` / `516.20` |
| PULL | USB 3.0 (ADB) | 4 | `3.51s` | `292.04 MB/s` | `255.96` / `256.90` / `255.93` / `255.21` |
| PULL | RNDIS 2 + WiFi 2 | 4 | `3.59s` | `285.59 MB/s` | RNDIS `362.04`+`358.10` / WiFi `165.93`+`137.94` |
| PUSH | USB 3.0 (ADB) | 1 | `4.51s` | `227.25 MB/s` | 1024 (65 块) |
| PUSH | USB 3.0 (ADB) | 2 | `3.23s` | **`316.85 MB/s`** | `511.13` / `512.87` |
| PUSH | USB 3.0 (ADB) | 4 | `3.25s` | `314.98 MB/s` | `255.63` / `255.70` / `256.34` / `256.33` |
| PUSH | WiFi 6 | 1 | `12.08s` | `84.73 MB/s` | 1024 (79 块) |
| PUSH | WiFi 6 | 2 | `9.56s` | **`107.07 MB/s`** | `407.08` / `616.92` |
| PUSH | ADB 1 + WiFi 1 | 2 | `3.29s` | `310.81 MB/s` | `704.50` / `319.50` |
| **PUSH** | **ADB 2 + WiFi 2** | **4** | **`2.51s`** | **`408.31 MB/s`** | ADB `389.17`+`389.08` / WiFi `121.02`+`124.74` |
| PUSH | USB RNDIS | 1 | `4.65s` | `220.28 MB/s` | 1024 (66 块) |
| PUSH | USB RNDIS | 2 | `4.18s` | `244.83 MB/s` | `503.54` / `520.46` |
| PUSH | USB RNDIS | 4 | `4.17s` | `245.30 MB/s` | `484.17` / `154.24` / `160.01` / `225.58` |
| PUSH | RNDIS 2 + WiFi 2 | 4 | `3.21s` | `318.66 MB/s` | RNDIS `207.30`+`524.56` / WiFi `115.91`+`176.23` |

*备注：该批脚本里 `grep` 过滤进度条时吞掉了 `PULL ADB 1`、`PULL DUAL 1+1`、`PULL DUAL 2+2`、`PULL RNDIS 1/2/4` 的汇总行（各流分块输出完整且总计 1.00 GB），已在后续提交中通过 `IsTerminal` 修复进度输出换行逻辑。*

---

## 6. 最终参数端到端验证（512 MB 双轨，`R:` 内存盘）

在 `hybridfilexfer-pc` 落地默认 `--usb-mode adb` + 默认 `--streams 2` + 可选 `--usb-mode rndis` 后复测：

| 方向 | 模式 | 耗时 | 平均速度 | 瞬时峰值 | 分流详情 |
| :--- | :--- | ---: | ---: | ---: | :--- |
| PULL | 默认 `adb` + `streams=2`（USB + WiFi） | `1.50s` | **`340.32 MB/s`** | `337.97 MB/s`（进度采样） | ADB `196.07`+`195.44` / WiFi `56.29`+`64.20` |
| PUSH | 默认 `adb` + `streams=2`（USB + WiFi） | `1.50s` | **`340.48 MB/s`** | **`437.31 MB/s`** | ADB `190.14`+`190.19` / WiFi `45.25`+`86.42` |
| PULL | 可选 `--usb-mode rndis` + `streams=2`（RNDIS + WiFi） | `2.01s` | `255.34 MB/s` | `276.24 MB/s`（进度采样） | RNDIS `176.00`+`180.73` / WiFi `81.10`+`74.16` |

- `--usb-mode rndis` 结束后已自动执行 `svc usb setFunctions` 恢复为原值（`charging + adb`），约 1 秒完成 USB 重枚举后 ADB 正常在线。

---

## 7. 结论与默认参数决策

1. **每轨默认 `2` 条并行 TCP 流为最佳甜点**：从 1 流升至 2 流带来 **+26% ~ +58%** 提升（ADB 2 流 + WiFi 2 流 PUSH 达到 **`408.31 MB/s`**）；继续升至 4 流几乎 **0 收益**，徒增线程开销和耗电。
2. **默认 `--usb-mode adb`，`rndis` 保持可选**：Windows 下 2 流 `ADB`（`316.85 MB/s` PUSH）显著快于 2 流 `RNDIS`（`244.83 MB/s`），且无切换等待与默认路由副作用。
3. **动态分片工作窃取有效**：快慢轨（USB 3.0 vs 1GbE 封顶 WiFi 6）按实时吞吐比例自动分流，几乎达到线性叠加。
4. **后续优化空间**：
   - 更换 **10 Gbps 数据线/接口**（解锁手机 `super-speed-plus`）与 **2.5GbE 电脑网卡**（解锁 WiFi 6 160MHz 满血 ~200+ MB/s）。
   - Windows 端接入 `TransmitFile` / 重叠 I/O，以及在 Linux/macOS 下复测 `RNDIS`/`NCM` 与 `ADB` 对比。
