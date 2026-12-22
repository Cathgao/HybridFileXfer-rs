# HybridFileXfer-rs

### 原项目：[weixiansen574/HybridFileXfer](https://github.com/weixiansen574/HybridFileXfer)

> [!CAUTION]
> 项目正在快速迭代，务必保持双端版本一致，以避免潜在的问题


使用 Rust 重写的多轨快传工具，基于 **HFX2** 零拷贝二进制协议，交付两个产物：
- **Android APK**：`dist/hybridfilexfer-rs.apk`
- **Windows 客户端**：`dist/hybridfilexfer-pc.exe`（默认启动 Web GUI，也支持 CLI）

## 相对原架构的改进

1. **原生 Rust 传输内核 + HFX2 二进制协议**
   - 服务端为独立原生进程（`libhfx_daemon.so`），数据面零 Binder IPC、零 GC、无重复路径传输（文件注册为 `file_id`）。
   - 定长对齐小端帧头，避免字节序与解析开销。
2. **免 Root `WinUSB` 直连 `adbd`**
   - Windows 端直接通过现有 WinUSB ADB 接口通信，免换驱动、免 `adb.exe` 进程转发、免本地回环 TCP。
   - 内置 RSA-2048 鉴权（复用 `~/.android/adbkey`）、`RAW_IO`、异步 `OVERLAPPED` 发送环、`delayed_ack` 窗口与无 ZLP 分包。
3. **PULL 读写解耦与零分配缓冲池**
   - 独立 USB 接收线程立即回包 ACK，不阻塞于写盘；通过复用缓冲池交由独立写盘线程落盘，并与 WiFi 通道共享文件句柄表。
4. **平台 I/O 与多轨调度优化**
   - Linux/Android 端使用 `sendfile` / `MSG_MORE` / `pwrite`；Windows TCP 端合并帧头与首批载荷并复用发送缓冲。
   - 按链路实时吞吐动态分片与工作窃取，支持 `SMALL_PACK` 小文件流式打包和 `SSD/HDD` 自适应写盘。
   - 多选批量传输复用同一 HFX2 / WinUSB 会话（保留逐项历史与监控）；覆盖传输或拉取至无同名目标目录时自动跳过 `CAP_RESUME` 探测，且服务端递归扫描受总条数上限保护。
5. **开箱即用**
   - Windows Release 单文件，内置 Web GUI；Android 端直接集成守护进程服务。

## 目录结构

- `android/` — Android 客户端与 APK 打包脚本
- `crates/hybridfilexfer-core` — HFX2 协议与共享传输内核
- `crates/hybridfilexfer-daemon` — Android 原生守护进程
- `crates/hybridfilexfer-pc` — PC 端（Web GUI / CLI / WinUSB 传输）
- `scripts/build.sh` — 一键构建 Release 产物到 `dist/`
- `docs/PROTOCOL_V2.md` — HFX2 协议规范
- `docs/BENCHMARKS.md` — 最终架构实测数据

## 构建

```bash
./scripts/build.sh all      # 构建 Release APK 与 Windows .exe
./scripts/build.sh apk      # 仅构建 APK
./scripts/build.sh windows  # 仅构建 Windows .exe
```

推送 `v*` 标签会触发 [.github/workflows/release.yml](.github/workflows/release.yml) 自动构建并发布 Release（含 `SHA256SUMS.txt`）。Android Release 签名需在仓库 Secrets 中配置：

- `ANDROID_KEYSTORE_BASE64`
- `ANDROID_KEYSTORE_PASSWORD`
- `ANDROID_KEY_ALIAS`
- `ANDROID_KEY_PASSWORD`

本地 Release 构建默认读取 `~/.android/hybridfilexfer-release.env`（也可通过 `BUILD_TYPE=debug` 构建调试签名包）。

## 使用

双击 `hybridfilexfer-pc.exe` 会默认启动 Web GUI（`http://127.0.0.1:5742`）；常用 CLI 命令：

```bash
hybridfilexfer-pc push --usb-mode winusb --usb-streams 4 --channels 192.168.31.53:5741 --streams 2 ./file.bin /sdcard/Download
hybridfilexfer-pc pull --usb-mode winusb --usb-streams 4 --channels 192.168.31.53:5741 --streams 2 /sdcard/Download/file.bin ./
hybridfilexfer-pc bench --channels 2 --size-mb 512
```
