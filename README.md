# HybridFileXfer-rs

新一代多轨快传（HybridFileXfer）Rust 内核与工具集，使用 **HFX2** 零拷贝二进制协议。

## 目录结构

- `docs/PROTOCOL_V2.md` — HFX2 协议规范
- `docs/BENCHMARKS.md` — 真机与回环压测记录（Xiaomi 15 Pro + Windows，双轨最高 `408.31 MB/s`）
- `crates/hybridfilexfer-core` — 共享传输内核（协议编解码、动态分片工作窃取、`sendfile`/`MSG_MORE`/`pwrite`、`SMALL_PACK` 小文件打包、`SSD/HDD` 自适应写盘）
- `crates/hybridfilexfer-daemon` — 服务端守护进程（PC/Linux 或 Android Shizuku/Root 原生进程，数据面零 Binder IPC）
- `crates/hybridfilexfer-pc` — PC 端 CLI 客户端（含多通道连接、推送/拉取、目录管理、基准压测）

## 构建

```bash
cargo build --release
```

## 快速示例

启动服务端（例如在 Linux / Android Termux / Shizuku 环境）：
```bash
./target/release/hybridfilexfer-daemon --listen 0.0.0.0:5741 --root /path/to/dir --storage ssd
```

从 PC 推送文件（默认 `--usb-mode adb`、`--streams 2`，支持多条地址同时多轨加速）：
```bash
./target/release/hybridfilexfer-pc push --ctrl 127.0.0.1:5741 --channels 127.0.0.1:5741,192.168.1.10:5741 ./bigfile.mp4 /remote/dir
```

从 PC 拉取文件（可选传入 `--usb-mode rndis` 通过 ADB 临时开启 USB 网络共享并在退出/异常时自动切回原模式）：
```bash
./target/release/hybridfilexfer-pc pull --ctrl 127.0.0.1:5741 --channels 127.0.0.1:5741,192.168.1.10:5741 --streams 2 /remote/file ./local/dir
```

本地回环压测（验证零拷贝与多通道调度）：
```bash
./target/release/hybridfilexfer-pc bench --channels 2 --size-mb 512
```
