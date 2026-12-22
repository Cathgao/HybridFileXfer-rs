# HybridFileXfer-rs

### 原项目： [weixiansen574/HybridFileXfer](https://github.com/weixiansen574/HybridFileXfer)

新一代多轨快传（HybridFileXfer）Rust 内核与工具集，使用 **HFX2** 零拷贝二进制协议。

本项目的最终交付产物为两个文件：
1. **Android APK（Release 签名）**：`dist/hybridfilexfer-rs.apk`（内嵌 `aarch64-linux-android` 版 `libhfx_daemon.so`）
2. **Windows 可执行文件（Release）**：`dist/hybridfilexfer-pc.exe`（无控制台窗口，默认启动 Web GUI，并内置 WinUSB 直连 ADB 传输）

## 目录结构

- `android/` — Android 客户端工程与 APK 打包脚本（`build_apk.sh`）
  - `android/app/` — Java 源码、`AndroidManifest.xml` 与资源
- `crates/hybridfilexfer-core` — 共享传输内核（HFX2 协议编解码、动态分片工作窃取、`sendfile`/`MSG_MORE`/`pwrite`、`SMALL_PACK` 小文件打包、`SSD/HDD` 自适应写盘）
- `crates/hybridfilexfer-daemon` — Android 服务端原生守护进程（打包为 APK 内的 `libhfx_daemon.so`）
- `crates/hybridfilexfer-pc` — PC 端应用（`hybridfilexfer-pc.exe`，包含 CLI、内置 Web GUI、Windows WinUSB 直连 ADB 传输）
- `scripts/build.sh` — 本地一键构建脚本，将 Release APK 与 Windows `.exe` 输出到 `dist/`
- `docs/PROTOCOL_V2.md` — HFX2 协议规范
- `docs/BENCHMARKS.md` — 真机与回环压测记录（Xiaomi 15 Pro + Windows）

## 本地构建

```bash
./scripts/build.sh all      # 同时构建 Release APK 和 Windows .exe
./scripts/build.sh apk      # 输出 dist/hybridfilexfer-rs.apk
./scripts/build.sh windows  # 输出 dist/hybridfilexfer-pc.exe
```

如需构建 debug 签名的 APK：

```bash
BUILD_TYPE=debug ./scripts/build.sh apk
```

### Android Release 签名配置

`android/build_apk.sh` 在 `BUILD_TYPE=release`（默认）下会自动读取 `~/.android/hybridfilexfer-release.env`，或使用以下环境变量：
- `KEYSTORE_PATH`（默认 `~/.android/hybridfilexfer-release.jks`）
- `KEYSTORE_PASS`
- `KEY_ALIAS`（默认 `hybridfilexfer`）
- `KEY_PASS`

### 环境依赖
- **Android APK**：`$ANDROID_HOME`（默认 `$HOME/Android/Sdk`）下的 `build-tools/36.0.0`、`platforms/android-34`、`ndk/27.3.13750724`，以及 Rust target `aarch64-linux-android`。
- **Windows `.exe`**：在 Linux 上需要 `cargo-xwin` 与 Rust target `x86_64-pc-windows-msvc`；在 Windows 上直接使用 `cargo build --release` 即可。

## GitHub Actions 自动发布

仓库已包含 `.github/workflows/release.yml`。在 GitHub 仓库的 **Settings → Secrets and variables → Actions** 中配置以下 4 个 Secrets 后：

- `ANDROID_KEYSTORE_BASE64`
- `ANDROID_KEYSTORE_PASSWORD`
- `ANDROID_KEY_ALIAS`
- `ANDROID_KEY_PASSWORD`

推送版本标签即可自动构建并发布 Release（含 `hybridfilexfer-rs.apk`、`hybridfilexfer-pc.exe` 与 `SHA256SUMS.txt`）：

```bash
git tag v0.1.0
git push origin v0.1.0
```

## 快速示例

直接运行 `hybridfilexfer-pc.exe` 会默认启动本地 Web GUI（`http://127.0.0.1:5742`）并打开浏览器。也可以在命令行使用子命令：

```bash
# 显式启动 Web GUI
hybridfilexfer-pc gui --listen 127.0.0.1:5742

# 推送文件（Windows 下支持 --usb-mode winusb 直连 adbd）
hybridfilexfer-pc push --ctrl 127.0.0.1:5741 --channels 127.0.0.1:5741,192.168.1.10:5741 --streams 2 ./bigfile.mp4 /remote/dir

# 拉取文件
hybridfilexfer-pc pull --ctrl 127.0.0.1:5741 --channels 127.0.0.1:5741,192.168.1.10:5741 --streams 2 /remote/file ./local/dir

# 本地回环压测
hybridfilexfer-pc bench --channels 2 --size-mb 512
```
