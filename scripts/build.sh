#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DIST_DIR="$ROOT_DIR/dist"
MODE="${1:-all}"
BUILD_TYPE="${BUILD_TYPE:-release}"

build_apk() {
  echo "==> Building Android APK ($BUILD_TYPE)..."
  BUILD_TYPE="$BUILD_TYPE" "$ROOT_DIR/android/build_apk.sh"
  mkdir -p "$DIST_DIR"
  if [ "$BUILD_TYPE" = "release" ]; then
    cp "$ROOT_DIR/android/hybridfilexfer-rs.apk" "$DIST_DIR/hybridfilexfer-rs.apk"
    echo "==> Output: $DIST_DIR/hybridfilexfer-rs.apk"
  else
    cp "$ROOT_DIR/android/hybridfilexfer-rs-debug.apk" "$DIST_DIR/hybridfilexfer-rs-debug.apk"
    echo "==> Output: $DIST_DIR/hybridfilexfer-rs-debug.apk"
  fi
}

build_windows() {
  echo "==> Building Windows x86_64 executable (release)..."
  if command -v cargo-xwin >/dev/null 2>&1; then
    cargo xwin build --release --target x86_64-pc-windows-msvc -p hybridfilexfer-pc \
      --manifest-path "$ROOT_DIR/Cargo.toml"
    local src="$ROOT_DIR/target/x86_64-pc-windows-msvc/release/hybridfilexfer-pc.exe"
  else
    cargo build --release --target x86_64-pc-windows-msvc -p hybridfilexfer-pc \
      --manifest-path "$ROOT_DIR/Cargo.toml"
    local src="$ROOT_DIR/target/x86_64-pc-windows-msvc/release/hybridfilexfer-pc.exe"
  fi
  mkdir -p "$DIST_DIR"
  cp "$src" "$DIST_DIR/hybridfilexfer-pc.exe"
  echo "==> Output: $DIST_DIR/hybridfilexfer-pc.exe"
}

case "$MODE" in
  all)
    build_apk
    build_windows
    ;;
  apk)
    build_apk
    ;;
  windows|win|exe)
    build_windows
    ;;
  *)
    echo "Usage: $0 [all|apk|windows]" >&2
    exit 1
    ;;
esac

ls -lh "$DIST_DIR"
