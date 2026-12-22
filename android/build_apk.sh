#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SDK="${ANDROID_HOME:-${ANDROID_SDK_ROOT:-$HOME/Android/Sdk}}"
BUILD_TYPE="${BUILD_TYPE:-release}"

# Load local release signing env file if present (never committed to git).
LOCAL_ENV="$HOME/.android/hybridfilexfer-release.env"
if [ "$BUILD_TYPE" = "release" ] && [ -z "${KEYSTORE_PATH:-}" ] && [ -f "$LOCAL_ENV" ]; then
  # shellcheck disable=SC1090
  source "$LOCAL_ENV"
fi

# Resolve build-tools version (prefer explicit env, then 36.0.0, then latest installed).
if [ -n "${ANDROID_BUILD_TOOLS_VERSION:-}" ]; then
  BUILD_TOOLS="$SDK/build-tools/$ANDROID_BUILD_TOOLS_VERSION"
elif [ -d "$SDK/build-tools/36.0.0" ]; then
  BUILD_TOOLS="$SDK/build-tools/36.0.0"
else
  LATEST_BT="$(ls -1 "$SDK/build-tools" 2>/dev/null | sort -V | tail -n1 || true)"
  BUILD_TOOLS="$SDK/build-tools/$LATEST_BT"
fi

PLATFORM="${ANDROID_PLATFORM_JAR:-$SDK/platforms/android-34/android.jar}"

# Resolve NDK clang path (prefer explicit env, then 27.3.13750724, then latest installed).
if [ -n "${ANDROID_NDK_VERSION:-}" ]; then
  NDK_DIR="$SDK/ndk/$ANDROID_NDK_VERSION"
elif [ -d "$SDK/ndk/27.3.13750724" ]; then
  NDK_DIR="$SDK/ndk/27.3.13750724"
else
  LATEST_NDK="$(ls -1 "$SDK/ndk" 2>/dev/null | sort -V | tail -n1 || true)"
  NDK_DIR="$SDK/ndk/$LATEST_NDK"
fi
NDK_CLANG="$NDK_DIR/toolchains/llvm/prebuilt/linux-x86_64/bin/aarch64-linux-android24-clang"

if [ ! -x "$BUILD_TOOLS/aapt2" ]; then
  echo "error: aapt2 not found under $BUILD_TOOLS" >&2
  exit 1
fi
if [ ! -f "$PLATFORM" ]; then
  echo "error: Android platform jar not found: $PLATFORM" >&2
  exit 1
fi
if [ ! -x "$NDK_CLANG" ]; then
  echo "error: NDK clang not found: $NDK_CLANG" >&2
  exit 1
fi

if [ "$BUILD_TYPE" = "release" ]; then
  KEYSTORE="${KEYSTORE_PATH:-$HOME/.android/hybridfilexfer-release.jks}"
  KEY_ALIAS="${KEY_ALIAS:-hybridfilexfer}"
  KEYSTORE_PASS="${KEYSTORE_PASS:-}"
  KEY_PASS="${KEY_PASS:-$KEYSTORE_PASS}"
  APK_OUT="$ROOT_DIR/android/${APK_NAME:-hybridfilexfer-rs.apk}"
  if [ ! -f "$KEYSTORE" ]; then
    echo "error: release keystore not found: $KEYSTORE" >&2
    echo "Set KEYSTORE_PATH, KEYSTORE_PASS, KEY_ALIAS, KEY_PASS (or run with BUILD_TYPE=debug)." >&2
    exit 1
  fi
  if [ -z "$KEYSTORE_PASS" ] || [ -z "$KEY_PASS" ]; then
    echo "error: KEYSTORE_PASS / KEY_PASS must be set for release signing." >&2
    exit 1
  fi
else
  KEYSTORE="${KEYSTORE_PATH:-$HOME/.android/debug.keystore}"
  KEY_ALIAS="androiddebugkey"
  KEYSTORE_PASS="android"
  KEY_PASS="android"
  APK_OUT="$ROOT_DIR/android/${APK_NAME:-hybridfilexfer-rs-debug.apk}"
  if [ ! -f "$KEYSTORE" ]; then
    keytool -genkeypair -v -keystore "$KEYSTORE" -storepass android -alias androiddebugkey \
      -keypass android -keyalg RSA -keysize 2048 -validity 10000 -dname "CN=Android Debug,O=Android,C=US"
  fi
fi

APP_DIR="$ROOT_DIR/android/app"
OUT="$ROOT_DIR/android/build"
rm -rf "$OUT"
mkdir -p "$OUT/compiled_res" "$OUT/gen" "$OUT/classes" "$OUT/dex" "$OUT/lib/arm64-v8a"

echo "[1/6] Building arm64-v8a Rust daemon (release)..."
CC_aarch64_linux_android="$NDK_CLANG" \
CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$NDK_CLANG" \
cargo build --release --target aarch64-linux-android -p hybridfilexfer-daemon --manifest-path "$ROOT_DIR/Cargo.toml"
cp "$ROOT_DIR/target/aarch64-linux-android/release/hybridfilexfer-daemon" "$OUT/lib/arm64-v8a/libhfx_daemon.so"

echo "[2/6] Compiling & linking Android resources (aapt2)..."
"$BUILD_TOOLS/aapt2" compile --dir "$APP_DIR/src/main/res" -o "$OUT/compiled_res"
"$BUILD_TOOLS/aapt2" link \
  -o "$OUT/unsigned.apk" \
  -I "$PLATFORM" \
  --manifest "$APP_DIR/src/main/AndroidManifest.xml" \
  --java "$OUT/gen" \
  --auto-add-overlay \
  "$OUT"/compiled_res/*.flat

echo "[3/6] Compiling Java sources..."
javac -source 11 -target 11 -encoding UTF-8 \
  -cp "$PLATFORM" \
  -d "$OUT/classes" \
  "$OUT/gen/com/hybridfilexfer/rs/R.java" \
  "$APP_DIR/src/main/java/com/hybridfilexfer/rs/HfxDaemonService.java" \
  "$APP_DIR/src/main/java/com/hybridfilexfer/rs/MainActivity.java"

echo "[4/6] Dexing bytecode (d8)..."
"$BUILD_TOOLS/d8" --lib "$PLATFORM" --min-api 26 --output "$OUT/dex" $(find "$OUT/classes" -name '*.class')

echo "[5/6] Packaging DEX + native libhfx_daemon.so..."
(cd "$OUT/dex" && zip -q -u "$OUT/unsigned.apk" classes.dex)
(cd "$OUT" && zip -q -u -0 "$OUT/unsigned.apk" lib/arm64-v8a/libhfx_daemon.so)

echo "[6/6] Zipalign & signing APK ($BUILD_TYPE)..."
"$BUILD_TOOLS/zipalign" -f -p 4 "$OUT/unsigned.apk" "$OUT/aligned.apk"
"$BUILD_TOOLS/apksigner" sign \
  --ks "$KEYSTORE" \
  --ks-pass "pass:$KEYSTORE_PASS" \
  --ks-key-alias "$KEY_ALIAS" \
  --key-pass "pass:$KEY_PASS" \
  --v1-signing-enabled true \
  --v2-signing-enabled true \
  --v3-signing-enabled true \
  --out "$APK_OUT" \
  "$OUT/aligned.apk"

"$BUILD_TOOLS/apksigner" verify --print-certs "$APK_OUT"
ls -lh "$APK_OUT"
echo "APK ready: $APK_OUT"
