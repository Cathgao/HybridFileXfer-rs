//! Zero-dependency Windows PE resource generator for `hybridfilexfer-pc`.
//!
//! Emits a standard 32-bit `.res` resource file containing:
//! - `RT_VERSION` (`VS_VERSIONINFO` / `StringFileInfo` / `VarFileInfo`)
//! - `RT_ICON` + `RT_GROUP_ICON` extracted from `app.ico`
//! - `RT_MANIFEST` (`asInvoker`, Windows 7–11 compatibility, `longPathAware`)
//!
//! Writing the `.res` binary directly in Rust avoids external `rc.exe`/`windres`
//! requirements and works identically on native Windows MSVC and Linux `cargo-xwin`.

use std::env;
use std::fs;
use std::path::PathBuf;

const RT_ICON: u16 = 3;
const RT_GROUP_ICON: u16 = 14;
const RT_VERSION: u16 = 16;
const RT_MANIFEST: u16 = 24;

const LANG_EN_US: u16 = 0x0409;
const CODEPAGE_UNICODE: u16 = 0x04B0;

const MEM_MOVEABLE_PURE: u16 = 0x0030;
const MEM_MOVEABLE_DISCARDABLE: u16 = 0x1010;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=app.ico");
    println!("cargo:rerun-if-changed=Cargo.toml");

    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os != "windows" {
        return;
    }

    let pkg_version = env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "0.1.0".into());
    let (maj, min, pat, bld) = parse_version(&pkg_version);
    let file_ver_str = format!("{maj}.{min}.{pat}.{bld}");

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
    let out_dir = PathBuf::from(env::var("OUT_DIR").unwrap());
    let res_path = out_dir.join("hybridfilexfer-pc.res");

    let mut res = Vec::new();
    // Mandatory 32-byte null resource header at start of every 32-bit .res file.
    write_resource(&mut res, 0, 0, 0, 0, &[]);

    // 1. Version info (RT_VERSION, ID 1)
    let version_blob = build_version_info(
        (maj, min, pat, bld),
        &[
            ("CompanyName", "HybridFileXfer-rs"),
            ("FileDescription", "HybridFileXfer-rs PC Client (HFX2 Multi-Track File Transfer)"),
            ("FileVersion", &file_ver_str),
            ("InternalName", "hybridfilexfer-pc"),
            ("LegalCopyright", "Copyright (c) HybridFileXfer-rs contributors. GPL-3.0-or-later."),
            ("OriginalFilename", "hybridfilexfer-pc.exe"),
            ("ProductName", "HybridFileXfer-rs"),
            ("ProductVersion", &pkg_version),
        ],
    );
    write_resource(
        &mut res,
        RT_VERSION,
        1,
        MEM_MOVEABLE_PURE,
        LANG_EN_US,
        &version_blob,
    );

    // 2. Application icon (RT_ICON + RT_GROUP_ICON)
    let ico_path = manifest_dir.join("app.ico");
    if let Ok(ico_bytes) = fs::read(&ico_path) {
        if let Some((grp_blob, icon_blobs)) = parse_ico(&ico_bytes) {
            for (idx, blob) in icon_blobs.iter().enumerate() {
                write_resource(
                    &mut res,
                    RT_ICON,
                    (idx + 1) as u16,
                    MEM_MOVEABLE_DISCARDABLE,
                    LANG_EN_US,
                    blob,
                );
            }
            write_resource(
                &mut res,
                RT_GROUP_ICON,
                1,
                MEM_MOVEABLE_DISCARDABLE,
                LANG_EN_US,
                &grp_blob,
            );
        } else {
            println!("cargo:warning=failed to parse app.ico; skipping icon resource");
        }
    }

    // 3. Application manifest (RT_MANIFEST, ID 1)
    let manifest_xml = build_manifest(&file_ver_str);
    write_resource(
        &mut res,
        RT_MANIFEST,
        1,
        MEM_MOVEABLE_PURE,
        LANG_EN_US,
        manifest_xml.as_bytes(),
    );

    fs::write(&res_path, &res).expect("failed to write .res file");

    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    if target_env == "msvc" {
        println!("cargo:rustc-link-arg-bins={}", res_path.display());
    } else if target_env == "gnu" {
        let obj_path = out_dir.join("hybridfilexfer-pc-res.o");
        let windres = env::var("WINDRES").unwrap_or_else(|_| "windres".into());
        let status = std::process::Command::new(&windres)
            .args([
                "-i",
                res_path.to_str().unwrap(),
                "-o",
                obj_path.to_str().unwrap(),
                "-O",
                "coff",
            ])
            .status();
        match status {
            Ok(s) if s.success() => {
                println!("cargo:rustc-link-arg-bins={}", obj_path.display());
            }
            _ => {
                println!("cargo:warning=windres not available for gnu target; skipping PE resources");
            }
        }
    }
}

fn parse_version(v: &str) -> (u16, u16, u16, u16) {
    let core = v.split(['-', '+']).next().unwrap_or(v);
    let mut parts = core.split('.').map(|p| p.parse::<u16>().unwrap_or(0));
    (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    )
}

fn align4(buf: &mut Vec<u8>) {
    while buf.len() % 4 != 0 {
        buf.push(0);
    }
}

fn push_utf16_nul(buf: &mut Vec<u8>, s: &str) -> usize {
    let mut units = 0usize;
    for u in s.encode_utf16() {
        buf.extend_from_slice(&u.to_le_bytes());
        units += 1;
    }
    buf.extend_from_slice(&0u16.to_le_bytes());
    units + 1
}

fn patch_u16(buf: &mut [u8], offset: usize, value: u16) {
    let b = value.to_le_bytes();
    buf[offset] = b[0];
    buf[offset + 1] = b[1];
}

fn write_resource(
    out: &mut Vec<u8>,
    type_id: u16,
    name_id: u16,
    memory_flags: u16,
    lang_id: u16,
    data: &[u8],
) {
    out.extend_from_slice(&(data.len() as u32).to_le_bytes()); // DataSize
    out.extend_from_slice(&32u32.to_le_bytes()); // HeaderSize
    out.extend_from_slice(&0xFFFFu16.to_le_bytes());
    out.extend_from_slice(&type_id.to_le_bytes());
    out.extend_from_slice(&0xFFFFu16.to_le_bytes());
    out.extend_from_slice(&name_id.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes()); // DataVersion
    out.extend_from_slice(&memory_flags.to_le_bytes()); // MemoryFlags
    out.extend_from_slice(&lang_id.to_le_bytes()); // LanguageId
    out.extend_from_slice(&0u32.to_le_bytes()); // Version
    out.extend_from_slice(&0u32.to_le_bytes()); // Characteristics
    out.extend_from_slice(data);
    align4(out);
}

fn build_version_info(ver: (u16, u16, u16, u16), strings: &[(&str, &str)]) -> Vec<u8> {
    let (maj, min, pat, bld) = ver;
    let ver_ms = ((maj as u32) << 16) | (min as u32);
    let ver_ls = ((pat as u32) << 16) | (bld as u32);

    let mut fixed = Vec::with_capacity(52);
    fixed.extend_from_slice(&0xFEEF_04BDu32.to_le_bytes()); // dwSignature
    fixed.extend_from_slice(&0x0001_0000u32.to_le_bytes()); // dwStrucVersion
    fixed.extend_from_slice(&ver_ms.to_le_bytes()); // dwFileVersionMS
    fixed.extend_from_slice(&ver_ls.to_le_bytes()); // dwFileVersionLS
    fixed.extend_from_slice(&ver_ms.to_le_bytes()); // dwProductVersionMS
    fixed.extend_from_slice(&ver_ls.to_le_bytes()); // dwProductVersionLS
    fixed.extend_from_slice(&0x0000_003Fu32.to_le_bytes()); // dwFileFlagsMask
    fixed.extend_from_slice(&0u32.to_le_bytes()); // dwFileFlags
    fixed.extend_from_slice(&0x0004_0004u32.to_le_bytes()); // dwFileOS (VOS_NT_WINDOWS32)
    fixed.extend_from_slice(&0x0000_0001u32.to_le_bytes()); // dwFileType (VFT_APP)
    fixed.extend_from_slice(&0u32.to_le_bytes()); // dwFileSubtype
    fixed.extend_from_slice(&0u32.to_le_bytes()); // dwFileDateMS
    fixed.extend_from_slice(&0u32.to_le_bytes()); // dwFileDateLS

    let mut buf = Vec::with_capacity(1024);
    let root_start = buf.len();
    buf.extend_from_slice(&0u16.to_le_bytes()); // wLength (patched)
    buf.extend_from_slice(&(fixed.len() as u16).to_le_bytes()); // wValueLength
    buf.extend_from_slice(&0u16.to_le_bytes()); // wType = binary
    push_utf16_nul(&mut buf, "VS_VERSION_INFO");
    align4(&mut buf);
    buf.extend_from_slice(&fixed);
    align4(&mut buf);

    // StringFileInfo
    let sfi_start = buf.len();
    buf.extend_from_slice(&0u16.to_le_bytes()); // wLength (patched)
    buf.extend_from_slice(&0u16.to_le_bytes()); // wValueLength
    buf.extend_from_slice(&1u16.to_le_bytes()); // wType = text
    push_utf16_nul(&mut buf, "StringFileInfo");
    align4(&mut buf);

    // StringTable ("040904B0")
    let st_start = buf.len();
    buf.extend_from_slice(&0u16.to_le_bytes()); // wLength (patched)
    buf.extend_from_slice(&0u16.to_le_bytes()); // wValueLength
    buf.extend_from_slice(&1u16.to_le_bytes()); // wType = text
    push_utf16_nul(&mut buf, &format!("{LANG_EN_US:04X}{CODEPAGE_UNICODE:04X}"));
    align4(&mut buf);

    for &(k, v) in strings {
        let entry_start = buf.len();
        buf.extend_from_slice(&0u16.to_le_bytes()); // wLength (patched)
        let val_len_off = buf.len();
        buf.extend_from_slice(&0u16.to_le_bytes()); // wValueLength in UTF-16 code units (patched)
        buf.extend_from_slice(&1u16.to_le_bytes()); // wType = text
        push_utf16_nul(&mut buf, k);
        align4(&mut buf);
        let units = push_utf16_nul(&mut buf, v);
        patch_u16(&mut buf, val_len_off, units as u16);
        let entry_len = (buf.len() - entry_start) as u16;
        patch_u16(&mut buf, entry_start, entry_len);
        align4(&mut buf);
    }

    let st_len = (buf.len() - st_start) as u16;
    patch_u16(&mut buf, st_start, st_len);
    let sfi_len = (buf.len() - sfi_start) as u16;
    patch_u16(&mut buf, sfi_start, sfi_len);
    align4(&mut buf);

    // VarFileInfo
    let vfi_start = buf.len();
    buf.extend_from_slice(&0u16.to_le_bytes()); // wLength (patched)
    buf.extend_from_slice(&0u16.to_le_bytes()); // wValueLength
    buf.extend_from_slice(&1u16.to_le_bytes()); // wType = text
    push_utf16_nul(&mut buf, "VarFileInfo");
    align4(&mut buf);

    // Var ("Translation")
    let var_start = buf.len();
    buf.extend_from_slice(&0u16.to_le_bytes()); // wLength (patched)
    buf.extend_from_slice(&4u16.to_le_bytes()); // wValueLength (2x u16)
    buf.extend_from_slice(&0u16.to_le_bytes()); // wType = binary
    push_utf16_nul(&mut buf, "Translation");
    align4(&mut buf);
    buf.extend_from_slice(&LANG_EN_US.to_le_bytes());
    buf.extend_from_slice(&CODEPAGE_UNICODE.to_le_bytes());
    let var_len = (buf.len() - var_start) as u16;
    patch_u16(&mut buf, var_start, var_len);
    align4(&mut buf);

    let vfi_len = (buf.len() - vfi_start) as u16;
    patch_u16(&mut buf, vfi_start, vfi_len);

    let root_len = (buf.len() - root_start) as u16;
    patch_u16(&mut buf, root_start, root_len);
    buf
}

fn parse_ico(bytes: &[u8]) -> Option<(Vec<u8>, Vec<Vec<u8>>)> {
    if bytes.len() < 6 {
        return None;
    }
    let reserved = u16::from_le_bytes([bytes[0], bytes[1]]);
    let ico_type = u16::from_le_bytes([bytes[2], bytes[3]]);
    let count = u16::from_le_bytes([bytes[4], bytes[5]]) as usize;
    if reserved != 0 || ico_type != 1 || count == 0 {
        return None;
    }
    if bytes.len() < 6 + count * 16 {
        return None;
    }

    let mut grp = Vec::with_capacity(6 + count * 14);
    grp.extend_from_slice(&0u16.to_le_bytes()); // idReserved
    grp.extend_from_slice(&1u16.to_le_bytes()); // idType = icon
    grp.extend_from_slice(&(count as u16).to_le_bytes()); // idCount

    let mut icons = Vec::with_capacity(count);
    for i in 0..count {
        let base = 6 + i * 16;
        let width = bytes[base];
        let height = bytes[base + 1];
        let color_count = bytes[base + 2];
        let resv = bytes[base + 3];
        let planes = u16::from_le_bytes([bytes[base + 4], bytes[base + 5]]);
        let bit_count = u16::from_le_bytes([bytes[base + 6], bytes[base + 7]]);
        let size = u32::from_le_bytes(bytes[base + 8..base + 12].try_into().ok()?) as usize;
        let offset = u32::from_le_bytes(bytes[base + 12..base + 16].try_into().ok()?) as usize;
        if offset.checked_add(size)? > bytes.len() {
            return None;
        }
        let icon_id = (i + 1) as u16;
        grp.push(width);
        grp.push(height);
        grp.push(color_count);
        grp.push(resv);
        grp.extend_from_slice(&planes.to_le_bytes());
        grp.extend_from_slice(&bit_count.to_le_bytes());
        grp.extend_from_slice(&(size as u32).to_le_bytes());
        grp.extend_from_slice(&icon_id.to_le_bytes());
        icons.push(bytes[offset..offset + size].to_vec());
    }
    Some((grp, icons))
}

fn build_manifest(file_ver: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<assembly xmlns="urn:schemas-microsoft-com:asm.v1" manifestVersion="1.0">
  <assemblyIdentity
    version="{file_ver}"
    processorArchitecture="*"
    name="HybridFileXfer.PC"
    type="win32"/>
  <description>HybridFileXfer-rs PC Client</description>
  <trustInfo xmlns="urn:schemas-microsoft-com:asm.v3">
    <security>
      <requestedPrivileges>
        <requestedExecutionLevel level="asInvoker" uiAccess="false"/>
      </requestedPrivileges>
    </security>
  </trustInfo>
  <compatibility xmlns="urn:schemas-microsoft-com:compatibility.v1">
    <application>
      <supportedOS Id="{{8e0f7a12-bfb3-4fe8-b9a5-48fd50a15a9a}}"/>
      <supportedOS Id="{{1f676c76-80e1-4239-95bb-83d0f6d0da78}}"/>
      <supportedOS Id="{{4a2f28e3-53b9-4441-ba9c-d69d4a4a6e38}}"/>
      <supportedOS Id="{{35138b9a-5d96-4fbd-8e2d-a2440225f93a}}"/>
    </application>
  </compatibility>
  <application xmlns="urn:schemas-microsoft-com:asm.v3">
    <windowsSettings>
      <longPathAware xmlns="http://schemas.microsoft.com/SMI/2016/WindowsSettings">true</longPathAware>
    </windowsSettings>
  </application>
</assembly>
"#
    )
}
