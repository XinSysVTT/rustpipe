use serde::Deserialize;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;
#[cfg(windows)]
use std::os::windows::process::CommandExt;

pub const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const LATEST_RELEASE_API: &str =
    "https://api.github.com/repos/XinSysVTT/rustpipe/releases/latest";

#[derive(Debug, Clone)]
pub struct UpdateInfo {
    pub version: String,
    pub url: String,
    pub zip_url: Option<String>,
    pub zip_sha256: Option<String>,
}

#[derive(Deserialize)]
struct GitHubAsset {
    name: String,
    browser_download_url: String,
    digest: Option<String>,
}

fn extract_sha256_digest(digest: Option<&str>) -> Option<String> {
    let raw = digest?.trim();
    let hex = if raw.len() >= 7 && raw[..7].eq_ignore_ascii_case("sha256:") {
        raw[7..].trim()
    } else {
        raw
    };
    if hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(hex.to_ascii_lowercase())
    } else {
        None
    }
}

/// Self-contained FIPS 180-4 SHA-256 streaming digest helper (zero external dependencies).
fn sha256_hex(mut reader: impl Read) -> std::io::Result<String> {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
        state[5] = state[5].wrapping_add(f);
        state[6] = state[6].wrapping_add(g);
        state[7] = state[7].wrapping_add(h);
    }

    let mut state: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let mut rem = Vec::with_capacity(64);
    let mut total_len: u64 = 0;
    let mut buf = [0u8; 65536];

    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total_len += n as u64;
        let mut slice = &buf[..n];
        if !rem.is_empty() {
            let need = 64 - rem.len();
            if slice.len() >= need {
                rem.extend_from_slice(&slice[..need]);
                let block: [u8; 64] = rem.as_slice().try_into().unwrap();
                compress(&mut state, &block);
                rem.clear();
                slice = &slice[need..];
            } else {
                rem.extend_from_slice(slice);
                continue;
            }
        }
        while slice.len() >= 64 {
            let block: [u8; 64] = slice[..64].try_into().unwrap();
            compress(&mut state, &block);
            slice = &slice[64..];
        }
        if !slice.is_empty() {
            rem.extend_from_slice(slice);
        }
    }

    let bit_len = total_len.wrapping_mul(8);
    rem.push(0x80);
    while (rem.len() % 64) != 56 {
        rem.push(0);
    }
    rem.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in rem.chunks_exact(64) {
        let block: [u8; 64] = chunk.try_into().unwrap();
        compress(&mut state, &block);
    }

    let mut hex = String::with_capacity(64);
    for word in state {
        hex.push_str(&format!("{word:08x}"));
    }
    Ok(hex)
}

#[derive(Deserialize)]
struct GitHubRelease {
    tag_name: String,
    html_url: String,
    #[serde(default)]
    assets: Vec<GitHubAsset>,
}

fn parse_semver(s: &str) -> Option<(u32, u32, u32)> {
    let clean = s.trim().trim_start_matches('v').trim_start_matches('V');
    let mut parts = clean.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next().unwrap_or("0").parse().ok()?;
    let patch_raw = parts.next().unwrap_or("0");
    let patch: u32 = patch_raw
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .unwrap_or(0);
    Some((major, minor, patch))
}

/// Checks GitHub Releases for a newer version of XinSysVTT/rustpipe.
pub fn check_for_update() -> Option<UpdateInfo> {
    let agent = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(6))
        .build();
    let resp = agent
        .get(LATEST_RELEASE_API)
        .set("User-Agent", "rustpipe")
        .set("Accept", "application/vnd.github+json")
        .call()
        .ok()?;
    let raw = resp.into_string().ok()?;
    let rel: GitHubRelease = serde_json::from_str(&raw).ok()?;

    let current = parse_semver(CURRENT_VERSION)?;
    let latest = parse_semver(&rel.tag_name)?;
    if latest > current {
        let asset = rel
            .assets
            .into_iter()
            .find(|a| a.name.to_lowercase().ends_with(".zip"));
        let zip_sha256 = asset
            .as_ref()
            .and_then(|a| extract_sha256_digest(a.digest.as_deref()));
        let zip_url = asset.map(|a| a.browser_download_url);
        Some(UpdateInfo {
            version: rel.tag_name,
            url: rel.html_url,
            zip_url,
            zip_sha256,
        })
    } else {
        None
    }
}

/// Downloads the release zip, optionally verifies its SHA-256 digest, extracts it to a temp
/// directory, and spawns a detached PowerShell helper that waits for this process to exit,
/// stops any lingering bundled `mpv`/`java` processes in the install folder, overwrites the
/// install folder, and relaunches rustpipe.exe.
pub fn download_and_apply_update(
    zip_url: &str,
    expected_sha256: Option<&str>,
    mut on_progress: impl FnMut(u64, u64),
) -> Result<(), String> {
    let exe_path = std::env::current_exe().map_err(|e| e.to_string())?;
    let install_dir = exe_path
        .parent()
        .ok_or("Could not determine install directory")?
        .to_path_buf();

    let temp_root = std::env::temp_dir().join(format!("rustpipe-updater-{}", std::process::id()));
    let _ = fs::remove_dir_all(&temp_root);
    fs::create_dir_all(&temp_root).map_err(|e| e.to_string())?;
    if !zip_url.starts_with("https://github.com/XinSysVTT/rustpipe/") {
        let _ = fs::remove_dir_all(&temp_root);
        return Err("Refusing update download from untrusted URL.".into());
    }

    let zip_file = temp_root.join("update.zip");
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(15))
        .timeout_read(Duration::from_secs(60))
        .build();
    let resp = agent
        .get(zip_url)
        .set("User-Agent", "rustpipe")
        .call()
        .map_err(|e| {
            let _ = fs::remove_dir_all(&temp_root);
            e.to_string()
        })?;
    let total: u64 = resp
        .header("Content-Length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let mut reader = resp.into_reader();
    let mut file = File::create(&zip_file).map_err(|e| {
        let _ = fs::remove_dir_all(&temp_root);
        e.to_string()
    })?;
    let mut buf = [0u8; 65536];
    let mut downloaded: u64 = 0;
    let mut last_report: u64 = 0;
    loop {
        let n = match reader.read(&mut buf) {
            Ok(n) => n,
            Err(e) => {
                drop(file);
                let _ = fs::remove_dir_all(&temp_root);
                return Err(e.to_string());
            }
        };
        if n == 0 {
            break;
        }
        if let Err(e) = file.write_all(&buf[..n]) {
            drop(file);
            let _ = fs::remove_dir_all(&temp_root);
            return Err(e.to_string());
        }
        downloaded += n as u64;
        if downloaded - last_report >= 512 * 1024 || (total > 0 && downloaded >= total) {
            last_report = downloaded;
            on_progress(downloaded, total);
        }
    }
    drop(file);

    if total > 0 && downloaded != total {
        let _ = fs::remove_dir_all(&temp_root);
        return Err(format!(
            "Incomplete update download ({downloaded}/{total} bytes)."
        ));
    }

    if let Some(expected) = expected_sha256.and_then(|s| extract_sha256_digest(Some(s))) {
        let actual = File::open(&zip_file)
            .and_then(sha256_hex)
            .map_err(|e| {
                let _ = fs::remove_dir_all(&temp_root);
                format!("Failed to hash downloaded update: {e}")
            })?;
        if actual != expected {
            let _ = fs::remove_dir_all(&temp_root);
            return Err(format!(
                "Update checksum mismatch (expected {expected}, got {actual})."
            ));
        }
    }

    let extract_dir = temp_root.join("extracted");
    fs::create_dir_all(&extract_dir).map_err(|e| {
        let _ = fs::remove_dir_all(&temp_root);
        e.to_string()
    })?;

    let mut tar_cmd = Command::new("tar.exe");
    tar_cmd
        .arg("-xf")
        .arg(&zip_file)
        .arg("-C")
        .arg(&extract_dir);
    #[cfg(windows)]
    tar_cmd.creation_flags(0x0800_0000);
    let tar_ok = tar_cmd.status().map_err(|e| {
        let _ = fs::remove_dir_all(&temp_root);
        format!("Failed to extract update zip: {e}")
    })?;
    if !tar_ok.success() {
        let _ = fs::remove_dir_all(&temp_root);
        return Err("Failed to extract update archive.".into());
    }

    // Locate extracted rustpipe folder (zip contains `rustpipe/...`)
    let src_dir: PathBuf = if extract_dir.join("rustpipe").join("rustpipe.exe").exists() {
        extract_dir.join("rustpipe")
    } else {
        extract_dir.clone()
    };
    if !src_dir.join("rustpipe.exe").exists() {
        let _ = fs::remove_dir_all(&temp_root);
        return Err("Update archive does not contain rustpipe.exe.".into());
    }

    let pid = std::process::id();
    let script_path = temp_root.join("apply.ps1");
    let escaped_install = install_dir.display().to_string().replace('\'', "''");
    let script = format!(
        "\u{FEFF}$ErrorActionPreference = 'Stop'\n\
         $pidToWait = {pid}\n\
         $installDir = '{escaped_install}'\n\
         $installPrefix = $installDir.TrimEnd('\\') + '\\'\n\
         try {{\n\
           try {{ Wait-Process -Id $pidToWait -Timeout 15 -ErrorAction SilentlyContinue }} catch {{}}\n\
           Start-Sleep -Milliseconds 400\n\
           try {{ Get-Process -Name mpv, java -ErrorAction SilentlyContinue | Where-Object {{ $_.Path -and $_.Path.StartsWith($installPrefix, [System.StringComparison]::OrdinalIgnoreCase) }} | Stop-Process -Force -ErrorAction SilentlyContinue }} catch {{}}\n\
           Start-Sleep -Milliseconds 200\n\
           Get-ChildItem -LiteralPath '{src_esc}' -Force | Copy-Item -Destination $installDir -Recurse -Force\n\
           Start-Process -FilePath '{exe_esc}' -WorkingDirectory $installDir\n\
         }} catch {{\n\
           Add-Type -AssemblyName PresentationFramework -ErrorAction SilentlyContinue\n\
           [System.Windows.MessageBox]::Show(\"RustPipe update failed: $($_.Exception.Message)\", 'RustPipe Updater') | Out-Null\n\
         }} finally {{\n\
           Remove-Item -LiteralPath '{tmp_esc}' -Recurse -Force -ErrorAction SilentlyContinue\n\
         }}\n",
        src_esc = src_dir.display().to_string().replace('\'', "''"),
        exe_esc = exe_path.display().to_string().replace('\'', "''"),
        tmp_esc = temp_root.display().to_string().replace('\'', "''"),
    );
    if let Err(e) = fs::write(&script_path, script) {
        let _ = fs::remove_dir_all(&temp_root);
        return Err(e.to_string());
    }

    let mut ps = Command::new("powershell.exe");
    ps.args([
        "-NoProfile",
        "-ExecutionPolicy",
        "Bypass",
        "-WindowStyle",
        "Hidden",
        "-File",
        &script_path.to_string_lossy(),
    ]);
    #[cfg(windows)]
    ps.creation_flags(0x0800_0000);
    if let Err(e) = ps.spawn() {
        let _ = fs::remove_dir_all(&temp_root);
        return Err(format!("Failed to launch updater script: {e}"));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_semver_compares_versions_accurately() {
        assert!(parse_semver("v0.2.0").unwrap() > parse_semver("v0.1.0").unwrap());
        assert!(parse_semver("0.10.0").unwrap() > parse_semver("0.2.0").unwrap());
        assert_eq!(parse_semver("V1.2.3-beta"), Some((1, 2, 3)));
        assert_eq!(parse_semver("not-a-version"), None);
    }

    #[test]
    fn extract_sha256_digest_validates_and_normalizes() {
        let valid = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        assert_eq!(
            extract_sha256_digest(Some(&format!("sha256:{}", valid.to_ascii_uppercase()))),
            Some(valid.to_string())
        );
        assert_eq!(extract_sha256_digest(Some(valid)), Some(valid.to_string()));
        assert_eq!(extract_sha256_digest(Some("sha256:too-short")), None);
        assert_eq!(extract_sha256_digest(None), None);
    }

    #[test]
    fn sha256_hex_matches_nist_vectors() {
        assert_eq!(
            sha256_hex(std::io::Cursor::new(b"")).unwrap(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(std::io::Cursor::new(b"abc")).unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
