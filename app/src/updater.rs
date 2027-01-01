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
}

#[derive(Deserialize)]
struct GitHubAsset {
    name: String,
    browser_download_url: String,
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
        let zip_url = rel
            .assets
            .into_iter()
            .find(|a| a.name.to_lowercase().ends_with(".zip"))
            .map(|a| a.browser_download_url);
        Some(UpdateInfo {
            version: rel.tag_name,
            url: rel.html_url,
            zip_url,
        })
    } else {
        None
    }
}

/// Downloads the release zip, extracts it to a temp directory, and spawns a detached PowerShell
/// helper that waits for this process to exit, overwrites the install folder, and relaunches rustpipe.exe.
pub fn download_and_apply_update(
    zip_url: &str,
    mut on_progress: impl FnMut(u64, u64),
) -> Result<(), String> {
    let exe_path = std::env::current_exe().map_err(|e| e.to_string())?;
    let install_dir = exe_path
        .parent()
        .ok_or("Could not determine install directory")?
        .to_path_buf();

    let temp_root = std::env::temp_dir().join("rustpipe-updater");
    let _ = fs::remove_dir_all(&temp_root);
    fs::create_dir_all(&temp_root).map_err(|e| e.to_string())?;

    let zip_file = temp_root.join("update.zip");
    let resp = ureq::get(zip_url)
        .set("User-Agent", "rustpipe")
        .call()
        .map_err(|e| e.to_string())?;
    let total: u64 = resp
        .header("Content-Length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let mut reader = resp.into_reader();
    let mut file = File::create(&zip_file).map_err(|e| e.to_string())?;
    let mut buf = [0u8; 65536];
    let mut downloaded: u64 = 0;
    let mut last_report: u64 = 0;
    loop {
        let n = reader.read(&mut buf).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        file.write_all(&buf[..n]).map_err(|e| e.to_string())?;
        downloaded += n as u64;
        if downloaded - last_report >= 512 * 1024 || (total > 0 && downloaded >= total) {
            last_report = downloaded;
            on_progress(downloaded, total);
        }
    }
    drop(file);

    let extract_dir = temp_root.join("extracted");
    fs::create_dir_all(&extract_dir).map_err(|e| e.to_string())?;

    let mut tar_cmd = Command::new("tar.exe");
    tar_cmd
        .arg("-xf")
        .arg(&zip_file)
        .arg("-C")
        .arg(&extract_dir);
    #[cfg(windows)]
    tar_cmd.creation_flags(0x0800_0000);
    let tar_ok = tar_cmd
        .status()
        .map_err(|e| format!("Failed to extract update zip: {e}"))?;
    if !tar_ok.success() {
        return Err("Failed to extract update archive.".into());
    }

    // Locate extracted rustpipe folder (zip contains `rustpipe/...`)
    let src_dir: PathBuf = if extract_dir.join("rustpipe").join("rustpipe.exe").exists() {
        extract_dir.join("rustpipe")
    } else {
        extract_dir.clone()
    };

    let pid = std::process::id();
    let script_path = temp_root.join("apply.ps1");
    let script = format!(
        "\u{FEFF}$ErrorActionPreference = 'Stop'\n\
         $pidToWait = {pid}\n\
         try {{ Wait-Process -Id $pidToWait -Timeout 15 -ErrorAction SilentlyContinue }} catch {{}}\n\
         Start-Sleep -Milliseconds 400\n\
         Copy-Item -Path '{}\\*' -Destination '{}' -Recurse -Force\n\
         Start-Process -FilePath '{}' -WorkingDirectory '{}'\n\
         Remove-Item -Path '{}' -Recurse -Force -ErrorAction SilentlyContinue\n",
        src_dir.display().to_string().replace('\'', "''"),
        install_dir.display().to_string().replace('\'', "''"),
        exe_path.display().to_string().replace('\'', "''"),
        install_dir.display().to_string().replace('\'', "''"),
        temp_root.display().to_string().replace('\'', "''"),
    );
    fs::write(&script_path, script).map_err(|e| e.to_string())?;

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
    ps.spawn()
        .map_err(|e| format!("Failed to launch updater script: {e}"))?;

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
}
