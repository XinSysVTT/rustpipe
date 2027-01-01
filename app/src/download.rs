use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::PathBuf;

pub fn sanitize_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if c.is_control() => '_',
            _ => c,
        })
        .collect();
    let trimmed = cleaned.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        "video".to_string()
    } else {
        trimmed.chars().take(120).collect()
    }
}

pub fn downloads_dir() -> PathBuf {
    if let Ok(profile) = std::env::var("USERPROFILE") {
        let dl = PathBuf::from(profile).join("Downloads").join("RustPipe");
        if fs::create_dir_all(&dl).is_ok() {
            return dl;
        }
    }
    let fallback = PathBuf::from("downloads");
    let _ = fs::create_dir_all(&fallback);
    fallback
}

/// Downloads a direct stream URL to disk, invoking `on_progress(downloaded_bytes, total_bytes)`.
pub fn download_stream(
    url: &str,
    title: &str,
    ext: &str,
    mut on_progress: impl FnMut(u64, u64),
) -> Result<PathBuf, String> {
    let dir = downloads_dir();
    let filename = format!("{}.{ext}", sanitize_filename(title));
    let path = dir.join(filename);

    let resp = ureq::get(url).call().map_err(|e| e.to_string())?;
    let total: u64 = resp
        .header("Content-Length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    let mut reader = resp.into_reader();
    let mut file = File::create(&path).map_err(|e| e.to_string())?;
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
        if downloaded - last_report >= 256 * 1024 || (total > 0 && downloaded >= total) {
            last_report = downloaded;
            on_progress(downloaded, total);
        }
    }
    on_progress(downloaded, total.max(downloaded));
    Ok(path)
}
