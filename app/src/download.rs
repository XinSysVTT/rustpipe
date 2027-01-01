use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::time::Duration;

const RESERVED_WINDOWS_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

pub fn sanitize_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if c.is_control() => '_',
            _ => c,
        })
        .collect();
    // Truncate first, THEN strip trailing whitespace/dots so truncation never leaves an invalid Windows name
    let truncated: String = cleaned.chars().take(120).collect();
    let trimmed = truncated.trim().trim_end_matches('.');
    if trimmed.is_empty() {
        return "video".to_string();
    }
    let upper = trimmed.to_ascii_uppercase();
    if RESERVED_WINDOWS_NAMES.contains(&upper.as_str()) {
        format!("_{trimmed}")
    } else {
        trimmed.to_string()
    }
}

/// Derives the container extension from a googlevideo stream URL's `mime` query parameter.
pub fn ext_from_url(url: &str, audio_only: bool) -> &'static str {
    let lower = url.to_ascii_lowercase();
    if audio_only {
        if lower.contains("mime=audio%2fwebm") || lower.contains("mime=audio/webm") {
            "opus"
        } else {
            "m4a"
        }
    } else if lower.contains("mime=video%2fwebm") || lower.contains("mime=video/webm") {
        "webm"
    } else {
        "mp4"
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

fn unique_path(dir: &std::path::Path, stem: &str, ext: &str) -> PathBuf {
    let first = dir.join(format!("{stem}.{ext}"));
    if !first.exists() {
        return first;
    }
    for i in 1..10_000 {
        let candidate = dir.join(format!("{stem} ({i}).{ext}"));
        if !candidate.exists() {
            return candidate;
        }
    }
    first
}

/// Downloads a direct stream URL to disk, invoking `on_progress(downloaded_bytes, total_bytes)`.
pub fn download_stream(
    url: &str,
    title: &str,
    ext: &str,
    mut on_progress: impl FnMut(u64, u64),
) -> Result<PathBuf, String> {
    let dir = downloads_dir();
    let stem = sanitize_filename(title);
    let path = unique_path(&dir, &stem, ext);

    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(15))
        .timeout_read(Duration::from_secs(30))
        .build();
    let resp = agent.get(url).call().map_err(|e| e.to_string())?;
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
        let n = match reader.read(&mut buf) {
            Ok(n) => n,
            Err(e) => {
                drop(file);
                let _ = fs::remove_file(&path);
                return Err(e.to_string());
            }
        };
        if n == 0 {
            break;
        }
        if let Err(e) = file.write_all(&buf[..n]) {
            drop(file);
            let _ = fs::remove_file(&path);
            return Err(e.to_string());
        }
        downloaded += n as u64;
        if downloaded - last_report >= 256 * 1024 || (total > 0 && downloaded >= total) {
            last_report = downloaded;
            on_progress(downloaded, total);
        }
    }
    drop(file);

    if total > 0 && downloaded != total {
        let _ = fs::remove_file(&path);
        return Err(format!("Incomplete download ({downloaded}/{total} bytes)"));
    }

    on_progress(downloaded, total.max(downloaded));
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_filename_handles_reserved_chars_and_edges() {
        assert_eq!(sanitize_filename("a/b\\c:d*e?f\"g<h>i|j"), "a_b_c_d_e_f_g_h_i_j");
        assert_eq!(sanitize_filename("  hello...  "), "hello");
        assert_eq!(sanitize_filename(""), "video");
        assert_eq!(sanitize_filename("..."), "video");
        assert_eq!(sanitize_filename("CON"), "_CON");
        assert_eq!(sanitize_filename("nul"), "_nul");
        assert_eq!(sanitize_filename("COM1"), "_COM1");
        let long_trailing = format!("{}....", "x".repeat(118));
        assert_eq!(sanitize_filename(&long_trailing), "x".repeat(118));
        let long = "x".repeat(200);
        assert_eq!(sanitize_filename(&long).len(), 120);
    }

    #[test]
    fn ext_from_url_detects_container() {
        assert_eq!(ext_from_url("https://rr.googlevideo.com/v?mime=video%2Fmp4", false), "mp4");
        assert_eq!(ext_from_url("https://rr.googlevideo.com/v?mime=video%2Fwebm", false), "webm");
        assert_eq!(ext_from_url("https://rr.googlevideo.com/a?mime=audio%2Fwebm", true), "opus");
        assert_eq!(ext_from_url("https://rr.googlevideo.com/a?mime=audio%2Fmp4", true), "m4a");
    }
}
