use anyhow::{Context, Result};
use std::path::PathBuf;
use std::process::{Child, Command};
#[cfg(windows)]
use std::os::windows::process::CommandExt;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

fn locate_mpv() -> PathBuf {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.to_path_buf()))
        .unwrap_or_else(|| PathBuf::from("."));

    let candidates = [
        PathBuf::from("tools/mpv/mpv.exe"),
        PathBuf::from("../tools/mpv/mpv.exe"),
        exe_dir.join("tools/mpv/mpv.exe"),
        exe_dir.join("../../../tools/mpv/mpv.exe"),
    ];
    candidates
        .into_iter()
        .find(|p| p.exists())
        .unwrap_or_else(|| PathBuf::from("mpv"))
}

/// Launches mpv with a direct video URL, optional separate audio track, optional subtitle URL,
/// and optional Win32 `wid` to embed directly inside the NewPipe window.
pub fn play_in_mpv(
    title: &str,
    video_url: &str,
    audio_url: Option<&str>,
    subtitle_url: Option<&str>,
    audio_only: bool,
    wid: Option<isize>,
    start_seconds: i64,
) -> Result<Child> {
    let mpv = locate_mpv();
    let mut cmd = Command::new(&mpv);
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);
    cmd.arg("--ytdl=no")
        .arg("--network-timeout=15")
        .arg("--cache=yes")
        .arg("--demuxer-max-bytes=64MiB")
        .arg("--demuxer-max-back-bytes=32MiB")
        .arg("--hr-seek=no")
        .arg(format!("--force-media-title={title}"))
        .arg("--input-ipc-server=\\\\.\\pipe\\rustpipe-mpv");
    if start_seconds > 5 {
        cmd.arg(format!("--start={start_seconds}"));
    }
    if let Some(hwnd) = wid {
        cmd.arg(format!("--wid={hwnd}"))
            .arg("--keep-open=yes")
            .arg("--osc=yes");
    }
    if audio_only {
        cmd.arg("--force-window=yes");
    }
    if let Some(audio) = audio_url {
        cmd.arg(format!("--audio-file={audio}"));
    }
    if let Some(sub) = subtitle_url {
        cmd.arg(format!("--sub-file={sub}"));
    }
    cmd.arg(video_url);
    cmd.spawn()
        .with_context(|| format!("Failed to launch mpv at '{}'.", mpv.display()))
}
