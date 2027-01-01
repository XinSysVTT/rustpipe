use anyhow::{Context, Result};
use std::fs;
use std::path::PathBuf;
use std::process::{Child, Command};
#[cfg(windows)]
use std::os::windows::process::CommandExt;

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

const INPUT_CONF: &str = "\
MBTN_LEFT cycle pause
MBTN_LEFT_DBL ignore
WHEEL_UP add volume 5
WHEEL_DOWN add volume -5
SPACE cycle pause
k cycle pause
j seek -10
l seek 10
LEFT seek -10
RIGHT seek 10
UP add volume 5
DOWN add volume -5
m cycle mute
c cycle sub-visibility
0 seek 0 absolute-percent
1 seek 10 absolute-percent
2 seek 20 absolute-percent
3 seek 30 absolute-percent
4 seek 40 absolute-percent
5 seek 50 absolute-percent
6 seek 60 absolute-percent
7 seek 70 absolute-percent
8 seek 80 absolute-percent
9 seek 90 absolute-percent
";

fn ensure_input_conf() -> Option<PathBuf> {
    let path = crate::paths::data_dir().join("mpv-input.conf");
    fs::write(&path, INPUT_CONF).ok()?;
    Some(path)
}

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
/// and optional Win32 `wid` to embed directly inside the RustPipe window.
pub fn play_in_mpv(
    title: &str,
    video_url: &str,
    audio_url: Option<&str>,
    subtitle_url: Option<&str>,
    audio_only: bool,
    wid: Option<isize>,
    ipc_pipe: Option<&str>,
    start_seconds: i64,
    volume: f32,
    muted: bool,
    audio_delay_ms: i32,
) -> Result<Child> {
    let mpv = locate_mpv();
    let mut cmd = Command::new(&mpv);
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);
    cmd.arg("--ytdl=no")
        .arg("--network-timeout=15")
        .arg("--no-window-dragging")
        .arg("--cache=yes")
        .arg("--demuxer-readahead-secs=600")
        .arg("--demuxer-max-bytes=256MiB")
        .arg("--demuxer-max-back-bytes=128MiB")
        .arg("--hr-seek=absolute")
        .arg("--osd-level=1")
        .arg(format!("--volume={:.0}", volume.clamp(0.0, 130.0)))
        .arg(format!("--force-media-title={title}"));
    if audio_delay_ms != 0 {
        let secs = (audio_delay_ms.clamp(-2000, 2000) as f64) / 1000.0;
        cmd.arg(format!("--audio-delay={secs:.3}"));
    }
    if let Some(pipe) = ipc_pipe {
        cmd.arg(format!("--input-ipc-server={pipe}"));
    }
    if muted {
        cmd.arg("--mute=yes");
    }
    if let Some(conf) = ensure_input_conf() {
        cmd.arg(format!("--input-conf={}", conf.display()));
    }
    if start_seconds > 5 {
        cmd.arg(format!("--start={start_seconds}"));
    }
    if let Some(hwnd) = wid {
        // Use gpu-next (mpv's default VO since 0.41) instead of the legacy gpu VO:
        // the legacy VO with copy-mode hardware decoding skips HDR tone mapping,
        // which renders HDR10 content super bright / washed out on SDR displays and
        // does not re-evaluate tone mapping when the display changes mid-playback
        // (see mpv-player/mpv#15498). gpu-next tone-maps HDR->SDR correctly by
        // default (--tone-mapping=auto) and adapts to monitor switches; it renders
        // into an embedded --wid window just like the legacy VO.
        cmd.arg(format!("--wid={hwnd}"))
            .arg("--vo=gpu-next")
            .arg("--hwdec=auto-safe")
            .arg("--keep-open=yes")
            .arg("--osc=no");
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
