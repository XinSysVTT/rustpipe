use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

static ACTIVE_PIPE_GEN: AtomicU64 = AtomicU64::new(0);

pub fn set_active_gen(gen: u64) -> String {
    ACTIVE_PIPE_GEN.store(gen, Ordering::Relaxed);
    format!(r"\\.\pipe\rustpipe-mpv-{}-{gen}", std::process::id())
}

pub fn embedded_pipe_path() -> String {
    let gen = ACTIVE_PIPE_GEN.load(Ordering::Relaxed);
    format!(r"\\.\pipe\rustpipe-mpv-{}-{gen}", std::process::id())
}

static IPC_LOCK: Mutex<()> = Mutex::new(());

/// State of mpv's active audio track (`aid` property).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum AudioTrackState {
    /// An audio track is active (`aid` is a track id number).
    Active,
    /// No audio track is active (`aid` is false): video-only media, or the
    /// audio file/track failed to load.
    Absent,
    /// Property unavailable (player idle or media still loading).
    Unknown,
}

pub struct PlaybackState {
    pub pos: f64,
    pub duration: f64,
    pub paused: bool,
    pub buffering: bool,
    pub buffer_percent: i64,
    pub eof_reached: bool,
    pub volume: Option<f32>,
    pub muted: Option<bool>,
    pub cache_end: f64,
    pub aid: AudioTrackState,
}

fn open_pipe_with_retry() -> Option<File> {
    let pipe_path = embedded_pipe_path();
    for _ in 0..5 {
        match OpenOptions::new().read(true).write(true).open(&pipe_path) {
            Ok(f) => return Some(f),
            Err(_) => std::thread::sleep(Duration::from_millis(35)),
        }
    }
    None
}

fn send_single_command(payload: &str) {
    let _guard = IPC_LOCK.lock().ok();
    let Some(mut pipe) = open_pipe_with_retry() else {
        return;
    };
    let _ = pipe.write_all(payload.as_bytes());
    let _ = pipe.write_all(b"\n");
    let _ = pipe.flush();
}

/// Fetches playback position, duration, pause, buffering state, and active audio
/// track state over ONE named-pipe connection.
pub fn get_playback_state() -> Option<PlaybackState> {
    let _guard = IPC_LOCK.lock().ok()?;
    let mut pipe = open_pipe_with_retry()?;

    let batch = concat!(
        r#"{"command":["get_property","time-pos"],"request_id":1}"#, "\n",
        r#"{"command":["get_property","duration"],"request_id":2}"#, "\n",
        r#"{"command":["get_property","pause"],"request_id":3}"#, "\n",
        r#"{"command":["get_property","paused-for-cache"],"request_id":4}"#, "\n",
        r#"{"command":["get_property","cache-buffering-state"],"request_id":5}"#, "\n",
        r#"{"command":["get_property","eof-reached"],"request_id":6}"#, "\n",
        r#"{"command":["get_property","volume"],"request_id":7}"#, "\n",
        r#"{"command":["get_property","mute"],"request_id":8}"#, "\n",
        r#"{"command":["get_property","demuxer-cache-time"],"request_id":9}"#, "\n",
        r#"{"command":["get_property","aid"],"request_id":10}"#, "\n"
    );
    pipe.write_all(batch.as_bytes()).ok()?;
    pipe.flush().ok()?;

    let mut reader = BufReader::new(pipe);
    let mut pos: Option<f64> = None;
    let mut dur: Option<f64> = None;
    let mut paused: Option<bool> = None;
    let mut buffering: Option<bool> = None;
    let mut buf_pct: Option<i64> = None;
    let mut eof: Option<bool> = None;
    let mut volume: Option<f32> = None;
    let mut muted: Option<bool> = None;
    let mut cache_end: Option<f64> = None;
    let mut aid = AudioTrackState::Unknown;

    let mut replied_mask: u16 = 0;
    let mut line = String::new();
    for _ in 0..48 {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            break;
        }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) {
            match v.get("request_id").and_then(|r| r.as_i64()) {
                Some(1) => {
                    replied_mask |= 1 << 0;
                    pos = v.get("data").and_then(|d| d.as_f64());
                }
                Some(2) => {
                    replied_mask |= 1 << 1;
                    dur = v.get("data").and_then(|d| d.as_f64());
                }
                Some(3) => {
                    replied_mask |= 1 << 2;
                    paused = v.get("data").and_then(|d| d.as_bool());
                }
                Some(4) => {
                    replied_mask |= 1 << 3;
                    buffering = v.get("data").and_then(|d| d.as_bool());
                }
                Some(5) => {
                    replied_mask |= 1 << 4;
                    buf_pct = v.get("data").and_then(|d| d.as_i64());
                }
                Some(6) => {
                    replied_mask |= 1 << 5;
                    eof = v.get("data").and_then(|d| d.as_bool());
                }
                Some(7) => {
                    replied_mask |= 1 << 6;
                    volume = v.get("data").and_then(|d| d.as_f64()).map(|f| f as f32);
                }
                Some(8) => {
                    replied_mask |= 1 << 7;
                    muted = v.get("data").and_then(|d| d.as_bool());
                }
                Some(9) => {
                    replied_mask |= 1 << 8;
                    cache_end = v.get("data").and_then(|d| d.as_f64());
                }
                Some(10) => {
                    replied_mask |= 1 << 9;
                    // aid is false when no audio track is active, a track-id
                    // number when audio plays, null/unavailable while idle.
                    aid = match v.get("data") {
                        Some(d) if d.as_bool() == Some(false) => AudioTrackState::Absent,
                        Some(d) if d.as_i64().is_some() => AudioTrackState::Active,
                        _ => AudioTrackState::Unknown,
                    };
                }
                _ => {}
            }
            // Exit immediately once all 10 request_ids replied (even on null/property-unavailable)
            if replied_mask == 0x3FF {
                break;
            }
        }
    }

    Some(PlaybackState {
        pos: pos?,
        duration: dur?,
        paused: paused.unwrap_or(false),
        buffering: buffering.unwrap_or(false),
        buffer_percent: buf_pct.unwrap_or(100),
        eof_reached: eof.unwrap_or(false),
        volume,
        muted,
        cache_end: cache_end.unwrap_or(0.0),
        aid,
    })
}

pub fn seek_absolute(seconds: f64) {
    let cmd = format!(r#"{{"command":["seek",{seconds:.2},"absolute"]}}"#);
    send_single_command(&cmd);
}

pub fn seek_relative(seconds: f64) {
    let cmd = format!(r#"{{"command":["seek",{seconds:.2},"relative"]}}"#);
    send_single_command(&cmd);
}

pub fn toggle_pause() {
    send_single_command(r#"{"command":["cycle","pause"]}"#);
}

pub fn set_volume(volume: f32) {
    let v = volume.clamp(0.0, 130.0);
    let cmd = format!(r#"{{"command":["set_property","volume",{v:.1}]}}"#);
    send_single_command(&cmd);
}

pub fn toggle_mute() {
    send_single_command(r#"{"command":["cycle","mute"]}"#);
}

pub fn set_speed(speed: f32) {
    let cmd = format!(r#"{{"command":["set_property","speed",{speed:.2}]}}"#);
    send_single_command(&cmd);
}

pub fn set_audio_delay(seconds: f64) {
    if !seconds.is_finite() {
        return;
    }
    let s = seconds.clamp(-2.0, 2.0);
    let cmd = format!(r#"{{"command":["set_property","audio-delay",{s:.3}]}}"#);
    send_single_command(&cmd);
}

pub fn toggle_subtitles() {
    send_single_command(r#"{"command":["cycle","sub-visibility"]}"#);
}

pub fn set_buffering_overlay(percent: i64, frame: usize) {
    const DOTS: [&str; 4] = ["●  ○  ○", "○  ●  ○", "○  ○  ●", "○  ●  ○"];
    let dots = DOTS[frame % DOTS.len()];
    let pct = percent.clamp(0, 100);
    let ass = format!(
        r"{{\an5\fnSegoe UI\fs34\b1\bord3\shad1\c&H2020CD&\3c&H000000&}}{dots}\N{{\fs24\c&HFFFFFF&\3c&H000000&}}Buffering {pct}%"
    );
    let payload = serde_json::json!({
        "command": {
            "name": "osd-overlay",
            "id": 1,
            "format": "ass-events",
            "data": ass
        }
    });
    send_single_command(&payload.to_string());
}

pub fn clear_buffering_overlay() {
    send_single_command(r#"{"command":{"name":"osd-overlay","id":1,"format":"none","data":""}}"#);
}
