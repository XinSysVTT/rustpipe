use std::fs::OpenOptions;
use std::io::{BufRead, BufReader, Write};

const PIPE_PATH: &str = r"\\.\pipe\rustpipe-mpv";

fn send_ipc_json(payload: &str) -> Option<serde_json::Value> {
    let mut pipe = OpenOptions::new()
        .read(true)
        .write(true)
        .open(PIPE_PATH)
        .ok()?;
    pipe.write_all(payload.as_bytes()).ok()?;
    pipe.write_all(b"\n").ok()?;
    pipe.flush().ok()?;
    let mut reader = BufReader::new(pipe);
    let mut line = String::new();
    for _ in 0..8 {
        line.clear();
        if reader.read_line(&mut line).ok()? == 0 {
            break;
        }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&line) {
            if v.get("data").is_some() || v.get("error").is_some() {
                return Some(v);
            }
        }
    }
    None
}

pub fn get_time_pos() -> Option<f64> {
    let v = send_ipc_json(r#"{"command":["get_property","time-pos"]}"#)?;
    v.get("data")?.as_f64()
}

pub fn get_duration() -> Option<f64> {
    let v = send_ipc_json(r#"{"command":["get_property","duration"]}"#)?;
    v.get("data")?.as_f64()
}

pub fn get_paused() -> Option<bool> {
    let v = send_ipc_json(r#"{"command":["get_property","pause"]}"#)?;
    v.get("data")?.as_bool()
}

pub fn seek_absolute(seconds: f64) {
    let cmd = format!(r#"{{"command":["seek",{seconds:.2},"absolute"]}}"#);
    let _ = send_ipc_json(&cmd);
}

pub fn seek_relative(seconds: f64) {
    let cmd = format!(r#"{{"command":["seek",{seconds:.2},"relative"]}}"#);
    let _ = send_ipc_json(&cmd);
}

pub fn toggle_pause() {
    let _ = send_ipc_json(r#"{"command":["cycle","pause"]}"#);
}

pub fn set_volume(volume: f32) {
    let v = volume.clamp(0.0, 130.0);
    let cmd = format!(r#"{{"command":["set_property","volume",{v:.1}]}}"#);
    let _ = send_ipc_json(&cmd);
}

pub fn toggle_mute() {
    let _ = send_ipc_json(r#"{"command":["cycle","mute"]}"#);
}

pub fn set_speed(speed: f32) {
    let cmd = format!(r#"{{"command":["set_property","speed",{speed:.2}]}}"#);
    let _ = send_ipc_json(&cmd);
}

pub fn toggle_fullscreen() {
    let _ = send_ipc_json(r#"{"command":["cycle","fullscreen"]}"#);
}
