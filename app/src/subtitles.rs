//! Subtitle preparation for mpv playback.
//!
//! YouTube's `timedtext` URLs serve TTML (Timed Text Markup Language) XML,
//! which mpv cannot render — passing such a URL to `--sub-file` fails
//! silently and no subtitle track appears. This module downloads the track
//! and converts TTML to WebVTT in a local file that mpv loads reliably.
//! VTT and SRT URLs are handed to mpv directly since it parses them fine.

use std::fs;
use std::io::Read;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::extractor::SubtitleOption;
use crate::paths;

const MAX_SUBTITLE_BYTES: usize = 8 * 1024 * 1024; // 8 MiB is far beyond any real track
const PRUNE_AFTER_SECS: u64 = 7 * 24 * 3600; // drop converted files older than a week

/// Prepares a subtitle track for playback.
///
/// Returns `Ok(None)` when the original URL can be passed to mpv as-is
/// (remote VTT/SRT), or `Ok(Some(path))` with a local WebVTT file path for
/// tracks that need conversion (TTML). Errors are surfaced so playback can
/// continue without subtitles while telling the user why.
pub fn prepare(sub: &SubtitleOption, video_url: &str) -> Result<Option<PathBuf>, String> {
    let format = sub.format.as_deref().unwrap_or("").trim().to_ascii_lowercase();
    match format.as_str() {
        "vtt" | "srt" => return Ok(None),
        _ => {}
    }

    let body = download(&sub.url)?;
    let text = String::from_utf8_lossy(&body);
    let trimmed = text.trim_start();

    let vtt = if trimmed.starts_with("<?xml") || trimmed.contains("<tt ") || trimmed.contains("<tt>")
    {
        ttml_to_vtt(&text)
    } else if trimmed.starts_with("WEBVTT") {
        // Already WebVTT despite the missing/odd format tag; normalize locally.
        text.to_string()
    } else {
        // Unknown layout (e.g. plain SRT): let mpv probe the local file.
        return write_local(sub, video_url, "srt", &body).map(Some);
    };

    write_local(sub, video_url, "vtt", vtt.as_bytes()).map(Some)
}

fn download(url: &str) -> Result<Vec<u8>, String> {
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(10))
        .timeout_read(Duration::from_secs(15))
        .build();
    let resp = agent
        .get(url)
        .set(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:140.0) Gecko/20100101 Firefox/140.0",
        )
        .call()
        .map_err(|e| format!("Subtitle download failed: {e}"))?;
    let mut reader = resp.into_reader();
    let mut body = Vec::new();
    let limit = MAX_SUBTITLE_BYTES as u64 + 1;
    reader
        .by_ref()
        .take(limit)
        .read_to_end(&mut body)
        .map_err(|e| format!("Subtitle download failed: {e}"))?;
    if body.len() as u64 > MAX_SUBTITLE_BYTES as u64 {
        return Err("Subtitle file is unreasonably large".into());
    }
    if body.is_empty() {
        return Err("Subtitle track is empty".into());
    }
    Ok(body)
}

/// Converts YouTube TTML (`<tt><body><p begin=".." end="..">..</p>`) to WebVTT.
fn ttml_to_vtt(xml: &str) -> String {
    let mut out = String::from("WEBVTT\n");
    let bytes = xml.as_bytes();
    let mut pos = 0;
    let mut cue_index = 0;

    while let Some(rel) = find_tag(bytes, pos, b"<p") {
        let tag_start = rel;
        // Locate the closing '>' of this tag; '/' right before it means the
        // element is self-closing (<p ... />) and carries no content.
        let Some(gt_rel) = bytes[tag_start..].iter().position(|&b| b == b'>') else {
            break;
        };
        let gt = tag_start + gt_rel;
        let self_closing = gt > 0 && bytes[gt - 1] == b'/';
        let tag = &xml[tag_start..=gt];
        let content_start = gt + 1;
        pos = content_start;
        if self_closing {
            continue;
        }

        let Some(content_end_rel) = find_literal(xml, content_start, "</p>") else {
            break;
        };
        let content = &xml[content_start..content_end_rel];
        pos = content_end_rel + 4;

        let begin = attr(tag, "begin");
        let end = attr(tag, "end");
        let Some(begin_s) = begin.and_then(|b| ttml_time(&b)) else {
            continue;
        };
        let end_s = end.and_then(|e| ttml_time(&e)).unwrap_or_else(|| begin_s.clone());
        if end_s <= begin_s {
            continue;
        }

        let text = strip_markup(content);
        if text.trim().is_empty() {
            continue;
        }

        cue_index += 1;
        out.push('\n');
        out.push_str(&format!("{cue_index}\n"));
        out.push_str(&format!("{} --> {}\n", begin_s, end_s));
        out.push_str(&text);
        out.push('\n');
    }

    out
}

/// Parses the fractional part of a timestamp ("200" -> 0.200s -> 200ms).
fn frac_to_millis(frac: &str) -> Option<u32> {
    let f: f64 = format!("0.{frac}").parse().ok()?;
    Some((f * 1000.0).round() as u32)
}

/// Converts a TTML timestamp (`HH:MM:SS.mmm`, `MM:SS.mmm`, `SS.mmm`, or
/// `NNNs`/`NNNms` clock values) into `HH:MM:SS.mmm` for WebVTT.
fn ttml_time(value: &str) -> Option<String> {
    let v = value.trim();
    let (secs, millis) = if let Some(rest) = v.strip_suffix("ms") {
        // Whole value is milliseconds, e.g. "250ms" -> 0.250s.
        let ms: f64 = rest.parse().ok()?;
        (0.0, ms.round() as u32)
    } else if let Some(rest) = v.strip_suffix('s') {
        let mut parts = rest.split('.');
        let s: f64 = parts.next()?.parse().ok()?;
        let ms = parts.next().and_then(frac_to_millis).unwrap_or(0);
        (s, ms)
    } else {
        let parts: Vec<&str> = v.split(':').collect();
        match parts.len() {
            3 => {
                let h: f64 = parts[0].parse().ok()?;
                let m: f64 = parts[1].parse().ok()?;
                let mut s_parts = parts[2].split('.');
                let s: f64 = s_parts.next()?.parse().ok()?;
                let ms = s_parts.next().and_then(frac_to_millis).unwrap_or(0);
                (h * 3600.0 + m * 60.0 + s, ms)
            }
            2 => {
                let m: f64 = parts[0].parse().ok()?;
                let mut s_parts = parts[1].split('.');
                let s: f64 = s_parts.next()?.parse().ok()?;
                let ms = s_parts.next().and_then(frac_to_millis).unwrap_or(0);
                (m * 60.0 + s, ms)
            }
            1 => {
                let mut s_parts = v.split('.');
                let s: f64 = s_parts.next()?.parse().ok()?;
                let ms = s_parts.next().and_then(frac_to_millis).unwrap_or(0);
                (s, ms)
            }
            _ => return None,
        }
    };

    let total_ms = (secs * 1000.0).round() as i64 + millis as i64;
    if total_ms < 0 {
        return None;
    }
    let h = total_ms / 3_600_000;
    let m = (total_ms % 3_600_000) / 60_000;
    let s = (total_ms % 60_000) / 1000;
    let ms = total_ms % 1000;
    Some(format!("{h:02}:{m:02}:{s:02}.{ms:03}"))
}

/// Replaces `<br>` variants with newlines, strips any remaining tags, and
/// decodes the XML entities YouTube emits (`&#39;`, `&amp;`, ...).
fn strip_markup(content: &str) -> String {
    let mut out = String::with_capacity(content.len());
    let bytes = content.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() {
        if bytes[pos] == b'<' {
            if let Some(end) = content[pos..].find('>') {
                let tag = &content[pos..pos + end + 1];
                let lower = tag.to_ascii_lowercase();
                if lower.starts_with("<br") {
                    out.push('\n');
                }
                pos += end + 1;
                continue;
            }
        }
        if bytes[pos] == b'&' {
            if let Some(end) = content[pos..].find(';') {
                if end <= 10 {
                    let entity = &content[pos..pos + end + 1];
                    if let Some(decoded) = decode_entity(entity) {
                        out.push_str(&decoded);
                        pos += end + 1;
                        continue;
                    }
                }
            }
        }
        // Copy one UTF-8 char.
        let ch_len = utf8_char_len(bytes[pos]);
        out.push_str(&content[pos..pos + ch_len]);
        pos += ch_len;
    }
    out
}

fn utf8_char_len(b: u8) -> usize {
    if b < 0x80 {
        1
    } else if b >> 5 == 0b110 {
        2
    } else if b >> 4 == 0b1110 {
        3
    } else if b >> 3 == 0b11110 {
        4
    } else {
        1
    }
}

fn decode_entity(entity: &str) -> Option<String> {
    match entity {
        "&amp;" => Some("&".into()),
        "&lt;" => Some("<".into()),
        "&gt;" => Some(">".into()),
        "&quot;" => Some("\"".into()),
        "&apos;" => Some("'".into()),
        "&nbsp;" => Some(" ".into()),
        _ => {
            let digits = entity.strip_prefix("&#")?.strip_suffix(';')?;
            let code = if digits.starts_with('x') || digits.starts_with('X') {
                u32::from_str_radix(&digits[1..], 16).ok()?
            } else {
                u32::from_str_radix(digits, 10).ok()?
            };
            char::from_u32(code).map(|c| c.to_string())
        }
    }
}

/// Extracts a raw attribute value from a tag string, e.g. `attr(tag, "begin")`.
fn attr(tag: &str, name: &str) -> Option<String> {
    let key = format!("{name}=\"");
    let start = tag.find(&key)? + key.len();
    let end = tag[start..].find('"')? + start;
    Some(tag[start..end].to_string())
}

fn find_tag(bytes: &[u8], from: usize, tag: &[u8]) -> Option<usize> {
    if tag.len() > bytes.len() {
        return None;
    }
    let mut i = from;
    while i + tag.len() <= bytes.len() {
        if &bytes[i..i + tag.len()] == tag
            && (i + tag.len() == bytes.len()
                || !bytes[i + tag.len()].is_ascii_alphanumeric()
                && bytes[i + tag.len()] != b'-'
                && bytes[i + tag.len()] != b'_')
        {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn find_literal(haystack: &str, from: usize, needle: &str) -> Option<usize> {
    haystack[from..].find(needle).map(|p| from + p)
}

/// Writes converted content under `<data>/subtitles/` with a stable name per
/// video + language, pruning stale files from previous weeks.
fn write_local(
    sub: &SubtitleOption,
    video_url: &str,
    ext: &str,
    bytes: &[u8],
) -> Result<PathBuf, String> {
    let dir = paths::data_dir().join("subtitles");
    fs::create_dir_all(&dir).map_err(|e| format!("Cannot create subtitle cache: {e}"))?;

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    if let Ok(entries) = fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            let age = meta
                .modified()
                .ok()
                .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
                .map(|d| now.saturating_sub(d.as_secs()));
            if age.unwrap_or(0) > PRUNE_AFTER_SECS {
                let _ = fs::remove_file(entry.path());
            }
        }
    }

    let lang = sub
        .language_tag
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(sub.language.as_deref())
        .unwrap_or("sub");
    let lang_clean: String = lang
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let name = format!("{}_{}.{}", fnv1a(video_url), lang_clean, ext);
    let path = dir.join(name);
    fs::write(&path, bytes).map_err(|e| format!("Cannot write subtitle file: {e}"))?;
    Ok(path)
}

fn fnv1a(s: &str) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in s.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_youtube_ttml_to_vtt() {
        let xml = r#"<?xml version="1.0" encoding="utf-8" ?>
<tt xml:lang="en" xmlns="http://www.w3.org/ns/ttml">
<head><styling><style xml:id="s2"/></styling></head>
<body region="r1">
<div>
<p begin="00:00:01.200" end="00:00:03.360" style="s2">All right, so here we are, in front of the<br />elephants</p>
<p begin="00:00:12.616" end="00:00:14.367" style="s2">and that&#39;s cool</p>
<p begin="00:00:16.881" end="00:00:18.881" style="s2">(baaaaaaaaaaahhh!!)</p>
</div>
</body>
</tt>"#;
        let vtt = ttml_to_vtt(xml);
        assert!(vtt.starts_with("WEBVTT\n"));
        assert!(vtt.contains("00:00:01.200 --> 00:00:03.360"));
        assert!(vtt.contains("All right, so here we are, in front of the\nelephants"));
        assert!(vtt.contains("and that's cool"));
        assert!(vtt.contains("(baaaaaaaaaaahhh!!)"));
        assert_eq!(vtt.matches("-->").count(), 3);
    }

    #[test]
    fn ttml_time_formats() {
        assert_eq!(ttml_time("00:00:01.200").unwrap(), "00:00:01.200");
        assert_eq!(ttml_time("01:23.5").unwrap(), "00:01:23.500");
        assert_eq!(ttml_time("90").unwrap(), "00:01:30.000");
        assert_eq!(ttml_time("2.5s").unwrap(), "00:00:02.500");
        assert_eq!(ttml_time("250ms").unwrap(), "00:00:00.250");
        assert!(ttml_time("nonsense").is_none());
    }

    #[test]
    fn decodes_entities_and_strips_tags() {
        // Tags are removed but their inner text (e.g. <span>) is kept.
        assert_eq!(
            strip_markup("a&lt;b &amp; c&#39;d &quot;e&quot; <span>x</span><br/>f"),
            "a<b & c'd \"e\" x\nf"
        );
        assert_eq!(strip_markup("caf\u{e9} &gt; ok"), "caf\u{e9} > ok");
    }

    #[test]
    fn skips_cues_without_begin_or_end() {
        let xml = "<tt><body><div><p end=\"00:00:03.000\">no begin</p>\
                   <p begin=\"00:00:01.000\" end=\"00:00:01.000\">zero length</p>\
                   <p begin=\"00:00:02.000\" end=\"00:00:04.000\">fine</p></div></body></tt>";
        let vtt = ttml_to_vtt(xml);
        assert_eq!(vtt.matches("-->").count(), 1);
        assert!(vtt.contains("fine"));
    }
}