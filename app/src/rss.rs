use crate::db::FeedItem;
use std::time::Duration;

/// Extracts a YouTube UC... channel ID from a channel URL if present.
pub fn extract_channel_id(url: &str) -> Option<&str> {
    let marker = "/channel/";
    let idx = url.find(marker)?;
    let rest = &url[idx + marker.len()..];
    let id = rest.split(&['/', '?', '&', '#'][..]).next()?;
    if id.starts_with("UC") && id.len() >= 20 {
        Some(id)
    } else {
        None
    }
}

/// Fast direct YouTube Atom/RSS feed fetch using a shared keep-alive ureq::Agent with retry.
pub fn fetch_channel_rss(
    agent: &ureq::Agent,
    channel_id: &str,
    channel_url: &str,
) -> Result<Vec<FeedItem>, String> {
    let rss_url = format!("https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}");
    let mut last_err = String::new();
    let mut xml_opt = None;

    for attempt in 0..2 {
        match agent
            .get(&rss_url)
            .set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64)")
            .call()
        {
            Ok(resp) => match resp.into_string() {
                Ok(text) => {
                    xml_opt = Some(text);
                    break;
                }
                Err(e) => last_err = e.to_string(),
            },
            Err(e) => {
                last_err = e.to_string();
                if attempt == 0 {
                    std::thread::sleep(Duration::from_millis(400));
                }
            }
        }
    }

    let xml = xml_opt.ok_or(last_err)?;

    let mut items = Vec::new();
    for entry in xml.split("<entry>").skip(1) {
        let entry = match entry.split("</entry>").next() {
            Some(e) => e,
            None => continue,
        };
        let video_id = tag_text(entry, "yt:videoId");
        if video_id.is_empty() {
            continue;
        }
        let title = unescape_xml(&tag_text(entry, "title"));
        let uploader = unescape_xml(&tag_text(entry, "name"));
        let published_str = tag_text(entry, "published");
        let published_at = parse_iso8601_utc(&published_str).unwrap_or(0);
        let is_short = entry_is_short(entry);

        items.push(FeedItem {
            url: format!("https://www.youtube.com/watch?v={video_id}"),
            channel_url: channel_url.to_string(),
            title,
            uploader,
            watched: false,
            progress_seconds: 0,
            duration: 0,
            published_at,
            is_short,
        });
    }
    Ok(items)
}

fn entry_is_short(entry: &str) -> bool {
    entry.contains("/shorts/")
}

fn tag_text(xml: &str, tag: &str) -> String {
    let open_prefix = format!("<{tag}");
    let close = format!("</{tag}>");
    if let Some(start) = xml.find(&open_prefix) {
        let after_prefix = &xml[start + open_prefix.len()..];
        let next_ch = after_prefix.as_bytes().first().copied();
        if matches!(next_ch, Some(b'>') | Some(b' ') | Some(b'\t') | Some(b'\n') | Some(b'\r')) {
            if let Some(gt) = after_prefix.find('>') {
                let inner = &after_prefix[gt + 1..];
                if let Some(end) = inner.find(&close) {
                    return inner[..end].trim().to_string();
                }
            }
        }
    }
    String::new()
}

fn unescape_xml(s: &str) -> String {
    // Decode named/numeric entities BEFORE &amp; so "&amp;lt;" stays "&lt;" (no double-unescape)
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#34;", "\"")
        .replace("&#39;", "'")
        .replace("&#x27;", "'")
        .replace("&#X27;", "'")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// Parses YouTube RSS ISO-8601 timestamps like "2026-12-28T15:04:05+00:00" or "...Z" into Unix seconds.
fn parse_iso8601_utc(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 19 {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: i64 = s.get(5..7)?.parse().ok()?;
    let day: i64 = s.get(8..10)?.parse().ok()?;
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    let min: i64 = s.get(14..16)?.parse().ok()?;
    let sec: i64 = s.get(17..19)?.parse().ok()?;

    // Howard Hinnant's civil_from_days / days_from_civil algorithm
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    Some(days * 86400 + hour * 3600 + min * 60 + sec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_channel_id_parses_standard_urls() {
        assert_eq!(
            extract_channel_id("https://www.youtube.com/channel/UC8butISFwT-Wl7EV0hUK0BQ"),
            Some("UC8butISFwT-Wl7EV0hUK0BQ")
        );
        assert_eq!(
            extract_channel_id("https://www.youtube.com/channel/UC8butISFwT-Wl7EV0hUK0BQ/videos?view=0"),
            Some("UC8butISFwT-Wl7EV0hUK0BQ")
        );
        assert_eq!(extract_channel_id("https://www.youtube.com/@Fireship"), None);
    }

    #[test]
    fn parse_iso8601_utc_handles_known_epochs() {
        assert_eq!(parse_iso8601_utc("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_iso8601_utc("2026-12-28T15:04:05+00:00"), Some(1798470245));
        assert_eq!(parse_iso8601_utc("invalid"), None);
    }

    #[test]
    fn detects_shorts_link_in_rss_entry() {
        let short_entry = r#"<link rel="alternate" href="https://www.youtube.com/shorts/abcdefghijk"/>"#;
        let video_entry = r#"<link rel="alternate" href="https://www.youtube.com/watch?v=abcdefghijk"/>"#;
        assert!(entry_is_short(short_entry));
        assert!(!entry_is_short(video_entry));
        assert_eq!(unescape_xml("&amp;lt;tag&amp;gt;"), "&lt;tag&gt;");
        assert_eq!(tag_text(r#"<title type="text">Hello</title>"#, "title"), "Hello");
    }
}
