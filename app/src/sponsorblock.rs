use serde::Deserialize;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct SponsorSegment {
    pub start: f64,
    pub end: f64,
    pub category: String,
}

#[derive(Deserialize)]
struct RawSegment {
    segment: [f64; 2],
    category: String,
}

/// Fetches SponsorBlock skip segments for a YouTube video ID.
pub fn fetch_segments(video_id: &str) -> Vec<SponsorSegment> {
    let categories = "%5B%22sponsor%22,%22selfpromo%22,%22interaction%22,%22intro%22,%22outro%22%5D";
    let url = format!(
        "https://sponsor.ajay.app/api/skipSegments?videoID={video_id}&categories={categories}"
    );
    let agent = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(6))
        .build();
    let Ok(resp) = agent.get(&url).call() else {
        return Vec::new();
    };
    let Ok(raw) = resp.into_string() else {
        return Vec::new();
    };
    let Ok(parsed): Result<Vec<RawSegment>, _> = serde_json::from_str(&raw) else {
        return Vec::new();
    };
    parsed
        .into_iter()
        .filter(|r| {
            let s = r.segment[0];
            let e = r.segment[1];
            s.is_finite() && e.is_finite() && s >= 0.0 && e > s
        })
        .map(|r| SponsorSegment {
            start: r.segment[0],
            end: r.segment[1],
            category: r.category,
        })
        .collect()
}
