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
    let url = format!(
        "https://sponsor.ajay.app/api/skipSegments?videoID={video_id}&categories=[\"sponsor\",\"selfpromo\",\"interaction\",\"intro\",\"outro\"]"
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
        .map(|r| SponsorSegment {
            start: r.segment[0],
            end: r.segment[1],
            category: r.category,
        })
        .collect()
}
