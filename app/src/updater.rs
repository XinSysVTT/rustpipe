use serde::Deserialize;
use std::time::Duration;

pub const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const LATEST_RELEASE_API: &str =
    "https://api.github.com/repos/XinSysVTT/newpipe-win/releases/latest";

#[derive(Debug, Clone)]
pub struct UpdateInfo {
    pub version: String,
    pub url: String,
}

#[derive(Deserialize)]
struct GitHubRelease {
    tag_name: String,
    html_url: String,
}

fn parse_semver(s: &str) -> Option<(u32, u32, u32)> {
    let clean = s.trim().trim_start_matches('v').trim_start_matches('V');
    let mut parts = clean.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next().unwrap_or("0").parse().ok()?;
    let patch_raw = parts.next().unwrap_or("0");
    let patch: u32 = patch_raw
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .unwrap_or(0);
    Some((major, minor, patch))
}

/// Checks GitHub Releases for a newer version of XinSysVTT/newpipe-win.
pub fn check_for_update() -> Option<UpdateInfo> {
    let agent = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(6))
        .build();
    let resp = agent
        .get(LATEST_RELEASE_API)
        .set("User-Agent", "newpipe-win")
        .set("Accept", "application/vnd.github+json")
        .call()
        .ok()?;
    let raw = resp.into_string().ok()?;
    let rel: GitHubRelease = serde_json::from_str(&raw).ok()?;

    let current = parse_semver(CURRENT_VERSION)?;
    let latest = parse_semver(&rel.tag_name)?;
    if latest > current {
        Some(UpdateInfo {
            version: rel.tag_name,
            url: rel.html_url,
        })
    } else {
        None
    }
}
