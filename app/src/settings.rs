use serde::{Deserialize, Serialize};
use std::fs;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppSettings {
    pub auto_refresh_subs: bool,
    pub auto_refresh_interval_mins: u32,
    pub hide_shorts: bool,
    pub autoplay_queue: bool,
    pub default_quality: String,
    pub default_view_list: bool,
    pub sponsorblock_enabled: bool,
    pub check_updates_on_startup: bool,
    pub default_volume: f32,
    pub audio_delay_ms: i32,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            auto_refresh_subs: false,
            auto_refresh_interval_mins: 60,
            hide_shorts: false,
            autoplay_queue: true,
            default_quality: "1080p".to_string(),
            default_view_list: false,
            sponsorblock_enabled: true,
            check_updates_on_startup: false,
            default_volume: 100.0,
            audio_delay_ms: 0,
        }
    }
}

impl AppSettings {
    pub fn load() -> Self {
        let path = crate::paths::data_dir().join("settings.json");
        let mut s = if let Ok(raw) = fs::read_to_string(&path) {
            serde_json::from_str(&raw).unwrap_or_default()
        } else {
            Self::default()
        };
        if !s.default_volume.is_finite() {
            s.default_volume = 100.0;
        }
        s.default_volume = s.default_volume.clamp(0.0, 100.0);
        s.auto_refresh_interval_mins = s.auto_refresh_interval_mins.min(1440);
        s.audio_delay_ms = s.audio_delay_ms.clamp(-2000, 2000);
        s
    }

    pub fn save(&self) {
        let path = crate::paths::data_dir().join("settings.json");
        if let Ok(json) = serde_json::to_string_pretty(self) {
            let tmp = path.with_extension("json.tmp");
            if fs::write(&tmp, &json).is_ok() {
                if fs::rename(&tmp, &path).is_err() {
                    let _ = fs::remove_file(&path);
                    let _ = fs::rename(&tmp, &path);
                }
            }
        }
    }
}
