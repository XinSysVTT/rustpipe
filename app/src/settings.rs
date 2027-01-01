use serde::{Deserialize, Serialize};
use std::fs;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppSettings {
    pub auto_refresh_subs: bool,
    pub autoplay_queue: bool,
    pub default_quality: String,
    pub default_view_list: bool,
    pub sponsorblock_enabled: bool,
    pub check_updates_on_startup: bool,
    pub default_volume: f32,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            auto_refresh_subs: false,
            autoplay_queue: true,
            default_quality: "1080p".to_string(),
            default_view_list: false,
            sponsorblock_enabled: true,
            check_updates_on_startup: false,
            default_volume: 100.0,
        }
    }
}

impl AppSettings {
    pub fn load() -> Self {
        let path = crate::paths::data_dir().join("settings.json");
        if let Ok(raw) = fs::read_to_string(&path) {
            if let Ok(s) = serde_json::from_str(&raw) {
                return s;
            }
        }
        Self::default()
    }

    pub fn save(&self) {
        let path = crate::paths::data_dir().join("settings.json");
        if let Ok(json) = serde_json::to_string_pretty(self) {
            let _ = fs::write(path, json);
        }
    }
}
