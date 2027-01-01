use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::fs;

use crate::db::{Database, Subscription};

/// Matches NewPipe's exported `subscriptions.json` format.
#[derive(Debug, Serialize, Deserialize)]
pub struct NewPipeBackup {
    pub app_version: Option<String>,
    pub subscriptions: Vec<NewPipeSub>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NewPipeSub {
    pub service_id: i32,
    pub url: String,
    pub name: String,
}

fn clean_path(path: &str) -> &str {
    path.trim().trim_matches('"').trim_matches('\'').trim()
}

pub fn import_newpipe_json(path: &str, db: &Database) -> Result<usize> {
    let content = fs::read_to_string(clean_path(path))?;
    let backup: NewPipeBackup = serde_json::from_str(&content)?;
    let count = backup.subscriptions.len();
    for s in backup.subscriptions {
        db.upsert_subscription(&Subscription {
            service_id: s.service_id,
            url: s.url,
            name: s.name,
            group_name: None,
        })?;
    }
    Ok(count)
}

pub fn export_newpipe_json(path: &str, db: &Database) -> Result<usize> {
    let subs = db.list_subscriptions()?;
    let backup = NewPipeBackup {
        app_version: Some("rustpipe-0.1.0".to_string()),
        subscriptions: subs
            .into_iter()
            .map(|s| NewPipeSub {
                service_id: s.service_id,
                url: s.url,
                name: s.name,
            })
            .collect(),
    };
    let json = serde_json::to_string_pretty(&backup)?;
    fs::write(clean_path(path), json)?;
    Ok(backup.subscriptions.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_path_strips_windows_quotes_and_spaces() {
        assert_eq!(
            clean_path("  \"C:\\Users\\test\\subs.json\"  "),
            "C:\\Users\\test\\subs.json"
        );
        assert_eq!(clean_path("'subs.json'"), "subs.json");
        assert_eq!(clean_path("subs.json"), "subs.json");
    }

    #[test]
    fn round_trip_import_export_json() {
        let db = Database::open(":memory:").unwrap();
        let tmp = std::env::temp_dir().join(format!("rustpipe_test_subs_{}.json", std::process::id()));
        let sample = r#"{"subscriptions":[{"service_id":0,"url":"https://www.youtube.com/channel/UC8butISFwT-Wl7EV0hUK0BQ","name":"freeCodeCamp.org"}],"app_version":"0.29.3","app_version_int":1017}"#;
        fs::write(&tmp, sample).unwrap();

        let quoted = format!("\"{}\"", tmp.display());
        let imported = import_newpipe_json(&quoted, &db).unwrap();
        assert_eq!(imported, 1);
        let subs = db.list_subscriptions().unwrap();
        assert_eq!(subs.len(), 1);
        assert_eq!(subs[0].name, "freeCodeCamp.org");

        let out_path = std::env::temp_dir().join(format!("rustpipe_test_export_{}.json", std::process::id()));
        let exported = export_newpipe_json(out_path.to_str().unwrap(), &db).unwrap();
        assert_eq!(exported, 1);

        let db2 = Database::open(":memory:").unwrap();
        assert_eq!(import_newpipe_json(out_path.to_str().unwrap(), &db2).unwrap(), 1);
        let _ = fs::remove_file(&tmp);
        let _ = fs::remove_file(&out_path);
    }
}
