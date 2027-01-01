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
        app_version: Some("newpipe-win-0.1.0".to_string()),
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
