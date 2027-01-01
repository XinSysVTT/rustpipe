use anyhow::Result;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Subscription {
    pub service_id: i32,
    pub url: String,
    pub name: String,
    pub group_name: Option<String>,
}

#[derive(Debug, Clone)]
pub struct FeedItem {
    pub url: String,
    pub channel_url: String,
    pub title: String,
    pub uploader: String,
    pub watched: bool,
    pub progress_seconds: i64,
    pub duration: i64,
    pub published_at: i64,
    pub is_short: bool,
}

#[derive(Debug, Clone)]
pub struct Playlist {
    pub id: i64,
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct PlaylistItem {
    pub stream_url: String,
    pub title: String,
    pub uploader: String,
}

#[derive(Debug, Clone)]
pub struct HistoryItem {
    pub stream_url: String,
    pub title: String,
    pub uploader: String,
    pub watched_at: i64,
}

pub struct Database {
    conn: Connection,
}

impl Database {
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS subscriptions (
                url TEXT PRIMARY KEY,
                service_id INTEGER NOT NULL DEFAULT 0,
                name TEXT NOT NULL,
                group_name TEXT
            );
            CREATE TABLE IF NOT EXISTS feed_items (
                url TEXT PRIMARY KEY,
                channel_url TEXT NOT NULL,
                title TEXT NOT NULL,
                uploader TEXT NOT NULL,
                duration INTEGER NOT NULL DEFAULT 0,
                watched INTEGER NOT NULL DEFAULT 0,
                progress_seconds INTEGER NOT NULL DEFAULT 0,
                published_at INTEGER NOT NULL DEFAULT 0,
                is_short INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS playback_progress (
                url TEXT PRIMARY KEY,
                progress_seconds INTEGER NOT NULL DEFAULT 0,
                duration_seconds INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS playlists (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE
            );
            CREATE TABLE IF NOT EXISTS playlist_items (
                playlist_id INTEGER NOT NULL,
                stream_url TEXT NOT NULL,
                title TEXT NOT NULL,
                uploader TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (playlist_id, stream_url)
            );
            CREATE TABLE IF NOT EXISTS history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                stream_url TEXT NOT NULL,
                title TEXT NOT NULL,
                uploader TEXT NOT NULL DEFAULT '',
                watched_at INTEGER NOT NULL
            );",
        )?;
        // Seamless migration for existing DBs created before `is_short` column existed
        let _ = conn.execute(
            "ALTER TABLE feed_items ADD COLUMN is_short INTEGER NOT NULL DEFAULT 0",
            [],
        );
        Ok(Self { conn })
    }

    pub fn upsert_subscription(&self, sub: &Subscription) -> Result<()> {
        self.conn.execute(
            "INSERT INTO subscriptions (url, service_id, name, group_name)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(url) DO UPDATE SET name = excluded.name, group_name = COALESCE(excluded.group_name, subscriptions.group_name)",
            params![sub.url, sub.service_id, sub.name, sub.group_name],
        )?;
        Ok(())
    }

    pub fn set_subscription_group(&self, url: &str, group_name: Option<&str>) -> Result<()> {
        let g = group_name.map(|s| s.trim()).filter(|s| !s.is_empty());
        self.conn.execute(
            "UPDATE subscriptions SET group_name = ?1 WHERE url = ?2",
            params![g, url],
        )?;
        Ok(())
    }

    pub fn list_groups(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT group_name FROM subscriptions WHERE group_name IS NOT NULL AND TRIM(group_name) != '' ORDER BY group_name COLLATE NOCASE",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn delete_subscription(&self, url: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM subscriptions WHERE url = ?1", params![url])?;
        self.conn
            .execute("DELETE FROM feed_items WHERE channel_url = ?1", params![url])?;
        Ok(())
    }

    pub fn list_subscriptions(&self) -> Result<Vec<Subscription>> {
        let mut stmt = self.conn.prepare(
            "SELECT service_id, url, name, group_name FROM subscriptions ORDER BY name COLLATE NOCASE",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(Subscription {
                service_id: row.get(0)?,
                url: row.get(1)?,
                name: row.get(2)?,
                group_name: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn upsert_feed_batch(&mut self, items: &[FeedItem]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let tx = self.conn.transaction()?;
        {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO feed_items (url, channel_url, title, uploader, duration, published_at, watched, is_short)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7)
                 ON CONFLICT(url) DO UPDATE SET
                    title = excluded.title,
                    uploader = excluded.uploader,
                    duration = CASE WHEN excluded.duration > 0 THEN excluded.duration ELSE feed_items.duration END,
                    published_at = excluded.published_at,
                    is_short = CASE WHEN excluded.is_short != 0 THEN 1 ELSE feed_items.is_short END",
            )?;
            for item in items {
                stmt.execute(params![
                    item.url,
                    item.channel_url,
                    item.title,
                    item.uploader,
                    item.duration,
                    item.published_at,
                    if item.is_short { 1 } else { 0 }
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_feed(
        &self,
        hide_watched: bool,
        hide_shorts: bool,
        group_filter: Option<&str>,
    ) -> Result<Vec<FeedItem>> {
        let mut sql = String::from(
            "SELECT f.url, f.channel_url, f.title, f.uploader, f.watched,
                    COALESCE(p.progress_seconds, f.progress_seconds, 0),
                    COALESCE(p.duration_seconds, f.duration, 0),
                    f.published_at,
                    COALESCE(f.is_short, 0)
             FROM feed_items f
             LEFT JOIN playback_progress p ON p.url = f.url
             LEFT JOIN subscriptions s ON s.url = f.channel_url
             WHERE 1=1",
        );
        if hide_watched {
            sql.push_str(" AND f.watched = 0");
        }
        if hide_shorts {
            sql.push_str(" AND COALESCE(f.is_short, 0) = 0");
        }
        if group_filter.is_some() {
            sql.push_str(" AND s.group_name = ?1");
        }
        sql.push_str(" ORDER BY f.published_at DESC LIMIT 200");

        let mut stmt = self.conn.prepare(&sql)?;
        let mapper = |row: &rusqlite::Row| {
            let watched_int: i32 = row.get(4)?;
            let is_short_int: i32 = row.get(8)?;
            Ok(FeedItem {
                url: row.get(0)?,
                channel_url: row.get(1)?,
                title: row.get(2)?,
                uploader: row.get(3)?,
                watched: watched_int != 0,
                progress_seconds: row.get(5)?,
                duration: row.get(6)?,
                published_at: row.get(7)?,
                is_short: is_short_int != 0,
            })
        };
        if let Some(g) = group_filter {
            let rows = stmt.query_map(params![g], mapper)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        } else {
            let rows = stmt.query_map([], mapper)?;
            Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
        }
    }

    pub fn list_watched_urls(&self) -> Result<std::collections::HashSet<String>> {
        let mut set = std::collections::HashSet::new();
        {
            let mut stmt = self.conn.prepare("SELECT url FROM feed_items WHERE watched = 1")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for u in rows.flatten() {
                set.insert(u);
            }
        }
        {
            let mut stmt = self.conn.prepare("SELECT stream_url FROM history")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for u in rows.flatten() {
                set.insert(u);
            }
        }
        Ok(set)
    }

    pub fn list_progress_map(&self) -> Result<std::collections::HashMap<String, (i64, i64)>> {
        let mut map = std::collections::HashMap::new();
        let mut stmt = self
            .conn
            .prepare("SELECT url, progress_seconds, duration_seconds FROM playback_progress")?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?;
        for row in rows.flatten() {
            map.insert(row.0, (row.1, row.2));
        }
        Ok(map)
    }

    pub fn toggle_watched_any(
        &self,
        url: &str,
        title: &str,
        uploader: &str,
        watched: bool,
    ) -> Result<()> {
        self.set_feed_watched(url, watched)?;
        if watched {
            let exists: i64 = self
                .conn
                .query_row(
                    "SELECT COUNT(*) FROM history WHERE stream_url = ?1",
                    params![url],
                    |r| r.get(0),
                )
                .unwrap_or(0);
            if exists == 0 {
                self.add_history(url, title, uploader)?;
            }
        } else {
            self.conn
                .execute("DELETE FROM history WHERE stream_url = ?1", params![url])?;
        }
        Ok(())
    }

    pub fn set_feed_duration(&self, url: &str, duration_secs: i64) -> Result<()> {
        if duration_secs > 0 {
            self.conn.execute(
                "UPDATE feed_items SET duration = ?1 WHERE url = ?2",
                params![duration_secs, url],
            )?;
        }
        Ok(())
    }

    pub fn save_progress(&self, url: &str, progress_secs: i64, duration_secs: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO playback_progress (url, progress_seconds, duration_seconds)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(url) DO UPDATE SET progress_seconds = excluded.progress_seconds, duration_seconds = excluded.duration_seconds",
            params![url, progress_secs, duration_secs],
        )?;
        self.conn.execute(
            "UPDATE feed_items SET progress_seconds = ?1,
                duration = CASE WHEN ?2 > 0 THEN ?2 ELSE duration END
             WHERE url = ?3",
            params![progress_secs, duration_secs, url],
        )?;
        Ok(())
    }

    pub fn get_progress(&self, url: &str) -> (i64, i64) {
        self.conn
            .query_row(
                "SELECT progress_seconds, duration_seconds FROM playback_progress WHERE url = ?1",
                params![url],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .unwrap_or((0, 0))
    }

    pub fn set_feed_watched(&self, url: &str, watched: bool) -> Result<()> {
        self.conn.execute(
            "UPDATE feed_items SET watched = ?1 WHERE url = ?2",
            params![if watched { 1 } else { 0 }, url],
        )?;
        Ok(())
    }

    pub fn mark_all_feed_watched(&self, group_filter: Option<&str>) -> Result<()> {
        if let Some(g) = group_filter {
            self.conn.execute(
                "UPDATE feed_items SET watched = 1
                 WHERE channel_url IN (SELECT url FROM subscriptions WHERE group_name = ?1)",
                params![g],
            )?;
        } else {
            self.conn.execute("UPDATE feed_items SET watched = 1", [])?;
        }
        Ok(())
    }

    pub fn create_playlist(&self, name: &str) -> Result<()> {
        self.conn.execute(
            "INSERT OR IGNORE INTO playlists (name) VALUES (?1)",
            params![name.trim()],
        )?;
        Ok(())
    }

    pub fn delete_playlist(&self, id: i64) -> Result<()> {
        self.conn
            .execute("DELETE FROM playlist_items WHERE playlist_id = ?1", params![id])?;
        self.conn
            .execute("DELETE FROM playlists WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn list_playlists(&self) -> Result<Vec<Playlist>> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, name FROM playlists ORDER BY name COLLATE NOCASE")?;
        let rows = stmt.query_map([], |row| {
            Ok(Playlist {
                id: row.get(0)?,
                name: row.get(1)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn add_to_playlist(
        &self,
        playlist_id: i64,
        stream_url: &str,
        title: &str,
        uploader: &str,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO playlist_items (playlist_id, stream_url, title, uploader)
             VALUES (?1, ?2, ?3, ?4)",
            params![playlist_id, stream_url, title, uploader],
        )?;
        Ok(())
    }

    pub fn remove_from_playlist(&self, playlist_id: i64, stream_url: &str) -> Result<()> {
        self.conn.execute(
            "DELETE FROM playlist_items WHERE playlist_id = ?1 AND stream_url = ?2",
            params![playlist_id, stream_url],
        )?;
        Ok(())
    }

    pub fn list_playlist_items(&self, playlist_id: i64) -> Result<Vec<PlaylistItem>> {
        let mut stmt = self.conn.prepare(
            "SELECT stream_url, title, uploader FROM playlist_items WHERE playlist_id = ?1",
        )?;
        let rows = stmt.query_map(params![playlist_id], |row| {
            Ok(PlaylistItem {
                stream_url: row.get(0)?,
                title: row.get(1)?,
                uploader: row.get(2)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn add_history(&self, stream_url: &str, title: &str, uploader: &str) -> Result<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        self.conn.execute(
            "INSERT INTO history (stream_url, title, uploader, watched_at) VALUES (?1, ?2, ?3, ?4)",
            params![stream_url, title, uploader, now],
        )?;
        Ok(())
    }

    pub fn list_history(&self) -> Result<Vec<HistoryItem>> {
        let mut stmt = self.conn.prepare(
            "SELECT stream_url, title, uploader, watched_at FROM history ORDER BY watched_at DESC LIMIT 200",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(HistoryItem {
                stream_url: row.get(0)?,
                title: row.get(1)?,
                uploader: row.get(2)?,
                watched_at: row.get(3)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    pub fn clear_history(&self) -> Result<()> {
        self.conn.execute("DELETE FROM history", [])?;
        Ok(())
    }

    /// Creates a consistent single-file SQLite backup even while WAL mode is active,
    /// without destroying an existing backup if `VACUUM INTO` or `rename` fails.
    pub fn backup_to(&self, dest: &std::path::Path) -> Result<()> {
        let mut tmp_os = dest.as_os_str().to_os_string();
        tmp_os.push(".tmp");
        let tmp = std::path::PathBuf::from(tmp_os);
        let mut old_os = dest.as_os_str().to_os_string();
        old_os.push(".old");
        let old = std::path::PathBuf::from(old_os);
        let _ = std::fs::remove_file(&tmp);
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        if let Err(e) = self
            .conn
            .execute("VACUUM INTO ?1", params![tmp.to_string_lossy().as_ref()])
        {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.into());
        }
        if dest.exists() {
            let _ = std::fs::remove_file(&old);
            std::fs::rename(dest, &old)?;
            if let Err(e) = std::fs::rename(&tmp, dest) {
                let _ = std::fs::rename(&old, dest);
                let _ = std::fs::remove_file(&tmp);
                return Err(e.into());
            }
            let _ = std::fs::remove_file(&old);
        } else if let Err(e) = std::fs::rename(&tmp, dest) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e.into());
        }
        Ok(())
    }

    /// Validates that a file is a readable SQLite database with RustPipe's core schema.
    pub fn validate_backup(path: &std::path::Path) -> Result<()> {
        let conn = Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let integrity: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        if integrity != "ok" {
            anyhow::bail!("Backup integrity check failed: {integrity}");
        }
        for table in ["subscriptions", "feed_items", "playlists", "history"] {
            let exists: i64 = conn.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                params![table],
                |r| r.get(0),
            )?;
            if exists == 0 {
                anyhow::bail!("Backup is missing required table '{table}'");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscriptions_groups_and_feed_filtering() {
        let mut db = Database::open(":memory:").unwrap();
        db.upsert_subscription(&Subscription {
            service_id: 0,
            url: "https://www.youtube.com/channel/UCtech1234567890123456".into(),
            name: "Tech Channel".into(),
            group_name: Some("Tech".into()),
        })
        .unwrap();
        db.upsert_subscription(&Subscription {
            service_id: 0,
            url: "https://www.youtube.com/channel/UCgame1234567890123456".into(),
            name: "Game Channel".into(),
            group_name: Some("Gaming".into()),
        })
        .unwrap();

        assert_eq!(db.list_groups().unwrap(), vec!["Gaming", "Tech"]);

        db.upsert_feed_batch(&[
            FeedItem {
                url: "https://www.youtube.com/watch?v=vid11111111".into(),
                channel_url: "https://www.youtube.com/channel/UCtech1234567890123456".into(),
                title: "Rust Update".into(),
                uploader: "Tech Channel".into(),
                watched: false,
                progress_seconds: 0,
                duration: 0,
                published_at: 200,
                is_short: false,
            },
            FeedItem {
                url: "https://www.youtube.com/watch?v=vid22222222".into(),
                channel_url: "https://www.youtube.com/channel/UCgame1234567890123456".into(),
                title: "Game Review".into(),
                uploader: "Game Channel".into(),
                watched: false,
                progress_seconds: 0,
                duration: 0,
                published_at: 100,
                is_short: true,
            },
        ])
        .unwrap();

        assert_eq!(db.list_feed(false, false, None).unwrap().len(), 2);
        assert_eq!(db.list_feed(false, true, None).unwrap().len(), 1);
        assert_eq!(db.list_feed(false, false, Some("Tech")).unwrap().len(), 1);

        db.save_progress("https://www.youtube.com/watch?v=vid11111111", 42, 600)
            .unwrap();
        assert_eq!(
            db.get_progress("https://www.youtube.com/watch?v=vid11111111"),
            (42, 600)
        );

        db.set_feed_watched("https://www.youtube.com/watch?v=vid11111111", true)
            .unwrap();
        assert_eq!(db.list_feed(true, false, None).unwrap().len(), 1);

        db.toggle_watched_any("https://www.youtube.com/watch?v=vid99999999", "Chan Video", "Chan", true).unwrap();
        assert!(db.list_watched_urls().unwrap().contains("https://www.youtube.com/watch?v=vid99999999"));
        db.toggle_watched_any("https://www.youtube.com/watch?v=vid99999999", "Chan Video", "Chan", false).unwrap();
        assert!(!db.list_watched_urls().unwrap().contains("https://www.youtube.com/watch?v=vid99999999"));

        db.mark_all_feed_watched(Some("Gaming")).unwrap();
        assert_eq!(db.list_feed(true, false, None).unwrap().len(), 0);
    }

    #[test]
    fn playlists_and_history_crud() {
        let db = Database::open(":memory:").unwrap();
        db.create_playlist("Watch Later").unwrap();
        let pls = db.list_playlists().unwrap();
        assert_eq!(pls.len(), 1);
        let pid = pls[0].id;

        db.add_to_playlist(pid, "https://youtu.be/abc12345678", "Test Video", "Uploader")
            .unwrap();
        assert_eq!(db.list_playlist_items(pid).unwrap().len(), 1);
        db.remove_from_playlist(pid, "https://youtu.be/abc12345678")
            .unwrap();
        assert!(db.list_playlist_items(pid).unwrap().is_empty());

        db.add_history("https://youtu.be/abc12345678", "Test Video", "Uploader")
            .unwrap();
        assert_eq!(db.list_history().unwrap().len(), 1);
        db.clear_history().unwrap();
        assert!(db.list_history().unwrap().is_empty());
    }

    #[test]
    fn backup_to_includes_wal_writes_in_single_file() {
        let dir = std::env::temp_dir().join(format!("rustpipe_wal_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let src_path = dir.join("live.db");
        let bak_path = dir.join("backup.db");

        let db = Database::open(src_path.to_str().unwrap()).unwrap();
        db.upsert_subscription(&Subscription {
            service_id: 0,
            url: "https://www.youtube.com/channel/UCwal12345678901234567".into(),
            name: "WAL Channel".into(),
            group_name: Some("Test".into()),
        })
        .unwrap();

        db.backup_to(&bak_path).unwrap();
        drop(db);

        let restored = Database::open(bak_path.to_str().unwrap()).unwrap();
        let subs = restored.list_subscriptions().unwrap();
        assert_eq!(subs.len(), 1);
        assert_eq!(subs[0].name, "WAL Channel");
        drop(restored);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
