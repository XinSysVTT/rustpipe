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
                published_at INTEGER NOT NULL DEFAULT 0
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
                "INSERT INTO feed_items (url, channel_url, title, uploader, published_at, watched)
                 VALUES (?1, ?2, ?3, ?4, ?5, 0)
                 ON CONFLICT(url) DO UPDATE SET title = excluded.title, uploader = excluded.uploader, published_at = excluded.published_at",
            )?;
            for item in items {
                stmt.execute(params![
                    item.url,
                    item.channel_url,
                    item.title,
                    item.uploader,
                    item.published_at
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn list_feed(&self, hide_watched: bool, group_filter: Option<&str>) -> Result<Vec<FeedItem>> {
        let mut sql = String::from(
            "SELECT f.url, f.channel_url, f.title, f.uploader, f.watched,
                    COALESCE(p.progress_seconds, f.progress_seconds, 0),
                    COALESCE(p.duration_seconds, f.duration, 0),
                    f.published_at
             FROM feed_items f
             LEFT JOIN playback_progress p ON p.url = f.url
             LEFT JOIN subscriptions s ON s.url = f.channel_url
             WHERE 1=1",
        );
        if hide_watched {
            sql.push_str(" AND f.watched = 0");
        }
        if group_filter.is_some() {
            sql.push_str(" AND s.group_name = ?1");
        }
        sql.push_str(" ORDER BY f.published_at DESC LIMIT 200");

        let mut stmt = self.conn.prepare(&sql)?;
        let mapper = |row: &rusqlite::Row| {
            let watched_int: i32 = row.get(4)?;
            Ok(FeedItem {
                url: row.get(0)?,
                channel_url: row.get(1)?,
                title: row.get(2)?,
                uploader: row.get(3)?,
                watched: watched_int != 0,
                progress_seconds: row.get(5)?,
                duration: row.get(6)?,
                published_at: row.get(7)?,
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

    pub fn save_progress(&self, url: &str, progress_secs: i64, duration_secs: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO playback_progress (url, progress_seconds, duration_seconds)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(url) DO UPDATE SET progress_seconds = excluded.progress_seconds, duration_seconds = excluded.duration_seconds",
            params![url, progress_secs, duration_secs],
        )?;
        self.conn.execute(
            "UPDATE feed_items SET progress_seconds = ?1, duration = ?2 WHERE url = ?3",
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

    /// Creates a consistent single-file SQLite backup even while WAL mode is active.
    pub fn backup_to(&self, dest: &std::path::Path) -> Result<()> {
        if dest.exists() {
            let _ = std::fs::remove_file(dest);
        }
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        self.conn
            .execute("VACUUM INTO ?1", params![dest.to_string_lossy().as_ref()])?;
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
            },
        ])
        .unwrap();

        assert_eq!(db.list_feed(false, None).unwrap().len(), 2);
        assert_eq!(db.list_feed(false, Some("Tech")).unwrap().len(), 1);

        db.save_progress("https://www.youtube.com/watch?v=vid11111111", 42, 600)
            .unwrap();
        assert_eq!(
            db.get_progress("https://www.youtube.com/watch?v=vid11111111"),
            (42, 600)
        );

        db.set_feed_watched("https://www.youtube.com/watch?v=vid11111111", true)
            .unwrap();
        assert_eq!(db.list_feed(true, None).unwrap().len(), 1);

        db.mark_all_feed_watched(Some("Gaming")).unwrap();
        assert_eq!(db.list_feed(true, None).unwrap().len(), 0);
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
