use std::fs;
use std::path::PathBuf;

/// Returns the persistent user data directory (`%APPDATA%\NewPipeWin\`).
/// If a `portable.txt` file exists next to the executable, uses the executable directory instead.
pub fn data_dir() -> PathBuf {
    let exe_dir = std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.to_path_buf()))
        .unwrap_or_else(|| PathBuf::from("."));

    if exe_dir.join("portable.txt").exists() {
        return exe_dir;
    }

    if let Ok(appdata) = std::env::var("APPDATA") {
        let dir = PathBuf::from(appdata).join("NewPipeWin");
        if fs::create_dir_all(&dir).is_ok() {
            return dir;
        }
    }

    exe_dir
}

/// Returns the path to `newpipe_win.db`, migrating an older local DB next to the `.exe` if needed.
pub fn db_path() -> PathBuf {
    let dir = data_dir();
    let target = dir.join("newpipe_win.db");

    if !target.exists() {
        let exe_dir = std::env::current_exe()
            .ok()
            .and_then(|p| p.parent().map(|d| d.to_path_buf()))
            .unwrap_or_else(|| PathBuf::from("."));

        let legacy_candidates = [
            PathBuf::from("newpipe_win.db"),
            exe_dir.join("newpipe_win.db"),
        ];
        for legacy in legacy_candidates {
            if legacy.exists() && legacy != target {
                if fs::copy(&legacy, &target).is_ok() {
                    // Copy WAL/SHM sidecars if present so uncheckpointed writes aren't lost
                    for suffix in ["-wal", "-shm"] {
                        let mut leg_s = legacy.as_os_str().to_os_string();
                        leg_s.push(suffix);
                        let leg_path = PathBuf::from(leg_s);
                        if leg_path.exists() {
                            let mut dst_s = target.as_os_str().to_os_string();
                            dst_s.push(suffix);
                            let _ = fs::copy(&leg_path, PathBuf::from(dst_s));
                        }
                    }
                    break;
                }
            }
        }
    }

    target
}

/// Returns the persistent thumbnail cache directory (`%APPDATA%\NewPipeWin\thumb_cache`).
pub fn thumb_cache_dir() -> PathBuf {
    let dir = data_dir().join("thumb_cache");
    let _ = fs::create_dir_all(&dir);
    dir
}
