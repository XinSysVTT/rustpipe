# Architecture

`newpipe-win` is intentionally split into **two decoupled layers** so the desktop UI stays fast and native while YouTube extraction stays trivial to maintain.

## 1. Native Rust Frontend & Core (`app/`)

| Module | Responsibility |
| :--- | :--- |
| `src/main.rs` | `eframe`/`egui` Material Dark UI, non-blocking background thread messaging (`mpsc`), Grid/List views, Video Detail Page, Channel Pages, Queue, Playlists, History. |
| `src/db.rs` | Bundled SQLite (`rusqlite`) with WAL mode (`PRAGMA journal_mode = WAL`) and batched transactions for subscriptions, channel groups, feed items, playback progress, playlists, and watch history. |
| `src/rss.rs` | 4-worker parallel YouTube Atom/RSS feed fetcher (`ureq` keep-alive `Agent` with retry) — refreshes 240+ channels in seconds without spawning a JVM per channel. |
| `src/thumbnails.rs` | 4-thread async YouTube thumbnail loader (`i.ytimg.com/vi/{id}/mqdefault.jpg`) with on-disk `thumb_cache/` and `egui::TextureHandle` caching. |
| `src/extractor.rs` | Swappable `Extractor` trait with `NewPipeSidecar` implementation communicating via JSON over stdout. |
| `src/embed.rs` | Native Win32 child `HWND` (`CreateWindowExW` / `MoveWindow` / `ShowWindow`) parented to `eframe` so `mpv` renders directly inside the Video Detail Page. |
| `src/player.rs` | Launches `mpv` with `--wid=<hwnd>`, `--ytdl=no`, `--audio-file`, `--sub-file`, `--start`, and named-pipe IPC (`\\.\pipe\newpipe-win-mpv`). |
| `src/mpv_ipc.rs` | Polls `mpv`'s Windows named pipe for `time-pos` and `duration` (resume playback) and sends `seek` commands for SponsorBlock. |
| `src/sponsorblock.rs` | Queries `sponsor.ajay.app` for sponsor/intro/outro/selfpromo skip segments. |
| `src/download.rs` | Direct stream downloader saving to `Downloads\NewPipe\` with live progress reporting. |
| `src/newpipe_import.rs` | Native NewPipe `subscriptions.json` importer/exporter (automatically strips quotes from Windows "Copy as path"). |
| `src/file_dialog.rs` | Native Windows `comdlg32.dll` `GetOpenFileNameW` file picker. |

## 2. Swappable `NewPipeExtractor` Sidecar (`extractor-sidecar/`)

* Pure Java 17 Gradle project shaded into a single fat JAR (`sidecar.jar`).
* `OkHttpDownloader.java` mirrors official NewPipe's `DownloaderImpl` (preserving client-specific `User-Agent` and `Content-Type` headers without duplicate headers).
* `Main.java` exposes a simple JSON CLI: `ping`, `search <query> [filter]`, `trending`, `stream <url>`, `channel <url>`, `feed <channelUrl>`, `comments <url>`.
* Before launching `mpv`, Rust runs a fast `range=0-0` HTTP 200 probe on candidate video/audio streams (preferring MP4 and Original audio tracks over AI dubs) to skip any HTTP 403 itags automatically.
