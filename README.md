# RustPipe

A fast, **native Windows YouTube desktop client** written in **Rust** (`eframe`/`egui` + bundled `SQLite`) powered by a swappable **`NewPipeExtractor`** Java sidecar and **embedded in-window `mpv`** playback — **no Android emulation, no Electron, no Google account required**.

![RustPipe Walkthrough](docs/screenshots/rustpipe-demo.gif)

---

## Screenshots

| What's New Feed (Grid View) | In-Window Embedded Playback (`mpv --wid`) |
| :---: | :---: |
| ![Feed](docs/screenshots/rustpipe-feed.png) | ![Live Playback](docs/screenshots/rustpipe-playback.png) |
| **Video Detail Page (Audio, Subtitles, Downloads)** | **Subscriptions, Groups & JSON Import** |
| ![Video Detail](docs/screenshots/rustpipe-video-detail.png) | ![Subscriptions](docs/screenshots/rustpipe-subscriptions.png) |

---

## Why RustPipe?

* **True native Windows performance** — Rust GUI (`egui`) + SQLite WAL database + hardware-accelerated `mpv` embedded directly inside the app window via Win32 `--wid`, with zero background console windows.
* **1-line YouTube fix updates** — Instead of re-implementing fragile YouTube scrapers in Rust, extraction is delegated to a lightweight `NewPipeExtractor` Java sidecar (`sidecar.jar`). Whenever `TeamNewPipe/NewPipeExtractor` ships a fix for YouTube changes, bump one version line in `extractor-sidecar/build.gradle.kts` and rebuild `sidecar.jar` — **zero Rust changes needed**.
* **Persistent data across updates** — Subscriptions, channel groups, playlists, watch history, resume timestamps, and cached thumbnails are stored in `%APPDATA%\RustPipe\` (or next to `rustpipe.exe` if `portable.txt` is present).
* **NewPipe subscription backup compatible** — Import and export standard NewPipe `subscriptions.json` backups directly using the native Windows file picker.

---

## Features

* **What's New Feed** — 4-worker parallel YouTube RSS/Atom refresher with keep-alive pooling, automatic retry, batched SQLite WAL writes, live `done / total` progress bar, watched/unwatched filter, and **Channel Group** filtering.
* **Grid & List Views** — Toggle between responsive multi-column 16:9 thumbnail cards and full-width list rows with real disk-cached thumbnails and relative timestamps.
* **In-Window Video Detail Page** — Clicking any video opens a full detail page:
  * **Embedded `mpv` player** directly inside the window (double-click for fullscreen, plus **Pop-out** and **Audio Only** modes).
  * **Original Audio Language** selected by default (prevents YouTube's AI auto-dubbed tracks from overriding native audio), plus a manual **Audio Language** selector.
  * **Subtitles** picker (`VTT` / `SRT` / `TTML`) passed directly to `mpv`.
  * **Description**, **Live Comments**, and **Related Videos** tabs.
  * **Resume Playback** via `mpv` IPC (saves your exact timestamp to SQLite and displays partial red progress bars on thumbnails).
  * **Download Video / Audio** directly to `Downloads\RustPipe\` with live MB progress.
* **SponsorBlock** — Built-in toggle (`SB: On/Off`) to automatically skip sponsor, intro, outro, and self-promo segments via `mpv` IPC.
* **Channel Pages & Channel Groups** — Click any channel name to view subscriber count, description, and recent videos; organize subscriptions into custom groups.
* **Trending & Filtered Search** — Browse YouTube Trending and filter searches by **All**, **Videos**, **Channels**, or **Playlists**.
* **Playback Queue, Local Playlists & Watch History** — Stored locally in `%APPDATA%\RustPipe\rustpipe.db`.
* **Built-in Update Checker** — Checks GitHub Releases in the background on startup and notifies you when a newer version of RustPipe is available.

---

## Architecture

```text
┌──────────────────────────────────────────────────────────┐
│  RustPipe (Rust / egui / SQLite)                         │
│  • Native Windows UI (Grid/List, Video Detail, Channels) │
│  • Fast parallel RSS feed fetcher (pure Rust + ureq)     │
│  • Async 16:9 thumbnail loader + disk cache              │
│  • Local DB (%APPDATA%\RustPipe\rustpipe.db)             │
│  • Embedded mpv (--wid=<HWND>) + IPC resume/SponsorBlock │
└────────────────────────────┬─────────────────────────────┘
                             │ JSON over stdout
                             ▼
┌──────────────────────────────────────────────────────────┐
│  extractor-sidecar (sidecar.jar — Java 17 / Gradle)      │
│  • Wraps upstream TeamNewPipe/NewPipeExtractor           │
│  • Commands: ping, search, trending, stream, channel,    │
│              feed, comments                              │
│  • Runs on a slim jlink JRE (~45 MB)                     │
└──────────────────────────────────────────────────────────┘
```

---

## Quick Start

### Download Prebuilt Portable Release
Grab `rustpipe-v0.1.0-windows-x64.zip` from [GitHub Releases](https://github.com/XinSysVTT/rustpipe/releases), extract it anywhere, and double-click **`rustpipe.exe`**.

### Building from source
See [docs/BUILDING.md](docs/BUILDING.md) for full instructions (including portable zero-system-install setup and `jlink` packaging).

```powershell
# 1. Build the NewPipeExtractor sidecar
cd extractor-sidecar
gradle shadowJar

# 2. Build the Rust desktop app
cd ..\app
cargo build --release
```

### Updating when YouTube breaks
See [docs/UPDATING_EXTRACTOR.md](docs/UPDATING_EXTRACTOR.md). In short:
1. Bump `newpipeExtractorVersion` in `extractor-sidecar/build.gradle.kts`.
2. Run `gradle shadowJar`.
3. Replace `sidecar.jar` next to `rustpipe.exe`.

---

## Documentation

* [Architecture & Design](docs/ARCHITECTURE.md)
* [Building & Portable Packaging](docs/BUILDING.md)
* [Updating NewPipeExtractor](docs/UPDATING_EXTRACTOR.md)

---

## Troubleshooting

* **"This video is unavailable" on gaming/mature videos:** Check if your Windows DNS is using a family-filtered DNS (such as AdGuard Family `94.140.14.15` or Cloudflare `1.1.1.3`), which rewrites `www.youtube.com` to `restrictmoderate.youtube.com`. Switching to standard DNS (or AdGuard Default `94.140.14.14` / `2a10:50c0::ad1:ff` for ad-blocking without Restricted Mode) resolves it immediately.

## Credits & Disclaimer

* RustPipe is an independent desktop project and is not affiliated with TeamNewPipe.
* Powered by [TeamNewPipe/NewPipeExtractor](https://github.com/TeamNewPipe/NewPipeExtractor)
* Playback powered by [mpv](https://mpv.io/)
* Sponsor segments via [SponsorBlock](https://sponsor.ajay.app/)
