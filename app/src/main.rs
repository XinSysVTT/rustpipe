#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod db;
mod download;
mod embed;
mod extractor;
mod file_dialog;
mod mpv_ipc;
mod newpipe_import;
mod paths;
mod player;
mod rss;
mod settings;
mod sponsorblock;
mod stream_proxy;
mod thumbnails;
mod updater;

use db::{Database, FeedItem, HistoryItem, Playlist, PlaylistItem, Subscription};
use eframe::egui;
use embed::EmbeddedHost;
use extractor::{
    ChannelResponse, CommentItem, Extractor, NewPipeSidecar, SearchItem, StreamResponse,
};
use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use settings::AppSettings;
use sponsorblock::SponsorSegment;
use std::collections::{HashMap, HashSet, VecDeque};
use std::process::Child;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use thumbnails::ThumbnailCache;
use updater::UpdateInfo;

#[derive(PartialEq, Clone, Copy)]
enum Tab {
    Feed,
    Trending,
    Subscriptions,
    Search,
    Queue,
    Playlists,
    History,
    Settings,
}

#[derive(PartialEq, Clone, Copy)]
enum DetailTab {
    Description,
    Chapters,
    Comments,
    Related,
}

#[derive(PartialEq, Clone, Copy)]
enum ViewMode {
    Grid,
    List,
}

#[derive(PartialEq, Clone, Copy)]
enum SearchFilter {
    All,
    Videos,
    Channels,
    Playlists,
}

impl SearchFilter {
    fn as_arg(&self) -> &'static str {
        match self {
            SearchFilter::All => "all",
            SearchFilter::Videos => "videos",
            SearchFilter::Channels => "channels",
            SearchFilter::Playlists => "playlists",
        }
    }
    fn label(&self) -> &'static str {
        match self {
            SearchFilter::All => "All",
            SearchFilter::Videos => "Videos",
            SearchFilter::Channels => "Channels",
            SearchFilter::Playlists => "Playlists",
        }
    }
}

#[derive(PartialEq, Clone, Copy)]
enum QualityPref {
    Best,
    Q1080p,
    Q720p,
    Q480p,
    AudioOnly,
}

impl QualityPref {
    fn label(&self) -> &'static str {
        match self {
            QualityPref::Best => "Best",
            QualityPref::Q1080p => "1080p",
            QualityPref::Q720p => "720p",
            QualityPref::Q480p => "480p",
            QualityPref::AudioOnly => "Audio Only",
        }
    }

    fn from_str(s: &str) -> Self {
        match s {
            "Best" => QualityPref::Best,
            "1080p" => QualityPref::Q1080p,
            "720p" => QualityPref::Q720p,
            "480p" => QualityPref::Q480p,
            "Audio Only" => QualityPref::AudioOnly,
            _ => QualityPref::Q1080p,
        }
    }
}

#[derive(Clone)]
struct QueueEntry {
    url: String,
    title: String,
    uploader: String,
}

struct VideoDetailState {
    url: String,
    stream: StreamResponse,
    detail_tab: DetailTab,
    audio_languages: Vec<String>,
    selected_audio_lang: String,
    selected_subtitle_idx: Option<usize>,
    comments: Option<Vec<CommentItem>>,
    loading_comments: bool,
    resume_seconds: i64,
}

#[derive(PartialEq, Clone, Copy)]
enum ChannelTab {
    Videos,
    Shorts,
    All,
}

struct ChannelPageState {
    info: ChannelResponse,
    tab: ChannelTab,
    hide_watched: bool,
}

enum BgResult {
    Search(Result<Vec<SearchItem>, String>),
    Trending(Result<Vec<SearchItem>, String>),
    FeedProgress {
        done: usize,
        total: usize,
        channel: String,
        items: Vec<FeedItem>,
    },
    FeedDone {
        total: usize,
        processed: usize,
        failed: usize,
    },
    AddChannel(Result<Subscription, String>),
    ChannelLoaded {
        gen: u64,
        result: Result<ChannelResponse, String>,
    },
    VideoDetailLoaded {
        gen: u64,
        url: String,
        result: Result<StreamResponse, String>,
    },
    CommentsLoaded {
        url: String,
        result: Result<Vec<CommentItem>, String>,
    },
    PlayResolved {
        gen: u64,
        url: String,
        title: String,
        uploader: String,
        audio_only: bool,
        embed: bool,
        subtitle_url: Option<String>,
        resume_seconds: i64,
        result: Result<(String, Option<String>), String>,
    },
    DownloadProgress {
        title: String,
        done_mb: f32,
        total_mb: f32,
    },
    DownloadDone(Result<String, String>),
    PlaybackProgress {
        gen: u64,
        url: String,
        pos: i64,
        duration: i64,
        paused: bool,
        buffering: bool,
        buffer_percent: i64,
        eof_reached: bool,
        volume: Option<f32>,
        muted: Option<bool>,
        cache_end: f64,
    },
    NoAudioDetected {
        gen: u64,
        url: String,
        title: String,
        uploader: String,
    },
    SponsorSkipped {
        category: String,
    },
    DurationResolved {
        url: String,
        duration: i64,
    },
    UpdateAvailable(UpdateInfo),
    ManualUpdateCheck(Option<UpdateInfo>),
    UpdateInstallProgress {
        done_mb: f32,
        total_mb: f32,
    },
    UpdateInstallReady(Result<(), String>),
}

struct NewPipeApp {
    tab: Tab,
    view_mode: ViewMode,
    db: Database,
    sidecar: NewPipeSidecar,
    thumbs: ThumbnailCache,
    status: String,
    busy: bool,
    progress: Option<(usize, usize)>,
    quality: QualityPref,
    sponsorblock_enabled: bool,
    settings: AppSettings,
    available_update: Option<UpdateInfo>,

    // Active sub-pages
    detail: Option<VideoDetailState>,
    channel_page: Option<ChannelPageState>,
    autoplay_next: bool,
    nav_gen: u64,
    play_gen: u64,
    nav_in_flight: Option<u64>,
    play_in_flight: Option<u64>,
    last_feed_refresh: Option<Instant>,
    eof_handled_gen: Option<u64>,
    // Video URL for which the automatic muxed-stream no-audio retry already ran
    noaudio_retry_for: Option<String>,
    watched_urls: HashSet<String>,
    progress_map: HashMap<String, (i64, i64)>,
    dur_req_tx: Sender<String>,
    dur_requested: HashSet<String>,

    // Embedded in-window mpv host, process, pop-out processes, and IPC poller stop flag
    embed_host: Option<EmbeddedHost>,
    stream_proxy: Option<stream_proxy::StreamProxy>,
    last_player_bounds: Option<(i32, i32, i32, i32)>,
    active_mpv: Option<Child>,
    popout_mpvs: Vec<Child>,
    embedded_playing: bool,
    ipc_stop: Option<Arc<AtomicBool>>,
    player_pos: f64,
    player_dur: f64,
    player_paused: bool,
    player_buffering: bool,
    player_buffer_pct: i64,
    player_cache_end: f64,
    video_fullscreen: bool,
    last_mouse_activity: Instant,
    last_mouse_pos: Option<egui::Pos2>,
    player_volume: f32,
    player_muted: bool,
    player_speed: f32,

    tx: Sender<BgResult>,
    rx: Receiver<BgResult>,

    // Search & Trending
    search_query: String,
    search_filter: SearchFilter,
    search_results: Vec<SearchItem>,
    trending_results: Vec<SearchItem>,
    trending_loaded: bool,

    // Subscriptions & Groups
    subscriptions: Vec<Subscription>,
    groups: Vec<String>,
    selected_group: Option<String>,
    sub_filter: String,
    add_channel_url: String,
    import_path: String,
    group_edit_input: String,

    // Feed
    feed_items: Vec<FeedItem>,
    hide_watched: bool,

    // Queue
    queue: VecDeque<QueueEntry>,

    // Playlists
    playlists: Vec<Playlist>,
    selected_playlist: Option<i64>,
    playlist_items: Vec<PlaylistItem>,
    new_playlist_name: String,

    // History
    history_items: Vec<HistoryItem>,
}

impl NewPipeApp {
    fn new(egui_ctx: egui::Context) -> Self {
        let db_file = paths::db_path();
        let db = Database::open(&db_file.to_string_lossy())
            .expect("Failed to open SQLite database");
        let settings = AppSettings::load();
        let (tx, rx) = channel();
        let (dur_req_tx, dur_req_rx) = channel::<String>();
        let dur_rx_shared = Arc::new(Mutex::new(dur_req_rx));
        let dur_agent = Arc::new(
            ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(5))
                .timeout(Duration::from_secs(8))
                .build(),
        );
        for _ in 0..2 {
            let rx_w = dur_rx_shared.clone();
            let ag_w = dur_agent.clone();
            let tx_w = tx.clone();
            let ctx_w = egui_ctx.clone();
            thread::spawn(move || loop {
                let url = {
                    let guard = match rx_w.lock() {
                        Ok(g) => g,
                        Err(_) => break,
                    };
                    match guard.recv() {
                        Ok(u) => u,
                        Err(_) => break,
                    }
                };
                if let Some(vid) = thumbnails::extract_video_id(&url) {
                    if let Some(dur) = fetch_video_duration_secs(&ag_w, &vid) {
                        let _ = tx_w.send(BgResult::DurationResolved { url, duration: dur });
                        ctx_w.request_repaint();
                    }
                }
                thread::sleep(Duration::from_millis(120));
            });
        }
        let mut app = Self {
            tab: Tab::Feed,
            view_mode: if settings.default_view_list {
                ViewMode::List
            } else {
                ViewMode::Grid
            },
            db,
            sidecar: NewPipeSidecar::locate(),
            thumbs: ThumbnailCache::new(),
            status: "Ready — click any video to open its details".into(),
            busy: false,
            progress: None,
            quality: QualityPref::from_str(&settings.default_quality),
            sponsorblock_enabled: settings.sponsorblock_enabled,
            player_volume: settings.default_volume,
            settings,
            available_update: None,
            detail: None,
            channel_page: None,
            autoplay_next: false,
            nav_gen: 0,
            play_gen: 0,
            nav_in_flight: None,
            play_in_flight: None,
            last_feed_refresh: None,
            eof_handled_gen: None,
            noaudio_retry_for: None,
            watched_urls: HashSet::new(),
            progress_map: HashMap::new(),
            dur_req_tx,
            dur_requested: HashSet::new(),
            embed_host: None,
            stream_proxy: stream_proxy::StreamProxy::start(),
            last_player_bounds: None,
            active_mpv: None,
            popout_mpvs: Vec::new(),
            embedded_playing: false,
            ipc_stop: None,
            player_pos: 0.0,
            player_dur: 0.0,
            player_paused: false,
            player_buffering: false,
            player_buffer_pct: 100,
            player_cache_end: 0.0,
            video_fullscreen: false,
            last_mouse_activity: Instant::now(),
            last_mouse_pos: None,
            player_muted: false,
            player_speed: 1.0,
            tx,
            rx,
            search_query: String::new(),
            search_filter: SearchFilter::All,
            search_results: Vec::new(),
            trending_results: Vec::new(),
            trending_loaded: false,
            subscriptions: Vec::new(),
            groups: Vec::new(),
            selected_group: None,
            sub_filter: String::new(),
            add_channel_url: String::new(),
            import_path: "subscriptions.json".into(),
            group_edit_input: String::new(),
            feed_items: Vec::new(),
            hide_watched: false,
            queue: VecDeque::new(),
            playlists: Vec::new(),
            selected_playlist: None,
            playlist_items: Vec::new(),
            new_playlist_name: String::new(),
            history_items: Vec::new(),
        };
        app.reload_all();
        // Optional CLI launch args: --open-video <url> or --open-tab <trending|subscriptions|search|queue|playlists|history>
        let cli_args: Vec<String> = std::env::args().collect();
        let mut i = 1;
        while i < cli_args.len() {
            match cli_args[i].as_str() {
                "--open-video" if i + 1 < cli_args.len() => {
                    let url = cli_args[i + 1].clone();
                    app.open_video_detail(url, "video");
                    i += 2;
                }
                "--open-tab" if i + 1 < cli_args.len() => {
                    match cli_args[i + 1].to_lowercase().as_str() {
                        "trending" => {
                            app.tab = Tab::Trending;
                            app.start_load_trending();
                        }
                        "subscriptions" => app.tab = Tab::Subscriptions,
                        "search" => app.tab = Tab::Search,
                        "queue" => app.tab = Tab::Queue,
                        "playlists" => app.tab = Tab::Playlists,
                        "history" => app.tab = Tab::History,
                        _ => app.tab = Tab::Feed,
                    }
                    i += 2;
                }
                "--autoplay" => {
                    app.autoplay_next = true;
                    i += 1;
                }
                _ => i += 1,
            }
        }
        // Check GitHub Releases for updates in the background
        if app.settings.check_updates_on_startup {
            let tx_upd = app.tx.clone();
            thread::spawn(move || {
                if let Some(info) = updater::check_for_update() {
                    let _ = tx_upd.send(BgResult::UpdateAvailable(info));
                }
            });
        }
        if app.settings.auto_refresh_subs && !app.subscriptions.is_empty() && app.detail.is_none() {
            app.start_refresh_feed();
        }
        app
    }

    fn stop_embedded_player(&mut self) {
        self.play_gen = self.play_gen.wrapping_add(1);
        if self.play_in_flight.take().is_some()
            && self.nav_in_flight.is_none()
            && self.progress.is_none()
        {
            self.busy = false;
        }
        if let Some(flag) = self.ipc_stop.take() {
            flag.store(true, Ordering::Relaxed);
        }
        if let Some(mut child) = self.active_mpv.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.embedded_playing = false;
        self.player_pos = 0.0;
        self.player_dur = 0.0;
        self.player_paused = false;
        self.player_buffering = false;
        self.player_buffer_pct = 100;
        self.player_cache_end = 0.0;
        self.video_fullscreen = false;
        if let Some(host) = &mut self.embed_host {
            host.hide();
        }
    }

    fn stop_all_players(&mut self) {
        self.stop_embedded_player();
        for mut child in self.popout_mpvs.drain(..) {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    fn ensure_embed_host(&mut self, frame: &eframe::Frame) {
        if self.embed_host.is_some() {
            return;
        }
        if let Ok(wh) = frame.window_handle() {
            if let RawWindowHandle::Win32(win32) = wh.as_raw() {
                self.embed_host = EmbeddedHost::new(win32.hwnd.get());
            }
        }
    }

    fn find_subscribed_url(&self, channel_url: &str, channel_name: &str) -> Option<String> {
        let norm = channel_url.trim_end_matches('/');
        let target_cid = rss::extract_channel_id(norm);
        for s in &self.subscriptions {
            let sn = s.url.trim_end_matches('/');
            if !norm.is_empty() && sn == norm {
                return Some(s.url.clone());
            }
            if let (Some(a), Some(b)) = (target_cid, rss::extract_channel_id(sn)) {
                if a == b {
                    return Some(s.url.clone());
                }
            }
            if !channel_name.is_empty() && s.name.eq_ignore_ascii_case(channel_name) {
                return Some(s.url.clone());
            }
        }
        None
    }

    fn reload_all(&mut self) {
        self.subscriptions = self.db.list_subscriptions().unwrap_or_default();
        self.groups = self.db.list_groups().unwrap_or_default();
        if let Some(sel) = &self.selected_group {
            if !self.groups.iter().any(|g| g == sel) {
                self.selected_group = None;
            }
        }
        self.feed_items = self
            .db
            .list_feed(
                self.hide_watched,
                self.settings.hide_shorts,
                self.selected_group.as_deref(),
            )
            .unwrap_or_default();
        self.playlists = self.db.list_playlists().unwrap_or_default();
        if let Some(pid) = self.selected_playlist {
            self.playlist_items = self.db.list_playlist_items(pid).unwrap_or_default();
        }
        self.history_items = self.db.list_history().unwrap_or_default();
        self.watched_urls = self.db.list_watched_urls().unwrap_or_default();
        self.progress_map = self.db.list_progress_map().unwrap_or_default();
    }

    fn start_ipc_poller(
        &mut self,
        url: String,
        gen: u64,
        verify_audio: bool,
        title: String,
        uploader: String,
    ) {
        if let Some(flag) = self.ipc_stop.take() {
            flag.store(true, Ordering::Relaxed);
        }
        let stop = Arc::new(AtomicBool::new(false));
        self.ipc_stop = Some(stop.clone());
        let tx = self.tx.clone();
        let sb_enabled = self.sponsorblock_enabled;

        thread::spawn(move || {
            let segments: Vec<SponsorSegment> = if sb_enabled {
                thumbnails::extract_video_id(&url)
                    .map(|id| sponsorblock::fetch_segments(&id))
                    .unwrap_or_default()
            } else {
                Vec::new()
            };

            let mut skipped_indices: HashSet<usize> = HashSet::new();
            let mut was_buffering = false;
            let mut spin_frame: usize = 0;
            // No-audio detection state: once the media is loaded, sample mpv's
            // active-audio-track property; if it stays "absent" for several
            // consecutive samples the video is playing without any audio track
            // (e.g. the separate audio URL failed inside mpv), so signal the UI
            // to retry with a muxed stream instead of staying silent.
            let mut audio_confirmed = !verify_audio;
            let mut audio_absent_streak: u32 = 0;
            let mut noaudio_sent = false;
            // Give mpv a moment to bind its named pipe
            thread::sleep(Duration::from_millis(1200));

            while !stop.load(Ordering::Relaxed) {
                let mut sleep_ms = 500_u64;
                if let Some(st) = mpv_ipc::get_playback_state() {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }

                    if !audio_confirmed && !noaudio_sent && st.duration > 0.0 {
                        match st.aid {
                            mpv_ipc::AudioTrackState::Active => {
                                audio_confirmed = true;
                            }
                            mpv_ipc::AudioTrackState::Absent => {
                                audio_absent_streak += 1;
                                if audio_absent_streak >= 4 {
                                    noaudio_sent = true;
                                    let _ = tx.send(BgResult::NoAudioDetected {
                                        gen,
                                        url: url.clone(),
                                        title: title.clone(),
                                        uploader: uploader.clone(),
                                    });
                                }
                            }
                            mpv_ipc::AudioTrackState::Unknown => {}
                        }
                    }

                    let _ = tx.send(BgResult::PlaybackProgress {
                        gen,
                        url: url.clone(),
                        pos: st.pos.round() as i64,
                        duration: st.duration.round() as i64,
                        paused: st.paused,
                        buffering: st.buffering,
                        buffer_percent: st.buffer_percent,
                        eof_reached: st.eof_reached,
                        volume: st.volume,
                        muted: st.muted,
                        cache_end: st.cache_end,
                    });

                    if !stop.load(Ordering::Relaxed) {
                        if st.buffering {
                            mpv_ipc::set_buffering_overlay(st.buffer_percent, spin_frame);
                            spin_frame = spin_frame.wrapping_add(1);
                            was_buffering = true;
                            sleep_ms = 300;
                        } else if was_buffering {
                            mpv_ipc::clear_buffering_overlay();
                            was_buffering = false;
                        }
                    }

                    if sb_enabled && !stop.load(Ordering::Relaxed) {
                        for (idx, seg) in segments.iter().enumerate() {
                            if !skipped_indices.contains(&idx)
                                && st.pos >= seg.start
                                && st.pos < seg.end - 0.5
                            {
                                // Mark this and any overlapping segments skipped to prevent seek loops
                                skipped_indices.insert(idx);
                                for (j, other) in segments.iter().enumerate() {
                                    if other.start < seg.end && other.end > seg.start {
                                        skipped_indices.insert(j);
                                    }
                                }
                                if !stop.load(Ordering::Relaxed) {
                                    mpv_ipc::seek_absolute(seg.end);
                                    let _ = tx.send(BgResult::SponsorSkipped {
                                        category: seg.category.clone(),
                                    });
                                }
                                break;
                            }
                        }
                    }
                }
                thread::sleep(Duration::from_millis(sleep_ms));
            }
        });
    }

    fn poll_bg(&mut self, ctx: &egui::Context) {
        self.thumbs.poll(ctx);
        let mut updated = false;

        // Reap exited pop-out / Quick Play mpv processes so handles never leak
        self.popout_mpvs
            .retain_mut(|c| !matches!(c.try_wait(), Ok(Some(_))));

        // Detect if embedded mpv exited unexpectedly so the UI never stays stuck on a dead player box
        let mpv_exit = if let Some(child) = &mut self.active_mpv {
            match child.try_wait() {
                Ok(Some(status)) => Some(status),
                _ => None,
            }
        } else {
            None
        };
        if let Some(status) = mpv_exit {
            self.active_mpv = None;
            if let Some(flag) = self.ipc_stop.take() {
                flag.store(true, Ordering::Relaxed);
            }
            self.embedded_playing = false;
            self.player_pos = 0.0;
            self.player_dur = 0.0;
            self.player_paused = false;
            self.player_buffering = false;
            self.player_buffer_pct = 100;
            self.player_cache_end = 0.0;
            if self.video_fullscreen {
                self.video_fullscreen = false;
                ctx.send_viewport_cmd(egui::ViewportCommand::Fullscreen(false));
            }
            if let Some(host) = &mut self.embed_host {
                host.hide();
            }
            if !status.success() {
                self.status = format!("mpv exited unexpectedly ({status}). Click Play to retry.");
            } else {
                self.status = "Playback ended.".into();
            }
            updated = true;
        }
        while let Ok(msg) = self.rx.try_recv() {
            updated = true;
            match msg {
                BgResult::Search(Ok(items)) => {
                    self.busy = false;
                    self.progress = None;
                    self.detail = None;
                    self.channel_page = None;
                    self.status = format!("Found {} results.", items.len());
                    self.search_results = items;
                }
                BgResult::Search(Err(e)) => {
                    self.busy = false;
                    self.progress = None;
                    self.status = format!("Search error: {e}");
                }
                BgResult::Trending(Ok(items)) => {
                    self.busy = false;
                    self.progress = None;
                    self.trending_loaded = true;
                    self.status = format!("Loaded {} trending videos.", items.len());
                    self.trending_results = items;
                }
                BgResult::Trending(Err(e)) => {
                    self.busy = false;
                    self.progress = None;
                    self.status = format!("Trending error: {e}");
                }
                BgResult::FeedProgress {
                    done,
                    total,
                    channel,
                    items,
                } => {
                    self.progress = Some((done, total));
                    let _ = self.db.upsert_feed_batch(&items);
                    // Refresh visible list every 10 channels (and on first channel) to avoid redundant queries
                    if done == 1 || done % 10 == 0 || done == total {
                        self.feed_items = self
                            .db
                            .list_feed(
                                self.hide_watched,
                                self.settings.hide_shorts,
                                self.selected_group.as_deref(),
                            )
                            .unwrap_or_default();
                    }
                    self.status = format!("Refreshing feed: {done}/{total} ({channel})");
                }
                BgResult::FeedDone {
                    total,
                    processed,
                    failed,
                } => {
                    self.busy = false;
                    self.progress = None;
                    self.feed_items = self
                        .db
                        .list_feed(
                            self.hide_watched,
                            self.settings.hide_shorts,
                            self.selected_group.as_deref(),
                        )
                        .unwrap_or_default();
                    self.status = if failed > 0 {
                        format!(
                            "Feed refreshed: {total}/{total} channels ({processed} videos, {failed} unavailable)."
                        )
                    } else {
                        format!("Feed refreshed: {total}/{total} channels ({processed} videos).")
                    };
                }
                BgResult::AddChannel(Ok(sub)) => {
                    self.busy = false;
                    self.progress = None;
                    let name = sub.name.clone();
                    let _ = self.db.upsert_subscription(&sub);
                    self.reload_all();
                    self.status = format!("Subscribed to {name}.");
                }
                BgResult::AddChannel(Err(e)) => {
                    self.busy = false;
                    self.progress = None;
                    self.status = format!("Subscribe error: {e}");
                }
                BgResult::ChannelLoaded { gen, result } => {
                    if gen != self.nav_gen {
                        continue;
                    }
                    self.nav_in_flight = None;
                    if self.play_in_flight.is_none() && self.progress.is_none() {
                        self.busy = false;
                    }
                    match result {
                        Ok(info) => {
                            self.stop_embedded_player();
                            self.detail = None;
                            let name = info.name.clone().unwrap_or_else(|| "Channel".into());
                            self.channel_page = Some(ChannelPageState {
                                info,
                                tab: ChannelTab::Videos,
                                hide_watched: false,
                            });
                            self.status = format!("Viewing channel: {name}");
                        }
                        Err(e) => {
                            self.status = format!("Channel load error: {e}");
                        }
                    }
                }
                BgResult::VideoDetailLoaded { gen, url, result } => {
                    if gen != self.nav_gen {
                        continue;
                    }
                    self.nav_in_flight = None;
                    if self.play_in_flight.is_none() && self.progress.is_none() {
                        self.busy = false;
                    }
                    match result {
                        Ok(stream) => {
                            if let Some(dur) = stream.duration.filter(|&d| d > 0) {
                                let _ = self.db.set_feed_duration(&url, dur);
                                for item in &mut self.feed_items {
                                    if item.url == url {
                                        item.duration = dur;
                                    }
                                }
                            }
                            let langs = collect_audio_languages(&stream);
                            let default_lang = langs
                                .iter()
                                .find(|l| l.starts_with("Original"))
                                .cloned()
                                .or_else(|| langs.first().cloned())
                                .unwrap_or_else(|| "Original".into());
                            let title = stream.title.clone().unwrap_or_default();
                            let (resume_seconds, _) = self.db.get_progress(&url);
                            self.channel_page = None;
                            self.detail = Some(VideoDetailState {
                                url,
                                stream,
                                detail_tab: DetailTab::Description,
                                audio_languages: langs,
                                selected_audio_lang: default_lang,
                                selected_subtitle_idx: None,
                                comments: None,
                                loading_comments: false,
                                resume_seconds,
                            });
                            self.status = format!("Loaded: {title}");
                            if self.autoplay_next {
                                self.autoplay_next = false;
                                self.play_from_detail(false, true, false);
                            }
                        }
                        Err(e) => {
                            self.autoplay_next = false;
                            self.status = format!("Could not load video: {e}");
                        }
                    }
                }
                BgResult::CommentsLoaded { url, result } => {
                    if let Some(d) = &mut self.detail {
                        if d.url == url {
                            d.loading_comments = false;
                            match result {
                                Ok(c) => {
                                    self.status = format!("Loaded {} comments.", c.len());
                                    d.comments = Some(c);
                                }
                                Err(e) => {
                                    self.status = format!("Comments error: {e}");
                                    d.comments = Some(Vec::new());
                                }
                            }
                        }
                    }
                }
                BgResult::PlayResolved {
                    gen,
                    url,
                    title,
                    uploader,
                    audio_only,
                    embed,
                    subtitle_url,
                    resume_seconds,
                    result,
                } => {
                    if gen != self.play_gen {
                        continue;
                    }
                    self.play_in_flight = None;
                    if self.nav_in_flight.is_none() && self.progress.is_none() {
                        self.busy = false;
                    }
                    if embed && self.detail.is_none() {
                        continue;
                    }
                    match result {
                        Ok((video_url, audio_url)) => {
                            if embed {
                                self.stop_embedded_player();
                            }
                            let wid = if embed {
                                self.embed_host.as_ref().map(|h| h.wid())
                            } else {
                                None
                            };
                            if embed && wid.is_some() && !audio_only {
                                let ppp = ctx.pixels_per_point();
                                let default_bounds = (
                                    (16.0 * ppp).round() as i32,
                                    (120.0 * ppp).round() as i32,
                                    (576.0 * ppp).round() as i32,
                                    (324.0 * ppp).round() as i32,
                                );
                                let (x, y, w, h) = self.last_player_bounds.unwrap_or(default_bounds);
                                if let Some(host) = &mut self.embed_host {
                                    host.set_bounds(x, y, w, h);
                                }
                            }
                            let active_gen = self.play_gen;
                            let ipc_pipe = if embed && wid.is_some() {
                                Some(mpv_ipc::set_active_gen(active_gen))
                            } else {
                                None
                            };
                            let play_video_url = self
                                .stream_proxy
                                .as_ref()
                                .map(|p| p.wrap_url(&video_url))
                                .unwrap_or_else(|| video_url.clone());
                            let play_audio_url = audio_url.as_ref().map(|a| {
                                self.stream_proxy
                                    .as_ref()
                                    .map(|p| p.wrap_url(a))
                                    .unwrap_or_else(|| a.clone())
                            });
                            match player::play_in_mpv(
                                &title,
                                &play_video_url,
                                play_audio_url.as_deref(),
                                subtitle_url.as_deref(),
                                audio_only,
                                wid,
                                ipc_pipe.as_deref(),
                                resume_seconds,
                                self.player_volume,
                                self.player_muted,
                                self.settings.audio_delay_ms,
                            ) {
                                Ok(child) => {
                                    if embed && wid.is_some() {
                                        self.active_mpv = Some(child);
                                        self.embedded_playing = true;
                                        self.eof_handled_gen = None;
                                        self.start_ipc_poller(
                                            url.clone(),
                                            active_gen,
                                            !audio_only,
                                            title.clone(),
                                            uploader.clone(),
                                        );
                                    } else {
                                        self.popout_mpvs.push(child);
                                    }
                                    let _ = self.db.add_history(&url, &title, &uploader);
                                    let _ = self.db.set_feed_watched(&url, true);
                                    self.watched_urls.insert(url.clone());
                                    self.history_items = self.db.list_history().unwrap_or_default();
                                    self.feed_items = self
                                        .db
                                        .list_feed(
                                            self.hide_watched,
                                            self.settings.hide_shorts,
                                            self.selected_group.as_deref(),
                                        )
                                        .unwrap_or_default();
                                    self.status = if resume_seconds > 5 {
                                        format!(
                                            "Resuming from {} : {title}",
                                            fmt_duration(Some(resume_seconds))
                                        )
                                    } else {
                                        format!("Playing: {title}")
                                    };
                                }
                                Err(e) => {
                                    if embed {
                                        if let Some(host) = &mut self.embed_host {
                                            host.hide();
                                        }
                                    }
                                    self.status = format!("mpv error: {e}");
                                }
                            }
                        }
                        Err(e) => self.status = format!("Playback error: {e}"),
                    }
                }
                BgResult::DownloadProgress {
                    title,
                    done_mb,
                    total_mb,
                } => {
                    if total_mb > 0.0 {
                        self.progress = Some(((done_mb * 10.0) as usize, (total_mb * 10.0) as usize));
                        self.status = format!(
                            "Downloading \"{title}\": {done_mb:.1} / {total_mb:.1} MB"
                        );
                    } else {
                        self.status = format!("Downloading \"{title}\": {done_mb:.1} MB");
                    }
                }
                BgResult::DownloadDone(Ok(path)) => {
                    self.busy = false;
                    self.progress = None;
                    self.status = format!("Saved download to {path}");
                }
                BgResult::DownloadDone(Err(e)) => {
                    self.busy = false;
                    self.progress = None;
                    self.status = format!("Download failed: {e}");
                }
                BgResult::PlaybackProgress {
                    gen,
                    url,
                    pos,
                    duration,
                    paused,
                    buffering,
                    buffer_percent,
                    eof_reached,
                    volume,
                    muted,
                    cache_end,
                } => {
                    if gen != self.play_gen {
                        continue;
                    }
                    self.player_pos = pos as f64;
                    self.player_dur = duration as f64;
                    self.player_paused = paused;
                    self.player_buffering = buffering;
                    self.player_buffer_pct = buffer_percent;
                    self.player_cache_end = cache_end.max(0.0);
                    if let Some(v) = volume {
                        self.player_volume = v.clamp(0.0, 100.0);
                    }
                    if let Some(m) = muted {
                        self.player_muted = m;
                    }
                    if duration > 0 && pos > 0 {
                        let _ = self.db.save_progress(&url, pos, duration);
                        self.progress_map.insert(url.clone(), (pos, duration));
                        if let Some(d) = &mut self.detail {
                            if d.url == url {
                                d.resume_seconds = pos;
                            }
                        }
                    }
                    // Autoplay next video from Queue ONCE per playback generation when finished
                    if eof_reached
                        && self.settings.autoplay_queue
                        && !self.busy
                        && self.eof_handled_gen != Some(gen)
                    {
                        self.eof_handled_gen = Some(gen);
                        if let Some(next) = self.queue.pop_front() {
                            self.autoplay_next = true;
                            self.open_video_detail(next.url, &next.title);
                        }
                    }
                }
                BgResult::NoAudioDetected {
                    gen,
                    url,
                    title,
                    uploader,
                } => {
                    if gen != self.play_gen {
                        continue;
                    }
                    if self.noaudio_retry_for.as_deref() == Some(url.as_str()) {
                        self.status = format!("No audio track could be loaded for \"{title}\".");
                        continue;
                    }
                    // The video started playing without any audio track (e.g. the
                    // separate audio URL expired or failed inside mpv). Retry once
                    // with a muxed (video+audio) stream, resuming from the current
                    // position. Needs the detail page, which holds the stream data.
                    let retry_data = self.detail.as_ref().map(|d| {
                        (
                            d.stream.clone(),
                            Some(d.selected_audio_lang.clone()),
                            d.selected_subtitle_idx
                                .and_then(|i| {
                                    d.stream.subtitles.as_ref().and_then(|s| s.get(i))
                                })
                                .map(|s| s.url.clone()),
                        )
                    });
                    let Some((stream, audio_lang, sub_url)) = retry_data else {
                        self.status = format!("No audio track detected for \"{title}\".");
                        continue;
                    };
                    let pref = self.quality;
                    let resume_seconds = self.player_pos.max(0.0) as i64;
                    self.noaudio_retry_for = Some(url.clone());
                    self.status =
                        format!("No audio detected — retrying \"{title}\" with muxed stream...");
                    self.stop_embedded_player();
                    // stop_embedded_player already bumped play_gen; use it as the retry gen
                    let gen = self.play_gen;
                    self.play_in_flight = Some(gen);
                    self.busy = true;
                    let tx = self.tx.clone();
                    thread::spawn(move || {
                        let res = pick_stream_urls(stream, pref, audio_lang.as_deref(), true);
                        let _ = tx.send(BgResult::PlayResolved {
                            gen,
                            url,
                            title,
                            uploader,
                            audio_only: false,
                            embed: true,
                            subtitle_url: sub_url,
                            resume_seconds,
                            result: res,
                        });
                    });
                }
                BgResult::SponsorSkipped { category } => {
                    self.status = format!("SponsorBlock skipped {category} segment");
                }
                BgResult::DurationResolved { url, duration } => {
                    if duration > 0 {
                        let _ = self.db.set_feed_duration(&url, duration);
                        for item in &mut self.feed_items {
                            if item.url == url {
                                item.duration = duration;
                            }
                        }
                    }
                }
                BgResult::UpdateAvailable(info) => {
                    self.available_update = Some(info);
                }
                BgResult::ManualUpdateCheck(opt) => {
                    self.busy = false;
                    self.progress = None;
                    match opt {
                        Some(info) => {
                            self.status = format!("Update {} available!", info.version);
                            self.available_update = Some(info);
                        }
                        None => {
                            self.status = format!(
                                "You are on the latest version (v{}).",
                                updater::CURRENT_VERSION
                            );
                        }
                    }
                }
                BgResult::UpdateInstallProgress { done_mb, total_mb } => {
                    if total_mb > 0.0 {
                        self.progress = Some(((done_mb * 10.0) as usize, (total_mb * 10.0) as usize));
                        self.status =
                            format!("Downloading update: {done_mb:.1} / {total_mb:.1} MB");
                    } else {
                        self.status = format!("Downloading update: {done_mb:.1} MB");
                    }
                }
                BgResult::UpdateInstallReady(Ok(())) => {
                    self.stop_all_players();
                    ctx.send_viewport_cmd(egui::ViewportCommand::Close);
                }
                BgResult::UpdateInstallReady(Err(e)) => {
                    self.busy = false;
                    self.progress = None;
                    self.status = format!("Update failed: {e}");
                }
            }
        }
        // Periodic auto-refresh subscriptions timer
        if self.settings.auto_refresh_subs
            && self.settings.auto_refresh_interval_mins > 0
            && !self.subscriptions.is_empty()
        {
            let interval =
                Duration::from_secs(u64::from(self.settings.auto_refresh_interval_mins) * 60);
            if !self.busy
                && !self.video_fullscreen
                && self.last_feed_refresh.map_or(true, |t| t.elapsed() >= interval)
            {
                self.start_refresh_feed();
            } else {
                ctx.request_repaint_after(Duration::from_secs(30));
            }
        }
        if updated || self.busy {
            ctx.request_repaint();
        } else if self.embedded_playing {
            ctx.request_repaint_after(Duration::from_millis(300));
        }
    }

    fn open_video_detail(&mut self, url: String, title: &str) {
        self.stop_embedded_player();
        self.last_player_bounds = None;
        self.nav_gen = self.nav_gen.wrapping_add(1);
        let gen = self.nav_gen;
        self.nav_in_flight = Some(gen);
        self.busy = true;
        self.status = format!("Loading \"{title}\"...");
        let sidecar = self.sidecar.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let res = sidecar.resolve_stream(&url).map_err(|e| e.to_string());
            let _ = tx.send(BgResult::VideoDetailLoaded {
                gen,
                url,
                result: res,
            });
        });
    }

    fn open_channel_page(&mut self, url: String, name: &str) {
        self.stop_embedded_player();
        self.nav_gen = self.nav_gen.wrapping_add(1);
        let gen = self.nav_gen;
        self.nav_in_flight = Some(gen);
        self.busy = true;
        self.status = format!("Loading channel \"{name}\"...");
        let sidecar = self.sidecar.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let res = sidecar.fetch_channel(&url).map_err(|e| e.to_string());
            let _ = tx.send(BgResult::ChannelLoaded { gen, result: res });
        });
    }

    fn start_load_trending(&mut self) {
        self.busy = true;
        self.status = "Loading Trending videos...".into();
        let sidecar = self.sidecar.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let res = sidecar.fetch_trending().map_err(|e| e.to_string());
            let _ = tx.send(BgResult::Trending(res));
        });
    }

    fn start_load_comments(&mut self, url: String) {
        if let Some(d) = &mut self.detail {
            if d.loading_comments || d.comments.is_some() {
                return;
            }
            d.loading_comments = true;
        }
        self.status = "Loading comments...".into();
        let sidecar = self.sidecar.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let res = sidecar.fetch_comments(&url).map_err(|e| e.to_string());
            let _ = tx.send(BgResult::CommentsLoaded { url, result: res });
        });
    }

    fn play_from_detail(&mut self, audio_only: bool, embed: bool, from_start: bool) {
        let Some(d) = &self.detail else { return };
        // A user-initiated play gets a fresh no-audio retry budget
        self.noaudio_retry_for = None;
        let url = d.url.clone();
        let title = d.stream.title.clone().unwrap_or_else(|| "Video".into());
        let uploader = d.stream.uploader.clone().unwrap_or_default();
        let stream = d.stream.clone();
        let pref = if audio_only {
            QualityPref::AudioOnly
        } else {
            self.quality
        };
        let audio_lang = Some(d.selected_audio_lang.clone());
        let sub_url = d
            .selected_subtitle_idx
            .and_then(|i| d.stream.subtitles.as_ref().and_then(|s| s.get(i)))
            .map(|s| s.url.clone());
        let resume_seconds = if from_start { 0 } else { d.resume_seconds };

        self.play_gen = self.play_gen.wrapping_add(1);
        let gen = self.play_gen;
        self.play_in_flight = Some(gen);
        self.busy = true;
        self.status = format!("Preparing playback for \"{title}\"...");
        let tx = self.tx.clone();
        thread::spawn(move || {
            let res = pick_stream_urls(stream, pref, audio_lang.as_deref(), false);
            let _ = tx.send(BgResult::PlayResolved {
                gen,
                url,
                title,
                uploader,
                audio_only,
                embed,
                subtitle_url: sub_url,
                resume_seconds,
                result: res,
            });
        });
    }

    fn download_from_detail(&mut self, audio_only: bool) {
        let Some(d) = &self.detail else { return };
        let title = d.stream.title.clone().unwrap_or_else(|| "video".into());
        let stream = d.stream.clone();
        let audio_lang = Some(d.selected_audio_lang.clone());

        self.busy = true;
        self.status = format!("Starting download for \"{title}\"...");
        let tx = self.tx.clone();
        thread::spawn(move || {
            let probe_agent = ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(5))
                .timeout_read(Duration::from_secs(8))
                .build();
            let picked: Result<String, String> = if audio_only {
                pick_stream_urls(stream, QualityPref::AudioOnly, audio_lang.as_deref(), false)
                    .map(|(url, _)| url)
            } else {
                let mut muxed: Vec<extractor::StreamOption> = stream
                    .video_streams
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|v| {
                        let lower = v.url.to_ascii_lowercase();
                        v.is_video_only == Some(false)
                            && !lower.contains(".m3u8")
                            && !lower.contains("manifest/hls")
                    })
                    .collect();
                muxed.sort_by_key(|v| {
                    let is_mp4 = v.url.contains("mime=video%2Fmp4");
                    (
                        std::cmp::Reverse(parse_res_height(v.resolution.as_deref())),
                        std::cmp::Reverse(is_mp4),
                    )
                });
                muxed
                    .iter()
                    .take(8)
                    .find(|v| url_is_playable(&probe_agent, &v.url))
                    .or_else(|| muxed.first())
                    .map(|v| v.url.clone())
                    .ok_or_else(|| {
                        "No progressive (muxed video+audio) stream available for download. Try downloading Audio only."
                            .to_string()
                    })
            };
            match picked {
                Ok(target_url) => {
                    let ext = download::ext_from_url(&target_url, audio_only);
                    let t_clone = title.clone();
                    let tx_prog = tx.clone();
                    let res = download::download_stream(&target_url, &title, ext, |done, total| {
                        let _ = tx_prog.send(BgResult::DownloadProgress {
                            title: t_clone.clone(),
                            done_mb: done as f32 / (1024.0 * 1024.0),
                            total_mb: total as f32 / (1024.0 * 1024.0),
                        });
                    })
                    .map(|p| p.display().to_string());
                    let _ = tx.send(BgResult::DownloadDone(res));
                }
                Err(e) => {
                    let _ = tx.send(BgResult::DownloadDone(Err(e)));
                }
            }
        });
    }

    fn quick_play(&mut self, url: String, title: String, uploader: String) {
        let (resume_seconds, _) = self.db.get_progress(&url);
        self.play_gen = self.play_gen.wrapping_add(1);
        let gen = self.play_gen;
        self.play_in_flight = Some(gen);
        self.busy = true;
        self.status = format!("Resolving stream for \"{title}\"...");
        let sidecar = self.sidecar.clone();
        let tx = self.tx.clone();
        let pref = self.quality;
        thread::spawn(move || {
            let res = sidecar
                .resolve_stream(&url)
                .map_err(|e| e.to_string())
                .and_then(|stream| pick_stream_urls(stream, pref, None, false));
            let _ = tx.send(BgResult::PlayResolved {
                gen,
                url,
                title,
                uploader,
                audio_only: pref == QualityPref::AudioOnly,
                embed: false,
                subtitle_url: None,
                resume_seconds,
                result: res,
            });
        });
    }

    fn start_search(&mut self, query: String) {
        if query.trim().is_empty() {
            return;
        }
        self.nav_gen = self.nav_gen.wrapping_add(1);
        self.nav_in_flight = None;
        self.autoplay_next = false;
        self.busy = true;
        let filter = self.search_filter.as_arg().to_string();
        self.status = format!("Searching \"{query}\" ({})...", self.search_filter.label());
        let sidecar = self.sidecar.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let res = sidecar.search(&query, &filter).map_err(|e| e.to_string());
            let _ = tx.send(BgResult::Search(res));
        });
    }

    fn start_subscribe(&mut self, url: String) {
        if url.trim().is_empty() {
            return;
        }
        self.busy = true;
        self.status = "Fetching channel info...".into();
        let sidecar = self.sidecar.clone();
        let tx = self.tx.clone();
        thread::spawn(move || {
            let res = sidecar
                .fetch_channel(&url)
                .map(|c| Subscription {
                    service_id: 0,
                    url: c.url.unwrap_or(url),
                    name: c.name.unwrap_or_else(|| "Unknown Channel".into()),
                    group_name: None,
                })
                .map_err(|e| e.to_string());
            let _ = tx.send(BgResult::AddChannel(res));
        });
    }

    fn start_refresh_feed(&mut self) {
        let subs: Vec<(String, String)> = self
            .subscriptions
            .iter()
            .filter(|s| {
                self.selected_group.is_none()
                    || s.group_name.as_deref() == self.selected_group.as_deref()
            })
            .map(|s| (s.url.clone(), s.name.clone()))
            .collect();
        let total = subs.len();
        if total == 0 {
            self.status = "No subscriptions to refresh.".into();
            return;
        }
        self.last_feed_refresh = Some(Instant::now());
        self.busy = true;
        self.progress = Some((0, total));
        self.status = format!("Refreshing feed: 0/{total}...");

        let queue = Arc::new(Mutex::new(subs));
        let done_count = Arc::new(AtomicUsize::new(0));
        let total_processed = Arc::new(AtomicUsize::new(0));
        let failed_count = Arc::new(AtomicUsize::new(0));
        let sidecar = self.sidecar.clone();
        let tx = self.tx.clone();

        thread::spawn(move || {
            // Share ONE keep-alive HTTP Agent across 4 workers (fast, zero TLS re-init, gentle on YouTube)
            let agent = Arc::new(
                ureq::AgentBuilder::new()
                    .timeout(Duration::from_secs(12))
                    .build(),
            );
            let worker_count = 4.min(total).max(1);
            let mut handles = Vec::new();
            for _ in 0..worker_count {
                let q = queue.clone();
                let dc = done_count.clone();
                let tp = total_processed.clone();
                let fc = failed_count.clone();
                let sc = sidecar.clone();
                let ag = agent.clone();
                let tx = tx.clone();
                handles.push(thread::spawn(move || loop {
                    let next = {
                        let mut guard = match q.lock() {
                            Ok(g) => g,
                            Err(_) => break,
                        };
                        guard.pop()
                    };
                    let Some((url, name)) = next else {
                        break;
                    };

                    let res = if let Some(cid) = rss::extract_channel_id(&url) {
                        rss::fetch_channel_rss(&ag, cid, &url)
                    } else {
                        sc.fetch_feed(&url)
                            .map(|entries| {
                                entries
                                    .into_iter()
                                    .map(|e| FeedItem {
                                        is_short: e.is_short || e.url.contains("/shorts/"),
                                        url: e.url,
                                        channel_url: e.channel_url,
                                        title: e.title,
                                        uploader: e.uploader,
                                        watched: false,
                                        progress_seconds: 0,
                                        duration: e.duration,
                                        published_at: e.published_at,
                                    })
                                    .collect()
                            })
                            .map_err(|e| e.to_string())
                    };

                    let items = match res {
                        Ok(list) => list,
                        Err(_) => {
                            fc.fetch_add(1, Ordering::Relaxed);
                            Vec::new()
                        }
                    };

                    tp.fetch_add(items.len(), Ordering::Relaxed);
                    let done = dc.fetch_add(1, Ordering::Relaxed) + 1;
                    let _ = tx.send(BgResult::FeedProgress {
                        done,
                        total,
                        channel: name,
                        items,
                    });
                }));
            }
            for h in handles {
                let _ = h.join();
            }
            let processed = total_processed.load(Ordering::Relaxed);
            let failed = failed_count.load(Ordering::Relaxed);
            let _ = tx.send(BgResult::FeedDone {
                total,
                processed,
                failed,
            });
        });
    }
}

fn collect_audio_languages(stream: &StreamResponse) -> Vec<String> {
    let mut langs = Vec::new();
    if let Some(audios) = &stream.audio_streams {
        for a in audios {
            if a.is_original() {
                let key = a.language_key();
                if !langs.contains(&key) {
                    langs.push(key);
                }
            }
        }
        for a in audios {
            let key = a.language_key();
            if !langs.contains(&key) {
                langs.push(key);
            }
        }
    }
    if langs.is_empty() {
        langs.push("Original".into());
    }
    langs
}

fn parse_res_height(res: Option<&str>) -> u32 {
    res.and_then(|r| {
        let digits: String = r.chars().take_while(|c| c.is_ascii_digit()).collect();
        digits.parse::<u32>().ok()
    })
    .unwrap_or(0)
}

fn fetch_video_duration_secs(agent: &ureq::Agent, video_id: &str) -> Option<i64> {
    let body = serde_json::json!({
        "videoId": video_id,
        "context": {
            "client": {
                "clientName": "WEB",
                "clientVersion": "2.20250101.00.00"
            }
        }
    });
    let resp = agent
        .post("https://www.youtube.com/youtubei/v1/player")
        .set("Content-Type", "application/json")
        .set(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:140.0) Gecko/20100101 Firefox/140.0",
        )
        .send_string(&body.to_string())
        .ok()?;
    use std::io::Read;
    let mut raw = String::new();
    resp.into_reader()
        .take(512 * 1024)
        .read_to_string(&mut raw)
        .ok()?;
    let val: serde_json::Value = serde_json::from_str(&raw).ok()?;
    let raw = val.get("videoDetails")?.get("lengthSeconds")?;
    let secs = raw
        .as_i64()
        .or_else(|| raw.as_str().and_then(|s| s.parse::<i64>().ok()))?;
    (secs > 0).then_some(secs)
}

fn url_is_playable(agent: &ureq::Agent, url: &str) -> bool {
    // Use Range header instead of mutating signed googlevideo query parameters
    match agent.get(url).set("Range", "bytes=0-1023").call() {
        Ok(resp) if resp.status() < 400 => {
            use std::io::Read;
            let mut b = [0u8; 1];
            resp.into_reader().read(&mut b).map(|n| n > 0).unwrap_or(false)
        }
        _ => false,
    }
}

fn is_preferred_audio_mp4(url: &str) -> bool {
    let lower = url.to_ascii_lowercase();
    lower.contains("mime=audio%2fmp4") || lower.contains("mime=audio/mp4")
}

fn select_stream_urls_with_probe(
    stream: StreamResponse,
    pref: QualityPref,
    preferred_audio_lang: Option<&str>,
    prefer_muxed: bool,
    probe: impl Fn(&str) -> bool,
) -> Result<(String, Option<String>), String> {
    let audios = stream.audio_streams.unwrap_or_default();

    let sort_audio = |list: &mut Vec<extractor::AudioOption>| {
        list.sort_by_key(|a| {
            let br = a.bitrate.unwrap_or(0);
            let is_good_m4a = is_preferred_audio_mp4(&a.url) && br >= 96;
            (std::cmp::Reverse(is_good_m4a), std::cmp::Reverse(br))
        });
    };

    let mut matching_audios: Vec<extractor::AudioOption> = if let Some(lang) = preferred_audio_lang
    {
        let m: Vec<_> = audios
            .iter()
            .filter(|a| a.language_key() == lang)
            .cloned()
            .collect();
        if m.is_empty() {
            audios.clone()
        } else {
            m
        }
    } else {
        let orig: Vec<_> = audios.iter().filter(|a| a.is_original()).cloned().collect();
        if orig.is_empty() {
            audios.clone()
        } else {
            orig
        }
    };

    sort_audio(&mut matching_audios);
    let probed_urls: HashSet<String> = matching_audios.iter().map(|a| a.url.clone()).collect();
    // Probe ALL matching audio candidates (not capped at 5), then fall back to remaining audio tracks
    let mut best_playable_audio = matching_audios
        .iter()
        .find(|a| probe(&a.url))
        .map(|a| a.url.clone());

    if best_playable_audio.is_none() && matching_audios.len() != audios.len() {
        let mut fallback_audios: Vec<extractor::AudioOption> = audios
            .iter()
            .filter(|a| !probed_urls.contains(&a.url))
            .cloned()
            .collect();
        sort_audio(&mut fallback_audios);
        best_playable_audio = fallback_audios
            .iter()
            .find(|a| probe(&a.url))
            .map(|a| a.url.clone());
    }

    if pref == QualityPref::AudioOnly {
        return best_playable_audio
            .or_else(|| matching_audios.first().map(|a| a.url.clone()))
            .or_else(|| audios.first().map(|a| a.url.clone()))
            .map(|a| (a, None))
            .ok_or_else(|| "No playable audio stream available.".into());
    }

    let mut videos = stream.video_streams.unwrap_or_default();
    if videos.is_empty() {
        return Err("No playable video stream found.".into());
    }
    videos.sort_by_key(|v| {
        let is_mp4 = v.url.contains("mime=video%2Fmp4") || v.url.contains("mime=video/mp4");
        (
            std::cmp::Reverse(parse_res_height(v.resolution.as_deref())),
            std::cmp::Reverse(is_mp4),
        )
    });

    let max_h = match pref {
        QualityPref::Q1080p => Some(1080),
        QualityPref::Q720p => Some(720),
        QualityPref::Q480p => Some(480),
        _ => None,
    };

    let filtered_videos: Vec<&extractor::StreamOption> = if let Some(cap) = max_h {
        let under: Vec<_> = videos
            .iter()
            .filter(|v| parse_res_height(v.resolution.as_deref()) <= cap)
            .collect();
        if under.is_empty() {
            videos.iter().collect()
        } else {
            under
        }
    } else {
        videos.iter().collect()
    };

    let muxed_videos: Vec<&extractor::StreamOption> = videos
        .iter()
        .filter(|v| v.is_video_only == Some(false))
        .collect();

    // No-audio retry: a separate audio track failed to load inside mpv, so prefer
    // a muxed (video+audio) stream even if it means dropping quality. Audio beats
    // resolution: a silent 1080p stream is worse than a 360p stream with sound.
    if prefer_muxed && !muxed_videos.is_empty() {
        let mut used_uncapped = false;
        let pool: Vec<&extractor::StreamOption> = match max_h {
            Some(cap) => {
                let capped: Vec<&extractor::StreamOption> = muxed_videos
                    .iter()
                    .filter(|v| parse_res_height(v.resolution.as_deref()) <= cap)
                    .copied()
                    .collect();
                if capped.is_empty() {
                    used_uncapped = true;
                    muxed_videos.clone()
                } else {
                    capped
                }
            }
            None => {
                used_uncapped = true;
                muxed_videos.clone()
            }
        };
        if let Some(muxed) = pool
            .iter()
            .copied()
            .take(8)
            .find(|v| probe(&v.url))
            .or_else(|| pool.first().copied())
        {
            eprintln!(
                "[rustpipe] no-audio retry: selected muxed stream ({}), {}",
                muxed.resolution.as_deref().unwrap_or("?"),
                if used_uncapped {
                    "above quality cap"
                } else {
                    "within quality cap"
                }
            );
            return Ok((muxed.url.clone(), None));
        }
    }

    // Prefer muxed streams if no separate audio passed probe
    let candidates: Vec<&extractor::StreamOption> =
        if best_playable_audio.is_none() && !muxed_videos.is_empty() {
            muxed_videos.clone()
        } else {
            filtered_videos
        };

    let chosen = candidates
        .iter()
        .take(8)
        .copied()
        .find(|v| probe(&v.url))
        .or_else(|| candidates.first().copied())
        .unwrap();

    if chosen.is_video_only.unwrap_or(false) && best_playable_audio.is_none() {
        if let Some(muxed) = muxed_videos
            .iter()
            .take(8)
            .copied()
            .find(|v| probe(&v.url))
            .or_else(|| muxed_videos.first().copied())
        {
            return Ok((muxed.url.clone(), None));
        }
        // On DASH-only videos (no muxed streams), fall back to the best audio track instead of
        // hard-failing on a transient probe false negative (e.g. CDN quirk / TLS blip / rate limit).
        // The URL was NOT verified playable, so mpv may open the video silently; the
        // runtime aid check in the IPC poller catches that and retries with muxed.
        if let Some(unprobed_audio) = matching_audios
            .first()
            .or_else(|| audios.first())
            .map(|a| a.url.clone())
        {
            eprintln!(
                "[rustpipe] warning: no muxed stream and no probed audio track; \
                 falling back to unverified audio URL (silent-play risk)"
            );
            return Ok((chosen.url.clone(), Some(unprobed_audio)));
        }
        return Err("No playable audio track found for this video.".into());
    }

    let audio_url = if chosen.is_video_only.unwrap_or(false) {
        best_playable_audio
    } else {
        None
    };

    Ok((chosen.url.clone(), audio_url))
}

fn pick_stream_urls(
    stream: StreamResponse,
    pref: QualityPref,
    preferred_audio_lang: Option<&str>,
    prefer_muxed: bool,
) -> Result<(String, Option<String>), String> {
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(Duration::from_secs(5))
        .timeout_read(Duration::from_secs(8))
        .build();
    select_stream_urls_with_probe(stream, pref, preferred_audio_lang, prefer_muxed, |u| {
        url_is_playable(&agent, u)
    })
}

fn fmt_duration(secs: Option<i64>) -> String {
    match secs {
        Some(s) if s > 0 => {
            let h = s / 3600;
            let m = (s % 3600) / 60;
            let sec = s % 60;
            if h > 0 {
                format!("{h}:{m:02}:{sec:02}")
            } else {
                format!("{m}:{sec:02}")
            }
        }
        _ => String::new(),
    }
}

fn fmt_count(n: i64) -> String {
    if n < 0 {
        return "—".into();
    }
    if n >= 1_000_000 {
        format!("{:.1}M", n as f64 / 1_000_000.0)
    } else if n >= 1_000 {
        format!("{:.1}K", n as f64 / 1_000.0)
    } else {
        n.to_string()
    }
}

#[cfg(windows)]
fn fmt_local_datetime(epoch_secs: i64) -> String {
    if epoch_secs <= 0 {
        return String::new();
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct FileTime {
        dw_low_date_time: u32,
        dw_high_date_time: u32,
    }
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct SystemTime {
        w_year: u16,
        w_month: u16,
        w_day_of_week: u16,
        w_day: u16,
        w_hour: u16,
        w_minute: u16,
        w_second: u16,
        w_milliseconds: u16,
    }
    extern "system" {
        fn FileTimeToSystemTime(
            lp_file_time: *const FileTime,
            lp_system_time: *mut SystemTime,
        ) -> i32;
        fn SystemTimeToTzSpecificLocalTime(
            lp_time_zone_information: *const std::ffi::c_void,
            lp_universal_time: *const SystemTime,
            lp_local_time: *mut SystemTime,
        ) -> i32;
        fn GetLocalTime(lp_system_time: *mut SystemTime);
    }
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let ticks = (epoch_secs.saturating_add(11_644_473_600)).saturating_mul(10_000_000) as u64;
    let utc = FileTime {
        dw_low_date_time: (ticks & 0xFFFF_FFFF) as u32,
        dw_high_date_time: (ticks >> 32) as u32,
    };
    let mut utc_st = SystemTime {
        w_year: 0,
        w_month: 0,
        w_day_of_week: 0,
        w_day: 0,
        w_hour: 0,
        w_minute: 0,
        w_second: 0,
        w_milliseconds: 0,
    };
    let mut st = utc_st;
    let mut now_st = utc_st;
    unsafe {
        if FileTimeToSystemTime(&utc, &mut utc_st) == 0 {
            return String::new();
        }
        if SystemTimeToTzSpecificLocalTime(std::ptr::null(), &utc_st, &mut st) == 0 {
            return String::new();
        }
        GetLocalTime(&mut now_st);
    }
    let mon = MONTHS
        .get(st.w_month.saturating_sub(1) as usize)
        .copied()
        .unwrap_or("?");
    if st.w_year == now_st.w_year {
        format!("{mon} {}, {:02}:{:02}", st.w_day, st.w_hour, st.w_minute)
    } else {
        format!(
            "{mon} {}, {} {:02}:{:02}",
            st.w_day, st.w_year, st.w_hour, st.w_minute
        )
    }
}

#[cfg(not(windows))]
fn fmt_local_datetime(epoch_secs: i64) -> String {
    if epoch_secs <= 0 {
        return String::new();
    }
    let days = epoch_secs.div_euclid(86400);
    let secs_of_day = epoch_secs.rem_euclid(86400);
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
    // Civil date from Unix days (Howard Hinnant)
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let mon = MONTHS.get((m - 1) as usize).copied().unwrap_or("?");
    format!("{mon} {d}, {year} {hour:02}:{min:02} UTC")
}

fn fmt_published_display(epoch_secs: i64) -> String {
    let dt = fmt_local_datetime(epoch_secs);
    let rel = fmt_relative_time(epoch_secs);
    match (dt.is_empty(), rel.is_empty()) {
        (false, false) => format!("{dt} • {rel}"),
        (false, true) => dt,
        (true, false) => rel,
        (true, true) => String::new(),
    }
}

fn fmt_relative_time(epoch_secs: i64) -> String {
    if epoch_secs <= 0 {
        return String::new();
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let diff = (now - epoch_secs).max(0);
    if diff < 3600 {
        format!("{}m ago", (diff / 60).max(1))
    } else if diff < 86400 {
        format!("{}h ago", diff / 3600)
    } else if diff < 86400 * 30 {
        format!("{}d ago", diff / 86400)
    } else if diff < 86400 * 365 {
        format!("{}mo ago", diff / (86400 * 30))
    } else {
        format!("{}y ago", diff / (86400 * 365))
    }
}

fn truncate_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(max.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}

const NEWPIPE_RED: egui::Color32 = egui::Color32::from_rgb(0xCD, 0x20, 0x1F);
const NEWPIPE_RED_DARK: egui::Color32 = egui::Color32::from_rgb(0xA0, 0x19, 0x18);
const NP_BG: egui::Color32 = egui::Color32::from_rgb(0x14, 0x14, 0x14);
const NP_CARD: egui::Color32 = egui::Color32::from_rgb(0x21, 0x21, 0x21);
const NP_TEXT_MUTED: egui::Color32 = egui::Color32::from_rgb(0xAA, 0xAA, 0xAA);

fn apply_newpipe_theme(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();
    if let Ok(segoe_bytes) = std::fs::read("C:\\Windows\\Fonts\\segoeui.ttf") {
        fonts.font_data.insert(
            "segoe_ui".to_owned(),
            egui::FontData::from_owned(segoe_bytes),
        );
        fonts
            .families
            .entry(egui::FontFamily::Proportional)
            .or_default()
            .insert(0, "segoe_ui".to_owned());
    }
    if let Ok(sym_bytes) = std::fs::read("C:\\Windows\\Fonts\\seguisym.ttf") {
        fonts.font_data.insert(
            "segoe_sym".to_owned(),
            egui::FontData::from_owned(sym_bytes),
        );
        fonts
            .families
            .entry(egui::FontFamily::Proportional)
            .or_default()
            .push("segoe_sym".to_owned());
    }
    ctx.set_fonts(fonts);

    let mut visuals = egui::Visuals::dark();
    visuals.panel_fill = NP_BG;
    visuals.window_fill = NP_CARD;
    visuals.extreme_bg_color = egui::Color32::from_rgb(0x10, 0x10, 0x10);
    visuals.faint_bg_color = NP_CARD;
    visuals.widgets.inactive.bg_fill = egui::Color32::from_rgb(0x2D, 0x2D, 0x2D);
    visuals.widgets.hovered.bg_fill = egui::Color32::from_rgb(0x3B, 0x3B, 0x3B);
    visuals.widgets.active.bg_fill = NEWPIPE_RED;
    visuals.selection.bg_fill = NEWPIPE_RED;
    visuals.widgets.inactive.rounding = egui::Rounding::same(4.0);
    visuals.widgets.hovered.rounding = egui::Rounding::same(4.0);
    visuals.widgets.active.rounding = egui::Rounding::same(4.0);
    ctx.set_visuals(visuals);
}

fn newpipe_tab_button(
    ui: &mut egui::Ui,
    current: &mut Tab,
    subpage_open: bool,
    value: Tab,
    label: &str,
) -> bool {
    let selected = *current == value && !subpage_open;
    let text = if selected {
        egui::RichText::new(label)
            .color(egui::Color32::WHITE)
            .strong()
            .size(12.5)
    } else {
        egui::RichText::new(label)
            .color(egui::Color32::from_rgb(0xF5, 0xC6, 0xC6))
            .size(12.5)
    };
    let resp = ui.add(
        egui::Button::new(text)
            .fill(egui::Color32::TRANSPARENT)
            .frame(false)
            .min_size(egui::vec2(74.0, 28.0)),
    );
    let clicked = resp.clicked();
    if clicked {
        *current = value;
    }
    if selected {
        let rect = resp.rect;
        ui.painter().line_segment(
            [
                egui::pos2(rect.left(), rect.bottom() + 2.0),
                egui::pos2(rect.right(), rect.bottom() + 2.0),
            ],
            egui::Stroke::new(3.0_f32, egui::Color32::WHITE),
        );
    }
    clicked
}

fn paint_thumbnail(
    ui: &mut egui::Ui,
    size: egui::Vec2,
    tex_id: Option<egui::TextureId>,
    duration: &str,
    watched_frac: f32,
) -> egui::Response {
    let (rect, resp) = ui.allocate_exact_size(size, egui::Sense::click());
    if let Some(tid) = tex_id {
        let tint = if watched_frac >= 0.99 {
            egui::Color32::from_rgb(165, 165, 165)
        } else {
            egui::Color32::WHITE
        };
        ui.painter().image(
            tid,
            rect,
            egui::Rect::from_min_max(egui::pos2(0.0, 0.0), egui::pos2(1.0, 1.0)),
            tint,
        );
    } else {
        ui.painter().rect_filled(
            rect,
            egui::Rounding::same(4.0),
            egui::Color32::from_rgb(0x18, 0x18, 0x18),
        );
        let c = rect.center();
        ui.painter().add(egui::Shape::convex_polygon(
            vec![
                egui::pos2(c.x - 8.0, c.y - 10.0),
                egui::pos2(c.x - 8.0, c.y + 10.0),
                egui::pos2(c.x + 11.0, c.y),
            ],
            if watched_frac >= 0.99 {
                NP_TEXT_MUTED
            } else {
                NEWPIPE_RED
            },
            egui::Stroke::NONE,
        ));
    }

    if resp.hovered() {
        ui.painter().rect_filled(
            rect,
            egui::Rounding::same(4.0),
            egui::Color32::from_white_alpha(22),
        );
    }

    if !duration.is_empty() {
        let pill_w = (duration.len() as f32 * 6.5 + 10.0).max(34.0);
        let pill = egui::Rect::from_min_size(
            egui::pos2(rect.right() - pill_w - 5.0, rect.bottom() - 21.0),
            egui::vec2(pill_w, 16.0),
        );
        ui.painter().rect_filled(
            pill,
            egui::Rounding::same(2.0),
            egui::Color32::from_black_alpha(210),
        );
        ui.painter().text(
            pill.center(),
            egui::Align2::CENTER_CENTER,
            duration,
            egui::FontId::proportional(10.5),
            egui::Color32::WHITE,
        );
    }

    if watched_frac > 0.01 {
        let bg_bar = egui::Rect::from_min_max(
            egui::pos2(rect.left(), rect.bottom() - 3.5),
            rect.right_bottom(),
        );
        ui.painter().rect_filled(
            bg_bar,
            egui::Rounding::ZERO,
            egui::Color32::from_black_alpha(160),
        );
        let fill_w = rect.width() * watched_frac.clamp(0.0, 1.0);
        let bar = egui::Rect::from_min_max(
            egui::pos2(rect.left(), rect.bottom() - 3.5),
            egui::pos2(rect.left() + fill_w, rect.bottom()),
        );
        ui.painter()
            .rect_filled(bar, egui::Rounding::ZERO, NEWPIPE_RED);
    }

    resp.on_hover_cursor(egui::CursorIcon::PointingHand)
}

fn progress_fraction(watched: bool, progress_secs: i64, duration_secs: i64) -> f32 {
    if duration_secs > 0 && progress_secs > 0 {
        (progress_secs as f32 / duration_secs as f32).clamp(0.05, 1.0)
    } else if watched {
        1.0
    } else {
        0.0
    }
}

#[derive(PartialEq, Clone, Copy)]
enum CardClick {
    None,
    OpenVideo,
    OpenChannel,
}

fn render_grid_card(
    ui: &mut egui::Ui,
    card_w: f32,
    tex_id: Option<egui::TextureId>,
    title: &str,
    channel: &str,
    meta: &str,
    duration: &str,
    watched_frac: f32,
    extra_actions: impl FnOnce(&mut egui::Ui),
) -> CardClick {
    let mut click = CardClick::None;
    let thumb_w = (card_w - 16.0).max(160.0);
    let thumb_h = thumb_w * 9.0 / 16.0;

    egui::Frame::none()
        .fill(NP_CARD)
        .rounding(egui::Rounding::same(6.0))
        .inner_margin(egui::Margin::same(8.0))
        .show(ui, |ui| {
            ui.vertical(|ui| {
                ui.set_width(thumb_w);
                ui.set_max_width(thumb_w);
                let thumb_resp = paint_thumbnail(
                    ui,
                    egui::vec2(thumb_w, thumb_h),
                    tex_id,
                    duration,
                    watched_frac,
                );
                if thumb_resp.clicked() {
                    click = CardClick::OpenVideo;
                }
                ui.add_space(6.0);
                let title_color = if watched_frac >= 0.99 {
                    NP_TEXT_MUTED
                } else {
                    egui::Color32::WHITE
                };
                ui.allocate_ui_with_layout(
                    egui::vec2(thumb_w, 36.0),
                    egui::Layout::top_down(egui::Align::LEFT),
                    |ui| {
                        let title_resp = ui
                            .add(
                                egui::Label::new(
                                    egui::RichText::new(truncate_chars(title, 58))
                                        .color(title_color)
                                        .strong()
                                        .size(13.5),
                                )
                                .wrap()
                                .sense(egui::Sense::click()),
                            )
                            .on_hover_text(title)
                            .on_hover_cursor(egui::CursorIcon::PointingHand);
                        if title_resp.clicked() {
                            click = CardClick::OpenVideo;
                        }
                    },
                );
                ui.add_space(4.0);
                if !channel.is_empty() {
                    let ch_resp = ui
                        .add(
                            egui::Label::new(
                                egui::RichText::new(truncate_chars(channel, 30))
                                    .color(egui::Color32::from_rgb(0xCC, 0xCC, 0xCC))
                                    .size(12.0),
                            )
                            .sense(egui::Sense::click()),
                        )
                        .on_hover_text("Open channel page")
                        .on_hover_cursor(egui::CursorIcon::PointingHand);
                    if ch_resp.clicked() {
                        click = CardClick::OpenChannel;
                    }
                }
                if !meta.is_empty() {
                    ui.add(
                        egui::Label::new(
                            egui::RichText::new(meta)
                                .color(NP_TEXT_MUTED)
                                .size(11.0),
                        )
                        .wrap(),
                    );
                }
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    extra_actions(ui);
                });
            });
        });

    click
}

fn render_list_row(
    ui: &mut egui::Ui,
    tex_id: Option<egui::TextureId>,
    title: &str,
    channel: &str,
    meta: &str,
    duration: &str,
    watched_frac: f32,
    extra_actions: impl FnOnce(&mut egui::Ui),
) -> CardClick {
    let mut click = CardClick::None;
    let avail_w = ui.available_width();
    egui::Frame::none()
        .fill(NP_CARD)
        .rounding(egui::Rounding::same(6.0))
        .inner_margin(egui::Margin::symmetric(10.0, 8.0))
        .show(ui, |ui| {
            ui.set_width((avail_w - 20.0).max(200.0));
            ui.horizontal(|ui| {
                let thumb_resp = paint_thumbnail(
                    ui,
                    egui::vec2(160.0, 90.0),
                    tex_id,
                    duration,
                    watched_frac,
                );
                if thumb_resp.clicked() {
                    click = CardClick::OpenVideo;
                }
                ui.add_space(10.0);
                ui.vertical(|ui| {
                    let title_color = if watched_frac >= 0.99 {
                        NP_TEXT_MUTED
                    } else {
                        egui::Color32::WHITE
                    };
                    let title_resp = ui
                        .add(
                            egui::Label::new(
                                egui::RichText::new(title)
                                    .color(title_color)
                                    .strong()
                                    .size(15.0),
                            )
                            .sense(egui::Sense::click()),
                        )
                        .on_hover_cursor(egui::CursorIcon::PointingHand);
                    if title_resp.clicked() {
                        click = CardClick::OpenVideo;
                    }
                    ui.add_space(4.0);
                    ui.horizontal(|ui| {
                        if !channel.is_empty() {
                            let ch_resp = ui
                                .add(
                                    egui::Label::new(
                                        egui::RichText::new(channel)
                                            .color(egui::Color32::from_rgb(0xCC, 0xCC, 0xCC))
                                            .underline()
                                            .size(12.5),
                                    )
                                    .sense(egui::Sense::click()),
                                )
                                .on_hover_text("Open channel page")
                                .on_hover_cursor(egui::CursorIcon::PointingHand);
                            if ch_resp.clicked() {
                                click = CardClick::OpenChannel;
                            }
                        }
                        if !meta.is_empty() {
                            let sep = if channel.is_empty() { "" } else { "• " };
                            ui.label(
                                egui::RichText::new(format!("{sep}{meta}"))
                                    .color(NP_TEXT_MUTED)
                                    .size(12.5),
                            );
                        }
                    });
                    ui.add_space(8.0);
                    ui.horizontal(|ui| {
                        extra_actions(ui);
                    });
                });
            });
        });
    ui.add_space(6.0);
    click
}

impl NewPipeApp {
    fn render_channel_page(&mut self, ui: &mut egui::Ui) {
        let mut go_back = false;
        let mut do_sub = None;
        let mut do_unsub = None;
        let mut open_vid = None;
        let mut to_quick_play = None;
        let mut to_enqueue = None;
        let mut to_add_pl = None;
        let mut toggle_watch: Option<(String, String, String, bool)> = None;
        let mut save_settings = false;
        let busy = self.busy;
        let active_pl = self.selected_playlist;
        let view_mode = self.view_mode;

        if let Some(cp) = &mut self.channel_page {
            let name = cp.info.name.clone().unwrap_or_else(|| "Channel".into());
            let url = cp.info.url.clone().unwrap_or_default();
            let subs_count = fmt_count(cp.info.subscriber_count.unwrap_or(-1));
            let desc = cp.info.description.clone().unwrap_or_default();
            let raw_videos = cp.info.videos.clone().unwrap_or_default();
            let raw_shorts = cp.info.shorts.clone().unwrap_or_default();
            let video_count = raw_videos.len();
            let short_count = raw_shorts.len();
            let mut cur_tab = cp.tab;
            let mut hide_watched = cp.hide_watched;
            let subbed_url = self.find_subscribed_url(&url, &name);

            ui.horizontal(|ui| {
                if ui.button("← Back").clicked() {
                    go_back = true;
                }
                ui.add_space(10.0);
                ui.label(
                    egui::RichText::new(&name)
                        .color(egui::Color32::WHITE)
                        .strong()
                        .size(20.0),
                );
                ui.label(
                    egui::RichText::new(format!("• {subs_count} subscribers"))
                        .color(NP_TEXT_MUTED)
                        .size(13.0),
                );
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if let Some(existing_url) = subbed_url {
                        if ui
                            .button("Subscribed ✓")
                            .on_hover_text("Click to unsubscribe")
                            .clicked()
                        {
                            do_unsub = Some((existing_url, name.clone()));
                        }
                    } else if ui
                        .add_enabled(
                            !busy,
                            egui::Button::new(
                                egui::RichText::new("Subscribe").color(egui::Color32::WHITE),
                            )
                            .fill(NEWPIPE_RED),
                        )
                        .clicked()
                    {
                        do_sub = Some(url.clone());
                    }
                });
            });
            if !desc.is_empty() {
                ui.add_space(4.0);
                ui.label(
                    egui::RichText::new(truncate_chars(&desc, 220))
                        .color(NP_TEXT_MUTED)
                        .size(12.0),
                );
            }
            ui.add_space(6.0);

            // Channel tabs + filters toolbar
            ui.horizontal(|ui| {
                if ui
                    .selectable_label(cur_tab == ChannelTab::Videos, format!("Videos ({video_count})"))
                    .clicked()
                {
                    cur_tab = ChannelTab::Videos;
                }
                if short_count > 0 {
                    if ui
                        .selectable_label(
                            cur_tab == ChannelTab::Shorts,
                            format!("Shorts ({short_count})"),
                        )
                        .clicked()
                    {
                        cur_tab = ChannelTab::Shorts;
                    }
                    if ui
                        .selectable_label(cur_tab == ChannelTab::All, "All")
                        .clicked()
                    {
                        cur_tab = ChannelTab::All;
                    }
                }
                ui.separator();
                ui.checkbox(&mut hide_watched, "Hide watched");
                if ui
                    .checkbox(&mut self.settings.hide_shorts, "Hide Shorts")
                    .changed()
                {
                    save_settings = true;
                }
            });
            if let Some(cp_mut) = &mut self.channel_page {
                cp_mut.tab = cur_tab;
                cp_mut.hide_watched = hide_watched;
            }
            ui.add_space(4.0);
            ui.separator();

            let mut list: Vec<extractor::FeedEntry> = match cur_tab {
                ChannelTab::Videos => raw_videos,
                ChannelTab::Shorts => raw_shorts,
                ChannelTab::All => {
                    let mut combined = raw_videos;
                    combined.extend(raw_shorts);
                    combined
                }
            };
            list.retain(|v| {
                let is_short = v.is_short || v.url.contains("/shorts/");
                if self.settings.hide_shorts && is_short {
                    return false;
                }
                if hide_watched && self.watched_urls.contains(&v.url) {
                    return false;
                }
                true
            });

            let avail_w = ui.available_width();
            egui::ScrollArea::vertical().show(ui, |ui| {
                if list.is_empty() {
                    ui.label(
                        egui::RichText::new("No matching videos found for this channel.")
                            .color(NP_TEXT_MUTED),
                    );
                } else {
                    let format_meta = |v: &extractor::FeedEntry| -> String {
                        let mut parts = Vec::new();
                        if v.view_count > 0 {
                            parts.push(format!("{} views", fmt_count(v.view_count)));
                        }
                        let date = if v.published_at > 0 {
                            fmt_published_display(v.published_at)
                        } else {
                            v.upload_date_text.clone().unwrap_or_default()
                        };
                        if !date.is_empty() {
                            parts.push(date);
                        }
                        parts.join(" • ")
                    };
                    match view_mode {
                        ViewMode::Grid => {
                            let cols = ((avail_w / 265.0).floor() as usize).max(1);
                            let card_w =
                                (avail_w - (cols as f32 - 1.0) * 12.0 - 18.0) / cols as f32;
                            for chunk in list.chunks(cols) {
                                ui.horizontal_top(|ui| {
                                    for v in chunk {
                                        let tex = self.thumbs.get_or_request(&v.url);
                                        let meta = format_meta(v);
                                        let is_short = v.is_short || v.url.contains("/shorts/");
                                        let dur_badge = if v.duration > 0 {
                                            fmt_duration(Some(v.duration))
                                        } else if is_short {
                                            "SHORT".to_string()
                                        } else {
                                            String::new()
                                        };
                                        let is_watched = self.watched_urls.contains(&v.url);
                                        let (prog, pdur) = self
                                            .progress_map
                                            .get(&v.url)
                                            .copied()
                                            .unwrap_or((0, 0));
                                        let frac = progress_fraction(
                                            is_watched,
                                            prog,
                                            pdur.max(v.duration),
                                        );
                                        let uploader = if v.uploader.is_empty() {
                                            name.as_str()
                                        } else {
                                            v.uploader.as_str()
                                        };
                                        if render_grid_card(
                                            ui,
                                            card_w,
                                            tex,
                                            &v.title,
                                            "",
                                            &meta,
                                            &dur_badge,
                                            frac,
                                            |ui| {
                                                if ui
                                                    .small_button("▶")
                                                    .on_hover_text("Quick play")
                                                    .clicked()
                                                {
                                                    to_quick_play = Some((
                                                        v.url.clone(),
                                                        v.title.clone(),
                                                        uploader.to_string(),
                                                    ));
                                                }
                                                if ui
                                                    .small_button("+Q")
                                                    .on_hover_text("Add to Queue")
                                                    .clicked()
                                                {
                                                    to_enqueue = Some(QueueEntry {
                                                        url: v.url.clone(),
                                                        title: v.title.clone(),
                                                        uploader: uploader.to_string(),
                                                    });
                                                }
                                                let w_lbl = if is_watched { "✓" } else { "○" };
                                                if ui
                                                    .small_button(w_lbl)
                                                    .on_hover_text(if is_watched {
                                                        "Mark unwatched"
                                                    } else {
                                                        "Mark watched"
                                                    })
                                                    .clicked()
                                                {
                                                    toggle_watch = Some((
                                                        v.url.clone(),
                                                        v.title.clone(),
                                                        uploader.to_string(),
                                                        !is_watched,
                                                    ));
                                                }
                                                if let Some(pid) = active_pl {
                                                    if ui
                                                        .small_button("+")
                                                        .on_hover_text("Add to active playlist")
                                                        .clicked()
                                                    {
                                                        to_add_pl = Some((
                                                            pid,
                                                            v.url.clone(),
                                                            v.title.clone(),
                                                            uploader.to_string(),
                                                        ));
                                                    }
                                                } else {
                                                    ui.add_enabled(
                                                        false,
                                                        egui::Button::new("+").small(),
                                                    )
                                                    .on_disabled_hover_text(
                                                        "Select a playlist in the Playlists tab first",
                                                    );
                                                }
                                            },
                                        ) == CardClick::OpenVideo
                                        {
                                            open_vid = Some((v.url.clone(), v.title.clone()));
                                        }
                                        ui.add_space(4.0);
                                    }
                                });
                                ui.add_space(8.0);
                            }
                        }
                        ViewMode::List => {
                            for v in &list {
                                let tex = self.thumbs.get_or_request(&v.url);
                                let meta = format_meta(v);
                                let is_short = v.is_short || v.url.contains("/shorts/");
                                let dur_badge = if v.duration > 0 {
                                    fmt_duration(Some(v.duration))
                                } else if is_short {
                                    "SHORT".to_string()
                                } else {
                                    String::new()
                                };
                                let is_watched = self.watched_urls.contains(&v.url);
                                let (prog, pdur) = self
                                    .progress_map
                                    .get(&v.url)
                                    .copied()
                                    .unwrap_or((0, 0));
                                let frac =
                                    progress_fraction(is_watched, prog, pdur.max(v.duration));
                                let uploader = if v.uploader.is_empty() {
                                    name.as_str()
                                } else {
                                    v.uploader.as_str()
                                };
                                if render_list_row(
                                    ui,
                                    tex,
                                    &v.title,
                                    "",
                                    &meta,
                                    &dur_badge,
                                    frac,
                                    |ui| {
                                        if ui
                                            .small_button("▶ Quick Play")
                                            .clicked()
                                        {
                                            to_quick_play = Some((
                                                v.url.clone(),
                                                v.title.clone(),
                                                uploader.to_string(),
                                            ));
                                        }
                                        if ui.small_button("+ Queue").clicked() {
                                            to_enqueue = Some(QueueEntry {
                                                url: v.url.clone(),
                                                title: v.title.clone(),
                                                uploader: uploader.to_string(),
                                            });
                                        }
                                        let w_lbl = if is_watched {
                                            "Watched ✓"
                                        } else {
                                            "Mark Watched"
                                        };
                                        if ui.small_button(w_lbl).clicked() {
                                            toggle_watch = Some((
                                                v.url.clone(),
                                                v.title.clone(),
                                                uploader.to_string(),
                                                !is_watched,
                                            ));
                                        }
                                        if let Some(pid) = active_pl {
                                            if ui.small_button("+ Playlist").clicked() {
                                                to_add_pl = Some((
                                                    pid,
                                                    v.url.clone(),
                                                    v.title.clone(),
                                                    uploader.to_string(),
                                                ));
                                            }
                                        }
                                    },
                                ) == CardClick::OpenVideo
                                {
                                    open_vid = Some((v.url.clone(), v.title.clone()));
                                }
                            }
                        }
                    }
                }
            });
        }

        if save_settings {
            self.settings.save();
            self.feed_items = self
                .db
                .list_feed(
                    self.hide_watched,
                    self.settings.hide_shorts,
                    self.selected_group.as_deref(),
                )
                .unwrap_or_default();
        }
        if let Some((u, t, up, w)) = toggle_watch {
            let _ = self.db.toggle_watched_any(&u, &t, &up, w);
            if w {
                self.watched_urls.insert(u.clone());
            } else {
                self.watched_urls.remove(&u);
            }
            self.history_items = self.db.list_history().unwrap_or_default();
            self.feed_items = self
                .db
                .list_feed(
                    self.hide_watched,
                    self.settings.hide_shorts,
                    self.selected_group.as_deref(),
                )
                .unwrap_or_default();
        }
        if let Some(entry) = to_enqueue {
            self.status = format!("Queued: {}", entry.title);
            self.queue.push_back(entry);
        }
        if let Some((pid, url, title, up)) = to_add_pl {
            let _ = self.db.add_to_playlist(pid, &url, &title, &up);
            self.playlist_items = self.db.list_playlist_items(pid).unwrap_or_default();
            self.status = format!("Added \"{title}\" to active playlist.");
        }
        if go_back {
            self.nav_gen = self.nav_gen.wrapping_add(1);
            self.nav_in_flight = None;
            if self.play_in_flight.is_none() && self.progress.is_none() {
                self.busy = false;
            }
            self.autoplay_next = false;
            self.channel_page = None;
        }
        if let Some(u) = do_sub {
            self.start_subscribe(u);
        }
        if let Some((u, n)) = do_unsub {
            let _ = self.db.delete_subscription(&u);
            self.reload_all();
            self.status = format!("Unsubscribed from {n}.");
        }
        if let Some((u, t, up)) = to_quick_play {
            self.quick_play(u, t, up);
        } else if let Some((u, t)) = open_vid {
            self.open_video_detail(u, &t);
        }
    }

    fn render_video_detail(&mut self, ctx: &egui::Context, ui: &mut egui::Ui) {
        let mut go_back = false;
        let mut do_play: Option<(bool, bool, bool)> = None;
        let mut do_download: Option<bool> = None;
        let mut do_stop = false;
        let mut do_sub = None;
        let mut do_unsub = None;
        let mut do_open_channel = None;
        let mut do_add_pl = None;
        let mut do_enqueue = None;
        let mut load_comments_url = None;
        let mut open_related = None;
        let mut player_rect_opt: Option<egui::Rect> = None;

        let active_pl = self.selected_playlist;
        let busy = self.busy;
        let is_embedded_playing = self.embedded_playing;
        let mut toggle_fs = false;
        if self.video_fullscreen && ctx.input(|i| i.key_pressed(egui::Key::Escape)) {
            toggle_fs = true;
        }
        if is_embedded_playing && !ctx.wants_keyboard_input() {
            let (k_f, k_space, k_k, k_j, k_l, k_left, k_right, k_up, k_down, k_m) =
                ctx.input(|i| {
                    (
                        i.key_pressed(egui::Key::F),
                        i.key_pressed(egui::Key::Space),
                        i.key_pressed(egui::Key::K),
                        i.key_pressed(egui::Key::J),
                        i.key_pressed(egui::Key::L),
                        i.key_pressed(egui::Key::ArrowLeft),
                        i.key_pressed(egui::Key::ArrowRight),
                        i.key_pressed(egui::Key::ArrowUp),
                        i.key_pressed(egui::Key::ArrowDown),
                        i.key_pressed(egui::Key::M),
                    )
                });
            if k_f {
                toggle_fs = true;
            }
            if k_space || k_k {
                self.player_paused = !self.player_paused;
                thread::spawn(mpv_ipc::toggle_pause);
            }
            if k_left || k_j {
                thread::spawn(|| mpv_ipc::seek_relative(-10.0));
            }
            if k_right || k_l {
                thread::spawn(|| mpv_ipc::seek_relative(10.0));
            }
            if k_up {
                self.player_volume = (self.player_volume + 5.0).min(100.0);
                let v = self.player_volume;
                thread::spawn(move || mpv_ipc::set_volume(v));
            }
            if k_down {
                self.player_volume = (self.player_volume - 5.0).max(0.0);
                let v = self.player_volume;
                thread::spawn(move || mpv_ipc::set_volume(v));
            }
            if k_m {
                self.player_muted = !self.player_muted;
                thread::spawn(mpv_ipc::toggle_mute);
            }
            let (k_c, digit_seek) = ctx.input(|i| {
                let c = i.key_pressed(egui::Key::C);
                let num_keys = [
                    (egui::Key::Num0, 0.0_f64),
                    (egui::Key::Num1, 0.1),
                    (egui::Key::Num2, 0.2),
                    (egui::Key::Num3, 0.3),
                    (egui::Key::Num4, 0.4),
                    (egui::Key::Num5, 0.5),
                    (egui::Key::Num6, 0.6),
                    (egui::Key::Num7, 0.7),
                    (egui::Key::Num8, 0.8),
                    (egui::Key::Num9, 0.9),
                ];
                let pct = num_keys.into_iter().find_map(|(k, p)| i.key_pressed(k).then_some(p));
                (c, pct)
            });
            if k_c {
                thread::spawn(mpv_ipc::toggle_subtitles);
            }
            if let Some(pct) = digit_seek {
                if self.player_dur > 0.0 {
                    let target = self.player_dur * pct;
                    self.player_pos = target;
                    thread::spawn(move || mpv_ipc::seek_absolute(target));
                }
            }
        }
        let detail_subbed_url = self.detail.as_ref().and_then(|d| {
            let up_url = d.stream.uploader_url.as_deref().unwrap_or("");
            let up_name = d.stream.uploader.as_deref().unwrap_or("");
            self.find_subscribed_url(up_url, up_name)
        });

        if let Some(d) = &mut self.detail {
            let tex = self.thumbs.get_or_request(&d.url);
            let title = d.stream.title.clone().unwrap_or_else(|| "Untitled".into());
            let uploader = d.stream.uploader.clone().unwrap_or_default();
            let dur = fmt_duration(d.stream.duration);
            let is_fs = self.video_fullscreen && is_embedded_playing;

            // Cinema fullscreen auto-hide: hide bottom bar after 3s of no mouse movement
            let show_controls = if is_fs {
                let cur_ptr = ctx.input(|i| i.pointer.hover_pos());
                if cur_ptr != self.last_mouse_pos {
                    self.last_mouse_pos = cur_ptr;
                    self.last_mouse_activity = Instant::now();
                }
                let near_bottom = cur_ptr
                    .map(|p| p.y >= ctx.screen_rect().bottom() - 80.0)
                    .unwrap_or(false);
                near_bottom || self.last_mouse_activity.elapsed() < Duration::from_secs(3)
            } else {
                true
            };

            if !is_fs {
                ui.horizontal(|ui| {
                    if ui.button("← Back").clicked() {
                        go_back = true;
                    }
                    ui.add_space(8.0);
                    ui.label(
                        egui::RichText::new(&title)
                            .color(egui::Color32::WHITE)
                            .strong()
                            .size(18.0),
                    );
                });
                ui.add_space(10.0);
            }

            ui.horizontal_top(|ui| {
                let (player_w, player_h) = if is_fs {
                    let bar_h = if show_controls { 62.0 } else { 0.0 };
                    (
                        ui.available_width().max(320.0),
                        (ui.available_height() - bar_h).max(200.0),
                    )
                } else {
                    (576.0_f32, 324.0_f32)
                };
                let player_size = egui::vec2(player_w, player_h);

                // Seamless NewPipe-style player unit: 16:9 video + attached red seekbar & controls
                ui.vertical(|ui| {
                    ui.set_width(player_w);
                    if is_embedded_playing {
                        let (rect, mut vid_resp) =
                            ui.allocate_exact_size(player_size, egui::Sense::click());
                        vid_resp = if show_controls {
                            vid_resp.on_hover_cursor(egui::CursorIcon::PointingHand)
                        } else {
                            vid_resp.on_hover_cursor(egui::CursorIcon::None)
                        };
                        if vid_resp.double_clicked() {
                            // Undo the first click's pause toggle and toggle fullscreen
                            self.player_paused = !self.player_paused;
                            thread::spawn(mpv_ipc::toggle_pause);
                            toggle_fs = true;
                        } else if vid_resp.clicked() {
                            self.player_paused = !self.player_paused;
                            thread::spawn(mpv_ipc::toggle_pause);
                        }
                        if vid_resp.hovered() {
                            let scroll_y = ctx.input(|i| i.raw_scroll_delta.y);
                            if scroll_y.abs() > 0.1 {
                                self.player_volume = (self.player_volume
                                    + if scroll_y > 0.0 { 5.0 } else { -5.0 })
                                .clamp(0.0, 100.0);
                                let v = self.player_volume;
                                thread::spawn(move || mpv_ipc::set_volume(v));
                            }
                        }
                        ui.painter()
                            .rect_filled(rect, egui::Rounding::ZERO, egui::Color32::BLACK);
                        player_rect_opt = Some(rect);
                    } else {
                        let thumb_resp = paint_thumbnail(ui, player_size, tex, &dur, 0.0);
                        player_rect_opt = Some(thumb_resp.rect);
                        if self.play_in_flight.is_some() {
                            let r = thumb_resp.rect;
                            let painter = ui.painter();
                            painter.rect_filled(
                                r,
                                egui::Rounding::ZERO,
                                egui::Color32::from_black_alpha(150),
                            );
                            let center = r.center() - egui::vec2(0.0, 12.0);
                            let t = ctx.input(|i| i.time) as f32;
                            let radius = 20.0_f32;
                            let start_angle = t * 5.0;
                            let arc_len = std::f32::consts::PI * 1.4;
                            let segs = 24usize;
                            let pts: Vec<egui::Pos2> = (0..=segs)
                                .map(|i| {
                                    let frac = i as f32 / segs as f32;
                                    let ang = start_angle + frac * arc_len;
                                    center + egui::vec2(ang.cos() * radius, ang.sin() * radius)
                                })
                                .collect();
                            painter.add(egui::Shape::line(
                                pts,
                                egui::Stroke::new(3.5_f32, NEWPIPE_RED),
                            ));
                            painter.text(
                                r.center() + egui::vec2(0.0, 22.0),
                                egui::Align2::CENTER_CENTER,
                                "Loading video...",
                                egui::FontId::proportional(14.0),
                                egui::Color32::WHITE,
                            );
                            ctx.request_repaint();
                        } else if thumb_resp.clicked() && !busy {
                            do_play = Some((false, true, false));
                        }
                    }

                    // Attached NewPipe playback control bar directly under video (auto-hides in cinema fullscreen)
                    if show_controls {
                    egui::Frame::none()
                        .fill(egui::Color32::from_rgb(0x12, 0x12, 0x12))
                        .inner_margin(egui::Margin::symmetric(8.0, 6.0))
                        .show(ui, |ui| {
                            ui.set_width(player_w - 16.0);
                            let total_dur = if self.player_dur > 0.0 {
                                self.player_dur
                            } else {
                                d.stream.duration.unwrap_or(0).max(0) as f64
                            };
                            let cur_pos = if is_embedded_playing {
                                self.player_pos
                            } else {
                                d.resume_seconds as f64
                            };

                            // Interactive NewPipe red seekbar
                            let (bar_rect, bar_resp) = ui.allocate_exact_size(
                                egui::vec2(player_w - 16.0, 12.0),
                                egui::Sense::click_and_drag(),
                            );
                            let track_y = bar_rect.center().y;
                            let track_rect = egui::Rect::from_min_max(
                                egui::pos2(bar_rect.left(), track_y - 2.5),
                                egui::pos2(bar_rect.right(), track_y + 2.5),
                            );
                            ui.painter().rect_filled(
                                track_rect,
                                egui::Rounding::same(2.0),
                                egui::Color32::from_rgb(0x44, 0x44, 0x44),
                            );
                            // Paint buffered range ahead of current playback position
                            if is_embedded_playing && total_dur > 0.0 && self.player_cache_end > 0.0
                            {
                                let buf_frac =
                                    (self.player_cache_end / total_dur).clamp(0.0, 1.0) as f32;
                                let buf_x = track_rect.left() + track_rect.width() * buf_frac;
                                ui.painter().rect_filled(
                                    egui::Rect::from_min_max(
                                        track_rect.left_top(),
                                        egui::pos2(buf_x, track_rect.bottom()),
                                    ),
                                    egui::Rounding::same(2.0),
                                    egui::Color32::from_rgb(0x78, 0x78, 0x78),
                                );
                            }
                            let frac = if total_dur > 0.0 {
                                (cur_pos / total_dur).clamp(0.0, 1.0) as f32
                            } else {
                                0.0
                            };
                            let fill_x = track_rect.left() + track_rect.width() * frac;
                            ui.painter().rect_filled(
                                egui::Rect::from_min_max(
                                    track_rect.left_top(),
                                    egui::pos2(fill_x, track_rect.bottom()),
                                ),
                                egui::Rounding::same(2.0),
                                NEWPIPE_RED,
                            );
                            // Paint chapter tick marks along the seekbar
                            if total_dur > 0.0 {
                                if let Some(chapters) = &d.stream.chapters {
                                    for ch in chapters {
                                        if ch.start_seconds > 0 {
                                            let cf = (ch.start_seconds as f64 / total_dur)
                                                .clamp(0.0, 1.0)
                                                as f32;
                                            let cx = track_rect.left() + track_rect.width() * cf;
                                            ui.painter().line_segment(
                                                [
                                                    egui::pos2(cx, track_rect.top() - 1.0),
                                                    egui::pos2(cx, track_rect.bottom() + 1.0),
                                                ],
                                                egui::Stroke::new(1.5_f32, egui::Color32::WHITE),
                                            );
                                        }
                                    }
                                }
                            }
                            ui.painter().circle_filled(
                                egui::pos2(fill_x, track_y),
                                if bar_resp.hovered() || bar_resp.dragged() {
                                    6.0
                                } else {
                                    4.5
                                },
                                NEWPIPE_RED,
                            );
                            if (bar_resp.clicked() || bar_resp.dragged())
                                && is_embedded_playing
                                && total_dur > 0.0
                            {
                                if let Some(ptr) = bar_resp.interact_pointer_pos() {
                                    let f = ((ptr.x - track_rect.left()) / track_rect.width())
                                        .clamp(0.0, 1.0)
                                        as f64;
                                    let target = f * total_dur;
                                    self.player_pos = target;
                                    thread::spawn(move || mpv_ipc::seek_absolute(target));
                                }
                            }

                            ui.add_space(4.0);
                            // Transport buttons + Time + Volume + Speed + Fullscreen
                            ui.horizontal(|ui| {
                                if is_embedded_playing {
                                    if ui
                                        .small_button("⏪ 10s")
                                        .on_hover_text("Rewind 10s")
                                        .clicked()
                                    {
                                        thread::spawn(|| mpv_ipc::seek_relative(-10.0));
                                    }
                                    let pp_lbl = if self.player_paused {
                                        "▶ Play"
                                    } else {
                                        "⏸ Pause"
                                    };
                                    if ui
                                        .add(
                                            egui::Button::new(
                                                egui::RichText::new(pp_lbl)
                                                    .color(egui::Color32::WHITE)
                                                    .strong(),
                                            )
                                            .fill(NEWPIPE_RED),
                                        )
                                        .clicked()
                                    {
                                        self.player_paused = !self.player_paused;
                                        thread::spawn(mpv_ipc::toggle_pause);
                                    }
                                    if ui
                                        .small_button("10s ⏩")
                                        .on_hover_text("Forward 10s")
                                        .clicked()
                                    {
                                        thread::spawn(|| mpv_ipc::seek_relative(10.0));
                                    }
                                    if ui
                                        .small_button("■")
                                        .on_hover_text("Stop playback")
                                        .clicked()
                                    {
                                        do_stop = true;
                                    }
                                } else if ui
                                    .add_enabled(
                                        !busy,
                                        egui::Button::new(
                                            egui::RichText::new("▶ Play")
                                                .color(egui::Color32::WHITE)
                                                .strong(),
                                        )
                                        .fill(NEWPIPE_RED),
                                    )
                                    .clicked()
                                {
                                    do_play = Some((false, true, false));
                                }

                                ui.add_space(6.0);
                                let pos_txt = if cur_pos > 0.0 {
                                    fmt_duration(Some(cur_pos as i64))
                                } else {
                                    "0:00".into()
                                };
                                let dur_txt = if total_dur > 0.0 {
                                    fmt_duration(Some(total_dur as i64))
                                } else {
                                    "0:00".into()
                                };
                                let active_ch = d.stream.chapters.as_ref().and_then(|chs| {
                                    let p = cur_pos as i64;
                                    chs.iter().rev().find(|c| c.start_seconds <= p)
                                });
                                let time_lbl = if self.player_buffering {
                                    format!("Buffering {}%...", self.player_buffer_pct)
                                } else if let Some(ch) = active_ch {
                                    format!(
                                        "{pos_txt} / {dur_txt}  •  {}",
                                        truncate_chars(&ch.title, 22)
                                    )
                                } else {
                                    format!("{pos_txt} / {dur_txt}")
                                };
                                if self.player_buffering {
                                    ui.spinner();
                                }
                                ui.label(
                                    egui::RichText::new(time_lbl)
                                        .color(if self.player_buffering {
                                            egui::Color32::from_rgb(0xFF, 0xD2, 0x6A)
                                        } else {
                                            NP_TEXT_MUTED
                                        })
                                        .size(11.5),
                                );

                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if is_embedded_playing {
                                            let fs_lbl = if is_fs { "Exit ⛶" } else { "⛶" };
                                            if ui
                                                .small_button(fs_lbl)
                                                .on_hover_text("Toggle Fullscreen (F / Esc)")
                                                .clicked()
                                            {
                                                toggle_fs = true;
                                            }
                                        }
                                        egui::ComboBox::from_id_salt("player_quality_combo")
                                            .selected_text(self.quality.label())
                                            .width(64.0)
                                            .show_ui(ui, |ui| {
                                                for q in [
                                                    QualityPref::Best,
                                                    QualityPref::Q1080p,
                                                    QualityPref::Q720p,
                                                    QualityPref::Q480p,
                                                    QualityPref::AudioOnly,
                                                ] {
                                                    if ui
                                                        .selectable_value(
                                                            &mut self.quality,
                                                            q,
                                                            q.label(),
                                                        )
                                                        .clicked()
                                                        && is_embedded_playing
                                                    {
                                                        d.resume_seconds = self.player_pos as i64;
                                                        do_play = Some((
                                                            q == QualityPref::AudioOnly,
                                                            true,
                                                            false,
                                                        ));
                                                    }
                                                }
                                            });
                                        egui::ComboBox::from_id_salt("speed_combo")
                                            .selected_text(format!("{}x", self.player_speed))
                                            .width(48.0)
                                            .show_ui(ui, |ui| {
                                                for sp in [0.5_f32, 0.75, 1.0, 1.25, 1.5, 2.0] {
                                                    if ui
                                                        .selectable_value(
                                                            &mut self.player_speed,
                                                            sp,
                                                            format!("{sp}x"),
                                                        )
                                                        .clicked()
                                                        && is_embedded_playing
                                                    {
                                                        thread::spawn(move || {
                                                            mpv_ipc::set_speed(sp)
                                                        });
                                                    }
                                                }
                                            });
                                        let vol_resp = ui.add(
                                            egui::Slider::new(&mut self.player_volume, 0.0..=100.0)
                                                .show_value(false)
                                                .trailing_fill(true),
                                        );
                                        if vol_resp.changed() && is_embedded_playing {
                                            let v = self.player_volume;
                                            thread::spawn(move || mpv_ipc::set_volume(v));
                                        }
                                        let mute_lbl = if self.player_muted { "🔇" } else { "🔊" };
                                        if ui
                                            .small_button(mute_lbl)
                                            .on_hover_text("Mute / Unmute")
                                            .clicked()
                                            && is_embedded_playing
                                        {
                                            self.player_muted = !self.player_muted;
                                            thread::spawn(mpv_ipc::toggle_mute);
                                        }
                                    },
                                );
                            });
                        });
                    }
                });

                if !is_fs {
                ui.add_space(14.0);
                ui.vertical(|ui| {
                    ui.horizontal(|ui| {
                        let ch_resp = ui
                            .add(
                                egui::Label::new(
                                    egui::RichText::new(&uploader)
                                        .color(egui::Color32::WHITE)
                                        .strong()
                                        .underline()
                                        .size(15.0),
                                )
                                .sense(egui::Sense::click()),
                            )
                            .on_hover_text("Open channel page")
                            .on_hover_cursor(egui::CursorIcon::PointingHand);
                        if ch_resp.clicked() {
                            if let Some(up_url) = &d.stream.uploader_url {
                                do_open_channel = Some((up_url.clone(), uploader.clone()));
                            }
                        }
                        if let Some(existing_url) = &detail_subbed_url {
                            if ui
                                .button("Subscribed ✓")
                                .on_hover_text("Click to unsubscribe")
                                .clicked()
                            {
                                do_unsub = Some((existing_url.clone(), uploader.clone()));
                            }
                        } else if let Some(up_url) = &d.stream.uploader_url {
                            if ui
                                .add_enabled(
                                    !busy,
                                    egui::Button::new(
                                        egui::RichText::new("Subscribe")
                                            .color(egui::Color32::WHITE),
                                    )
                                    .fill(NEWPIPE_RED),
                                )
                                .clicked()
                            {
                                do_sub = Some(up_url.clone());
                            }
                        }
                    });
                    ui.add_space(4.0);
                    let views = fmt_count(d.stream.view_count.unwrap_or(-1));
                    let likes = fmt_count(d.stream.like_count.unwrap_or(-1));
                    let date = d.stream.upload_date.as_deref().unwrap_or("");
                    ui.label(
                        egui::RichText::new(format!("{views} views  •  {likes} likes  •  {date}"))
                            .color(NP_TEXT_MUTED)
                            .size(12.5),
                    );
                    ui.add_space(10.0);

                    // Row 1: Playback actions
                    ui.horizontal(|ui| {
                        let play_lbl = if d.resume_seconds > 5 {
                            format!("▶ Resume ({})", fmt_duration(Some(d.resume_seconds)))
                        } else {
                            "▶ Play".to_string()
                        };
                        if ui
                            .add_enabled(
                                !busy,
                                egui::Button::new(
                                    egui::RichText::new(play_lbl)
                                        .color(egui::Color32::WHITE)
                                        .strong(),
                                )
                                .fill(NEWPIPE_RED)
                                .min_size(egui::vec2(96.0, 32.0)),
                            )
                            .clicked()
                        {
                            do_play = Some((false, true, false));
                        }
                        if d.resume_seconds > 5 {
                            if ui
                                .add_enabled(
                                    !busy,
                                    egui::Button::new("From Start")
                                        .min_size(egui::vec2(76.0, 32.0)),
                                )
                                .clicked()
                            {
                                do_play = Some((false, true, true));
                            }
                        }
                        if is_embedded_playing {
                            if ui
                                .add(egui::Button::new("■ Stop").min_size(egui::vec2(64.0, 32.0)))
                                .clicked()
                            {
                                do_stop = true;
                            }
                        }
                        if ui
                            .add_enabled(
                                !busy,
                                egui::Button::new("Pop-out").min_size(egui::vec2(68.0, 32.0)),
                            )
                            .clicked()
                        {
                            do_play = Some((false, false, false));
                        }
                        if ui
                            .add_enabled(
                                !busy,
                                egui::Button::new("Audio Only").min_size(egui::vec2(82.0, 32.0)),
                            )
                            .clicked()
                        {
                            do_play = Some((true, true, false));
                        }
                    });
                    ui.add_space(6.0);

                    // Row 2: Download, Queue, Playlist
                    ui.horizontal(|ui| {
                        if ui
                            .add_enabled(!busy, egui::Button::new("⬇ Download Video"))
                            .clicked()
                        {
                            do_download = Some(false);
                        }
                        if ui
                            .add_enabled(!busy, egui::Button::new("⬇ Audio"))
                            .clicked()
                        {
                            do_download = Some(true);
                        }
                        if ui.button("+ Queue").clicked() {
                            do_enqueue = Some(QueueEntry {
                                url: d.url.clone(),
                                title: title.clone(),
                                uploader: uploader.clone(),
                            });
                        }
                        if let Some(pid) = active_pl {
                            if ui.button("+ Playlist").clicked() {
                                do_add_pl =
                                    Some((pid, d.url.clone(), title.clone(), uploader.clone()));
                            }
                        }
                    });

                    ui.add_space(10.0);
                    ui.horizontal(|ui| {
                        ui.label("Audio:");
                        egui::ComboBox::from_id_salt("audio_lang_combo")
                            .selected_text(&d.selected_audio_lang)
                            .width(190.0)
                            .show_ui(ui, |ui| {
                                for lang in &d.audio_languages {
                                    if ui
                                        .selectable_value(
                                            &mut d.selected_audio_lang,
                                            lang.clone(),
                                            lang,
                                        )
                                        .clicked()
                                        && is_embedded_playing
                                    {
                                        d.resume_seconds = self.player_pos as i64;
                                        do_play = Some((false, true, false));
                                    }
                                }
                            });
                    });
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        ui.label("Subtitles:");
                        let subs = d.stream.subtitles.as_deref().unwrap_or(&[]);
                        let selected_label = d
                            .selected_subtitle_idx
                            .and_then(|i| subs.get(i))
                            .map(|s| s.display_label())
                            .unwrap_or_else(|| "Off".into());
                        egui::ComboBox::from_id_salt("subtitle_combo")
                            .selected_text(selected_label)
                            .width(190.0)
                            .show_ui(ui, |ui| {
                                if ui
                                    .selectable_value(&mut d.selected_subtitle_idx, None, "Off")
                                    .clicked()
                                    && is_embedded_playing
                                {
                                    d.resume_seconds = self.player_pos as i64;
                                    do_play = Some((false, true, false));
                                }
                                for (idx, sub) in subs.iter().enumerate() {
                                    if ui
                                        .selectable_value(
                                            &mut d.selected_subtitle_idx,
                                            Some(idx),
                                            sub.display_label(),
                                        )
                                        .clicked()
                                        && is_embedded_playing
                                    {
                                        d.resume_seconds = self.player_pos as i64;
                                        do_play = Some((false, true, false));
                                    }
                                }
                            });
                    });
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        ui.label("Audio sync:")
                            .on_hover_text("Saved globally: negative plays audio earlier; positive delays audio");
                        let mut changed_delay = false;
                        if ui.small_button("−50ms").clicked() {
                            self.settings.audio_delay_ms =
                                (self.settings.audio_delay_ms - 50).clamp(-2000, 2000);
                            changed_delay = true;
                        }
                        let lbl = if self.settings.audio_delay_ms > 0 {
                            format!("+{} ms", self.settings.audio_delay_ms)
                        } else {
                            format!("{} ms", self.settings.audio_delay_ms)
                        };
                        ui.label(egui::RichText::new(lbl).monospace().size(12.0));
                        if ui.small_button("+50ms").clicked() {
                            self.settings.audio_delay_ms =
                                (self.settings.audio_delay_ms + 50).clamp(-2000, 2000);
                            changed_delay = true;
                        }
                        if self.settings.audio_delay_ms != 0 && ui.small_button("Reset").clicked() {
                            self.settings.audio_delay_ms = 0;
                            changed_delay = true;
                        }
                        if changed_delay {
                            self.settings.save();
                            if is_embedded_playing {
                                let secs = self.settings.audio_delay_ms as f64 / 1000.0;
                                thread::spawn(move || mpv_ipc::set_audio_delay(secs));
                            }
                        }
                    });
                    ui.add_space(6.0);
                    ui.label(
                        egui::RichText::new("Press F for fullscreen • Downloads save to Downloads\\RustPipe")
                            .color(NP_TEXT_MUTED)
                            .size(11.0),
                    );
                });
                }
            });

            if !is_fs {
            ui.add_space(14.0);
            ui.horizontal(|ui| {
                ui.selectable_value(&mut d.detail_tab, DetailTab::Description, "DESCRIPTION");
                let ch_count = d.stream.chapters.as_ref().map(|c| c.len()).unwrap_or(0);
                if ch_count > 0 {
                    ui.selectable_value(
                        &mut d.detail_tab,
                        DetailTab::Chapters,
                        format!("CHAPTERS ({ch_count})"),
                    );
                }
                if ui
                    .selectable_value(&mut d.detail_tab, DetailTab::Comments, "COMMENTS")
                    .clicked()
                {
                    load_comments_url = Some(d.url.clone());
                }
                let rel_count = d.stream.related.as_ref().map(|r| r.len()).unwrap_or(0);
                ui.selectable_value(
                    &mut d.detail_tab,
                    DetailTab::Related,
                    format!("RELATED ({rel_count})"),
                );
            });
            ui.separator();

            egui::ScrollArea::vertical().show(ui, |ui| match d.detail_tab {
                DetailTab::Description => {
                    let desc = d
                        .stream
                        .description
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("No description.");
                    ui.label(
                        egui::RichText::new(desc).color(egui::Color32::from_rgb(220, 220, 220)),
                    );
                }
                DetailTab::Chapters => {
                    let chapters = d.stream.chapters.clone().unwrap_or_default();
                    let cur_sec = self.player_pos as i64;
                    for (idx, ch) in chapters.iter().enumerate() {
                        let next_start = chapters
                            .get(idx + 1)
                            .map(|n| n.start_seconds)
                            .unwrap_or(i64::MAX);
                        let is_current = is_embedded_playing
                            && cur_sec >= ch.start_seconds
                            && cur_sec < next_start;
                        let bg = if is_current {
                            egui::Color32::from_rgb(0x36, 0x1E, 0x1E)
                        } else {
                            NP_CARD
                        };
                        egui::Frame::none()
                            .fill(bg)
                            .rounding(egui::Rounding::same(5.0))
                            .inner_margin(egui::Margin::symmetric(10.0, 7.0))
                            .show(ui, |ui| {
                                ui.set_width((ui.available_width() - 20.0).max(200.0));
                                ui.horizontal(|ui| {
                                    let ts = if ch.start_seconds == 0 {
                                        "0:00".to_string()
                                    } else {
                                        fmt_duration(Some(ch.start_seconds))
                                    };
                                    if ui
                                        .add(
                                            egui::Button::new(
                                                egui::RichText::new(&ts)
                                                    .color(egui::Color32::WHITE)
                                                    .strong(),
                                            )
                                            .fill(NEWPIPE_RED),
                                        )
                                        .clicked()
                                    {
                                        let target = ch.start_seconds as f64;
                                        if is_embedded_playing {
                                            self.player_pos = target;
                                            thread::spawn(move || mpv_ipc::seek_absolute(target));
                                        } else {
                                            d.resume_seconds = ch.start_seconds;
                                            do_play = Some((false, true, false));
                                        }
                                    }
                                    ui.add_space(6.0);
                                    ui.label(
                                        egui::RichText::new(&ch.title)
                                            .color(egui::Color32::WHITE)
                                            .size(13.5),
                                    );
                                });
                            });
                        ui.add_space(4.0);
                    }
                }
                DetailTab::Comments => {
                    if d.loading_comments {
                        ui.horizontal(|ui| {
                            ui.spinner();
                            ui.label("Loading comments...");
                        });
                    } else if let Some(comments) = &d.comments {
                        if comments.is_empty() {
                            ui.label(
                                egui::RichText::new("No comments available.").color(NP_TEXT_MUTED),
                            );
                        }
                        for c in comments {
                            egui::Frame::none()
                                .fill(NP_CARD)
                                .rounding(egui::Rounding::same(5.0))
                                .inner_margin(egui::Margin::symmetric(10.0, 7.0))
                                .show(ui, |ui| {
                                    ui.set_width((ui.available_width() - 20.0).max(200.0));
                                    ui.horizontal(|ui| {
                                        ui.strong(&c.author);
                                        if let Some(lk) = c.like_count {
                                            if lk > 0 {
                                                ui.label(
                                                    egui::RichText::new(format!(
                                                        "• {} likes",
                                                        fmt_count(lk)
                                                    ))
                                                    .color(NP_TEXT_MUTED)
                                                    .size(11.5),
                                                );
                                            }
                                        }
                                    });
                                    ui.label(&c.text);
                                });
                            ui.add_space(4.0);
                        }
                    } else if ui.button("Load Comments").clicked() {
                        load_comments_url = Some(d.url.clone());
                    }
                }
                DetailTab::Related => {
                    let related = d.stream.related.clone().unwrap_or_default();
                    for item in &related {
                        let rtex = self.thumbs.get_or_request(&item.url);
                        let rdur = fmt_duration(item.duration);
                        let rup = item.uploader_name.as_deref().unwrap_or("");
                        if render_list_row(ui, rtex, &item.name, rup, "", &rdur, 0.0, |_ui| {})
                            == CardClick::OpenVideo
                        {
                            open_related = Some((item.url.clone(), item.name.clone()));
                        }
                    }
                }
            });
            }
        }

        if toggle_fs {
            self.video_fullscreen = !self.video_fullscreen;
            ctx.send_viewport_cmd(egui::ViewportCommand::Fullscreen(self.video_fullscreen));
        }

        if let Some(rect) = player_rect_opt {
            let ppp = ctx.pixels_per_point();
            let bounds = (
                (rect.min.x * ppp).round() as i32,
                (rect.min.y * ppp).round() as i32,
                (rect.width() * ppp).round() as i32,
                (rect.height() * ppp).round() as i32,
            );
            self.last_player_bounds = Some(bounds);
            if self.embedded_playing {
                if let Some(host) = &mut self.embed_host {
                    host.set_bounds(bounds.0, bounds.1, bounds.2, bounds.3);
                }
            }
        }

        if do_stop {
            if self.video_fullscreen {
                self.video_fullscreen = false;
                ctx.send_viewport_cmd(egui::ViewportCommand::Fullscreen(false));
            }
            self.stop_embedded_player();
        }
        if go_back {
            if self.video_fullscreen {
                self.video_fullscreen = false;
                ctx.send_viewport_cmd(egui::ViewportCommand::Fullscreen(false));
            }
            self.stop_embedded_player();
            self.nav_gen = self.nav_gen.wrapping_add(1);
            self.nav_in_flight = None;
            if self.play_in_flight.is_none() && self.progress.is_none() {
                self.busy = false;
            }
            self.autoplay_next = false;
            self.detail = None;
        }
        if let Some((audio_only, embed, from_start)) = do_play {
            self.play_from_detail(audio_only, embed, from_start);
        }
        if let Some(audio_only) = do_download {
            self.download_from_detail(audio_only);
        }
        if let Some(u) = do_sub {
            self.start_subscribe(u);
        }
        if let Some((u, n)) = do_unsub {
            let _ = self.db.delete_subscription(&u);
            self.reload_all();
            self.status = format!("Unsubscribed from {n}.");
        }
        if let Some((u, n)) = do_open_channel {
            self.open_channel_page(u, &n);
        }
        if let Some(entry) = do_enqueue {
            self.status = format!("Added \"{}\" to queue.", entry.title);
            self.queue.push_back(entry);
        }
        if let Some((pid, url, title, up)) = do_add_pl {
            let _ = self.db.add_to_playlist(pid, &url, &title, &up);
            self.playlist_items = self.db.list_playlist_items(pid).unwrap_or_default();
            self.status = format!("Added \"{title}\" to active playlist.");
        }
        if let Some(u) = load_comments_url {
            self.start_load_comments(u);
        }
        if let Some((u, t)) = open_related {
            self.open_video_detail(u, &t);
        }
    }
}

impl Drop for NewPipeApp {
    fn drop(&mut self) {
        self.stop_all_players();
    }
}

impl eframe::App for NewPipeApp {
    fn update(&mut self, ctx: &egui::Context, frame: &mut eframe::Frame) {
        self.ensure_embed_host(frame);
        self.poll_bg(ctx);
        if self.detail.is_none() && self.embedded_playing {
            self.stop_embedded_player();
        }

        // Mouse side Back button (Mouse4 / Extra1) or Alt+Left navigation
        let mouse_back = ctx.input(|i| {
            i.pointer.button_clicked(egui::PointerButton::Extra1)
                || (i.modifiers.alt && i.key_pressed(egui::Key::ArrowLeft))
        });
        if mouse_back {
            if self.video_fullscreen {
                self.video_fullscreen = false;
                ctx.send_viewport_cmd(egui::ViewportCommand::Fullscreen(false));
            } else if self.detail.is_some() {
                self.stop_embedded_player();
                self.nav_gen = self.nav_gen.wrapping_add(1);
                self.nav_in_flight = None;
                if self.play_in_flight.is_none() && self.progress.is_none() {
                    self.busy = false;
                }
                self.autoplay_next = false;
                self.detail = None;
            } else if self.channel_page.is_some() {
                self.nav_gen = self.nav_gen.wrapping_add(1);
                self.nav_in_flight = None;
                if self.play_in_flight.is_none() && self.progress.is_none() {
                    self.busy = false;
                }
                self.autoplay_next = false;
                self.channel_page = None;
            }
        }

        let in_video_fs = self.video_fullscreen && self.embedded_playing && self.detail.is_some();

        // Signature NewPipe red top app bar (hidden during fullscreen video playback)
        if !in_video_fs {
        egui::TopBottomPanel::top("nav")
            .frame(
                egui::Frame::none()
                    .fill(NEWPIPE_RED)
                    .inner_margin(egui::Margin {
                        left: 16.0,
                        right: 16.0,
                        top: 10.0,
                        bottom: 4.0,
                    }),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        egui::RichText::new("RustPipe")
                            .color(egui::Color32::WHITE)
                            .strong()
                            .size(20.0),
                    );
                    ui.add_space(16.0);
                    let resp = ui.add(
                        egui::TextEdit::singleline(&mut self.search_query)
                            .hint_text("Search YouTube...")
                            .desired_width(300.0),
                    );
                    let enter = resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                    if (ui
                        .add_enabled(
                            !self.busy,
                            egui::Button::new(
                                egui::RichText::new("Search").color(egui::Color32::WHITE),
                            )
                            .fill(NEWPIPE_RED_DARK),
                        )
                        .clicked()
                        || enter)
                        && !self.busy
                    {
                        self.tab = Tab::Search;
                        self.detail = None;
                        self.channel_page = None;
                        let q = self.search_query.clone();
                        self.start_search(q);
                    }
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        egui::ComboBox::from_id_salt("quality_combo")
                            .selected_text(format!("Quality: {}", self.quality.label()))
                            .show_ui(ui, |ui| {
                                for q in [
                                    QualityPref::Best,
                                    QualityPref::Q1080p,
                                    QualityPref::Q720p,
                                    QualityPref::Q480p,
                                    QualityPref::AudioOnly,
                                ] {
                                    ui.selectable_value(&mut self.quality, q, q.label());
                                }
                            });
                        ui.add_space(6.0);
                        let toggle_label = match self.view_mode {
                            ViewMode::Grid => "List View",
                            ViewMode::List => "Grid View",
                        };
                        if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new(toggle_label).color(egui::Color32::WHITE),
                                )
                                .fill(NEWPIPE_RED_DARK),
                            )
                            .clicked()
                        {
                            self.view_mode = match self.view_mode {
                                ViewMode::Grid => ViewMode::List,
                                ViewMode::List => ViewMode::Grid,
                            };
                        }
                        ui.add_space(6.0);
                        let sb_lbl = if self.sponsorblock_enabled {
                            "SB: On"
                        } else {
                            "SB: Off"
                        };
                        if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new(sb_lbl).color(egui::Color32::WHITE),
                                )
                                .fill(NEWPIPE_RED_DARK),
                            )
                            .on_hover_text("SponsorBlock auto-skip")
                            .clicked()
                        {
                            self.sponsorblock_enabled = !self.sponsorblock_enabled;
                        }
                    });
                });
                ui.add_space(8.0);
                let subpage_open = self.detail.is_some() || self.channel_page.is_some();
                let mut clear_subpages = false;
                let mut trigger_trending = false;
                let q_lbl = if self.queue.is_empty() {
                    "QUEUE".to_string()
                } else {
                    format!("QUEUE ({})", self.queue.len())
                };
                ui.horizontal(|ui| {
                    if newpipe_tab_button(ui, &mut self.tab, subpage_open, Tab::Feed, "WHAT'S NEW")
                    {
                        clear_subpages = true;
                    }
                    if newpipe_tab_button(
                        ui,
                        &mut self.tab,
                        subpage_open,
                        Tab::Trending,
                        "TRENDING",
                    ) {
                        clear_subpages = true;
                        if !self.trending_loaded && !self.busy {
                            trigger_trending = true;
                        }
                    }
                    if newpipe_tab_button(
                        ui,
                        &mut self.tab,
                        subpage_open,
                        Tab::Subscriptions,
                        "SUBSCRIPTIONS",
                    ) {
                        clear_subpages = true;
                    }
                    if newpipe_tab_button(ui, &mut self.tab, subpage_open, Tab::Search, "SEARCH") {
                        clear_subpages = true;
                    }
                    if newpipe_tab_button(ui, &mut self.tab, subpage_open, Tab::Queue, &q_lbl) {
                        clear_subpages = true;
                    }
                    if newpipe_tab_button(
                        ui,
                        &mut self.tab,
                        subpage_open,
                        Tab::Playlists,
                        "PLAYLISTS",
                    ) {
                        clear_subpages = true;
                    }
                    if newpipe_tab_button(ui, &mut self.tab, subpage_open, Tab::History, "HISTORY")
                    {
                        clear_subpages = true;
                    }
                    if newpipe_tab_button(
                        ui,
                        &mut self.tab,
                        subpage_open,
                        Tab::Settings,
                        "SETTINGS",
                    ) {
                        clear_subpages = true;
                    }
                });
                if clear_subpages {
                    self.stop_embedded_player();
                    self.nav_gen = self.nav_gen.wrapping_add(1);
                    self.nav_in_flight = None;
                    if self.play_in_flight.is_none() && self.progress.is_none() {
                        self.busy = false;
                    }
                    self.autoplay_next = false;
                    self.detail = None;
                    self.channel_page = None;
                }
                if trigger_trending {
                    self.start_load_trending();
                }
            });

        egui::TopBottomPanel::bottom("status")
            .frame(
                egui::Frame::none()
                    .fill(egui::Color32::from_rgb(0x10, 0x10, 0x10))
                    .inner_margin(egui::Margin::symmetric(14.0, 6.0)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    if self.busy {
                        ui.spinner();
                    }
                    if let Some((done, total)) = self.progress {
                        let frac = if total > 0 {
                            done as f32 / total as f32
                        } else {
                            0.0
                        };
                        ui.add(
                            egui::ProgressBar::new(frac)
                                .fill(NEWPIPE_RED)
                                .desired_width(200.0)
                                .text(format!("{done} / {total}")),
                        );
                    }
                    ui.label(
                        egui::RichText::new(&self.status)
                            .color(NP_TEXT_MUTED)
                            .size(12.0),
                    );
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        ui.label(
                            egui::RichText::new(format!("v{}", updater::CURRENT_VERSION))
                                .color(NP_TEXT_MUTED)
                                .size(11.5),
                        );
                    });
                });
            });
        }

        // Update notification banner if a newer GitHub Release is available
        if !in_video_fs {
        if let Some(upd) = self.available_update.clone() {
            let mut dismiss = false;
            egui::TopBottomPanel::top("update_banner")
                .frame(
                    egui::Frame::none()
                        .fill(egui::Color32::from_rgb(0x2B, 0x22, 0x10))
                        .inner_margin(egui::Margin::symmetric(14.0, 6.0)),
                )
                .show(ctx, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(
                            egui::RichText::new(format!(
                                "RustPipe {} is available!",
                                upd.version
                            ))
                            .color(egui::Color32::from_rgb(0xFF, 0xD2, 0x6A))
                            .strong(),
                        );
                        if let Some(zip_url) = upd.zip_url.clone() {
                            if ui
                                .add_enabled(
                                    !self.busy,
                                    egui::Button::new(
                                        egui::RichText::new("Install Update")
                                            .color(egui::Color32::WHITE),
                                    )
                                    .fill(NEWPIPE_RED),
                                )
                                .clicked()
                            {
                                self.busy = true;
                                self.status = format!("Downloading RustPipe {}...", upd.version);
                                let expected_sha256 = upd.zip_sha256.clone();
                                let tx = self.tx.clone();
                                thread::spawn(move || {
                                    let tx_prog = tx.clone();
                                    let res = updater::download_and_apply_update(
                                        &zip_url,
                                        expected_sha256.as_deref(),
                                        |done, total| {
                                            let _ = tx_prog.send(BgResult::UpdateInstallProgress {
                                                done_mb: done as f32 / (1024.0 * 1024.0),
                                                total_mb: total as f32 / (1024.0 * 1024.0),
                                            });
                                        },
                                    );
                                    let _ = tx.send(BgResult::UpdateInstallReady(res));
                                });
                            }
                            if ui.button("Release Page").clicked() {
                                ctx.open_url(egui::OpenUrl::new_tab(&upd.url));
                            }
                        } else if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new("Download Update")
                                        .color(egui::Color32::WHITE),
                                )
                                .fill(NEWPIPE_RED),
                            )
                            .clicked()
                        {
                            ctx.open_url(egui::OpenUrl::new_tab(&upd.url));
                        }
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if ui.small_button("Dismiss").clicked() {
                                dismiss = true;
                            }
                        });
                    });
                });
            if dismiss {
                self.available_update = None;
            }
        }
        }

        egui::CentralPanel::default()
            .frame(
                egui::Frame::none()
                    .fill(if in_video_fs { egui::Color32::BLACK } else { NP_BG })
                    .inner_margin(if in_video_fs {
                        egui::Margin::ZERO
                    } else {
                        egui::Margin::same(14.0)
                    }),
            )
            .show(ctx, |ui| {
                if self.detail.is_some() {
                    self.render_video_detail(ctx, ui);
                    return;
                }
                if self.channel_page.is_some() {
                    self.render_channel_page(ui);
                    return;
                }

                match self.tab {
                    Tab::Feed => {
                        ui.horizontal(|ui| {
                            if ui
                                .add_enabled(
                                    !self.busy,
                                    egui::Button::new(
                                        egui::RichText::new("Refresh Feed")
                                            .color(egui::Color32::WHITE),
                                    )
                                    .fill(NEWPIPE_RED),
                                )
                                .clicked()
                            {
                                self.start_refresh_feed();
                            }
                            if ui.checkbox(&mut self.hide_watched, "Hide watched").changed() {
                                self.feed_items = self
                                    .db
                                    .list_feed(
                                        self.hide_watched,
                                        self.settings.hide_shorts,
                                        self.selected_group.as_deref(),
                                    )
                                    .unwrap_or_default();
                            }
                            if ui
                                .checkbox(&mut self.settings.hide_shorts, "Hide Shorts")
                                .changed()
                            {
                                self.settings.save();
                                self.feed_items = self
                                    .db
                                    .list_feed(
                                        self.hide_watched,
                                        self.settings.hide_shorts,
                                        self.selected_group.as_deref(),
                                    )
                                    .unwrap_or_default();
                            }
                            if !self.feed_items.is_empty()
                                && ui
                                    .button("Mark All Watched")
                                    .on_hover_text("Mark all videos in the current feed/group as watched")
                                    .clicked()
                            {
                                let _ = self
                                    .db
                                    .mark_all_feed_watched(self.selected_group.as_deref());
                                self.feed_items = self
                                    .db
                                    .list_feed(
                                        self.hide_watched,
                                        self.settings.hide_shorts,
                                        self.selected_group.as_deref(),
                                    )
                                    .unwrap_or_default();
                                self.watched_urls = self.db.list_watched_urls().unwrap_or_default();
                                self.status = "Marked all feed items as watched.".into();
                            }
                            // Channel Group filter pills
                            if !self.groups.is_empty() {
                                ui.separator();
                                let mut changed = false;
                                if ui
                                    .selectable_label(self.selected_group.is_none(), "All")
                                    .clicked()
                                {
                                    self.selected_group = None;
                                    changed = true;
                                }
                                for g in self.groups.clone() {
                                    let sel = self.selected_group.as_deref() == Some(g.as_str());
                                    if ui.selectable_label(sel, &g).clicked() {
                                        self.selected_group = Some(g);
                                        changed = true;
                                    }
                                }
                                if changed {
                                    self.feed_items = self
                                        .db
                                        .list_feed(
                                            self.hide_watched,
                                            self.settings.hide_shorts,
                                            self.selected_group.as_deref(),
                                        )
                                        .unwrap_or_default();
                                }
                            }
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    ui.label(
                                        egui::RichText::new(format!(
                                            "{} videos • {} subscriptions",
                                            self.feed_items.len(),
                                            self.subscriptions.len()
                                        ))
                                        .color(NP_TEXT_MUTED)
                                        .size(12.0),
                                    );
                                },
                            );
                        });
                        ui.add_space(10.0);

                        let mut to_open = None;
                        let mut to_open_ch = None;
                        let mut to_quick_play = None;
                        let mut toggle_watch = None;
                        let mut to_enqueue = None;
                        let mut to_add_pl = None;
                        let active_pl = self.selected_playlist;

                        if self.feed_items.is_empty() {
                            ui.label(
                                egui::RichText::new(
                                    "No feed items yet. Import your NewPipe subscriptions JSON and click Refresh Feed.",
                                )
                                .color(NP_TEXT_MUTED),
                            );
                        } else {
                            let avail_w = ui.available_width();
                            egui::ScrollArea::vertical().show(ui, |ui| match self.view_mode {
                                ViewMode::Grid => {
                                    let cols = ((avail_w / 265.0).floor() as usize).max(1);
                                    let card_w =
                                        (avail_w - (cols as f32 - 1.0) * 12.0 - 18.0) / cols as f32;
                                    for chunk in self.feed_items.chunks(cols) {
                                        ui.horizontal_top(|ui| {
                                            for item in chunk {
                                                if item.duration == 0
                                                    && self.dur_requested.insert(item.url.clone())
                                                {
                                                    let _ = self.dur_req_tx.send(item.url.clone());
                                                }
                                                let tex = self.thumbs.get_or_request(&item.url);
                                                let rel = fmt_published_display(item.published_at);
                                                let dur_badge = if item.duration > 0 {
                                                    fmt_duration(Some(item.duration))
                                                } else if item.is_short {
                                                    "SHORT".to_string()
                                                } else {
                                                    String::new()
                                                };
                                                let frac = progress_fraction(
                                                    item.watched,
                                                    item.progress_seconds,
                                                    item.duration,
                                                );
                                                match render_grid_card(
                                                    ui,
                                                    card_w,
                                                    tex,
                                                    &item.title,
                                                    &item.uploader,
                                                    &rel,
                                                    &dur_badge,
                                                    frac,
                                                    |ui| {
                                                        if ui
                                                            .small_button("▶")
                                                            .on_hover_text("Quick play")
                                                            .clicked()
                                                        {
                                                            to_quick_play = Some((
                                                                item.url.clone(),
                                                                item.title.clone(),
                                                                item.uploader.clone(),
                                                            ));
                                                        }
                                                        if ui
                                                            .small_button("+Q")
                                                            .on_hover_text("Add to Queue")
                                                            .clicked()
                                                        {
                                                            to_enqueue = Some(QueueEntry {
                                                                url: item.url.clone(),
                                                                title: item.title.clone(),
                                                                uploader: item.uploader.clone(),
                                                            });
                                                        }
                                                        let w_lbl =
                                                            if item.watched { "✓" } else { "○" };
                                                        if ui
                                                            .small_button(w_lbl)
                                                            .on_hover_text("Toggle watched")
                                                            .clicked()
                                                        {
                                                            toggle_watch = Some((
                                                                item.url.clone(),
                                                                !item.watched,
                                                            ));
                                                        }
                                                        if let Some(pid) = active_pl {
                                                            if ui
                                                                .small_button("+")
                                                                .on_hover_text(
                                                                    "Add to active playlist",
                                                                )
                                                                .clicked()
                                                            {
                                                                to_add_pl = Some((
                                                                    pid,
                                                                    item.url.clone(),
                                                                    item.title.clone(),
                                                                    item.uploader.clone(),
                                                                ));
                                                            }
                                                        }
                                                    },
                                                ) {
                                                    CardClick::OpenVideo => {
                                                        to_open = Some((
                                                            item.url.clone(),
                                                            item.title.clone(),
                                                        ));
                                                    }
                                                    CardClick::OpenChannel => {
                                                        to_open_ch = Some((
                                                            item.channel_url.clone(),
                                                            item.uploader.clone(),
                                                        ));
                                                    }
                                                    CardClick::None => {}
                                                }
                                                ui.add_space(4.0);
                                            }
                                        });
                                        ui.add_space(8.0);
                                    }
                                }
                                ViewMode::List => {
                                    for item in &self.feed_items {
                                        if item.duration == 0
                                            && self.dur_requested.insert(item.url.clone())
                                        {
                                            let _ = self.dur_req_tx.send(item.url.clone());
                                        }
                                        let tex = self.thumbs.get_or_request(&item.url);
                                        let rel = fmt_published_display(item.published_at);
                                        let dur_badge = if item.duration > 0 {
                                            fmt_duration(Some(item.duration))
                                        } else if item.is_short {
                                            "SHORT".to_string()
                                        } else {
                                            String::new()
                                        };
                                        let frac = progress_fraction(
                                            item.watched,
                                            item.progress_seconds,
                                            item.duration,
                                        );
                                        match render_list_row(
                                            ui,
                                            tex,
                                            &item.title,
                                            &item.uploader,
                                            &rel,
                                            &dur_badge,
                                            frac,
                                            |ui| {
                                                if ui.small_button("▶ Quick Play").clicked() {
                                                    to_quick_play = Some((
                                                        item.url.clone(),
                                                        item.title.clone(),
                                                        item.uploader.clone(),
                                                    ));
                                                }
                                                if ui.small_button("+ Queue").clicked() {
                                                    to_enqueue = Some(QueueEntry {
                                                        url: item.url.clone(),
                                                        title: item.title.clone(),
                                                        uploader: item.uploader.clone(),
                                                    });
                                                }
                                                let w_lbl = if item.watched {
                                                    "Watched ✓"
                                                } else {
                                                    "Mark Watched"
                                                };
                                                if ui.small_button(w_lbl).clicked() {
                                                    toggle_watch =
                                                        Some((item.url.clone(), !item.watched));
                                                }
                                                if let Some(pid) = active_pl {
                                                    if ui.small_button("+ Playlist").clicked() {
                                                        to_add_pl = Some((
                                                            pid,
                                                            item.url.clone(),
                                                            item.title.clone(),
                                                            item.uploader.clone(),
                                                        ));
                                                    }
                                                }
                                            },
                                        ) {
                                            CardClick::OpenVideo => {
                                                to_open =
                                                    Some((item.url.clone(), item.title.clone()));
                                            }
                                            CardClick::OpenChannel => {
                                                to_open_ch = Some((
                                                    item.channel_url.clone(),
                                                    item.uploader.clone(),
                                                ));
                                            }
                                            CardClick::None => {}
                                        }
                                    }
                                }
                            });
                        }

                        if let Some((u, w)) = toggle_watch {
                            let _ = self.db.set_feed_watched(&u, w);
                            if w {
                                self.watched_urls.insert(u.clone());
                            } else {
                                self.watched_urls.remove(&u);
                            }
                            self.feed_items = self
                                .db
                                .list_feed(
                                    self.hide_watched,
                                    self.settings.hide_shorts,
                                    self.selected_group.as_deref(),
                                )
                                .unwrap_or_default();
                        }
                        if let Some(entry) = to_enqueue {
                            self.status = format!("Queued: {}", entry.title);
                            self.queue.push_back(entry);
                        }
                        if let Some((pid, url, title, up)) = to_add_pl {
                            let _ = self.db.add_to_playlist(pid, &url, &title, &up);
                            self.playlist_items =
                                self.db.list_playlist_items(pid).unwrap_or_default();
                            self.status = format!("Added \"{title}\" to active playlist.");
                        }
                        if let Some((u, n)) = to_open_ch {
                            self.open_channel_page(u, &n);
                        } else if let Some((u, t, up)) = to_quick_play {
                            self.quick_play(u, t, up);
                        } else if let Some((u, t)) = to_open {
                            self.open_video_detail(u, &t);
                        }
                    }
                    Tab::Trending => {
                        ui.horizontal(|ui| {
                            if ui
                                .add_enabled(
                                    !self.busy,
                                    egui::Button::new(
                                        egui::RichText::new("Refresh Trending")
                                            .color(egui::Color32::WHITE),
                                    )
                                    .fill(NEWPIPE_RED),
                                )
                                .clicked()
                            {
                                self.start_load_trending();
                            }
                        });
                        ui.add_space(10.0);
                        let mut to_open = None;
                        let mut to_open_ch = None;
                        let hide_shorts = self.settings.hide_shorts;
                        let filtered_trending: Vec<&SearchItem> = self
                            .trending_results
                            .iter()
                            .filter(|item| {
                                !(hide_shorts
                                    && (item.is_short || item.url.contains("/shorts/")))
                            })
                            .collect();
                        let avail_w = ui.available_width();
                        egui::ScrollArea::vertical().show(ui, |ui| match self.view_mode {
                            ViewMode::Grid => {
                                let cols = ((avail_w / 265.0).floor() as usize).max(1);
                                let card_w =
                                    (avail_w - (cols as f32 - 1.0) * 12.0 - 18.0) / cols as f32;
                                for chunk in filtered_trending.chunks(cols) {
                                    ui.horizontal_top(|ui| {
                                        for item in chunk {
                                            let tex = self.thumbs.get_or_request(&item.url);
                                            let dur = fmt_duration(item.duration);
                                            let up = item.uploader_name.as_deref().unwrap_or("");
                                            match render_grid_card(
                                                ui, card_w, tex, &item.name, up, "", &dur, 0.0,
                                                |_ui| {},
                                            ) {
                                                CardClick::OpenVideo => {
                                                    to_open =
                                                        Some((item.url.clone(), item.name.clone()));
                                                }
                                                CardClick::OpenChannel => {
                                                    if let Some(cu) = &item.uploader_url {
                                                        to_open_ch =
                                                            Some((cu.clone(), up.to_string()));
                                                    }
                                                }
                                                CardClick::None => {}
                                            }
                                            ui.add_space(4.0);
                                        }
                                    });
                                    ui.add_space(8.0);
                                }
                            }
                            ViewMode::List => {
                                for item in &filtered_trending {
                                    let tex = self.thumbs.get_or_request(&item.url);
                                    let dur = fmt_duration(item.duration);
                                    let up = item.uploader_name.as_deref().unwrap_or("");
                                    match render_list_row(
                                        ui, tex, &item.name, up, "", &dur, 0.0, |_ui| {},
                                    ) {
                                        CardClick::OpenVideo => {
                                            to_open = Some((item.url.clone(), item.name.clone()));
                                        }
                                        CardClick::OpenChannel => {
                                            if let Some(cu) = &item.uploader_url {
                                                to_open_ch = Some((cu.clone(), up.to_string()));
                                            }
                                        }
                                        CardClick::None => {}
                                    }
                                }
                            }
                        });
                        if let Some((u, n)) = to_open_ch {
                            self.open_channel_page(u, &n);
                        } else if let Some((u, t)) = to_open {
                            self.open_video_detail(u, &t);
                        }
                    }
                    Tab::Subscriptions => {
                        ui.horizontal(|ui| {
                            ui.label("Channel URL:");
                            ui.text_edit_singleline(&mut self.add_channel_url);
                            if ui
                                .add_enabled(
                                    !self.busy,
                                    egui::Button::new(
                                        egui::RichText::new("Subscribe")
                                            .color(egui::Color32::WHITE),
                                    )
                                    .fill(NEWPIPE_RED),
                                )
                                .clicked()
                            {
                                let u = self.add_channel_url.clone();
                                self.add_channel_url.clear();
                                self.start_subscribe(u);
                            }
                        });
                        ui.horizontal(|ui| {
                            ui.label("NewPipe JSON:");
                            ui.text_edit_singleline(&mut self.import_path);
                            if ui.button("Browse…").clicked() {
                                if let Some(picked) = file_dialog::pick_json_file() {
                                    self.import_path = picked;
                                }
                            }
                            if ui.button("Import").clicked() {
                                match newpipe_import::import_newpipe_json(
                                    &self.import_path,
                                    &self.db,
                                ) {
                                    Ok(n) => {
                                        self.reload_all();
                                        self.status = format!("Imported {n} subscriptions.");
                                    }
                                    Err(e) => self.status = format!("Import failed: {e}"),
                                }
                            }
                            if ui.button("Export").clicked() {
                                match newpipe_import::export_newpipe_json(
                                    &self.import_path,
                                    &self.db,
                                ) {
                                    Ok(n) => self.status = format!("Exported {n} subscriptions."),
                                    Err(e) => self.status = format!("Export failed: {e}"),
                                }
                            }
                        });
                        ui.horizontal(|ui| {
                            ui.add(
                                egui::TextEdit::singleline(&mut self.sub_filter)
                                    .hint_text("Filter channels...")
                                    .desired_width(200.0),
                            );
                            ui.separator();
                            ui.label("Assign Group:");
                            ui.add(
                                egui::TextEdit::singleline(&mut self.group_edit_input)
                                    .hint_text("e.g. Tech, Gaming")
                                    .desired_width(150.0),
                            );
                        });
                        ui.add_space(8.0);
                        let mut to_remove = None;
                        let mut to_open_ch = None;
                        let mut to_set_group = None;
                        let filter_lc = self.sub_filter.to_lowercase();
                        let assign_val = self.group_edit_input.clone();
                        egui::ScrollArea::vertical().show(ui, |ui| {
                            for sub in &self.subscriptions {
                                if !filter_lc.is_empty()
                                    && !sub.name.to_lowercase().contains(&filter_lc)
                                {
                                    continue;
                                }
                                let avail_w = ui.available_width();
                                egui::Frame::none()
                                    .fill(NP_CARD)
                                    .rounding(egui::Rounding::same(5.0))
                                    .inner_margin(egui::Margin::symmetric(12.0, 7.0))
                                    .show(ui, |ui| {
                                        ui.set_width((avail_w - 24.0).max(200.0));
                                        ui.horizontal(|ui| {
                                            let name_resp = ui
                                                .add(
                                                    egui::Label::new(
                                                        egui::RichText::new(&sub.name)
                                                            .color(egui::Color32::WHITE)
                                                            .strong(),
                                                    )
                                                    .sense(egui::Sense::click()),
                                                )
                                                .on_hover_text("Open channel page")
                                                .on_hover_cursor(egui::CursorIcon::PointingHand);
                                            if name_resp.clicked() {
                                                to_open_ch =
                                                    Some((sub.url.clone(), sub.name.clone()));
                                            }
                                            if let Some(g) = &sub.group_name {
                                                ui.label(
                                                    egui::RichText::new(format!("[{g}]"))
                                                        .color(NEWPIPE_RED)
                                                        .size(11.5),
                                                );
                                            }
                                            ui.with_layout(
                                                egui::Layout::right_to_left(egui::Align::Center),
                                                |ui| {
                                                    if ui.small_button("Unsubscribe").clicked() {
                                                        to_remove = Some(sub.url.clone());
                                                    }
                                                    if ui
                                                        .small_button("Set Group")
                                                        .on_hover_text(
                                                            "Assigns the group typed above (leave blank to clear)",
                                                        )
                                                        .clicked()
                                                    {
                                                        to_set_group = Some((
                                                            sub.url.clone(),
                                                            assign_val.clone(),
                                                        ));
                                                    }
                                                    if ui
                                                        .add(
                                                            egui::Button::new(
                                                                egui::RichText::new("Open Channel")
                                                                    .color(egui::Color32::WHITE)
                                                                    .size(11.5),
                                                            )
                                                            .fill(NEWPIPE_RED),
                                                        )
                                                        .clicked()
                                                    {
                                                        to_open_ch = Some((
                                                            sub.url.clone(),
                                                            sub.name.clone(),
                                                        ));
                                                    }
                                                },
                                            );
                                        });
                                    });
                                ui.add_space(3.0);
                            }
                        });
                        if let Some(u) = to_remove {
                            let _ = self.db.delete_subscription(&u);
                            self.reload_all();
                        }
                        if let Some((u, g)) = to_set_group {
                            let _ = self.db.set_subscription_group(&u, Some(&g));
                            self.reload_all();
                        }
                        if let Some((u, n)) = to_open_ch {
                            self.open_channel_page(u, &n);
                        }
                    }
                    Tab::Search => {
                        ui.horizontal(|ui| {
                            ui.label("Filter:");
                            for f in [
                                SearchFilter::All,
                                SearchFilter::Videos,
                                SearchFilter::Channels,
                                SearchFilter::Playlists,
                            ] {
                                if ui
                                    .selectable_value(&mut self.search_filter, f, f.label())
                                    .clicked()
                                    && !self.search_query.trim().is_empty()
                                    && !self.busy
                                {
                                    let q = self.search_query.clone();
                                    self.start_search(q);
                                }
                            }
                        });
                        ui.add_space(8.0);

                        let mut to_open = None;
                        let mut to_open_ch = None;
                        let mut to_quick_play = None;
                        let mut to_sub = None;
                        let mut to_add_pl = None;
                        let active_pl = self.selected_playlist;

                        if self.search_results.is_empty() {
                            ui.label(
                                egui::RichText::new(
                                    "Type a query in the red search bar above and press Enter.",
                                )
                                .color(NP_TEXT_MUTED),
                            );
                        } else {
                            let hide_shorts = self.settings.hide_shorts;
                            let filtered_search: Vec<&SearchItem> = self
                                .search_results
                                .iter()
                                .filter(|item| {
                                    !(hide_shorts
                                        && (item.is_short || item.url.contains("/shorts/")))
                                })
                                .collect();
                            let avail_w = ui.available_width();
                            egui::ScrollArea::vertical().show(ui, |ui| match self.view_mode {
                                ViewMode::Grid => {
                                    let cols = ((avail_w / 265.0).floor() as usize).max(1);
                                    let card_w =
                                        (avail_w - (cols as f32 - 1.0) * 12.0 - 18.0) / cols as f32;
                                    for chunk in filtered_search.chunks(cols) {
                                        ui.horizontal_top(|ui| {
                                            for item in chunk {
                                                let is_ch =
                                                    item.item_type.as_deref() == Some("channel");
                                                let is_pl =
                                                    item.item_type.as_deref() == Some("playlist");
                                                let tex = self.thumbs.get_or_request(&item.url);
                                                let dur = if is_ch {
                                                    "CHANNEL".to_string()
                                                } else if is_pl {
                                                    "PLAYLIST".to_string()
                                                } else {
                                                    fmt_duration(item.duration)
                                                };
                                                let uploader =
                                                    item.uploader_name.as_deref().unwrap_or("");
                                                match render_grid_card(
                                                    ui,
                                                    card_w,
                                                    tex,
                                                    &item.name,
                                                    uploader,
                                                    "",
                                                    &dur,
                                                    0.0,
                                                    |ui| {
                                                        if !is_ch
                                                            && !is_pl
                                                            && ui
                                                                .small_button("▶")
                                                                .on_hover_text("Quick play")
                                                                .clicked()
                                                        {
                                                            to_quick_play = Some((
                                                                item.url.clone(),
                                                                item.name.clone(),
                                                                uploader.to_string(),
                                                            ));
                                                        }
                                                        if let Some(up_url) = &item.uploader_url {
                                                            if ui.small_button("+ Sub").clicked() {
                                                                to_sub = Some(up_url.clone());
                                                            }
                                                        }
                                                        if !is_ch && !is_pl {
                                                            if let Some(pid) = active_pl {
                                                                if ui.small_button("+").clicked() {
                                                                    to_add_pl = Some((
                                                                        pid,
                                                                        item.url.clone(),
                                                                        item.name.clone(),
                                                                        uploader.to_string(),
                                                                    ));
                                                                }
                                                            }
                                                        }
                                                    },
                                                ) {
                                                    CardClick::OpenVideo => {
                                                        if is_ch {
                                                            to_open_ch = Some((
                                                                item.url.clone(),
                                                                item.name.clone(),
                                                            ));
                                                        } else if is_pl {
                                                            ctx.open_url(egui::OpenUrl::new_tab(
                                                                &item.url,
                                                            ));
                                                        } else {
                                                            to_open = Some((
                                                                item.url.clone(),
                                                                item.name.clone(),
                                                            ));
                                                        }
                                                    }
                                                    CardClick::OpenChannel => {
                                                        if let Some(cu) = &item.uploader_url {
                                                            to_open_ch = Some((
                                                                cu.clone(),
                                                                uploader.to_string(),
                                                            ));
                                                        }
                                                    }
                                                    CardClick::None => {}
                                                }
                                                ui.add_space(4.0);
                                            }
                                        });
                                        ui.add_space(8.0);
                                    }
                                }
                                ViewMode::List => {
                                    for item in &filtered_search {
                                        let is_ch = item.item_type.as_deref() == Some("channel");
                                        let is_pl = item.item_type.as_deref() == Some("playlist");
                                        let tex = self.thumbs.get_or_request(&item.url);
                                        let dur = if is_ch {
                                            "CHANNEL".to_string()
                                        } else if is_pl {
                                            "PLAYLIST".to_string()
                                        } else {
                                            fmt_duration(item.duration)
                                        };
                                        let uploader = item.uploader_name.as_deref().unwrap_or("");
                                        match render_list_row(
                                            ui,
                                            tex,
                                            &item.name,
                                            uploader,
                                            "",
                                            &dur,
                                            0.0,
                                            |ui| {
                                                if !is_ch
                                                    && !is_pl
                                                    && ui.small_button("▶ Quick Play").clicked()
                                                {
                                                    to_quick_play = Some((
                                                        item.url.clone(),
                                                        item.name.clone(),
                                                        uploader.to_string(),
                                                    ));
                                                }
                                                if let Some(up_url) = &item.uploader_url {
                                                    if ui.small_button("+ Subscribe").clicked() {
                                                        to_sub = Some(up_url.clone());
                                                    }
                                                }
                                                if !is_ch && !is_pl {
                                                    if let Some(pid) = active_pl {
                                                        if ui.small_button("+ Playlist").clicked() {
                                                            to_add_pl = Some((
                                                                pid,
                                                                item.url.clone(),
                                                                item.name.clone(),
                                                                uploader.to_string(),
                                                            ));
                                                        }
                                                    }
                                                }
                                            },
                                        ) {
                                            CardClick::OpenVideo => {
                                                if is_ch {
                                                    to_open_ch = Some((
                                                        item.url.clone(),
                                                        item.name.clone(),
                                                    ));
                                                } else {
                                                    to_open =
                                                        Some((item.url.clone(), item.name.clone()));
                                                }
                                            }
                                            CardClick::OpenChannel => {
                                                if let Some(cu) = &item.uploader_url {
                                                    to_open_ch =
                                                        Some((cu.clone(), uploader.to_string()));
                                                }
                                            }
                                            CardClick::None => {}
                                        }
                                    }
                                }
                            });
                        }
                        if let Some(u) = to_sub {
                            self.start_subscribe(u);
                        }
                        if let Some((pid, url, title, up)) = to_add_pl {
                            let _ = self.db.add_to_playlist(pid, &url, &title, &up);
                            self.playlist_items =
                                self.db.list_playlist_items(pid).unwrap_or_default();
                            self.status = format!("Added \"{title}\" to active playlist.");
                        }
                        if let Some((u, n)) = to_open_ch {
                            self.open_channel_page(u, &n);
                        } else if let Some((u, t, up)) = to_quick_play {
                            self.quick_play(u, t, up);
                        } else if let Some((u, t)) = to_open {
                            self.open_video_detail(u, &t);
                        }
                    }
                    Tab::Queue => {
                        ui.horizontal(|ui| {
                            if ui
                                .add_enabled(
                                    !self.queue.is_empty() && !self.busy,
                                    egui::Button::new(
                                        egui::RichText::new("▶ Play Next")
                                            .color(egui::Color32::WHITE),
                                    )
                                    .fill(NEWPIPE_RED),
                                )
                                .clicked()
                            {
                                if let Some(next) = self.queue.pop_front() {
                                    self.open_video_detail(next.url, &next.title);
                                    return;
                                }
                            }
                            if ui.button("Clear Queue").clicked() {
                                self.queue.clear();
                            }
                        });
                        ui.add_space(8.0);
                        let mut remove_idx = None;
                        let mut open_idx = None;
                        let snapshot: Vec<QueueEntry> = self.queue.iter().cloned().collect();
                        egui::ScrollArea::vertical().show(ui, |ui| {
                            if snapshot.is_empty() {
                                ui.label(
                                    egui::RichText::new(
                                        "Queue is empty. Click '+Q' on any feed card or '+ Queue' on a video page.",
                                    )
                                    .color(NP_TEXT_MUTED),
                                );
                            }
                            for (idx, item) in snapshot.iter().enumerate() {
                                let tex = self.thumbs.get_or_request(&item.url);
                                if render_list_row(
                                    ui,
                                    tex,
                                    &item.title,
                                    &item.uploader,
                                    "",
                                    "",
                                    0.0,
                                    |ui| {
                                        if ui.small_button("Remove").clicked() {
                                            remove_idx = Some(idx);
                                        }
                                    },
                                ) == CardClick::OpenVideo
                                {
                                    open_idx = Some(idx);
                                }
                            }
                        });
                        if let Some(i) = remove_idx {
                            self.queue.remove(i);
                        } else if let Some(i) = open_idx {
                            if let Some(item) = self.queue.remove(i) {
                                self.open_video_detail(item.url, &item.title);
                            }
                        }
                    }
                    Tab::Playlists => {
                        ui.horizontal(|ui| {
                            ui.label("New playlist:");
                            ui.text_edit_singleline(&mut self.new_playlist_name);
                            if ui
                                .add(
                                    egui::Button::new(
                                        egui::RichText::new("Create").color(egui::Color32::WHITE),
                                    )
                                    .fill(NEWPIPE_RED),
                                )
                                .clicked()
                                && !self.new_playlist_name.trim().is_empty()
                            {
                                let _ = self.db.create_playlist(&self.new_playlist_name);
                                self.new_playlist_name.clear();
                                self.playlists = self.db.list_playlists().unwrap_or_default();
                            }
                        });
                        ui.add_space(6.0);
                        let mut select_pid = None;
                        let mut del_pid = None;
                        ui.horizontal(|ui| {
                            for pl in &self.playlists {
                                let selected = self.selected_playlist == Some(pl.id);
                                if ui.selectable_label(selected, &pl.name).clicked() {
                                    select_pid = Some(pl.id);
                                }
                                if ui.small_button("x").clicked() {
                                    del_pid = Some(pl.id);
                                }
                            }
                        });
                        if let Some(pid) = select_pid {
                            self.selected_playlist = Some(pid);
                            self.playlist_items =
                                self.db.list_playlist_items(pid).unwrap_or_default();
                        }
                        if let Some(pid) = del_pid {
                            let _ = self.db.delete_playlist(pid);
                            if self.selected_playlist == Some(pid) {
                                self.selected_playlist = None;
                                self.playlist_items.clear();
                            }
                            self.playlists = self.db.list_playlists().unwrap_or_default();
                        }
                        ui.add_space(8.0);
                        let mut to_open = None;
                        let mut to_remove = None;
                        let mut play_all = false;
                        let mut queue_all = false;
                        if let Some(pid) = self.selected_playlist {
                            if !self.playlist_items.is_empty() {
                                ui.horizontal(|ui| {
                                    if ui
                                        .add_enabled(
                                            !self.busy,
                                            egui::Button::new(
                                                egui::RichText::new("▶ Play All")
                                                    .color(egui::Color32::WHITE)
                                                    .strong(),
                                            )
                                            .fill(NEWPIPE_RED),
                                        )
                                        .clicked()
                                    {
                                        play_all = true;
                                    }
                                    if ui
                                        .button("Queue All")
                                        .on_hover_text("Append all playlist videos to the end of the Queue")
                                        .clicked()
                                    {
                                        queue_all = true;
                                    }
                                    ui.label(
                                        egui::RichText::new(format!(
                                            "{} videos",
                                            self.playlist_items.len()
                                        ))
                                        .color(NP_TEXT_MUTED)
                                        .size(12.0),
                                    );
                                });
                                ui.add_space(6.0);
                            }
                            egui::ScrollArea::vertical().show(ui, |ui| {
                                for item in &self.playlist_items {
                                    let tex = self.thumbs.get_or_request(&item.stream_url);
                                    if render_list_row(
                                        ui,
                                        tex,
                                        &item.title,
                                        &item.uploader,
                                        "",
                                        "",
                                        0.0,
                                        |ui| {
                                            if ui.small_button("Remove").clicked() {
                                                to_remove = Some((pid, item.stream_url.clone()));
                                            }
                                        },
                                    ) == CardClick::OpenVideo
                                    {
                                        to_open =
                                            Some((item.stream_url.clone(), item.title.clone()));
                                    }
                                }
                            });
                        } else {
                            ui.label(
                                egui::RichText::new(
                                    "Select or create a playlist here to enable '+' buttons in Feed and Search.",
                                )
                                .color(NP_TEXT_MUTED),
                            );
                        }
                        if queue_all {
                            let count = self.playlist_items.len();
                            for item in &self.playlist_items {
                                self.queue.push_back(QueueEntry {
                                    url: item.stream_url.clone(),
                                    title: item.title.clone(),
                                    uploader: item.uploader.clone(),
                                });
                            }
                            self.status = if self.settings.autoplay_queue {
                                format!("Added {count} videos to queue.")
                            } else {
                                format!("Added {count} videos to queue. Enable Auto-play next in Settings for continuous playback.")
                            };
                        } else if play_all {
                            let items = self.playlist_items.clone();
                            if let Some((first, rest)) = items.split_first() {
                                // Prepend remaining playlist items in order without wiping existing queue entries
                                for r in rest.iter().rev() {
                                    self.queue.push_front(QueueEntry {
                                        url: r.stream_url.clone(),
                                        title: r.title.clone(),
                                        uploader: r.uploader.clone(),
                                    });
                                }
                                self.autoplay_next = true;
                                self.open_video_detail(first.stream_url.clone(), &first.title);
                                if !self.settings.autoplay_queue {
                                    self.status = format!(
                                        "Loading \"{}\"... (Enable Auto-play next from Queue in Settings for continuous playback.)",
                                        first.title
                                    );
                                }
                            }
                        } else if let Some((u, t)) = to_open {
                            self.open_video_detail(u, &t);
                        }
                        if let Some((pid, u)) = to_remove {
                            let _ = self.db.remove_from_playlist(pid, &u);
                            self.playlist_items =
                                self.db.list_playlist_items(pid).unwrap_or_default();
                        }
                    }
                    Tab::History => {
                        if ui.button("Clear History").clicked() {
                            let _ = self.db.clear_history();
                            self.history_items.clear();
                            self.watched_urls = self.db.list_watched_urls().unwrap_or_default();
                        }
                        ui.add_space(8.0);
                        let mut to_open = None;
                        egui::ScrollArea::vertical().show(ui, |ui| {
                            for item in &self.history_items {
                                let tex = self.thumbs.get_or_request(&item.stream_url);
                                let rel = fmt_published_display(item.watched_at);
                                let meta = if rel.is_empty() {
                                    String::new()
                                } else {
                                    format!("watched {rel}")
                                };
                                if render_list_row(
                                    ui,
                                    tex,
                                    &item.title,
                                    &item.uploader,
                                    &meta,
                                    "",
                                    1.0,
                                    |_ui| {},
                                ) == CardClick::OpenVideo
                                {
                                    to_open = Some((item.stream_url.clone(), item.title.clone()));
                                }
                            }
                        });
                        if let Some((u, t)) = to_open {
                            self.open_video_detail(u, &t);
                        }
                    }
                    Tab::Settings => {
                        ui.heading("RustPipe Settings");
                        ui.add_space(10.0);
                        let mut changed = false;

                        if ui
                            .checkbox(
                                &mut self.settings.auto_refresh_subs,
                                "Auto-refresh subscriptions (on startup & periodically)",
                            )
                            .changed()
                        {
                            changed = true;
                        }
                        if self.settings.auto_refresh_subs {
                            ui.indent("auto_refresh_interval_indent", |ui| {
                                ui.horizontal(|ui| {
                                    ui.label("Refresh interval:");
                                    let preset_label = match self.settings.auto_refresh_interval_mins {
                                        0 => "Startup only".to_string(),
                                        15 => "Every 15 min".to_string(),
                                        30 => "Every 30 min".to_string(),
                                        60 => "Every 1 hour".to_string(),
                                        120 => "Every 2 hours".to_string(),
                                        240 => "Every 4 hours".to_string(),
                                        360 => "Every 6 hours".to_string(),
                                        720 => "Every 12 hours".to_string(),
                                        1440 => "Every 24 hours".to_string(),
                                        m => format!("Custom ({m} min)"),
                                    };
                                    egui::ComboBox::from_id_salt("refresh_interval_combo")
                                        .selected_text(preset_label)
                                        .show_ui(ui, |ui| {
                                            for (mins, lbl) in [
                                                (0u32, "Startup only (0m)"),
                                                (15, "15 min"),
                                                (30, "30 min"),
                                                (60, "1 hour"),
                                                (120, "2 hours"),
                                                (240, "4 hours"),
                                                (360, "6 hours"),
                                                (720, "12 hours"),
                                                (1440, "24 hours"),
                                            ] {
                                                if ui
                                                    .selectable_value(
                                                        &mut self.settings.auto_refresh_interval_mins,
                                                        mins,
                                                        lbl,
                                                    )
                                                    .clicked()
                                                {
                                                    changed = true;
                                                }
                                            }
                                        });
                                    ui.label("Custom:");
                                    if ui
                                        .add(
                                            egui::DragValue::new(
                                                &mut self.settings.auto_refresh_interval_mins,
                                            )
                                            .range(0..=1440)
                                            .suffix(" min"),
                                        )
                                        .changed()
                                    {
                                        changed = true;
                                    }
                                    if self.settings.auto_refresh_interval_mins > 0 {
                                        let interval_secs =
                                            u64::from(self.settings.auto_refresh_interval_mins) * 60;
                                        let rem_secs = match self.last_feed_refresh {
                                            Some(t) => interval_secs
                                                .saturating_sub(t.elapsed().as_secs()),
                                            None => 0,
                                        };
                                        let rem_mins = (rem_secs + 59) / 60;
                                        ui.label(
                                            egui::RichText::new(format!(
                                                "Next refresh in {rem_mins}m"
                                            ))
                                            .color(NP_TEXT_MUTED)
                                            .size(12.0),
                                        );
                                    }
                                });
                            });
                        }
                        if ui
                            .checkbox(
                                &mut self.settings.hide_shorts,
                                "Hide YouTube Shorts (Feed, Channels, Search, Trending)",
                            )
                            .changed()
                        {
                            self.feed_items = self
                                .db
                                .list_feed(
                                    self.hide_watched,
                                    self.settings.hide_shorts,
                                    self.selected_group.as_deref(),
                                )
                                .unwrap_or_default();
                            changed = true;
                        }
                        if ui
                            .checkbox(
                                &mut self.settings.autoplay_queue,
                                "Autoplay next video from Queue when finished",
                            )
                            .changed()
                        {
                            changed = true;
                        }
                        if ui
                            .checkbox(
                                &mut self.settings.sponsorblock_enabled,
                                "Enable SponsorBlock auto-skip by default",
                            )
                            .changed()
                        {
                            self.sponsorblock_enabled = self.settings.sponsorblock_enabled;
                            changed = true;
                        }
                        if ui
                            .checkbox(
                                &mut self.settings.default_view_list,
                                "Start in List View (instead of Grid View)",
                            )
                            .changed()
                        {
                            self.view_mode = if self.settings.default_view_list {
                                ViewMode::List
                            } else {
                                ViewMode::Grid
                            };
                            changed = true;
                        }
                        ui.horizontal(|ui| {
                            if ui
                                .checkbox(
                                    &mut self.settings.check_updates_on_startup,
                                    "Check GitHub Releases for updates on startup",
                                )
                                .changed()
                            {
                                changed = true;
                            }
                            if ui
                                .add_enabled(
                                    !self.busy,
                                    egui::Button::new("Check for Updates Now"),
                                )
                                .clicked()
                            {
                                self.busy = true;
                                self.status = "Checking GitHub Releases for updates...".into();
                                let tx = self.tx.clone();
                                thread::spawn(move || {
                                    let info = updater::check_for_update();
                                    let _ = tx.send(BgResult::ManualUpdateCheck(info));
                                });
                            }
                        });

                        ui.add_space(8.0);
                        ui.horizontal(|ui| {
                            ui.label("Default quality:");
                            let mut q_pref = QualityPref::from_str(&self.settings.default_quality);
                            egui::ComboBox::from_id_salt("settings_quality_combo")
                                .selected_text(q_pref.label())
                                .show_ui(ui, |ui| {
                                    for q in [
                                        QualityPref::Best,
                                        QualityPref::Q1080p,
                                        QualityPref::Q720p,
                                        QualityPref::Q480p,
                                        QualityPref::AudioOnly,
                                    ] {
                                        if ui.selectable_value(&mut q_pref, q, q.label()).clicked()
                                        {
                                            self.settings.default_quality = q.label().to_string();
                                            self.quality = q;
                                            changed = true;
                                        }
                                    }
                                });
                        });

                        ui.add_space(6.0);
                        ui.horizontal(|ui| {
                            ui.label("Default volume:");
                            if ui
                                .add(
                                    egui::Slider::new(&mut self.settings.default_volume, 0.0..=100.0)
                                        .suffix("%"),
                                )
                                .changed()
                            {
                                self.player_volume = self.settings.default_volume;
                                changed = true;
                            }
                        });

                        if changed {
                            self.settings.save();
                            self.status = "Settings saved.".into();
                        }

                        ui.add_space(16.0);
                        ui.separator();
                        ui.add_space(8.0);
                        ui.label(
                            egui::RichText::new(format!(
                                "Data folder: {}",
                                paths::data_dir().display()
                            ))
                            .color(NP_TEXT_MUTED),
                        );
                        ui.label(
                            egui::RichText::new(format!(
                                "Downloads folder: {}",
                                download::downloads_dir().display()
                            ))
                            .color(NP_TEXT_MUTED),
                        );
                        ui.add_space(8.0);
                        ui.horizontal(|ui| {
                            if ui.button("Open Data Folder").clicked() {
                                let _ = std::process::Command::new("explorer")
                                    .arg(paths::data_dir())
                                    .spawn();
                            }
                            if ui.button("Open Downloads Folder").clicked() {
                                let _ = std::process::Command::new("explorer")
                                    .arg(download::downloads_dir())
                                    .spawn();
                            }
                            ui.separator();
                            if ui
                                .add(
                                    egui::Button::new(
                                        egui::RichText::new("Backup All Data")
                                            .color(egui::Color32::WHITE),
                                    )
                                    .fill(NEWPIPE_RED),
                                )
                                .clicked()
                            {
                                let dst = download::downloads_dir().join("rustpipe-backup.db");
                                match self.db.backup_to(&dst) {
                                    Ok(_) => {
                                        self.status =
                                            format!("Backup saved to {}", dst.display());
                                    }
                                    Err(e) => self.status = format!("Backup failed: {e}"),
                                }
                            }
                            if ui.button("Restore Backup…").clicked() {
                                if let Some(picked) = file_dialog::pick_db_file() {
                                    let dst = paths::db_path();
                                    let picked_path = std::path::Path::new(&picked);
                                    let same_file = std::fs::canonicalize(picked_path)
                                        .ok()
                                        .zip(std::fs::canonicalize(&dst).ok())
                                        .map(|(a, b)| a == b)
                                        .unwrap_or(picked_path == dst.as_path());
                                    if same_file {
                                        self.status =
                                            "Restore cancelled: selected file is already the active database."
                                                .into();
                                    } else if let Err(e) = Database::validate_backup(picked_path) {
                                        self.status = format!("Invalid backup file: {e}");
                                    } else {
                                        // Snapshot current live DB safely before replacing; abort if snapshot fails
                                        let rollback = dst.with_extension("db.rollback");
                                        let staged = dst.with_extension("db.restore_tmp");
                                        if let Err(e) = self.db.backup_to(&rollback) {
                                            self.status = format!(
                                                "Restore aborted (could not back up current DB): {e}"
                                            );
                                        } else {
                                            match std::fs::copy(&picked, &staged) {
                                                Ok(_) => {
                                                    let wal = dst.with_file_name("rustpipe.db-wal");
                                                    let shm = dst.with_file_name("rustpipe.db-shm");
                                                    self.db = Database::open(":memory:")
                                                        .expect("Failed to open temporary database");
                                                    let _ = std::fs::remove_file(&wal);
                                                    let _ = std::fs::remove_file(&shm);
                                                    if dst.exists() {
                                                        let _ = std::fs::remove_file(&dst);
                                                    }
                                                    let replace_res = std::fs::rename(&staged, &dst);
                                                    match replace_res.and_then(|_| {
                                                        Database::open(&dst.to_string_lossy())
                                                            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))
                                                    }) {
                                                        Ok(new_db) => {
                                                            let _ = std::fs::remove_file(&rollback);
                                                            self.db = new_db;
                                                            self.reload_all();
                                                            self.status =
                                                                "Backup restored successfully!".into();
                                                        }
                                                        Err(e) => {
                                                            let _ = std::fs::remove_file(&staged);
                                                            let _ = std::fs::copy(&rollback, &dst);
                                                            let _ = std::fs::remove_file(&rollback);
                                                            self.db = Database::open(&dst.to_string_lossy())
                                                                .expect("Failed to reopen database after rollback");
                                                            self.reload_all();
                                                            self.status = format!(
                                                                "Restore failed (rolled back): {e}"
                                                            );
                                                        }
                                                    }
                                                }
                                                Err(e) => {
                                                    let _ = std::fs::remove_file(&staged);
                                                    let _ = std::fs::remove_file(&rollback);
                                                    self.status =
                                                        format!("Restore staging failed: {e}");
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        });
                    }
                }
            });
    }
}

fn load_app_icon() -> Option<egui::IconData> {
    let bytes = include_bytes!("../assets/icon.png");
    let img = image::load_from_memory(bytes).ok()?.to_rgba8();
    let (w, h) = img.dimensions();
    Some(egui::IconData {
        rgba: img.into_raw(),
        width: w,
        height: h,
    })
}

fn main() -> eframe::Result<()> {
    let mut viewport = egui::ViewportBuilder::default().with_inner_size([1180.0, 760.0]);
    if let Some(icon) = load_app_icon() {
        viewport = viewport.with_icon(icon);
    }
    let options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    eframe::run_native(
        "RustPipe",
        options,
        Box::new(|cc| {
            apply_newpipe_theme(&cc.egui_ctx);
            Ok(Box::new(NewPipeApp::new(cc.egui_ctx.clone())))
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_stream(
        videos: Vec<extractor::StreamOption>,
        audios: Vec<extractor::AudioOption>,
    ) -> StreamResponse {
        StreamResponse {
            ok: true,
            title: Some("Test".into()),
            uploader: Some("Chan".into()),
            uploader_url: None,
            duration: Some(100),
            view_count: Some(10),
            like_count: Some(1),
            upload_date: None,
            description: None,
            video_streams: Some(videos),
            audio_streams: Some(audios),
            subtitles: None,
            chapters: None,
            related: None,
            error: None,
        }
    }

    #[test]
    fn audio_selection_prefers_playable_m4a_over_webm() {
        let s = mk_stream(
            vec![extractor::StreamOption {
                url: "https://example.com/v?mime=video%2Fmp4".into(),
                resolution: Some("1080p".into()),
                is_video_only: Some(true),
            }],
            vec![
                extractor::AudioOption {
                    url: "https://example.com/a251?mime=audio%2Fwebm".into(),
                    bitrate: Some(160),
                    track_name: None,
                    locale: None,
                    track_type: Some("ORIGINAL".into()),
                },
                extractor::AudioOption {
                    url: "https://example.com/a140?mime=audio%2Fmp4".into(),
                    bitrate: Some(128),
                    track_name: None,
                    locale: None,
                    track_type: Some("ORIGINAL".into()),
                },
            ],
        );
        let (v, a) = select_stream_urls_with_probe(s, QualityPref::Q1080p, None, false, |_| true).unwrap();
        assert!(v.contains("video%2Fmp4"));
        assert_eq!(a.as_deref(), Some("https://example.com/a140?mime=audio%2Fmp4"));
    }

    #[test]
    fn audio_selection_probes_past_first_five_candidates() {
        let mut audios = Vec::new();
        for i in 0..7 {
            audios.push(extractor::AudioOption {
                url: format!("https://example.com/a{i}?mime=audio%2Fmp4"),
                bitrate: Some(160 - i),
                track_name: None,
                locale: None,
                track_type: Some("ORIGINAL".into()),
            });
        }
        let s = mk_stream(
            vec![extractor::StreamOption {
                url: "https://example.com/v?mime=video%2Fmp4".into(),
                resolution: Some("1080p".into()),
                is_video_only: Some(true),
            }],
            audios,
        );
        let (_v, a) =
            select_stream_urls_with_probe(s, QualityPref::Best, None, false, |u| u.contains("a6") || u.contains("/v?"))
                .unwrap();
        assert_eq!(a.as_deref(), Some("https://example.com/a6?mime=audio%2Fmp4"));
    }

    #[test]
    fn falls_back_to_muxed_video_when_all_audio_streams_fail_probe() {
        let s = mk_stream(
            vec![
                extractor::StreamOption {
                    url: "https://example.com/vo1080?mime=video%2Fmp4".into(),
                    resolution: Some("1080p".into()),
                    is_video_only: Some(true),
                },
                extractor::StreamOption {
                    url: "https://example.com/muxed720?mime=video%2Fmp4".into(),
                    resolution: Some("720p".into()),
                    is_video_only: Some(false),
                },
            ],
            vec![extractor::AudioOption {
                url: "https://example.com/dead_audio?mime=audio%2Fmp4".into(),
                bitrate: Some(128),
                track_name: None,
                locale: None,
                track_type: Some("ORIGINAL".into()),
            }],
        );
        let (v, a) =
            select_stream_urls_with_probe(s, QualityPref::Best, None, false, |u| !u.contains("dead_audio"))
                .unwrap();
        assert_eq!(v, "https://example.com/muxed720?mime=video%2Fmp4");
        assert!(a.is_none());
    }

    #[test]
    fn no_audio_retry_prefers_muxed_even_above_quality_cap() {
        // No-audio retry (prefer_muxed=true): audio beats resolution, so a muxed
        // stream above the quality cap is still preferred over a silent video+audio split.
        let s = mk_stream(
            vec![
                extractor::StreamOption {
                    url: "https://example.com/vo1080?mime=video%2Fmp4".into(),
                    resolution: Some("1080p".into()),
                    is_video_only: Some(true),
                },
                extractor::StreamOption {
                    url: "https://example.com/muxed720?mime=video%2Fmp4".into(),
                    resolution: Some("720p".into()),
                    is_video_only: Some(false),
                },
            ],
            vec![extractor::AudioOption {
                url: "https://example.com/a140?mime=audio%2Fmp4".into(),
                bitrate: Some(128),
                track_name: None,
                locale: None,
                track_type: Some("ORIGINAL".into()),
            }],
        );
        let (v, a) =
            select_stream_urls_with_probe(s, QualityPref::Q480p, None, true, |_| true).unwrap();
        assert_eq!(v, "https://example.com/muxed720?mime=video%2Fmp4");
        assert!(a.is_none());
    }

    #[test]
    fn no_audio_retry_falls_through_when_no_muxed_streams_exist() {
        // DASH-only video: prefer_muxed has no muxed candidates to offer, so the
        // normal selection applies (video + best probed audio).
        let s = mk_stream(
            vec![extractor::StreamOption {
                url: "https://example.com/vo1080?mime=video%2Fmp4".into(),
                resolution: Some("1080p".into()),
                is_video_only: Some(true),
            }],
            vec![extractor::AudioOption {
                url: "https://example.com/a140?mime=audio%2Fmp4".into(),
                bitrate: Some(128),
                track_name: None,
                locale: None,
                track_type: Some("ORIGINAL".into()),
            }],
        );
        let (v, a) =
            select_stream_urls_with_probe(s, QualityPref::Best, None, true, |_| true).unwrap();
        assert_eq!(v, "https://example.com/vo1080?mime=video%2Fmp4");
        assert_eq!(a.as_deref(), Some("https://example.com/a140?mime=audio%2Fmp4"));
    }

    #[test]
    fn dash_only_video_falls_back_to_audio_when_probe_fails() {
        let s = mk_stream(
            vec![extractor::StreamOption {
                url: "https://example.com/vo1080?mime=video%2Fmp4".into(),
                resolution: Some("1080p".into()),
                is_video_only: Some(true),
            }],
            vec![extractor::AudioOption {
                url: "https://example.com/a140?mime=audio%2Fmp4".into(),
                bitrate: Some(128),
                track_name: None,
                locale: None,
                track_type: Some("ORIGINAL".into()),
            }],
        );
        let (v, a) = select_stream_urls_with_probe(s, QualityPref::Best, None, false, |_| false).unwrap();
        assert_eq!(v, "https://example.com/vo1080?mime=video%2Fmp4");
        assert_eq!(a.as_deref(), Some("https://example.com/a140?mime=audio%2Fmp4"));

        let no_audio = mk_stream(
            vec![extractor::StreamOption {
                url: "https://example.com/vo1080?mime=video%2Fmp4".into(),
                resolution: Some("1080p".into()),
                is_video_only: Some(true),
            }],
            vec![],
        );
        assert!(select_stream_urls_with_probe(no_audio, QualityPref::Best, None, false, |_| false).is_err());
    }

    #[test]
    fn fmt_published_display_includes_date_and_time() {
        let dt = fmt_local_datetime(1798821000);
        assert!(dt.contains(':'), "expected HH:MM in {dt}");
        let disp = fmt_published_display(1798821000);
        assert!(disp.contains(" • "), "expected combined date/time and relative age in {disp}");
    }
}
