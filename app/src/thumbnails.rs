use eframe::egui;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread;

pub fn extract_video_id(url: &str) -> Option<String> {
    if let Some(pos) = url.find("v=") {
        let rest = &url[pos + 2..];
        let id: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .collect();
        if id.len() == 11 {
            return Some(id);
        }
    }
    if let Some(pos) = url.find("youtu.be/") {
        let rest = &url[pos + 9..];
        let id: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .collect();
        if id.len() == 11 {
            return Some(id);
        }
    }
    None
}

struct LoadedThumb {
    video_id: String,
    size: [usize; 2],
    pixels: Vec<u8>,
}

pub struct ThumbnailCache {
    textures: HashMap<String, egui::TextureHandle>,
    in_flight: HashSet<String>,
    failed: HashSet<String>,
    req_tx: Sender<String>,
    res_rx: Receiver<LoadedThumb>,
}

impl ThumbnailCache {
    pub fn new() -> Self {
        let (req_tx, req_rx) = channel::<String>();
        let (res_tx, res_rx) = channel::<LoadedThumb>();
        let cache_dir = PathBuf::from("thumb_cache");
        let _ = fs::create_dir_all(&cache_dir);

        // Spawn 4 worker threads sharing the request queue via Arc<Mutex<Receiver>>
        let req_rx = std::sync::Arc::new(std::sync::Mutex::new(req_rx));
        for _ in 0..4 {
            let rx = req_rx.clone();
            let tx = res_tx.clone();
            let dir = cache_dir.clone();
            thread::spawn(move || loop {
                let video_id = {
                    let lock = match rx.lock() {
                        Ok(l) => l,
                        Err(_) => break,
                    };
                    match lock.recv() {
                        Ok(id) => id,
                        Err(_) => break,
                    }
                };

                let file_path = dir.join(format!("{video_id}.jpg"));
                let bytes = if let Ok(b) = fs::read(&file_path) {
                    Some(b)
                } else {
                    let url = format!("https://i.ytimg.com/vi/{video_id}/mqdefault.jpg");
                    match ureq::get(&url).call() {
                        Ok(resp) => {
                            let mut buf = Vec::new();
                            if resp.into_reader().read_to_end(&mut buf).is_ok() && !buf.is_empty() {
                                let _ = fs::write(&file_path, &buf);
                                Some(buf)
                            } else {
                                None
                            }
                        }
                        Err(_) => None,
                    }
                };

                if let Some(data) = bytes {
                    if let Ok(img) = image::load_from_memory(&data) {
                        let rgba = img.to_rgba8();
                        let size = [rgba.width() as usize, rgba.height() as usize];
                        let pixels = rgba.into_raw();
                        let _ = tx.send(LoadedThumb {
                            video_id,
                            size,
                            pixels,
                        });
                    }
                }
            });
        }

        Self {
            textures: HashMap::new(),
            in_flight: HashSet::new(),
            failed: HashSet::new(),
            req_tx,
            res_rx,
        }
    }

    pub fn poll(&mut self, ctx: &egui::Context) {
        let mut updated = false;
        while let Ok(loaded) = self.res_rx.try_recv() {
            let color_image = egui::ColorImage::from_rgba_unmultiplied(loaded.size, &loaded.pixels);
            let handle = ctx.load_texture(
                format!("thumb_{}", loaded.video_id),
                color_image,
                egui::TextureOptions::LINEAR,
            );
            self.in_flight.remove(&loaded.video_id);
            self.textures.insert(loaded.video_id, handle);
            updated = true;
        }
        if updated {
            ctx.request_repaint();
        }
    }

    pub fn get_or_request(&mut self, video_url: &str) -> Option<egui::TextureId> {
        let id = extract_video_id(video_url)?;
        if let Some(tex) = self.textures.get(&id) {
            return Some(tex.id());
        }
        if !self.in_flight.contains(&id) && !self.failed.contains(&id) {
            self.in_flight.insert(id.clone());
            let _ = self.req_tx.send(id);
        }
        None
    }
}
