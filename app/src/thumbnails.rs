use eframe::egui;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub fn extract_video_id(url: &str) -> Option<String> {
    for marker in ["?v=", "&v="] {
        if let Some(pos) = url.find(marker) {
            let rest = &url[pos + marker.len()..];
            let id: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                .collect();
            if id.len() == 11 {
                return Some(id);
            }
        }
    }
    for marker in ["youtu.be/", "/shorts/", "/live/", "/embed/"] {
        if let Some(pos) = url.find(marker) {
            let rest = &url[pos + marker.len()..];
            let id: String = rest
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                .collect();
            if id.len() == 11 {
                return Some(id);
            }
        }
    }
    None
}

enum ThumbOutcome {
    Loaded {
        video_id: String,
        size: [usize; 2],
        pixels: Vec<u8>,
    },
    Failed(String),
}

pub struct ThumbnailCache {
    textures: HashMap<String, egui::TextureHandle>,
    in_flight: HashSet<String>,
    failed: HashSet<String>,
    req_tx: Sender<String>,
    res_rx: Receiver<ThumbOutcome>,
}

impl ThumbnailCache {
    pub fn new() -> Self {
        let (req_tx, req_rx) = channel::<String>();
        let (res_tx, res_rx) = channel::<ThumbOutcome>();
        let cache_dir = crate::paths::thumb_cache_dir();
        let _ = fs::create_dir_all(&cache_dir);

        let agent = Arc::new(
            ureq::AgentBuilder::new()
                .timeout_connect(Duration::from_secs(8))
                .timeout_read(Duration::from_secs(10))
                .build(),
        );
        let req_rx = Arc::new(Mutex::new(req_rx));
        for _ in 0..4 {
            let rx = req_rx.clone();
            let tx = res_tx.clone();
            let dir = cache_dir.clone();
            let ag = agent.clone();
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
                let (bytes, from_network) = if let Ok(b) = fs::read(&file_path) {
                    (Some(b), false)
                } else {
                    let url = format!("https://i.ytimg.com/vi/{video_id}/mqdefault.jpg");
                    let fetched = match ag.get(&url).call() {
                        Ok(resp) => {
                            use std::io::Read;
                            let mut buf = Vec::new();
                            if resp.into_reader().take(2 * 1024 * 1024).read_to_end(&mut buf).is_ok()
                                && !buf.is_empty()
                            {
                                Some(buf)
                            } else {
                                None
                            }
                        }
                        Err(_) => None,
                    };
                    (fetched, true)
                };

                if let Some(data) = bytes {
                    if let Ok(img) = image::load_from_memory(&data) {
                        // Only persist validated images to disk cache so error pages never poison cache
                        if from_network {
                            let _ = fs::write(&file_path, &data);
                        }
                        let rgba = img.to_rgba8();
                        let size = [rgba.width() as usize, rgba.height() as usize];
                        let pixels = rgba.into_raw();
                        let _ = tx.send(ThumbOutcome::Loaded {
                            video_id,
                            size,
                            pixels,
                        });
                        continue;
                    } else if !from_network {
                        let _ = fs::remove_file(&file_path);
                    }
                }
                let _ = tx.send(ThumbOutcome::Failed(video_id));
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
        while let Ok(outcome) = self.res_rx.try_recv() {
            match outcome {
                ThumbOutcome::Loaded {
                    video_id,
                    size,
                    pixels,
                } => {
                    let color_image = egui::ColorImage::from_rgba_unmultiplied(size, &pixels);
                    let handle = ctx.load_texture(
                        format!("thumb_{video_id}"),
                        color_image,
                        egui::TextureOptions::LINEAR,
                    );
                    self.in_flight.remove(&video_id);
                    self.textures.insert(video_id, handle);
                    updated = true;
                }
                ThumbOutcome::Failed(video_id) => {
                    self.in_flight.remove(&video_id);
                    self.failed.insert(video_id);
                }
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_video_id_parses_youtube_formats() {
        assert_eq!(
            extract_video_id("https://www.youtube.com/watch?v=_lvztttSpS8"),
            Some("_lvztttSpS8".to_string())
        );
        assert_eq!(
            extract_video_id("https://youtu.be/BpPEoZW5IiY?t=12"),
            Some("BpPEoZW5IiY".to_string())
        );
        assert_eq!(extract_video_id("https://example.com/nope"), None);
    }
}
