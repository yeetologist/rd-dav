use crate::cache::{atomic_write_json, read_json};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CDN_TTL_SECS: u64 = 6 * 3600;
const HOST_COOLDOWN: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedHosts {
    updated_at: u64,
    hosts: Vec<RankedHost>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RankedHost {
    pub host: String,
    pub latency_ms: u64,
}

pub struct RdCdnPool {
    cache_path: PathBuf,
    ranked: Mutex<Vec<RankedHost>>,
    failed_until: Mutex<HashMap<String, Instant>>,
}

impl RdCdnPool {
    pub fn load(cache_dir: &Path) -> Self {
        let cache_path = cache_dir.join("cdn_hosts.json");
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let initial = read_json::<PersistedHosts>(&cache_path)
            .filter(|p| now.saturating_sub(p.updated_at) < CDN_TTL_SECS)
            .map(|p| p.hosts)
            .unwrap_or_default();
        Self {
            cache_path,
            ranked: Mutex::new(initial),
            failed_until: Mutex::new(HashMap::new()),
        }
    }

    pub fn record_host(&self, url: &str, latency_ms: u64) {
        let Some(host) = extract_rd_download_host(url) else {
            return;
        };
        let Ok(mut guard) = self.ranked.lock() else {
            return;
        };
        if let Some(existing) = guard.iter_mut().find(|h| h.host == host) {
            existing.latency_ms = (existing.latency_ms + latency_ms) / 2;
        } else {
            guard.push(RankedHost { host, latency_ms });
        }
        guard.sort_by_key(|h| h.latency_ms);
        guard.truncate(12);
        let snapshot = PersistedHosts {
            updated_at: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            hosts: guard.clone(),
        };
        let _ = atomic_write_json(&self.cache_path, &snapshot);
    }

    pub fn mark_failed(&self, url: &str) {
        if let Some(host) = extract_rd_download_host(url)
            && let Ok(mut guard) = self.failed_until.lock()
        {
            guard.insert(host, Instant::now() + HOST_COOLDOWN);
        }
    }

    pub fn candidate_urls(&self, original_url: &str) -> Vec<String> {
        let stripped = strip_rd_trailing_filename(original_url);
        let Some((orig_host, code)) = parse_rd_download_url(&stripped) else {
            return vec![original_url.to_string()];
        };

        let now = Instant::now();
        let failed = self.failed_until.lock().ok();
        let is_failed = |h: &str| {
            failed
                .as_ref()
                .and_then(|m| m.get(h))
                .is_some_and(|&until| until > now)
        };

        let mut hosts: Vec<String> = Vec::new();
        if let Ok(guard) = self.ranked.lock() {
            for rh in guard.iter() {
                if !is_failed(&rh.host) && !hosts.contains(&rh.host) {
                    hosts.push(rh.host.clone());
                }
            }
        }
        if !is_failed(&orig_host) && !hosts.contains(&orig_host) {
            hosts.insert(0, orig_host.clone());
        } else if !hosts.contains(&orig_host) {
            hosts.push(orig_host);
        }

        hosts
            .into_iter()
            .take(4)
            .map(|h| format!("https://{h}/d/{code}"))
            .collect()
    }

    pub async fn probe_host(&self, client: &Client, url: &str) {
        let stripped = strip_rd_trailing_filename(url);
        let start = Instant::now();
        if let Ok(resp) = client
            .head(&stripped)
            .timeout(Duration::from_secs(5))
            .send()
            .await
            && resp.status().is_success()
        {
            self.record_host(&stripped, start.elapsed().as_millis() as u64);
        }
    }

    pub fn ranked_hosts(&self) -> Vec<RankedHost> {
        self.ranked.lock().map(|g| g.clone()).unwrap_or_default()
    }
}

pub fn truncate_rd_link(url: &str) -> String {
    if let Some(pos) = url.find("real-debrid.com/d/") {
        let prefix_end = pos + "real-debrid.com/d/".len();
        let rest = &url[prefix_end..];
        let code_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let code = &rest[..code_end];
        if code.len() > 13 {
            return format!("{}{}", &url[..prefix_end], &code[..13]);
        }
    }
    url.to_string()
}

pub fn strip_rd_trailing_filename(url: &str) -> String {
    if let Some((host, code)) = parse_rd_download_url(url) {
        return format!("https://{host}/d/{code}");
    }
    url.to_string()
}

fn extract_rd_download_host(url: &str) -> Option<String> {
    parse_rd_download_url(url).map(|(h, _)| h)
}

fn parse_rd_download_url(url: &str) -> Option<(String, String)> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let (host, path) = rest.split_once('/')?;
    if !host.ends_with(".download.real-debrid.com") {
        return None;
    }
    let after_d = path.strip_prefix("d/")?;
    let code = after_d.split('/').next()?;
    if code.len() < 10 {
        return None;
    }
    Some((host.to_string(), code.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncates_16_char_rd_links_to_13_chars() {
        assert_eq!(
            truncate_rd_link("https://real-debrid.com/d/RGQ2ICYF4WOKW80F"),
            "https://real-debrid.com/d/RGQ2ICYF4WOKW"
        );
        assert_eq!(
            truncate_rd_link("https://real-debrid.com/d/RGQ2ICYF4WOKW"),
            "https://real-debrid.com/d/RGQ2ICYF4WOKW"
        );
    }

    #[test]
    fn strips_trailing_filename_on_rd_cdn_url() {
        assert_eq!(
            strip_rd_trailing_filename(
                "https://124-4.download.real-debrid.com/d/ABCDEFGHIJKLM/movie.mkv"
            ),
            "https://124-4.download.real-debrid.com/d/ABCDEFGHIJKLM"
        );
    }
}
