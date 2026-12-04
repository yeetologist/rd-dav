use crate::cache::{atomic_write_json, read_json};
use crate::rd_cdn::{RdCdnPool, truncate_rd_link};
use anyhow::{Result, bail};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, RwLock, broadcast};

const RD_API: &str = "https://api.real-debrid.com/rest/1.0";
const AD_API: &str = "https://api.alldebrid.com/v4.1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ProviderKind {
    RealDebrid,
    AllDebrid,
}

impl ProviderKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ProviderKind::RealDebrid => "realdebrid",
            ProviderKind::AllDebrid => "alldebrid",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderTorrentFile {
    pub path: String,
    pub bytes: u64,
    pub selected: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderTorrent {
    pub provider: ProviderKind,
    pub id: String,
    pub filename: String,
    pub bytes: u64,
    pub mtime: String,
    pub links: Vec<String>,
    pub files: Vec<ProviderTorrentFile>,
}

#[derive(Debug, Clone)]
pub struct ProviderDownload {
    pub filename: String,
    pub filesize: u64,
    pub link: String,
    pub download: String,
    pub mtime: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnrestrictedLink {
    pub filename: String,
    pub filesize: u64,
    pub download: String,
    pub cached_at_unix: u64,
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait DebridProvider: Send + Sync {
    fn kind(&self) -> ProviderKind;
    fn fetch_torrents(&self) -> BoxFuture<'_, Result<Vec<ProviderTorrent>>>;
    fn fetch_downloads(&self) -> BoxFuture<'_, Result<Vec<ProviderDownload>>>;
    fn unrestrict(&self, link: &str, force: bool) -> BoxFuture<'_, Result<UnrestrictedLink>>;
    fn delete_torrent(&self, id: &str) -> BoxFuture<'_, Result<()>>;
    fn candidate_urls(&self, download_url: &str) -> Vec<String> {
        vec![download_url.to_string()]
    }
    fn mark_cdn_failed(&self, _download_url: &str) {}
    fn record_cdn_ok(&self, _download_url: &str, _latency_ms: u64) {}
    fn link_cache_len(&self) -> usize {
        0
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn load_key_from_sources(
    env_var: &str,
    env_file_var: &str,
    cli_file: Option<&Path>,
    default_name: &str,
) -> Option<String> {
    if let Ok(val) = std::env::var(env_var) {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Some(p) = cli_file {
        candidates.push(p.to_path_buf());
    }
    if let Ok(ef) = std::env::var(env_file_var)
        && !ef.trim().is_empty()
    {
        candidates.push(PathBuf::from(ef.trim()));
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        candidates.push(dir.join(default_name));
        if let Some(parent) = dir.parent() {
            candidates.push(parent.join(default_name));
        }
    }
    for p in candidates {
        if p.exists()
            && let Ok(raw) = fs::read_to_string(&p)
        {
            for line in raw
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty() && !l.starts_with('#'))
            {
                for token in line.split(|c: char| !c.is_ascii_alphanumeric()) {
                    if token.len() >= 20 {
                        return Some(token.to_string());
                    }
                }
            }
        }
    }
    None
}

struct RateLimiter {
    last_req: Mutex<Instant>,
    min_gap: Duration,
    hold_until: Mutex<Option<Instant>>,
}

impl RateLimiter {
    fn new(min_gap: Duration) -> Self {
        Self {
            last_req: Mutex::new(Instant::now() - min_gap),
            min_gap,
            hold_until: Mutex::new(None),
        }
    }

    async fn wait(&self) {
        if let Some(until) = *self.hold_until.lock().await {
            let now = Instant::now();
            if until > now {
                tokio::time::sleep(until - now).await;
            }
        }
        let mut last = self.last_req.lock().await;
        let elapsed = last.elapsed();
        if elapsed < self.min_gap {
            tokio::time::sleep(self.min_gap - elapsed).await;
        }
        *last = Instant::now();
    }

    async fn backoff(&self, secs: u64) {
        let mut hold = self.hold_until.lock().await;
        let until = Instant::now() + Duration::from_secs(secs.clamp(1, 60));
        *hold = Some(until);
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RdTorrentSummary {
    id: String,
    filename: String,
    #[serde(default)]
    bytes: u64,
    #[serde(default)]
    status: String,
    #[serde(default)]
    added: String,
    #[serde(default)]
    links: Vec<String>,
    #[serde(default)]
    ended: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RdTorrentFileRaw {
    #[serde(default)]
    path: String,
    #[serde(default)]
    bytes: u64,
    #[serde(default)]
    selected: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RdTorrentInfoRaw {
    id: String,
    filename: String,
    #[serde(default)]
    bytes: u64,
    #[serde(default)]
    status: String,
    #[serde(default)]
    added: String,
    #[serde(default)]
    links: Vec<String>,
    #[serde(default)]
    ended: Option<String>,
    #[serde(default)]
    files: Vec<RdTorrentFileRaw>,
}

#[derive(Debug, Deserialize)]
struct RdDownloadRaw {
    #[serde(default)]
    filename: String,
    #[serde(default)]
    filesize: u64,
    #[serde(default)]
    link: String,
    #[serde(default)]
    download: String,
    #[serde(default)]
    generated: String,
}

#[derive(Debug, Deserialize)]
struct RdUnrestrictRaw {
    filename: Option<String>,
    filesize: Option<u64>,
    download: Option<String>,
    error: Option<String>,
}

pub struct RealDebridProvider {
    api_key: String,
    cache_dir: PathBuf,
    client: Client,
    limiter: RateLimiter,
    pub cdn: Arc<RdCdnPool>,
    info_cache: Mutex<HashMap<String, RdTorrentInfoRaw>>,
    link_cache: Arc<RwLock<HashMap<String, UnrestrictedLink>>>,
    in_flight: Mutex<HashMap<String, broadcast::Sender<Result<UnrestrictedLink, String>>>>,
    link_cache_dirty: Arc<std::sync::atomic::AtomicBool>,
}

impl RealDebridProvider {
    pub fn new(api_key: String, cache_dir: PathBuf, client: Client) -> Self {
        let link_cache_path = cache_dir.join("linkcache.json");
        let loaded: HashMap<String, UnrestrictedLink> =
            read_json(&link_cache_path).unwrap_or_default();
        let link_cache = Arc::new(RwLock::new(loaded));
        let dirty = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cdn = Arc::new(RdCdnPool::load(&cache_dir));

        let lc_clone = link_cache.clone();
        let dirty_clone = dirty.clone();
        let flush_path = link_cache_path.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(2));
            loop {
                tick.tick().await;
                if dirty_clone.swap(false, std::sync::atomic::Ordering::AcqRel) {
                    let snap = lc_clone.read().await.clone();
                    let _ = atomic_write_json(&flush_path, &snap);
                }
            }
        });

        Self {
            api_key,
            cache_dir,
            client,
            limiter: RateLimiter::new(Duration::from_millis(60)),
            cdn,
            info_cache: Mutex::new(HashMap::new()),
            link_cache,
            in_flight: Mutex::new(HashMap::new()),
            link_cache_dirty: dirty,
        }
    }

    pub async fn flush_link_cache(&self) {
        let snap = self.link_cache.read().await.clone();
        let _ = atomic_write_json(&self.cache_dir.join("linkcache.json"), &snap);
    }

    async fn get_with_retry(&self, url: &str) -> Result<reqwest::Response> {
        for attempt in 0..3 {
            self.limiter.wait().await;
            let resp = self
                .client
                .get(url)
                .bearer_auth(&self.api_key)
                .timeout(Duration::from_secs(20))
                .send()
                .await?;
            if resp.status().as_u16() == 429 {
                let retry_after = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(5);
                self.limiter.backoff(retry_after).await;
                if attempt < 2 {
                    continue;
                }
            }
            return Ok(resp);
        }
        bail!("RD GET rate-limited after retries: {url}")
    }

    async fn get_torrent_info(&self, t: &RdTorrentSummary) -> Result<RdTorrentInfoRaw> {
        {
            let guard = self.info_cache.lock().await;
            if let Some(c) = guard.get(&t.id)
                && c.links.len() == t.links.len()
                && c.status == t.status
            {
                return Ok(c.clone());
            }
        }
        let disk_path = self.cache_dir.join(format!("torrent_{}.json", t.id));
        if let Some(disk) = read_json::<RdTorrentInfoRaw>(&disk_path)
            && disk.links.len() == t.links.len()
            && disk.status == t.status
        {
            self.info_cache
                .lock()
                .await
                .insert(t.id.clone(), disk.clone());
            return Ok(disk);
        }
        let resp = self
            .get_with_retry(&format!("{RD_API}/torrents/info/{}", t.id))
            .await?;
        if !resp.status().is_success() {
            bail!("RD torrent info {} -> HTTP {}", t.id, resp.status());
        }
        let info: RdTorrentInfoRaw = resp.json().await?;
        self.info_cache
            .lock()
            .await
            .insert(t.id.clone(), info.clone());
        let _ = atomic_write_json(&disk_path, &info);
        Ok(info)
    }

    async fn unrestrict_direct(&self, canonical_link: &str) -> Result<UnrestrictedLink> {
        for attempt in 0..3 {
            self.limiter.wait().await;
            let resp = self
                .client
                .post(format!("{RD_API}/unrestrict/link"))
                .bearer_auth(&self.api_key)
                .form(&[("link", canonical_link)])
                .timeout(Duration::from_secs(25))
                .send()
                .await?;
            if resp.status().as_u16() == 429 {
                let retry_after = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(5);
                self.limiter.backoff(retry_after).await;
                if attempt < 2 {
                    continue;
                }
            }
            let status = resp.status();
            let raw: RdUnrestrictRaw = resp.json().await.unwrap_or(RdUnrestrictRaw {
                filename: None,
                filesize: None,
                download: None,
                error: None,
            });
            let Some(download) = raw.download else {
                bail!(
                    "RD unrestrict failed ({status}): {}",
                    raw.error.unwrap_or_else(|| "no download url".into())
                );
            };
            let entry = UnrestrictedLink {
                filename: raw.filename.unwrap_or_default(),
                filesize: raw.filesize.unwrap_or(0),
                download: download.clone(),
                cached_at_unix: unix_now(),
            };
            self.link_cache
                .write()
                .await
                .insert(canonical_link.to_string(), entry.clone());
            self.link_cache_dirty
                .store(true, std::sync::atomic::Ordering::Release);

            let cdn = self.cdn.clone();
            let client = self.client.clone();
            tokio::spawn(async move {
                cdn.probe_host(&client, &download).await;
            });
            return Ok(entry);
        }
        bail!("RD unrestrict rate-limited")
    }
}

impl DebridProvider for RealDebridProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::RealDebrid
    }

    fn fetch_torrents(&self) -> BoxFuture<'_, Result<Vec<ProviderTorrent>>> {
        Box::pin(async move {
            let mut summaries = Vec::new();
            for page in 1..=10 {
                let resp = self
                    .get_with_retry(&format!("{RD_API}/torrents?limit=100&page={page}"))
                    .await?;
                if resp.status().as_u16() == 204 {
                    break;
                }
                if !resp.status().is_success() {
                    bail!("RD /torrents page {page} -> HTTP {}", resp.status());
                }
                let batch: Vec<RdTorrentSummary> = resp.json().await?;
                let len = batch.len();
                if len == 0 {
                    break;
                }
                summaries.extend(batch);
                if len < 100 {
                    break;
                }
            }

            let mut out = Vec::new();
            for t in summaries
                .into_iter()
                .filter(|t| t.status == "downloaded" && !t.links.is_empty())
            {
                let Ok(info) = self.get_torrent_info(&t).await else {
                    continue;
                };
                let mtime = t
                    .ended
                    .filter(|s| !s.is_empty())
                    .or_else(|| (!t.added.is_empty()).then_some(t.added))
                    .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
                out.push(ProviderTorrent {
                    provider: ProviderKind::RealDebrid,
                    id: t.id,
                    filename: t.filename,
                    bytes: t.bytes,
                    mtime,
                    links: t.links.into_iter().map(|l| truncate_rd_link(&l)).collect(),
                    files: info
                        .files
                        .into_iter()
                        .map(|f| ProviderTorrentFile {
                            path: f.path,
                            bytes: f.bytes,
                            selected: f.selected == 1,
                        })
                        .collect(),
                });
            }
            Ok(out)
        })
    }

    fn fetch_downloads(&self) -> BoxFuture<'_, Result<Vec<ProviderDownload>>> {
        Box::pin(async move {
            let mut out = Vec::new();
            for page in 1..=2 {
                let resp = self
                    .get_with_retry(&format!("{RD_API}/downloads?limit=100&page={page}"))
                    .await?;
                if resp.status().as_u16() == 204 {
                    break;
                }
                if !resp.status().is_success() {
                    bail!("RD /downloads page {page} -> HTTP {}", resp.status());
                }
                let batch: Vec<RdDownloadRaw> = resp.json().await?;
                let len = batch.len();
                for d in batch {
                    if d.filename.is_empty() || d.download.is_empty() {
                        continue;
                    }
                    let link = if d.link.is_empty() {
                        d.download.clone()
                    } else {
                        truncate_rd_link(&d.link)
                    };
                    out.push(ProviderDownload {
                        filename: d.filename,
                        filesize: d.filesize,
                        link,
                        download: d.download,
                        mtime: d.generated,
                    });
                }
                if len < 100 {
                    break;
                }
            }
            Ok(out)
        })
    }

    fn unrestrict(&self, link: &str, force: bool) -> BoxFuture<'_, Result<UnrestrictedLink>> {
        let canonical = truncate_rd_link(link);
        Box::pin(async move {
            let now = unix_now();
            if !force {
                let guard = self.link_cache.read().await;
                if let Some(c) = guard.get(&canonical)
                    && now.saturating_sub(c.cached_at_unix) < 2 * 3600
                {
                    return Ok(c.clone());
                }
            }

            let mut rx_opt = None;
            {
                let mut flight = self.in_flight.lock().await;
                if !force && let Some(tx) = flight.get(&canonical) {
                    rx_opt = Some(tx.subscribe());
                } else {
                    let (tx, _) = broadcast::channel(4);
                    flight.insert(canonical.clone(), tx);
                }
            }

            if let Some(mut rx) = rx_opt {
                return match rx.recv().await {
                    Ok(Ok(u)) => Ok(u),
                    Ok(Err(e)) => bail!("{e}"),
                    Err(e) => bail!("coalesced unrestrict dropped: {e}"),
                };
            }

            let res = self.unrestrict_direct(&canonical).await;
            if let Some(tx) = self.in_flight.lock().await.remove(&canonical) {
                let _ = tx.send(res.as_ref().cloned().map_err(|e| e.to_string()));
            }
            res
        })
    }

    fn delete_torrent(&self, id: &str) -> BoxFuture<'_, Result<()>> {
        let id = id.to_string();
        Box::pin(async move {
            self.limiter.wait().await;
            let resp = self
                .client
                .delete(format!("{RD_API}/torrents/delete/{id}"))
                .bearer_auth(&self.api_key)
                .timeout(Duration::from_secs(20))
                .send()
                .await?;
            if !resp.status().is_success() && resp.status().as_u16() != 204 {
                bail!("RD delete torrent {id} -> HTTP {}", resp.status());
            }
            self.info_cache.lock().await.remove(&id);
            let _ = fs::remove_file(self.cache_dir.join(format!("torrent_{id}.json")));
            Ok(())
        })
    }

    fn candidate_urls(&self, download_url: &str) -> Vec<String> {
        self.cdn.candidate_urls(download_url)
    }

    fn mark_cdn_failed(&self, download_url: &str) {
        self.cdn.mark_failed(download_url);
    }

    fn record_cdn_ok(&self, download_url: &str, latency_ms: u64) {
        self.cdn.record_host(download_url, latency_ms);
    }

    fn link_cache_len(&self) -> usize {
        self.link_cache.try_read().map(|g| g.len()).unwrap_or(0)
    }
}

#[derive(Debug, Deserialize)]
struct AdMagnetStatusResp {
    status: String,
    data: Option<AdMagnetStatusData>,
}

#[derive(Debug, Deserialize)]
struct AdMagnetStatusData {
    magnets: Option<Vec<AdMagnet>>,
}

#[derive(Debug, Deserialize)]
struct AdMagnet {
    id: u64,
    filename: String,
    size: u64,
    #[serde(default)]
    status_code: Option<u32>,
    #[serde(rename = "statusCode")]
    status_code_camel: Option<u32>,
    #[serde(default)]
    completion_date: Option<i64>,
    #[serde(rename = "completionDate")]
    completion_date_camel: Option<i64>,
    #[serde(default)]
    links: Vec<AdMagnetLink>,
}

#[derive(Debug, Deserialize)]
struct AdMagnetLink {
    link: String,
    filename: String,
    size: u64,
}

#[derive(Debug, Deserialize)]
struct AdUnlockResp {
    status: String,
    data: Option<AdUnlockData>,
}

#[derive(Debug, Deserialize)]
struct AdUnlockData {
    link: Option<String>,
    filename: Option<String>,
    filesize: Option<u64>,
}

pub struct AllDebridProvider {
    api_key: String,
    client: Client,
    limiter: RateLimiter,
    link_cache: RwLock<HashMap<String, UnrestrictedLink>>,
}

impl AllDebridProvider {
    pub fn new(api_key: String, client: Client) -> Self {
        Self {
            api_key,
            client,
            limiter: RateLimiter::new(Duration::from_millis(120)),
            link_cache: RwLock::new(HashMap::new()),
        }
    }
}

impl DebridProvider for AllDebridProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::AllDebrid
    }

    fn fetch_torrents(&self) -> BoxFuture<'_, Result<Vec<ProviderTorrent>>> {
        Box::pin(async move {
            self.limiter.wait().await;
            let resp = self
                .client
                .get(format!("{AD_API}/magnet/status?agent=rd-dav&status=ready"))
                .bearer_auth(&self.api_key)
                .timeout(Duration::from_secs(20))
                .send()
                .await?;
            if !resp.status().is_success() {
                bail!("AD /magnet/status -> HTTP {}", resp.status());
            }
            let parsed: AdMagnetStatusResp = resp.json().await?;
            if parsed.status != "success" {
                bail!("AD /magnet/status returned error");
            }
            let magnets = parsed.data.and_then(|d| d.magnets).unwrap_or_default();
            let mut out = Vec::new();
            for m in magnets {
                let code = m.status_code_camel.or(m.status_code).unwrap_or(0);
                if code != 4 || m.links.is_empty() {
                    continue;
                }
                let ts = m.completion_date_camel.or(m.completion_date).unwrap_or(0);
                let mtime = chrono::DateTime::from_timestamp(ts, 0)
                    .map(|d| d.to_rfc3339())
                    .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
                let links: Vec<String> = m.links.iter().map(|l| l.link.clone()).collect();
                let files: Vec<ProviderTorrentFile> = m
                    .links
                    .into_iter()
                    .map(|l| ProviderTorrentFile {
                        path: l.filename,
                        bytes: l.size,
                        selected: true,
                    })
                    .collect();
                out.push(ProviderTorrent {
                    provider: ProviderKind::AllDebrid,
                    id: m.id.to_string(),
                    filename: m.filename,
                    bytes: m.size,
                    mtime,
                    links,
                    files,
                });
            }
            Ok(out)
        })
    }

    fn fetch_downloads(&self) -> BoxFuture<'_, Result<Vec<ProviderDownload>>> {
        Box::pin(async move { Ok(Vec::new()) })
    }

    fn unrestrict(&self, link: &str, force: bool) -> BoxFuture<'_, Result<UnrestrictedLink>> {
        let link = link.to_string();
        Box::pin(async move {
            let now = unix_now();
            if !force {
                let guard = self.link_cache.read().await;
                if let Some(c) = guard.get(&link)
                    && now.saturating_sub(c.cached_at_unix) < 3600
                {
                    return Ok(c.clone());
                }
            }
            self.limiter.wait().await;
            let resp = self
                .client
                .post(format!("{AD_API}/link/unlock?agent=rd-dav"))
                .bearer_auth(&self.api_key)
                .form(&[("link", link.as_str())])
                .timeout(Duration::from_secs(20))
                .send()
                .await?;
            if !resp.status().is_success() {
                bail!("AD /link/unlock -> HTTP {}", resp.status());
            }
            let parsed: AdUnlockResp = resp.json().await?;
            let Some(data) = parsed.data.filter(|_| parsed.status == "success") else {
                bail!("AD unlock error");
            };
            let Some(download) = data.link else {
                bail!("AD unlock returned no link");
            };
            let entry = UnrestrictedLink {
                filename: data.filename.unwrap_or_default(),
                filesize: data.filesize.unwrap_or(0),
                download,
                cached_at_unix: unix_now(),
            };
            self.link_cache.write().await.insert(link, entry.clone());
            Ok(entry)
        })
    }

    fn delete_torrent(&self, id: &str) -> BoxFuture<'_, Result<()>> {
        let id = id.to_string();
        Box::pin(async move {
            self.limiter.wait().await;
            let resp = self
                .client
                .post(format!("{AD_API}/magnet/delete?agent=rd-dav"))
                .bearer_auth(&self.api_key)
                .form(&[("id", id.as_str())])
                .timeout(Duration::from_secs(20))
                .send()
                .await?;
            if !resp.status().is_success() {
                bail!("AD delete magnet {id} -> HTTP {}", resp.status());
            }
            Ok(())
        })
    }

    fn link_cache_len(&self) -> usize {
        self.link_cache.try_read().map(|g| g.len()).unwrap_or(0)
    }
}
