use crate::cache::{atomic_write_json, read_json};
use crate::config::Categorizer;
use crate::provider::{DebridProvider, ProviderKind};
use crate::rar::{ArchiveError, RarEntry, parse_remote_rar};
use crate::rd_cdn::RankedHost;
use crate::stream::CooldownRegistry;
use crate::zip::{ZipEntry, parse_remote_zip, resolve_zip_data_offset};
use anyhow::{Result, bail};
use chrono::Utc;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CachedRarIndex {
    rd_link: String,
    filename: String,
    total_size: u64,
    supported: bool,
    entries: Vec<RarEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CachedZipIndex {
    rd_link: String,
    filename: String,
    total_size: u64,
    supported: bool,
    entries: Vec<ZipEntry>,
}

#[derive(Debug, Clone)]
pub struct VirtualFile {
    pub name: String,
    pub size: u64,
    pub mtime: String,
    pub provider: ProviderKind,
    pub rd_link: String,
    pub direct_url: Option<String>,
    pub range_offset: Option<u64>,
    pub zip_local_header_offset: Option<u64>,
    pub zip_entry_path: Option<String>,
}

#[derive(Debug, Clone)]
pub struct VirtualDir {
    pub name: String,
    pub mtime: String,
    pub owner: Option<(ProviderKind, String)>,
    pub children: BTreeMap<String, VirtualNode>,
}

#[derive(Debug, Clone)]
pub enum VirtualNode {
    File(VirtualFile),
    Dir(VirtualDir),
}

impl VirtualNode {
    pub fn mtime(&self) -> &str {
        match self {
            VirtualNode::File(f) => &f.mtime,
            VirtualNode::Dir(d) => &d.mtime,
        }
    }

    pub fn is_dir(&self) -> bool {
        matches!(self, VirtualNode::Dir(_))
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusSnapshot {
    pub version: &'static str,
    pub providers: Vec<String>,
    pub torrents: usize,
    pub links: usize,
    pub cached_links: usize,
    pub starved_cooldowns: usize,
    pub renames: usize,
    pub cdn_hosts: Vec<RankedHost>,
}

fn safe_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if matches!(ch, '<' | '>' | ':' | '"' | '|' | '?' | '*' | '/') || (ch as u32) < 0x20 {
            out.push('_');
        } else {
            out.push(ch);
        }
    }
    let trimmed = out.trim_end_matches('.').trim();
    if trimmed.is_empty() {
        "unnamed".to_string()
    } else {
        trimmed.to_string()
    }
}

fn link_hash(link: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(link.as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(16);
    for b in &digest[..8] {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn ensure_child_dir<'a>(
    parent: &'a mut VirtualDir,
    name: &str,
    mtime: &str,
    owner: Option<(ProviderKind, String)>,
) -> &'a mut VirtualDir {
    let entry = parent.children.entry(name.to_string()).or_insert_with(|| {
        VirtualNode::Dir(VirtualDir {
            name: name.to_string(),
            mtime: mtime.to_string(),
            owner: owner.clone(),
            children: BTreeMap::new(),
        })
    });
    match entry {
        VirtualNode::Dir(d) => {
            if d.owner.is_none() {
                d.owner = owner;
            }
            d
        }
        _ => {
            *entry = VirtualNode::Dir(VirtualDir {
                name: name.to_string(),
                mtime: mtime.to_string(),
                owner,
                children: BTreeMap::new(),
            });
            match entry {
                VirtualNode::Dir(d) => d,
                _ => unreachable!(),
            }
        }
    }
}

fn insert_nested_file(root: &mut VirtualDir, rel_path: &str, mut file: VirtualFile) {
    let parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
    if parts.is_empty() {
        return;
    }
    let mut cur = root;
    for seg in &parts[..parts.len() - 1] {
        let clean = safe_name(seg);
        cur = ensure_child_dir(cur, &clean, &file.mtime, None);
    }
    let base = safe_name(parts[parts.len() - 1]);
    file.name = base.clone();
    cur.children.insert(base, VirtualNode::File(file));
}

fn collect_file_names(dir: &VirtualDir, out: &mut Vec<String>) {
    for node in dir.children.values() {
        match node {
            VirtualNode::File(f) => out.push(f.name.clone()),
            VirtualNode::Dir(d) => collect_file_names(d, out),
        }
    }
}

pub struct VirtualFs {
    pub client: Client,
    pub providers: HashMap<ProviderKind, Arc<dyn DebridProvider>>,
    pub cooldowns: CooldownRegistry,
    cache_dir: PathBuf,
    categorizer: Categorizer,
    rar_cache: Mutex<HashMap<String, CachedRarIndex>>,
    zip_cache: Mutex<HashMap<String, CachedZipIndex>>,
    renames: RwLock<HashMap<String, String>>,
    root: RwLock<Arc<VirtualDir>>,
    refresh_lock: Mutex<()>,
    log_fn: Arc<dyn Fn(&str) + Send + Sync>,
    cdn_hosts_fn: Arc<dyn Fn() -> Vec<RankedHost> + Send + Sync>,
}

impl VirtualFs {
    pub fn new(
        client: Client,
        providers: Vec<Arc<dyn DebridProvider>>,
        cache_dir: PathBuf,
        categorizer: Categorizer,
        log_fn: Arc<dyn Fn(&str) + Send + Sync>,
        cdn_hosts_fn: Arc<dyn Fn() -> Vec<RankedHost> + Send + Sync>,
    ) -> Result<Self> {
        fs::create_dir_all(&cache_dir)?;
        let renames_path = cache_dir.join("renames.json");
        let renames: HashMap<String, String> = read_json(&renames_path).unwrap_or_default();

        let mut pmap = HashMap::new();
        for p in providers {
            pmap.insert(p.kind(), p);
        }

        let now = Utc::now().to_rfc3339();
        let mut root_children = BTreeMap::new();
        for name in ["torrents", "links"] {
            root_children.insert(
                name.into(),
                VirtualNode::Dir(VirtualDir {
                    name: name.into(),
                    mtime: now.clone(),
                    owner: None,
                    children: BTreeMap::new(),
                }),
            );
        }
        for cat in categorizer.category_names() {
            root_children.insert(
                cat.into(),
                VirtualNode::Dir(VirtualDir {
                    name: cat.into(),
                    mtime: now.clone(),
                    owner: None,
                    children: BTreeMap::new(),
                }),
            );
        }

        Ok(Self {
            client,
            providers: pmap,
            cooldowns: CooldownRegistry::default(),
            cache_dir,
            categorizer,
            rar_cache: Mutex::new(HashMap::new()),
            zip_cache: Mutex::new(HashMap::new()),
            renames: RwLock::new(renames),
            root: RwLock::new(Arc::new(VirtualDir {
                name: String::new(),
                mtime: now,
                owner: None,
                children: root_children,
            })),
            refresh_lock: Mutex::new(()),
            log_fn,
            cdn_hosts_fn,
        })
    }

    pub fn log(&self, msg: &str) {
        (self.log_fn)(msg);
    }

    pub fn provider(&self, kind: ProviderKind) -> Option<Arc<dyn DebridProvider>> {
        self.providers.get(&kind).cloned()
    }

    async fn get_or_parse_rar(
        &self,
        provider: &dyn DebridProvider,
        rd_link: &str,
    ) -> Result<CachedRarIndex, ArchiveError> {
        {
            let guard = self.rar_cache.lock().await;
            if let Some(mem) = guard.get(rd_link) {
                return Ok(mem.clone());
            }
        }
        let disk_path = self
            .cache_dir
            .join(format!("rar_{}.json", link_hash(rd_link)));
        if let Some(disk) = read_json::<CachedRarIndex>(&disk_path) {
            self.rar_cache
                .lock()
                .await
                .insert(rd_link.to_string(), disk.clone());
            return Ok(disk);
        }
        let un = provider
            .unrestrict(rd_link, false)
            .await
            .map_err(|e| ArchiveError::Transient(e.to_string()))?;
        let parsed = parse_remote_rar(&self.client, &un.download, un.filesize).await?;
        let idx = CachedRarIndex {
            rd_link: rd_link.to_string(),
            filename: un.filename.clone(),
            total_size: un.filesize,
            supported: parsed.supported,
            entries: parsed.entries,
        };
        self.rar_cache
            .lock()
            .await
            .insert(rd_link.to_string(), idx.clone());
        let _ = atomic_write_json(&disk_path, &idx);
        self.log(&format!(
            "parsed RAR {}: supported={} entries={}{}",
            un.filename,
            idx.supported,
            idx.entries.len(),
            parsed.reason.map(|r| format!(" ({r})")).unwrap_or_default()
        ));
        Ok(idx)
    }

    async fn get_or_parse_zip(
        &self,
        provider: &dyn DebridProvider,
        rd_link: &str,
    ) -> Result<CachedZipIndex, ArchiveError> {
        {
            let guard = self.zip_cache.lock().await;
            if let Some(mem) = guard.get(rd_link) {
                return Ok(mem.clone());
            }
        }
        let disk_path = self
            .cache_dir
            .join(format!("zip_{}.json", link_hash(rd_link)));
        if let Some(disk) = read_json::<CachedZipIndex>(&disk_path) {
            self.zip_cache
                .lock()
                .await
                .insert(rd_link.to_string(), disk.clone());
            return Ok(disk);
        }
        let un = provider
            .unrestrict(rd_link, false)
            .await
            .map_err(|e| ArchiveError::Transient(e.to_string()))?;
        let parsed = parse_remote_zip(&self.client, &un.download, un.filesize).await?;
        let idx = CachedZipIndex {
            rd_link: rd_link.to_string(),
            filename: un.filename.clone(),
            total_size: un.filesize,
            supported: parsed.supported,
            entries: parsed.entries,
        };
        self.zip_cache
            .lock()
            .await
            .insert(rd_link.to_string(), idx.clone());
        let _ = atomic_write_json(&disk_path, &idx);
        self.log(&format!(
            "parsed ZIP {}: supported={} entries={}{}",
            un.filename,
            idx.supported,
            idx.entries.len(),
            parsed.reason.map(|r| format!(" ({r})")).unwrap_or_default()
        ));
        Ok(idx)
    }

    pub async fn resolve_zip_offset_lazy(
        &self,
        file: &VirtualFile,
        download_url: &str,
    ) -> Result<u64, ArchiveError> {
        if let Some(off) = file.range_offset {
            return Ok(off);
        }
        let Some(lfh_off) = file.zip_local_header_offset else {
            return Ok(0);
        };
        if let Some(ref entry_path) = file.zip_entry_path {
            let guard = self.zip_cache.lock().await;
            if let Some(idx) = guard.get(&file.rd_link)
                && let Some(e) = idx.entries.iter().find(|e| &e.path == entry_path)
                && let Some(cached_off) = e.data_offset
            {
                return Ok(cached_off);
            }
        }
        let data_off = resolve_zip_data_offset(&self.client, download_url, lfh_off).await?;
        if let Some(ref entry_path) = file.zip_entry_path {
            let mut guard = self.zip_cache.lock().await;
            if let Some(idx) = guard.get_mut(&file.rd_link) {
                if let Some(e) = idx.entries.iter_mut().find(|e| &e.path == entry_path) {
                    e.data_offset = Some(data_off);
                }
                let disk_path = self
                    .cache_dir
                    .join(format!("zip_{}.json", link_hash(&file.rd_link)));
                let _ = atomic_write_json(&disk_path, idx);
            }
        }
        Ok(data_off)
    }

    pub async fn refresh(&self) {
        let Ok(_guard) = self.refresh_lock.try_lock() else {
            return;
        };
        if let Err(err) = self.refresh_inner().await {
            self.log(&format!("refresh error: {err}"));
        }
    }

    async fn refresh_inner(&self) -> Result<()> {
        let now = Utc::now().to_rfc3339();
        let mut torrents_dir = VirtualDir {
            name: "torrents".into(),
            mtime: now.clone(),
            owner: None,
            children: BTreeMap::new(),
        };
        let mut links_dir = VirtualDir {
            name: "links".into(),
            mtime: now.clone(),
            owner: None,
            children: BTreeMap::new(),
        };
        let mut cat_dirs: BTreeMap<String, VirtualDir> = self
            .categorizer
            .category_names()
            .into_iter()
            .map(|c| {
                (
                    c.to_string(),
                    VirtualDir {
                        name: c.to_string(),
                        mtime: now.clone(),
                        owner: None,
                        children: BTreeMap::new(),
                    },
                )
            })
            .collect();

        let renames = self.renames.read().await.clone();

        for provider in self.providers.values() {
            if let Ok(downloads) = provider.fetch_downloads().await {
                for d in downloads {
                    let name = safe_name(&d.filename);
                    links_dir.children.entry(name.clone()).or_insert_with(|| {
                        VirtualNode::File(VirtualFile {
                            name,
                            size: d.filesize,
                            mtime: if d.mtime.is_empty() {
                                now.clone()
                            } else {
                                d.mtime
                            },
                            provider: provider.kind(),
                            rd_link: d.link,
                            direct_url: Some(d.download),
                            range_offset: None,
                            zip_local_header_offset: None,
                            zip_entry_path: None,
                        })
                    });
                }
            }

            let torrents = match provider.fetch_torrents().await {
                Ok(t) => t,
                Err(err) => {
                    self.log(&format!(
                        "{} fetch_torrents error: {err}",
                        provider.kind().as_str()
                    ));
                    continue;
                }
            };

            for t in torrents {
                let rename_key = format!("{}:{}", t.provider.as_str(), t.id);
                let base_folder = renames.get(&rename_key).cloned().unwrap_or_else(|| {
                    safe_name(if t.filename.is_empty() {
                        &t.id
                    } else {
                        &t.filename
                    })
                });
                let owner = Some((t.provider, t.id.clone()));
                let selected: Vec<_> = t.files.iter().filter(|f| f.selected).collect();

                let mut t_dir = VirtualDir {
                    name: base_folder.clone(),
                    mtime: t.mtime.clone(),
                    owner: owner.clone(),
                    children: BTreeMap::new(),
                };

                if t.links.len() == 1 {
                    let rd_link = t.links[0].clone();
                    let lower_name = t.filename.to_ascii_lowercase();
                    let looks_zip = lower_name.ends_with(".zip")
                        || (selected.len() == 1
                            && selected[0].path.to_ascii_lowercase().ends_with(".zip"));

                    if looks_zip {
                        match self.get_or_parse_zip(provider.as_ref(), &rd_link).await {
                            Ok(z) if z.supported && !z.entries.is_empty() => {
                                for e in z.entries {
                                    insert_nested_file(
                                        &mut t_dir,
                                        &e.path,
                                        VirtualFile {
                                            name: String::new(),
                                            size: e.size,
                                            mtime: e.mtime.unwrap_or_else(|| t.mtime.clone()),
                                            provider: t.provider,
                                            rd_link: rd_link.clone(),
                                            direct_url: None,
                                            range_offset: e.data_offset,
                                            zip_local_header_offset: Some(e.local_header_offset),
                                            zip_entry_path: Some(e.path.clone()),
                                        },
                                    );
                                }
                            }
                            Ok(z) => {
                                let zname = safe_name(if z.filename.is_empty() {
                                    &t.filename
                                } else {
                                    &z.filename
                                });
                                t_dir.children.insert(
                                    zname.clone(),
                                    VirtualNode::File(VirtualFile {
                                        name: zname,
                                        size: if z.total_size > 0 {
                                            z.total_size
                                        } else {
                                            t.bytes
                                        },
                                        mtime: t.mtime.clone(),
                                        provider: t.provider,
                                        rd_link,
                                        direct_url: None,
                                        range_offset: None,
                                        zip_local_header_offset: None,
                                        zip_entry_path: None,
                                    }),
                                );
                            }
                            Err(e) if e.is_transient() => {
                                self.log(&format!(
                                    "transient ZIP parse error for {base_folder} (will retry): {e}"
                                ));
                                continue;
                            }
                            Err(_) => {}
                        }
                    } else if selected.len() > 1 {
                        match self.get_or_parse_rar(provider.as_ref(), &rd_link).await {
                            Ok(r) if r.supported && !r.entries.is_empty() => {
                                for e in r.entries {
                                    insert_nested_file(
                                        &mut t_dir,
                                        &e.path,
                                        VirtualFile {
                                            name: String::new(),
                                            size: e.size,
                                            mtime: e.mtime.unwrap_or_else(|| t.mtime.clone()),
                                            provider: t.provider,
                                            rd_link: rd_link.clone(),
                                            direct_url: None,
                                            range_offset: Some(e.offset),
                                            zip_local_header_offset: None,
                                            zip_entry_path: None,
                                        },
                                    );
                                }
                            }
                            Ok(r) => {
                                let fallback = format!("{base_folder}.rar");
                                let rname = safe_name(if r.filename.is_empty() {
                                    &fallback
                                } else {
                                    &r.filename
                                });
                                t_dir.children.insert(
                                    rname.clone(),
                                    VirtualNode::File(VirtualFile {
                                        name: rname,
                                        size: if r.total_size > 0 {
                                            r.total_size
                                        } else {
                                            t.bytes
                                        },
                                        mtime: t.mtime.clone(),
                                        provider: t.provider,
                                        rd_link,
                                        direct_url: None,
                                        range_offset: None,
                                        zip_local_header_offset: None,
                                        zip_entry_path: None,
                                    }),
                                );
                            }
                            Err(e) if e.is_transient() => {
                                self.log(&format!(
                                    "transient RAR parse error for {base_folder} (will retry): {e}"
                                ));
                                continue;
                            }
                            Err(_) => {}
                        }
                    } else {
                        let rel = selected
                            .first()
                            .map(|f| f.path.trim_start_matches('/'))
                            .filter(|p| !p.is_empty())
                            .unwrap_or(&base_folder);
                        let size = selected
                            .first()
                            .map(|f| f.bytes)
                            .filter(|&b| b > 0)
                            .unwrap_or(t.bytes);
                        insert_nested_file(
                            &mut t_dir,
                            rel,
                            VirtualFile {
                                name: String::new(),
                                size,
                                mtime: t.mtime.clone(),
                                provider: t.provider,
                                rd_link,
                                direct_url: None,
                                range_offset: None,
                                zip_local_header_offset: None,
                                zip_entry_path: None,
                            },
                        );
                    }
                } else {
                    let count = selected.len().min(t.links.len());
                    for i in 0..count {
                        let f = selected[i];
                        let rel = f.path.trim_start_matches('/');
                        let rel = if rel.is_empty() { "file" } else { rel };
                        insert_nested_file(
                            &mut t_dir,
                            rel,
                            VirtualFile {
                                name: String::new(),
                                size: f.bytes,
                                mtime: t.mtime.clone(),
                                provider: t.provider,
                                rd_link: t.links[i].clone(),
                                direct_url: None,
                                range_offset: None,
                                zip_local_header_offset: None,
                                zip_entry_path: None,
                            },
                        );
                    }
                }

                let mut fnames = Vec::new();
                collect_file_names(&t_dir, &mut fnames);
                if let Some(cat_name) = self.categorizer.classify(&base_folder, &fnames)
                    && let Some(cat_dir) = cat_dirs.get_mut(cat_name)
                {
                    cat_dir
                        .children
                        .insert(base_folder.clone(), VirtualNode::Dir(t_dir.clone()));
                }
                torrents_dir
                    .children
                    .insert(base_folder, VirtualNode::Dir(t_dir));
            }
        }

        let mut root_children = BTreeMap::new();
        root_children.insert("torrents".into(), VirtualNode::Dir(torrents_dir));
        root_children.insert("links".into(), VirtualNode::Dir(links_dir));
        for (k, v) in cat_dirs {
            root_children.insert(k, VirtualNode::Dir(v));
        }

        *self.root.write().await = Arc::new(VirtualDir {
            name: String::new(),
            mtime: now,
            owner: None,
            children: root_children,
        });
        Ok(())
    }

    pub async fn resolve_path(&self, segs: &[String]) -> Option<VirtualNode> {
        let root = self.root.read().await.clone();
        if segs.is_empty() {
            return Some(VirtualNode::Dir((*root).clone()));
        }
        let mut cur: &VirtualDir = &root;
        for (idx, seg) in segs.iter().enumerate() {
            let next = cur.children.get(seg)?;
            if idx + 1 == segs.len() {
                return Some(next.clone());
            }
            match next {
                VirtualNode::Dir(d) => cur = d,
                VirtualNode::File(_) => return None,
            }
        }
        None
    }

    pub async fn rename_release(&self, src_segs: &[String], dst_name: &str) -> Result<()> {
        let Some(VirtualNode::Dir(dir)) = self.resolve_path(src_segs).await else {
            bail!("source release folder not found");
        };
        let Some((prov, id)) = dir.owner else {
            bail!("only top-level release folders can be renamed");
        };
        let clean_dst = safe_name(dst_name);
        let key = format!("{}:{id}", prov.as_str());
        {
            let mut guard = self.renames.write().await;
            guard.insert(key, clean_dst);
            let _ = atomic_write_json(&self.cache_dir.join("renames.json"), &*guard);
        }
        self.refresh().await;
        Ok(())
    }

    pub async fn delete_release(&self, segs: &[String]) -> Result<()> {
        let Some(VirtualNode::Dir(dir)) = self.resolve_path(segs).await else {
            bail!("release folder not found");
        };
        let Some((prov_kind, id)) = dir.owner else {
            bail!("only top-level release folders can be deleted");
        };
        let Some(provider) = self.provider(prov_kind) else {
            bail!("owning provider unavailable");
        };
        provider.delete_torrent(&id).await?;
        let key = format!("{}:{id}", prov_kind.as_str());
        {
            let mut guard = self.renames.write().await;
            if guard.remove(&key).is_some() {
                let _ = atomic_write_json(&self.cache_dir.join("renames.json"), &*guard);
            }
        }
        self.refresh().await;
        Ok(())
    }

    pub async fn status(&self) -> StatusSnapshot {
        let root = self.root.read().await.clone();
        let torrents = match root.children.get("torrents") {
            Some(VirtualNode::Dir(d)) => d.children.len(),
            _ => 0,
        };
        let links = match root.children.get("links") {
            Some(VirtualNode::Dir(d)) => d.children.len(),
            _ => 0,
        };
        let cached_links: usize = self.providers.values().map(|p| p.link_cache_len()).sum();
        let providers = self
            .providers
            .keys()
            .map(|k| k.as_str().to_string())
            .collect();
        let renames = self.renames.read().await.len();

        StatusSnapshot {
            version: env!("CARGO_PKG_VERSION"),
            providers,
            torrents,
            links,
            cached_links,
            starved_cooldowns: self.cooldowns.active_count(),
            renames,
            cdn_hosts: (self.cdn_hosts_fn)(),
        }
    }
}
