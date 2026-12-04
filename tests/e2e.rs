use anyhow::Result;
use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Response, StatusCode, header};
use axum::routing::get;
use rd_dav::config::{AppConfig, Categorizer};
use rd_dav::provider::{
    BoxFuture, DebridProvider, ProviderDownload, ProviderKind, ProviderTorrent,
    ProviderTorrentFile, UnrestrictedLink,
};
use rd_dav::strm::StrmSigner;
use rd_dav::vfs::VirtualFs;
use rd_dav::{AppState, build_router};
use reqwest::Client;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn build_store_rar4(std_name: &[u8], enc_unicode: Option<&[u8]>, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&[0x52, 0x61, 0x72, 0x21, 0x1a, 0x07, 0x00]);
    out.extend_from_slice(&[0x00, 0x00, 0x73, 0x00, 0x00, 0x0d, 0x00, 0, 0, 0, 0, 0, 0]);

    let mut name_bytes = std_name.to_vec();
    let mut flags: u16 = 0x8000;
    if let Some(enc) = enc_unicode {
        flags |= 0x0200;
        name_bytes.push(0x00);
        name_bytes.extend_from_slice(enc);
    }
    let head_size = (32 + name_bytes.len()) as u16;
    let mut fh = vec![0u8; 32];
    fh[2] = 0x74;
    fh[3..5].copy_from_slice(&flags.to_le_bytes());
    fh[5..7].copy_from_slice(&head_size.to_le_bytes());
    fh[7..11].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    fh[11..15].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    fh[25] = 0x30;
    fh[26..28].copy_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(&fh);
    out.extend_from_slice(&name_bytes);
    out.extend_from_slice(payload);
    out.extend_from_slice(&[0x00, 0x00, 0x7b, 0x00, 0x00, 0x07, 0x00]);
    out
}

fn build_store_zip(name: &str, payload: &[u8]) -> Vec<u8> {
    let name_bytes = name.as_bytes();
    let mut out = Vec::new();
    let lfh_offset = 0u32;

    out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
    out.extend_from_slice(&20u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(payload);

    let cd_offset = out.len() as u32;
    out.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
    out.extend_from_slice(&20u16.to_le_bytes());
    out.extend_from_slice(&20u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&lfh_offset.to_le_bytes());
    out.extend_from_slice(name_bytes);
    let cd_size = (out.len() as u32) - cd_offset;

    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&cd_size.to_le_bytes());
    out.extend_from_slice(&cd_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out
}

async fn serve_mock_blob(
    State(blobs): State<Arc<HashMap<String, Vec<u8>>>>,
    axum::extract::Path(name): axum::extract::Path<String>,
    headers: HeaderMap,
) -> Response<Body> {
    if name == "fail" {
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Body::from("simulated cdn outage"))
            .unwrap();
    }
    let Some(data) = blobs.get(&name) else {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::empty())
            .unwrap();
    };
    if let Some(range_str) = headers.get(header::RANGE).and_then(|v| v.to_str().ok())
        && let Some(rest) = range_str.strip_prefix("bytes=")
        && let Some((s, e)) = rest.split_once('-')
    {
        let start: usize = s.parse().unwrap_or(0);
        let end: usize = e
            .parse::<usize>()
            .unwrap_or(data.len() - 1)
            .min(data.len() - 1);
        let slice = data[start..=end].to_vec();
        return Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_LENGTH, slice.len().to_string())
            .header(
                header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{}", data.len()),
            )
            .body(Body::from(slice))
            .unwrap();
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, data.len().to_string())
        .body(Body::from(data.clone()))
        .unwrap()
}

struct MockProvider {
    torrents: Mutex<Vec<ProviderTorrent>>,
    downloads: Vec<ProviderDownload>,
    links: HashMap<String, (String, u64)>,
    failover_url: String,
    deleted: Mutex<Vec<String>>,
}

impl DebridProvider for MockProvider {
    fn kind(&self) -> ProviderKind {
        ProviderKind::RealDebrid
    }

    fn fetch_torrents(&self) -> BoxFuture<'_, Result<Vec<ProviderTorrent>>> {
        let list = self.torrents.lock().unwrap().clone();
        Box::pin(async move { Ok(list) })
    }

    fn fetch_downloads(&self) -> BoxFuture<'_, Result<Vec<ProviderDownload>>> {
        let list = self.downloads.clone();
        Box::pin(async move { Ok(list) })
    }

    fn unrestrict(&self, link: &str, _force: bool) -> BoxFuture<'_, Result<UnrestrictedLink>> {
        let found = self.links.get(link).cloned();
        Box::pin(async move {
            let (url, size) = found.ok_or_else(|| anyhow::anyhow!("unknown link"))?;
            Ok(UnrestrictedLink {
                filename: "mock".into(),
                filesize: size,
                download: url,
                cached_at_unix: 999_999_999_999,
            })
        })
    }

    fn delete_torrent(&self, id: &str) -> BoxFuture<'_, Result<()>> {
        self.deleted.lock().unwrap().push(id.to_string());
        self.torrents.lock().unwrap().retain(|t| t.id != id);
        Box::pin(async { Ok(()) })
    }

    fn candidate_urls(&self, download_url: &str) -> Vec<String> {
        if download_url.ends_with("/fail") {
            vec![download_url.to_string(), self.failover_url.clone()]
        } else {
            vec![download_url.to_string()]
        }
    }
}

#[tokio::test]
async fn full_webdav_archive_strm_failover_and_writes_e2e() {
    let rar_payload: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
    let enc_unicode = [0x20u8, 0b00_01_00_11, b'I', 0x19, b'm', 2];
    let rar_blob = build_store_rar4(b".mp4", Some(&enc_unicode), &rar_payload);

    let zip_payload: Vec<u8> = (0..2048u32).map(|i| ((i * 7) % 251) as u8).collect();
    let zip_blob = build_store_zip("Sub/clip.mp4", &zip_payload);

    let direct_payload = b"DIRECT-MOVIE-BYTES-1234567890".to_vec();

    let mut blobs = HashMap::new();
    blobs.insert("pack.rar".into(), rar_blob.clone());
    blobs.insert("pack.zip".into(), zip_blob.clone());
    blobs.insert("movie.mkv".into(), direct_payload.clone());

    let cdn_app = Router::new()
        .route("/{name}", get(serve_mock_blob))
        .with_state(Arc::new(blobs));
    let cdn_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cdn_addr = cdn_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(cdn_listener, cdn_app).await;
    });

    let mut links = HashMap::new();
    links.insert(
        "https://real-debrid.com/d/RARLINK123456".into(),
        (format!("http://{cdn_addr}/pack.rar"), rar_blob.len() as u64),
    );
    links.insert(
        "https://real-debrid.com/d/ZIPLINK123456".into(),
        (format!("http://{cdn_addr}/pack.zip"), zip_blob.len() as u64),
    );
    links.insert(
        "https://real-debrid.com/d/FAILLINK12345".into(),
        (
            format!("http://{cdn_addr}/fail"),
            direct_payload.len() as u64,
        ),
    );

    let mock_prov = Arc::new(MockProvider {
        torrents: Mutex::new(vec![
            ProviderTorrent {
                provider: ProviderKind::RealDebrid,
                id: "T_RAR".into(),
                filename: "UnicodePack".into(),
                bytes: rar_blob.len() as u64,
                mtime: "2026-12-03T00:00:00Z".into(),
                links: vec!["https://real-debrid.com/d/RARLINK123456".into()],
                files: vec![
                    ProviderTorrentFile {
                        path: "/a.mp4".into(),
                        bytes: 1,
                        selected: true,
                    },
                    ProviderTorrentFile {
                        path: "/b.jpg".into(),
                        bytes: 1,
                        selected: true,
                    },
                ],
            },
            ProviderTorrent {
                provider: ProviderKind::RealDebrid,
                id: "T_ZIP".into(),
                filename: "Show.S01E01.zip".into(),
                bytes: zip_blob.len() as u64,
                mtime: "2026-12-03T00:00:00Z".into(),
                links: vec!["https://real-debrid.com/d/ZIPLINK123456".into()],
                files: vec![ProviderTorrentFile {
                    path: "/Show.S01E01.zip".into(),
                    bytes: zip_blob.len() as u64,
                    selected: true,
                }],
            },
            ProviderTorrent {
                provider: ProviderKind::RealDebrid,
                id: "T_FAILOVER".into(),
                filename: "[SubsPlease] Anime - 01 [DEADBEEF]".into(),
                bytes: direct_payload.len() as u64,
                mtime: "2026-12-03T00:00:00Z".into(),
                links: vec!["https://real-debrid.com/d/FAILLINK12345".into()],
                files: vec![ProviderTorrentFile {
                    path: "/ep01.mkv".into(),
                    bytes: direct_payload.len() as u64,
                    selected: true,
                }],
            },
        ]),
        downloads: vec![ProviderDownload {
            filename: "direct_dl.mp4".into(),
            filesize: direct_payload.len() as u64,
            link: "https://real-debrid.com/d/FAILLINK12345".into(),
            download: format!("http://{cdn_addr}/movie.mkv"),
            mtime: "2026-12-03T00:00:00Z".into(),
        }],
        links,
        failover_url: format!("http://{cdn_addr}/movie.mkv"),
        deleted: Mutex::new(Vec::new()),
    });

    let tmp_cache = std::env::temp_dir().join(format!("rd_dav_e2e_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp_cache);

    let client = Client::new();
    let log_fn: Arc<dyn Fn(&str) + Send + Sync> = Arc::new(|_| {});
    let fs = Arc::new(
        VirtualFs::new(
            client.clone(),
            vec![mock_prov.clone()],
            tmp_cache.clone(),
            Categorizer::from_config(&AppConfig::default()),
            log_fn.clone(),
            Arc::new(Vec::new),
        )
        .unwrap(),
    );
    fs.refresh().await;

    let app_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let app_addr = app_listener.local_addr().unwrap();
    let base = format!("http://{app_addr}");
    let signer = Arc::new(StrmSigner::load_or_create(&tmp_cache).unwrap());
    let state = Arc::new(AppState {
        fs: fs.clone(),
        signer,
        base_url: base.clone(),
        log_fn,
    });
    let app = build_router(state);
    tokio::spawn(async move {
        let _ = axum::serve(app_listener, app).await;
    });

    assert_eq!(
        client
            .get(format!("{base}/health"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "ok"
    );
    assert!(
        client
            .get(format!("{base}/http/version.txt"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
            .contains("rd-dav v")
    );

    let status_json: serde_json::Value = client
        .get(format!("{base}/status"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status_json["torrents"], 3);
    assert_eq!(status_json["links"], 1);

    let propfind = reqwest::Method::from_bytes(b"PROPFIND").unwrap();
    let infuse_xml = client
        .request(propfind.clone(), format!("{base}/infuse/"))
        .header("Depth", "1")
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(infuse_xml.contains("<d:displayname>torrents</d:displayname>"));
    assert!(infuse_xml.contains("<d:displayname>anime</d:displayname>"));
    assert!(infuse_xml.contains("<d:displayname>shows</d:displayname>"));

    assert_eq!(
        client
            .put(format!("{base}/dav/torrents/x"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::METHOD_NOT_ALLOWED
    );

    let rar_file_url = format!("{base}/dav/torrents/UnicodePack/I%E2%80%99m.mp4");
    let got_rar = client
        .get(&rar_file_url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(got_rar.as_ref(), rar_payload.as_slice());

    let got_rar_range = client
        .get(&rar_file_url)
        .header("Range", "bytes=100-199")
        .send()
        .await
        .unwrap();
    assert_eq!(got_rar_range.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        got_rar_range.bytes().await.unwrap().as_ref(),
        &rar_payload[100..=199]
    );

    let zip_file_url = format!("{base}/dav/shows/Show.S01E01.zip/Sub/clip.mp4");
    let got_zip = client
        .get(&zip_file_url)
        .header("Range", "bytes=500-999")
        .send()
        .await
        .unwrap();
    assert_eq!(got_zip.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        got_zip.bytes().await.unwrap().as_ref(),
        &zip_payload[500..=999]
    );

    let strm_url = client
        .get(format!(
            "{base}/strm-file/torrents/UnicodePack/I%E2%80%99m.mp4.strm"
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let strm_url = strm_url.trim();
    assert_eq!(
        client
            .get(strm_url)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        rar_payload.as_slice()
    );
    let bad_strm = strm_url.replacen("/strm/", "/strm/0000", 1);
    assert_eq!(
        client.get(&bad_strm).send().await.unwrap().status(),
        StatusCode::FORBIDDEN
    );

    let failover_url =
        format!("{base}/dav/anime/%5BSubsPlease%5D%20Anime%20-%2001%20%5BDEADBEEF%5D/ep01.mkv");
    let got_failover = client.get(&failover_url).send().await.unwrap();
    assert_eq!(got_failover.status(), StatusCode::OK);
    assert_eq!(
        got_failover.bytes().await.unwrap().as_ref(),
        direct_payload.as_slice()
    );

    let move_method = reqwest::Method::from_bytes(b"MOVE").unwrap();
    let mv_resp = client
        .request(move_method, format!("{base}/dav/torrents/UnicodePack"))
        .header("Destination", format!("{base}/dav/torrents/RenamedPack"))
        .send()
        .await
        .unwrap();
    assert_eq!(mv_resp.status(), StatusCode::CREATED);
    assert_eq!(
        client
            .head(format!("{base}/dav/torrents/RenamedPack/I%E2%80%99m.mp4"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let del_resp = client
        .delete(format!("{base}/dav/torrents/RenamedPack"))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(mock_prov.deleted.lock().unwrap().as_slice(), &["T_RAR"]);
    assert_eq!(
        client
            .head(format!("{base}/dav/torrents/RenamedPack"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );

    let _ = std::fs::remove_dir_all(&tmp_cache);
}
