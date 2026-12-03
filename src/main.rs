mod cache;
mod config;
mod provider;
mod rar;
mod rd_cdn;
mod stream;
mod strm;
mod vfs;
mod zip;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use axum::routing::any;
use axum::Router;
use chrono::{DateTime, Utc};
use clap::Parser;
use config::{Categorizer, load_app_config};
use futures_util::TryStreamExt;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use provider::{AllDebridProvider, DebridProvider, RealDebridProvider, load_key_from_sources};
use reqwest::Client;
use std::fs::OpenOptions;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use stream::StarvedReadStream;
use strm::StrmSigner;
use vfs::{VirtualDir, VirtualFile, VirtualFs, VirtualNode};

const PATH_SEG_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

#[derive(Parser, Debug)]
#[command(name = "rd-dav", about = "Real-Debrid & AllDebrid WebDAV + store-mode RAR/ZIP streaming server")]
struct Cli {
    #[arg(long, env = "RD_DAV_HOST", default_value = "127.0.0.1")]
    host: String,

    #[arg(long, env = "RD_DAV_PORT", default_value_t = 9999)]
    port: u16,

    #[arg(long, env = "RD_DAV_REFRESH_SEC", default_value_t = 30)]
    refresh_sec: u64,

    #[arg(long, env = "REALDEBRID_KEY_FILE")]
    key_file: Option<PathBuf>,

    #[arg(long, env = "ALLDEBRID_KEY_FILE")]
    alldebrid_key_file: Option<PathBuf>,

    #[arg(long, env = "RD_DAV_CONFIG")]
    config: Option<PathBuf>,

    #[arg(long, env = "RD_DAV_CACHE_DIR")]
    cache_dir: Option<PathBuf>,

    #[arg(long, env = "RD_DAV_LOG_FILE")]
    log_file: Option<PathBuf>,
}

struct AppState {
    fs: Arc<VirtualFs>,
    signer: Arc<StrmSigner>,
    base_url: String,
    log_fn: Arc<dyn Fn(&str) + Send + Sync>,
}

fn default_cache_dir() -> PathBuf {
    if cfg!(windows) {
        if let Ok(local) = std::env::var("LOCALAPPDATA")
            && !local.trim().is_empty()
        {
            return PathBuf::from(local).join("rd-dav");
        }
        return std::env::temp_dir().join("rd-dav");
    }
    if let Ok(xdg) = std::env::var("XDG_CACHE_HOME")
        && !xdg.trim().is_empty()
    {
        return PathBuf::from(xdg).join("rd-dav");
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return PathBuf::from(home).join(".cache").join("rd-dav");
    }
    std::env::temp_dir().join("rd-dav")
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

fn html_escape(s: &str) -> String {
    xml_escape(s).replace('\'', "&#39;")
}

fn encode_segments(prefix: &str, segs: &[String], is_dir: bool) -> String {
    let mut out = String::from(prefix);
    for seg in segs {
        out.push('/');
        out.push_str(&utf8_percent_encode(seg, PATH_SEG_SET).to_string());
    }
    if is_dir {
        out.push('/');
    }
    out
}

fn format_http_date(iso: &str) -> String {
    let dt = DateTime::parse_from_rfc3339(iso)
        .map(|d| d.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now());
    dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

fn render_dav_entry(href: &str, node: &VirtualNode, include_displayname: bool) -> String {
    let mtime = format_http_date(node.mtime());
    let display = if include_displayname {
        let name = match node {
            VirtualNode::Dir(d) => &d.name,
            VirtualNode::File(f) => &f.name,
        };
        format!("<d:displayname>{}</d:displayname>", xml_escape(name))
    } else {
        String::new()
    };
    match node {
        VirtualNode::Dir(_) => format!(
            "<d:response><d:href>{}</d:href><d:propstat><d:prop>{display}<d:resourcetype><d:collection/></d:resourcetype><d:getlastmodified>{mtime}</d:getlastmodified></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>",
            xml_escape(href)
        ),
        VirtualNode::File(f) => format!(
            "<d:response><d:href>{}</d:href><d:propstat><d:prop>{display}<d:resourcetype/><d:getcontentlength>{}</d:getcontentlength><d:getlastmodified>{mtime}</d:getlastmodified></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>",
            xml_escape(href),
            f.size
        ),
    }
}

fn parse_byte_range(range_header: &str, file_size: u64) -> Option<(u64, u64)> {
    let rest = range_header.trim().strip_prefix("bytes=")?;
    let (raw_start, raw_end) = rest.split_once('-')?;
    if raw_start.is_empty() && raw_end.is_empty() {
        return None;
    }
    let (start, end) = if raw_start.is_empty() {
        let suffix: u64 = raw_end.parse().ok()?;
        (file_size.saturating_sub(suffix), file_size.saturating_sub(1))
    } else {
        let s: u64 = raw_start.parse().ok()?;
        let e: u64 = if raw_end.is_empty() {
            file_size.saturating_sub(1)
        } else {
            raw_end.parse::<u64>().ok()?.min(file_size.saturating_sub(1))
        };
        (s, e)
    };
    if start > end || start >= file_size {
        return None;
    }
    Some((start, end))
}

fn decode_rel_segments(pathname: &str, prefix: &str) -> Option<Vec<String>> {
    let rest = pathname
        .strip_prefix(prefix)
        .unwrap_or(pathname)
        .trim_matches('/');
    if rest.is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    for seg in rest.split('/') {
        let decoded = percent_decode_str(seg).decode_utf8().ok()?;
        out.push(decoded.into_owned());
    }
    Some(out)
}

fn render_html_dir(state: &AppState, segs: &[String], dir: &VirtualDir) -> Response<Body> {
    let title = if segs.is_empty() {
        "/".to_string()
    } else {
        format!("/{}/", segs.join("/"))
    };
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    for item in dir.children.values() {
        match item {
            VirtualNode::Dir(d) => dirs.push(d),
            VirtualNode::File(f) => files.push(f),
        }
    }
    let mut rows = Vec::new();
    if !segs.is_empty() {
        let parent_href = encode_segments("/http", &segs[..segs.len() - 1], true);
        rows.push(format!("<li><a href=\"{parent_href}\">../</a></li>"));
    } else {
        rows.push("<li><a href=\"/http/version.txt\">version.txt</a> | <a href=\"/status\">/status</a></li>".into());
    }
    for d in dirs {
        let mut child_segs = segs.to_vec();
        child_segs.push(d.name.clone());
        let href = encode_segments("/http", &child_segs, true);
        rows.push(format!("<li><a href=\"{href}\">{}/</a></li>", html_escape(&d.name)));
    }
    for f in files {
        let mut child_segs = segs.to_vec();
        child_segs.push(f.name.clone());
        let href = encode_segments("/http", &child_segs, false);
        let rel = child_segs.join("/");
        let sig = state.signer.sign(&rel);
        let strm_href = encode_segments(&format!("/strm/{sig}"), &child_segs, false);
        let mib = (f.size as f64) / 1_048_576.0;
        rows.push(format!(
            "<li><a href=\"{href}\">{}</a> ({mib:.1} MiB) <a href=\"{strm_href}\" style=\"color:#9ae6b4\">[strm]</a></li>",
            html_escape(&f.name)
        ));
    }
    let html = format!(
        "<!doctype html><meta charset=\"utf-8\"><title>{0}</title><style>body{{background:#111;color:#eee;font:14px/1.6 monospace;padding:16px}}a{{color:#7cc4ff;text-decoration:none}}a:hover{{text-decoration:underline}}</style><h3>{0}</h3><ul>{1}</ul>",
        html_escape(&title),
        rows.join("")
    );
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .body(Body::from(html))
        .unwrap()
}

async fn stream_virtual_file(
    state: &AppState,
    file: &VirtualFile,
    method: &Method,
    req_headers: &HeaderMap,
) -> Response<Body> {
    let range_hdr = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let parsed_range = range_hdr.and_then(|h| parse_byte_range(h, file.size));

    if range_hdr.is_some() && parsed_range.is_none() && file.size > 0 {
        return Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header(header::CONTENT_RANGE, format!("bytes */{}", file.size))
            .body(Body::from("Range Not Satisfiable"))
            .unwrap();
    }

    if *method == Method::HEAD {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_LENGTH, file.size.to_string())
            .header(header::LAST_MODIFIED, format_http_date(&file.mtime))
            .header(header::CONTENT_TYPE, "application/octet-stream")
            .body(Body::empty())
            .unwrap();
    }

    if file.size == 0 {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(header::CONTENT_LENGTH, "0")
            .body(Body::empty())
            .unwrap();
    }

    let file_key = format!("{}:{}:{}", file.provider.as_str(), file.rd_link, file.name);
    if let Some(retry_secs) = state.fs.cooldowns.remaining_secs(&file_key) {
        return Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header(header::RETRY_AFTER, retry_secs.to_string())
            .body(Body::from("Upstream starved cooldown active"))
            .unwrap();
    }

    let Some(provider) = state.fs.provider(file.provider) else {
        return Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::from("Provider unavailable"))
            .unwrap();
    };

    let (start, end) = parsed_range.unwrap_or((0, file.size - 1));
    let content_len = end - start + 1;

    let initial_url = match file.direct_url {
        Some(ref u) => u.clone(),
        None => match provider.unrestrict(&file.rd_link, false).await {
            Ok(u) => u.download,
            Err(err) => {
                state.fs.log(&format!("unrestrict error ({}): {err}", file.name));
                return Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .header(header::RETRY_AFTER, "10")
                    .body(Body::from(format!("Unrestrict failed: {err}")))
                    .unwrap();
            }
        },
    };

    let base_offset = match state.fs.resolve_zip_offset_lazy(file, &initial_url).await {
        Ok(off) => off,
        Err(err) => {
            let status = if err.is_transient() {
                StatusCode::SERVICE_UNAVAILABLE
            } else {
                StatusCode::BAD_GATEWAY
            };
            return Response::builder()
                .status(status)
                .header(header::RETRY_AFTER, "5")
                .body(Body::from(format!("Archive offset error: {err}")))
                .unwrap();
        }
    };

    let upstream_range = format!("bytes={}-{}", base_offset + start, base_offset + end);

    let try_candidates = |download_url: &str| {
        let candidates = provider.candidate_urls(download_url);
        let client = state.fs.client.clone();
        let range = upstream_range.clone();
        let prov = provider.clone();
        async move {
            let mut last_status = StatusCode::BAD_GATEWAY;
            for cand in candidates {
                let t0 = Instant::now();
                match client
                    .get(&cand)
                    .header(header::RANGE, &range)
                    .send()
                    .await
                {
                    Ok(resp) => {
                        let st = resp.status();
                        if st.is_success() || st.as_u16() == 206 {
                            prov.record_cdn_ok(&cand, t0.elapsed().as_millis() as u64);
                            return Ok(resp);
                        }
                        last_status = st;
                        if matches!(st.as_u16(), 404 | 410 | 429) || st.is_server_error() {
                            prov.mark_cdn_failed(&cand);
                            continue;
                        }
                        return Err(st);
                    }
                    Err(_) => {
                        prov.mark_cdn_failed(&cand);
                    }
                }
            }
            Err(last_status)
        }
    };

    let upstream = match try_candidates(&initial_url).await {
        Ok(resp) => resp,
        Err(_) => {
            let refreshed = match provider.unrestrict(&file.rd_link, true).await {
                Ok(u) => u.download,
                Err(err) => {
                    return Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .header(header::RETRY_AFTER, "15")
                        .body(Body::from(format!("Re-unrestrict failed: {err}")))
                        .unwrap();
                }
            };
            if refreshed == initial_url {
                return Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .header(header::RETRY_AFTER, "15")
                    .body(Body::from("Revoked link cooldown (RD 81s window)"))
                    .unwrap();
            }
            match try_candidates(&refreshed).await {
                Ok(resp) => resp,
                Err(st) => {
                    return Response::builder()
                        .status(StatusCode::BAD_GATEWAY)
                        .body(Body::from(format!("Upstream HTTP {st}")))
                        .unwrap();
                }
            }
        }
    };

    let ct = upstream
        .headers()
        .get(header::CONTENT_TYPE)
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static("application/octet-stream"));

    let mut builder = Response::builder()
        .status(if parsed_range.is_some() {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, content_len.to_string())
        .header(header::LAST_MODIFIED, format_http_date(&file.mtime))
        .header(header::CONTENT_TYPE, ct);

    if parsed_range.is_some() {
        builder = builder.header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{}", file.size));
    }

    let log_cb = state.log_fn.clone();
    let raw_stream = upstream
        .bytes_stream()
        .map_err(std::io::Error::other);
    let watched = StarvedReadStream::new(
        Box::pin(raw_stream),
        file_key,
        state.fs.cooldowns.clone(),
        Some(Arc::new(move |k: &str| {
            (log_cb)(&format!("starved read cutoff (<1 MiB/30s), 2m cooldown: {k}"));
        })),
    );
    builder.body(Body::from_stream(watched)).unwrap()
}

async fn handle_webdav(
    state: &AppState,
    prefix: &str,
    infuse_mode: bool,
    path: &str,
    method: &Method,
    headers: &HeaderMap,
) -> Response<Body> {
    if *method == Method::OPTIONS {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::ALLOW, "OPTIONS, GET, HEAD, PROPFIND, MOVE, DELETE")
            .header("DAV", "1")
            .body(Body::empty())
            .unwrap();
    }

    if *method == Method::PUT {
        return Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .body(Body::from("Read-only bytes"))
            .unwrap();
    }

    let Some(segs) = (if path == "/" {
        Some(Vec::new())
    } else {
        decode_rel_segments(path, prefix)
    }) else {
        return Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(Body::from("Bad Request"))
            .unwrap();
    };

    if method.as_str().eq_ignore_ascii_case("MOVE") {
        let Some(dest_hdr) = headers.get("destination").and_then(|v| v.to_str().ok()) else {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("Missing Destination header"))
                .unwrap();
        };
        let dest_path = dest_hdr
            .split_once("://")
            .and_then(|(_, rest)| rest.find('/').map(|i| &rest[i..]))
            .unwrap_or(dest_hdr);
        let Some(dst_segs) = decode_rel_segments(dest_path, prefix) else {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("Invalid Destination"))
                .unwrap();
        };
        let Some(new_name) = dst_segs.last() else {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("Empty Destination"))
                .unwrap();
        };
        return match state.fs.rename_release(&segs, new_name).await {
            Ok(()) => Response::builder().status(StatusCode::CREATED).body(Body::empty()).unwrap(),
            Err(err) => Response::builder()
                .status(StatusCode::CONFLICT)
                .body(Body::from(err.to_string()))
                .unwrap(),
        };
    }

    if *method == Method::DELETE {
        return match state.fs.delete_release(&segs).await {
            Ok(()) => Response::builder().status(StatusCode::NO_CONTENT).body(Body::empty()).unwrap(),
            Err(err) => Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(Body::from(err.to_string()))
                .unwrap(),
        };
    }

    let Some(node) = state.fs.resolve_path(&segs).await else {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::from("Not Found"))
            .unwrap();
    };

    if method.as_str().eq_ignore_ascii_case("PROPFIND") {
        let depth = headers
            .get("depth")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("1")
            .trim()
            .to_ascii_lowercase();
        let mut entries = vec![render_dav_entry(
            &encode_segments(prefix, &segs, node.is_dir()),
            &node,
            infuse_mode,
        )];
        if let VirtualNode::Dir(ref dir) = node
            && depth != "0"
        {
            for child in dir.children.values() {
                let mut child_segs = segs.clone();
                let child_name = match child {
                    VirtualNode::Dir(d) => &d.name,
                    VirtualNode::File(f) => &f.name,
                };
                child_segs.push(child_name.clone());
                let href = encode_segments(prefix, &child_segs, child.is_dir());
                entries.push(render_dav_entry(&href, child, infuse_mode));
            }
        }
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><d:multistatus xmlns:d=\"DAV:\">{}</d:multistatus>",
            entries.join("")
        );
        return Response::builder()
            .status(StatusCode::MULTI_STATUS)
            .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
            .body(Body::from(xml))
            .unwrap();
    }

    if *method == Method::GET || *method == Method::HEAD {
        return match node {
            VirtualNode::Dir(_) => Response::builder().status(StatusCode::OK).body(Body::empty()).unwrap(),
            VirtualNode::File(ref f) => stream_virtual_file(state, f, method, headers).await,
        };
    }

    Response::builder()
        .status(StatusCode::METHOD_NOT_ALLOWED)
        .body(Body::from("Method Not Allowed"))
        .unwrap()
}

async fn handle_request(State(state): State<Arc<AppState>>, req: Request<Body>) -> Response<Body> {
    let path = req.uri().path();
    let method = req.method();

    if path == "/health" {
        return Response::builder().status(StatusCode::OK).body(Body::from("ok")).unwrap();
    }

    if path == "/status" {
        let snap = state.fs.status().await;
        let json = serde_json::to_string_pretty(&snap).unwrap_or_else(|_| "{}".into());
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
            .body(Body::from(json))
            .unwrap();
    }

    if path == "/http/version.txt" || path == "/version.txt" {
        let body = format!("rd-dav v{}\n", env!("CARGO_PKG_VERSION"));
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from(body))
            .unwrap();
    }

    if path == "/" || path == "/dav" || path.starts_with("/dav/") {
        return handle_webdav(&state, "/dav", false, path, method, req.headers()).await;
    }

    if path == "/infuse" || path.starts_with("/infuse/") {
        return handle_webdav(&state, "/infuse", true, path, method, req.headers()).await;
    }

    if let Some(rest) = path.strip_prefix("/strm/") {
        let Some((sig, rel_enc)) = rest.split_once('/') else {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("Invalid /strm/ URL"))
                .unwrap();
        };
        let Some(segs) = decode_rel_segments(rel_enc, "") else {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("Bad Request"))
                .unwrap();
        };
        let rel = segs.join("/");
        if !state.signer.verify(&rel, sig) {
            return Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(Body::from("Invalid signature"))
                .unwrap();
        }
        let Some(VirtualNode::File(f)) = state.fs.resolve_path(&segs).await else {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Body::from("Not Found"))
                .unwrap();
        };
        return stream_virtual_file(&state, &f, method, req.headers()).await;
    }

    if let Some(rest) = path.strip_prefix("/strm-file/") {
        let trimmed = rest.strip_suffix(".strm").unwrap_or(rest);
        let Some(segs) = decode_rel_segments(trimmed, "") else {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("Bad Request"))
                .unwrap();
        };
        let Some(VirtualNode::File(_)) = state.fs.resolve_path(&segs).await else {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Body::from("Not Found"))
                .unwrap();
        };
        let rel = segs.join("/");
        let sig = state.signer.sign(&rel);
        let signed = encode_segments(&format!("{}/strm/{sig}", state.base_url), &segs, false);
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from(format!("{signed}\n")))
            .unwrap();
    }

    if path == "/http" || path.starts_with("/http/") {
        let Some(segs) = decode_rel_segments(path, "/http") else {
            return Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .body(Body::from("Bad Request"))
                .unwrap();
        };
        let Some(node) = state.fs.resolve_path(&segs).await else {
            return Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Body::from("Not Found"))
                .unwrap();
        };
        return match node {
            VirtualNode::Dir(ref d) => render_html_dir(&state, &segs, d),
            VirtualNode::File(ref f) if *method == Method::GET || *method == Method::HEAD => {
                stream_virtual_file(&state, f, method, req.headers()).await
            }
            _ => Response::builder()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .body(Body::from("Method Not Allowed"))
                .unwrap(),
        };
    }

    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .body(Body::from("Not Found"))
        .unwrap()
}

fn make_logger(log_file: Option<PathBuf>) -> Arc<dyn Fn(&str) + Send + Sync> {
    let file_handle = log_file.and_then(|p| {
        if let Some(parent) = p.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(p)
            .ok()
            .map(Mutex::new)
    });
    Arc::new(move |msg: &str| {
        let line = format!("{} [rd-dav] {msg}", Utc::now().format("%Y-%m-%dT%H:%M:%SZ"));
        if let Some(ref f) = file_handle
            && let Ok(mut guard) = f.lock()
        {
            let _ = writeln!(guard, "{line}");
        } else {
            eprintln!("{line}");
        }
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let cfg = load_app_config(cli.config.as_deref());
    let cache_dir = cli.cache_dir.unwrap_or_else(default_cache_dir);
    std::fs::create_dir_all(&cache_dir)?;

    let log_fn = make_logger(cli.log_file);
    let client = Client::builder()
        .pool_max_idle_per_host(16)
        .tcp_keepalive(Duration::from_secs(30))
        .build()?;

    let mut providers: Vec<Arc<dyn DebridProvider>> = Vec::new();
    let mut rd_provider: Option<Arc<RealDebridProvider>> = None;

    if let Some(rd_key) = load_key_from_sources(
        "REALDEBRID_API_KEY",
        "REALDEBRID_KEY_FILE",
        cli.key_file.as_deref(),
        "realdebrid_key.txt",
    ) {
        let rd = Arc::new(RealDebridProvider::new(rd_key, cache_dir.clone(), client.clone()));
        rd_provider = Some(rd.clone());
        providers.push(rd);
    }

    let ad_cli_path = cli
        .alldebrid_key_file
        .or_else(|| cfg.alldebrid_key_file.as_ref().map(PathBuf::from));
    if let Some(ad_path) = ad_cli_path.as_deref()
        && let Some(ad_key) = load_key_from_sources("ALLDEBRID_API_KEY", "ALLDEBRID_KEY_FILE", Some(ad_path), "alldebrid_key.txt")
    {
        providers.push(Arc::new(AllDebridProvider::new(ad_key, client.clone())));
    } else if std::env::var("ALLDEBRID_API_KEY").is_ok_and(|v| !v.trim().is_empty())
        && let Some(ad_key) = load_key_from_sources("ALLDEBRID_API_KEY", "ALLDEBRID_KEY_FILE", None, "alldebrid_key.txt")
    {
        providers.push(Arc::new(AllDebridProvider::new(ad_key, client.clone())));
    }

    if providers.is_empty() {
        anyhow::bail!("No debrid provider configured (place realdebrid_key.txt next to rd-dav or pass --key-file)");
    }

    let cdn_hosts_fn: Arc<dyn Fn() -> Vec<rd_cdn::RankedHost> + Send + Sync> = match rd_provider {
        Some(ref rd) => {
            let cdn = rd.cdn.clone();
            Arc::new(move || cdn.ranked_hosts())
        }
        None => Arc::new(Vec::new),
    };

    let categorizer = Categorizer::from_config(&cfg);
    let signer = Arc::new(StrmSigner::load_or_create(&cache_dir)?);
    let fs = Arc::new(VirtualFs::new(
        client,
        providers,
        cache_dir,
        categorizer,
        log_fn.clone(),
        cdn_hosts_fn,
    )?);

    let addr: SocketAddr = format!("{}:{}", cli.host, cli.port).parse()?;
    let base_url = format!("http://{addr}");

    let bg_fs = fs.clone();
    let refresh_every = Duration::from_secs(cli.refresh_sec.max(5));
    tokio::spawn(async move {
        bg_fs.refresh().await;
        let mut interval = tokio::time::interval(refresh_every);
        interval.tick().await;
        loop {
            interval.tick().await;
            bg_fs.refresh().await;
        }
    });

    let state = Arc::new(AppState {
        fs: fs.clone(),
        signer,
        base_url,
        log_fn: log_fn.clone(),
    });

    fs.log(&format!("v{} listening on http://{addr}/dav/ (/infuse/, /http/, /strm/, /status)", env!("CARGO_PKG_VERSION")));
    let app = Router::new().fallback(any(handle_request)).with_state(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            if let Some(ref rd) = rd_provider {
                rd.flush_link_cache().await;
            }
        })
        .await?;
    Ok(())
}
