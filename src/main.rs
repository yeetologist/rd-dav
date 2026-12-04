use chrono::Utc;
use clap::Parser;
use rd_dav::config::{Categorizer, load_app_config};
use rd_dav::provider::{
    AllDebridProvider, DebridProvider, RealDebridProvider, load_key_from_sources,
};
use rd_dav::rd_cdn::RankedHost;
use rd_dav::strm::StrmSigner;
use rd_dav::vfs::VirtualFs;
use rd_dav::{AppState, build_router};
use reqwest::Client;
use std::fs::OpenOptions;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(
    name = "rd-dav",
    about = "Real-Debrid & AllDebrid WebDAV + store-mode RAR/ZIP streaming server"
)]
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
        let rd = Arc::new(RealDebridProvider::new(
            rd_key,
            cache_dir.clone(),
            client.clone(),
        ));
        rd_provider = Some(rd.clone());
        providers.push(rd);
    }

    let ad_cli_path = cli
        .alldebrid_key_file
        .or_else(|| cfg.alldebrid_key_file.as_ref().map(PathBuf::from));
    if let Some(ad_path) = ad_cli_path.as_deref()
        && let Some(ad_key) = load_key_from_sources(
            "ALLDEBRID_API_KEY",
            "ALLDEBRID_KEY_FILE",
            Some(ad_path),
            "alldebrid_key.txt",
        )
    {
        providers.push(Arc::new(AllDebridProvider::new(ad_key, client.clone())));
    } else if std::env::var("ALLDEBRID_API_KEY").is_ok_and(|v| !v.trim().is_empty())
        && let Some(ad_key) = load_key_from_sources(
            "ALLDEBRID_API_KEY",
            "ALLDEBRID_KEY_FILE",
            None,
            "alldebrid_key.txt",
        )
    {
        providers.push(Arc::new(AllDebridProvider::new(ad_key, client.clone())));
    }

    if providers.is_empty() {
        anyhow::bail!(
            "No debrid provider configured (place realdebrid_key.txt next to rd-dav or pass --key-file)"
        );
    }

    let cdn_hosts_fn: Arc<dyn Fn() -> Vec<RankedHost> + Send + Sync> = match rd_provider {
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

    fs.log(&format!(
        "v{} listening on http://{addr}/dav/ (/infuse/, /http/, /strm/, /status)",
        env!("CARGO_PKG_VERSION")
    ));
    let app = build_router(state);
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
