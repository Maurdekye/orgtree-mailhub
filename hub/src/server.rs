//! Startup and the listeners: the full app on `HUB_BIND:HUB_PORT` and, when
//! `HUB_PUBLIC` is set, the API-only public listener on
//! `HUB_PUBLIC_BIND:HUB_PUBLIC_PORT` (7371), exactly as `mailhub.serve` did.

use std::future::IntoFuture;
use std::sync::Arc;

use anyhow::{Context, Result};
use axum::body::Body;
use axum::extract::{Request, State};
use axum::Router;
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::api::{self, Hub};
use crate::config::Config;
use crate::db::Db;
use crate::presence::Presence;
use crate::{blobs, clock, import, log, sweep};

/// Everything up to (not including) the listeners: database, schema, the
/// one-time v1 import, leftover partial uploads.
#[tracing::instrument(level = "debug", skip_all)]
pub async fn prepare(cfg: Config) -> Result<Arc<Hub>> {
    crate::slug::require_name(&cfg)?;
    std::fs::create_dir_all(cfg.blob_dir()).with_context(|| format!("could not create {}", cfg.blob_dir().display()))?;
    let db = Db::new(&cfg)?;
    let slug = crate::slug::read(&cfg, &db).await?;
    let version = db.migrate().await.context("could not prepare the database")?;
    tracing::info!(version, "database schema ready");
    crate::slug::keep(&db, &slug).await.context("could not keep the hub's short name")?;
    if let Some(report) = import::auto_import(&cfg, &db).await.context("importing the v1 store failed")? {
        log::line(&json!({ "ts": clock::now_iso(), "import_sqlite": report.json }));
    }
    if crate::restored::run(&cfg, &db).await? {
        log::line(&json!({ "ts": clock::now_iso(), "restored": cfg.restored }));
    }
    let removed = blobs::clean_partials(&cfg.blob_dir());
    if removed > 0 {
        tracing::info!(removed, "removed partial uploads left by a previous run");
    }
    let hub_id = crate::tokens::ensure_hub_id(&db).await.context("could not initialize hub_id")?;
    let route_key = Some(crate::route_history::signer(&db, &hub_id).await?);
    let watch_stop = CancellationToken::new();
    let hub = Arc::new(Hub {
        cfg,
        route_keys: crate::route_history::public::receiver(&db, &hub_id).await?,
        db,
        hub_id,
        slug,
        route_key,
        presence: Presence::default(),
        typing: Default::default(),
        shutdown: CancellationToken::new(),
        writing: papaya::HashSet::new(),
        door: std::sync::OnceLock::new(),
        push_dns: Arc::new(tokio::sync::Semaphore::new(8)),
        push_delivery_dns: Arc::new(tokio::sync::Semaphore::new(4)),
        push_dns_addresses: Arc::new(papaya::HashSet::new()),
        translate: Default::default(),
        streams: Default::default(),
        blocks: Default::default(),
        lockdown: Default::default(),
        reactions_rate: Default::default(),
        tokens: Default::default(),
        _watch_stop: api::CancelOnDrop(watch_stop.clone()),
        feed_fanout: Arc::new(tokio::sync::Notify::new()),
        feed_viewers: Default::default(),
        routes: Default::default(),
        checked: Default::default(),
    });
    // v2.10.0 (`secure_hubs`): load access tokens and start LISTEN before returning
    hub.tokens.load_initial(&hub.cfg, &hub.db).await.context("could not load access tokens")?;
    let watch_ready = crate::tokens::spawn_watch_loop(&hub, watch_stop);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), watch_ready).await;
    // v2.11.0: spreads feed changes to subscribers' news and push (in
    // prepare, so the hub tests run it too; holds only a Weak<Hub>)
    crate::feeds::fanout::spawn(&hub);
    // v2.6.0: who blocks whom (the mirror for heartbeats and sync prints)
    {
        let c = hub.db.get().await.context("could not read the blocks")?;
        hub.blocks.load(&c).await.context("could not read the blocks")?;
        // v2.6.0: who is in lockdown
        hub.lockdown.load(&c).await.context("could not read the lockdowns")?;
        crate::receiver_routes::adopt(&c).await.context("could not read the devices")?;
    }
    // v2.3.0 / v2.8.0: each address's chosen status and devices' last use, so
    // busy and chosen status hold across a restart
    if let Err(e) = api::sync::seed_presence(&hub).await {
        tracing::warn!(error = %format!("{e:#}"), "could not read presence state; clients count from now");
    }
    Ok(hub)
}

/// The relay-only door's listener, when `HUB_PUBLIC` asks for one. Where it
/// actually listens is kept for /healthz, which names it on the main port.
pub async fn bind_door(hub: &Hub) -> Result<Option<tokio::net::TcpListener>> {
    if !hub.cfg.public {
        return Ok(None);
    }
    let listener = tokio::net::TcpListener::bind((hub.cfg.public_bind.as_str(), hub.cfg.public_port))
        .await
        .with_context(|| format!("could not listen on {}:{}", hub.cfg.public_bind, hub.cfg.public_port))?;
    let _ = hub.door.set(listener.local_addr()?);
    Ok(Some(listener))
}

async fn full(State(hub): State<Arc<Hub>>, req: Request<Body>) -> api::Resp {
    api::dispatch(hub, req).await
}

async fn public(State(hub): State<Arc<Hub>>, req: Request<Body>) -> api::Resp {
    api::dispatch_public(hub, req).await
}

pub fn full_app(hub: Arc<Hub>) -> Router {
    Router::new().fallback(full).with_state(hub)
}

pub fn public_app(hub: Arc<Hub>) -> Router {
    Router::new().fallback(public).with_state(hub)
}

pub async fn serve(cfg: Config) -> Result<()> {
    log::init_stdout();
    log::init_tracing(cfg.verbose);
    crate::slug::require_name(&cfg)?;
    // presence and wake-ups live in this process: one hub per database
    let _claim = Db::claim_instance(&cfg).await?;
    let hub = prepare(cfg).await?;
    let full_listener = tokio::net::TcpListener::bind((hub.cfg.bind.as_str(), hub.cfg.port))
        .await
        .with_context(|| format!("could not listen on {}:{}", hub.cfg.bind, hub.cfg.port))?;
    let public_listener = bind_door(&hub).await?;
    log::line(&json!({ "ts": clock::now_iso(), "hub": hub.cfg.hub_name, "retention_days": hub.cfg.retention_days }));
    tracing::info!(bind = %hub.cfg.bind, port = hub.cfg.port, public = hub.cfg.public, "mail hub listening");
    if hub.cfg.old_multihub_setting {
        tracing::info!("HUB_MULTIHUB is ignored: since 2.13.0 every hub carries messages sent through several hubs. You can take it out of this hub's settings.");
    }
    // Hubchat Web: say at start which pages may call (the runtime file can change it later)
    match crate::web::origins(&hub.cfg) {
        crate::web::Origins::None => {}
        list => tracing::info!(origins = ?list, "web pages on this list may call the hub from a browser"),
    }
    tokio::spawn(sweep::sweep_loop(hub.clone()));
    tokio::spawn(api::sync::presence_loop(hub.clone()));
    let push_task = tokio::spawn(crate::push::run(hub.clone()));
    tokio::spawn(crate::translate::run(hub.clone()));
    // v2.11.0: warns once when a hub that ran secure now runs open (piece A3)
    tokio::spawn(crate::feeds::admin::watch_admission(hub.clone()));
    {
        let hub = hub.clone();
        tokio::spawn(async move {
            shutdown_signal().await;
            tracing::info!("shutting down");
            hub.shutdown.cancel();
            hub.presence.wake_all();
        });
    }
    let stop = hub.shutdown.clone();
    // Both doors are bound and the stored devices are read: from here on the hub
    // counts how long it has been listening for devices (`listening_ms`).
    hub.listening();
    let full = axum::serve(
        full_listener,
        full_app(hub.clone()).into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(stop.clone().cancelled_owned());
    let result = match public_listener {
        Some(pl) => {
            let public = axum::serve(
                pl,
                public_app(hub.clone()).into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(stop.cancelled_owned());
            let (a, b) = tokio::join!(full.into_future(), public.into_future());
            a.and(b)
        }
        None => full.await,
    };
    hub.shutdown.cancel();
    let _ = push_task.await;
    result.map_err(Into::into)
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async { match term.as_mut() { Some(t) => { t.recv().await; } None => std::future::pending().await } } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// `orgtree-mailhub healthcheck`: the container healthcheck (v1 ran a second
/// Python for it). GET /healthz on the local full listener; exit 0 on 200.
pub async fn healthcheck(port: u16) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let go = async {
        let mut s = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.ok()?;
        s.write_all(b"GET /healthz HTTP/1.0\r\nHost: 127.0.0.1\r\n\r\n").await.ok()?;
        let mut buf = vec![0u8; 64];
        let n = s.read(&mut buf).await.ok()?;
        let head = String::from_utf8_lossy(&buf[..n]).to_string();
        Some(head.starts_with("HTTP/1.1 200") || head.starts_with("HTTP/1.0 200"))
    };
    matches!(tokio::time::timeout(std::time::Duration::from_secs(3), go).await, Ok(Some(true)))
}
