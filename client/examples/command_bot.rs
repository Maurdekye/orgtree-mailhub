//! Minimal deterministic Mail hub command bot example (`system/ping`).
//!
//! Usage:
//!   HUB_URL=http://127.0.0.1:7378 BOT_STATE_DIR=./bot-state cargo run -p orgtree-mailhub-client --example command_bot
//!
//! Demonstrates:
//! - Persistent owner-only credential generation/loading (never logged)
//! - Capability negotiation via `/healthz`
//! - Registration with `ClientKind::System(Some("ping"))`
//! - Crash-safe event loop via `ConnectorRunner` + atomic `FileCursorStore`
//! - Deterministic idempotent reply IDs (`MessageId::deterministic`)
//! - Thread-aware replies (`send_in_thread` vs `send`)
//! - Graceful Ctrl-C shutdown via `CancelToken` (closes WebSocket with code 1000)

#[cfg(target_arch = "wasm32")]
fn main() {}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use std::path::{Path, PathBuf};

    use mailhub_client::{
        Auth, CancelToken, ClientKind, ConnectorConfig, ConnectorRunner, FileCursorStore,
        HubClient, Identity, MessageId, ReceiptBatch, RegisterRequest, SendRequest, SyncChange,
        SyncConfig, ThreadSendRequest,
    };

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let hub_url = std::env::var("HUB_URL").unwrap_or_else(|_| "http://127.0.0.1:7378".to_string());
    let state_dir = PathBuf::from(
        std::env::var("BOT_STATE_DIR").unwrap_or_else(|_| "./ping-bot-state".to_string()),
    );
    std::fs::create_dir_all(&state_dir)?;

    let identity = load_or_create_identity(&state_dir.join("identity.json"))?;
    let cancel = CancelToken::new();

    let client = HubClient::builder(&hub_url)?
        .auth(Auth::Shared(identity.clone()))
        .client_label("ping-bot/0.1")
        .cancel_token(cancel.clone())
        .build()?;

    // Probe capabilities and register.
    let caps = client.capabilities().await?;
    tracing::info!(
        hub = %caps.health.name,
        version = ?caps.version(),
        stream = caps.stream,
        threads = caps.threads,
        "connected to mail hub"
    );

    client
        .register(
            RegisterRequest::new("Ping Bot")
                .kind(ClientKind::System(Some("ping".into())))
                .about("Deterministic command bot: /ping, /help")
                .allow_legacy_fallback(true),
        )
        .await?;
    tracing::info!(slug = %identity.slug(), "registered bot identity");

    // Wire Ctrl-C into CancelToken so the runner exits cleanly and sends WS Close(1000).
    let ctrl_cancel = cancel.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            tracing::info!("shutdown requested");
            ctrl_cancel.cancel();
        }
    });

    let runner = ConnectorRunner::new(
        client,
        ConnectorConfig::new(
            SyncConfig::new("ping-bot-1")
                .device_name("Ping Bot")
                .start_now_if_empty(true)
                .threads(caps.threads),
        ),
        FileCursorStore::new(state_dir.join("cursors.json")),
    );

    let bot_slug = identity.slug().to_string();
    runner
        .run(move |client, batch| {
            let bot_slug = bot_slug.clone();
            let hub_name = batch.name.clone();
            let changes = batch.changes.clone();
            async move {
                let mut read_ids = Vec::new();
                for change in &changes {
                    let SyncChange::Message(msg) = change else {
                        continue;
                    };
                    if msg.from == bot_slug {
                        continue;
                    }
                    // Strict deterministic command parser on untrusted peer body.
                    let reply = match msg.body.trim() {
                        "/ping" => Some(format!("pong (hub={hub_name})")),
                        "/help" => Some("Commands: /ping, /help".to_string()),
                        _ => None,
                    };
                    if let Some(text) = reply {
                        let reply_id = MessageId::deterministic("ping-bot-reply", &msg.id);
                        let res = match &msg.thread {
                            Some(thread) => {
                                client
                                    .send_in_thread(
                                        ThreadSendRequest::new(&msg.from, thread, text)
                                            .id(reply_id)
                                            .reply_to(&msg.id),
                                    )
                                    .await
                            }
                            None => {
                                client
                                    .send(
                                        SendRequest::new(&msg.from, text)
                                            .id(reply_id)
                                            .reply_to(&msg.id),
                                    )
                                    .await
                            }
                        };
                        match res {
                            Ok(outcome) => {
                                tracing::info!(
                                    to = %msg.from,
                                    thread = ?msg.thread,
                                    id = %outcome.id,
                                    duplicate = outcome.duplicate,
                                    "replied to command"
                                );
                                read_ids.push(msg.id.clone());
                            }
                            Err(err) => {
                                tracing::warn!(peer = %msg.from, error = %err, "reply refused or failed");
                            }
                        }
                    }
                }
                if !read_ids.is_empty() {
                    let _ = client.send_receipts(ReceiptBatch::new().read(read_ids)).await;
                }
                Ok(())
            }
        })
        .await?;

    return Ok(());

    #[derive(serde::Serialize, serde::Deserialize)]
    struct StoredIdentity {
        slug: String,
        secret: String,
    }

    fn load_or_create_identity(path: &Path) -> Result<Identity, Box<dyn std::error::Error>> {
        if path.exists() {
            let raw = std::fs::read_to_string(path)?;
            let stored: StoredIdentity = serde_json::from_str(&raw)?;
            return Ok(Identity::from_parts(stored.slug, stored.secret)?);
        }
        let id = Identity::generate("ping-bot", None)?;
        let stored = StoredIdentity {
            slug: id.slug().to_string(),
            secret: id.secret().expose_secret().to_string(),
        };
        let bytes = serde_json::to_vec_pretty(&stored)?;
        #[cfg(unix)]
        {
            use std::io::Write;
            use std::os::unix::fs::OpenOptionsExt;
            let mut f = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(path)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        #[cfg(not(unix))]
        {
            std::fs::write(path, bytes)?;
        }
        Ok(id)
    }
}
