mod cli;
mod copies;
mod delivery;
mod feed_listen;
mod feeds;
mod history;
mod network;
mod settings;
mod store;
mod threads;

use anyhow::{bail, ensure, Result};
use mailhub_client::{Auth, HubClient, Identity, MessageId, Secret};
use network::*;
use serde_json::{json, Value as V};
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet},
    env, fs,
    io::{self, BufRead, IsTerminal, Write},
    path::PathBuf,
    time::{Duration, Instant},
};
use store::{name, norm, now, Store};

fn s<'a>(v: &'a V, k: &str) -> &'a str {
    v[k].as_str().unwrap_or("")
}
fn list<'a>(v: &'a V, k: &str) -> &'a [V] {
    v[k].as_array().map(Vec::as_slice).unwrap_or_default()
}
fn error(e: impl ToString) -> V {
    json!({"error":e.to_string()})
}
fn flag(v: &V) -> Option<bool> {
    match v {
        V::Null => Some(false),
        V::Bool(b) => Some(*b),
        V::Number(n) => Some(n.as_f64() != Some(0.)),
        V::String(x) => match x.trim().to_lowercase().as_str() {
            "" | "0" | "false" | "no" | "off" => Some(false),
            "1" | "true" | "yes" | "on" => Some(true),
            _ => None,
        },
        _ => None,
    }
}
struct Profile {
    name: String,
    id: Identity,
    hubs: Vec<String>,
    fresh: bool,
}
struct App {
    store: Store,
    current: String,
    clients: RefCell<HashMap<(String, String), HubClient>>,
    streams: RefCell<HashMap<(String, String), delivery::Stream>>,
}
impl App {
    fn active(&self, n: &str) -> String {
        if n.is_empty() {
            self.current.clone()
        } else {
            name(n)
        }
    }
    async fn dispatch(&mut self, tool: &str, a: &V) -> Result<V> {
        if tool == "hub_register" {
            let n = self.active(s(a, "name"));
            let Some(p) = self.store.identity(&n, true)? else {
                bail!("no name chosen yet — call hub_register with a name (it becomes part of your permanent address)")
            };
            self.current = n;
            return self.register(&p).await;
        }
        let Some(p) = self.store.identity(&self.current, false)? else {
            bail!("not registered — call hub_register with this session's self-chosen name first (pick one from your purpose; reuse it every session)")
        };
        Ok(match tool {
            "hub_list" => self.roster(&p).await,
            "hub_send" => self.send(&p, a).await?,
            "hub_threads" => self.threads(&p, a).await?,
            "hub_unregister" => self.unregister(&p).await,
            "hub_fetch" => self.fetch(&p, s(a, "id"), s(a, "dir")).await?,
            "hub_history" => self.history(&p, a).await?,
            "hub_message" => self.message(&p, s(a, "id").trim()).await?,
            "hub_react" => self.react(&p, a).await?,
            "hub_feed" => self.feed(&p, a, false).await?,
            "hub_hubs" => self.edit(&p, s(a, "add"), s(a, "remove")).await?,
            "hub_read" | "hub_wait" => {
                let wait = if tool == "hub_wait" {
                    a["timeout"]
                        .as_f64()
                        .or_else(|| s(a, "timeout").parse().ok())
                        .unwrap_or(0.)
                        .clamp(0., 55.)
                } else {
                    0.
                };
                self.read(&p, wait).await
            }
            _ => error(format!("unknown tool '{tool}'")),
        })
    }
    async fn serve(&mut self) -> Result<()> {
        let tools: V = serde_json::from_str(include_str!("tools.json"))?;
        for line in io::stdin().lock().lines() {
            let Ok(msg) = serde_json::from_str::<V>(&line?) else {
                continue;
            };
            let id = &msg["id"];
            let result = match s(&msg, "method") {
                "initialize" => {
                    json!({"protocolVersion":"2024-11-05","capabilities":{"tools":{}},"serverInfo":{"name":"mailhub","version":"1.0"},"instructions":include_str!("instructions.txt").trim()})
                }
                "tools/list" => json!({"tools":tools}),
                "tools/call" => {
                    let p = &msg["params"];
                    let out = self
                        .dispatch(s(p, "name"), &p["arguments"])
                        .await
                        .unwrap_or_else(error);
                    json!({"content":[{"type":"text","text":out.to_string()}]})
                }
                _ if id.is_null() => continue,
                _ => json!({}),
            };
            println!("{}", json!({"jsonrpc":"2.0","id":id,"result":result}));
            io::stdout().flush()?;
        }
        Ok(())
    }
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let args: Vec<_> = env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("--version" | "-V") => {
            println!("hubtool {}", env!("CARGO_PKG_VERSION"));
            return std::process::ExitCode::SUCCESS;
        }
        Some("--help" | "-h") => {
            cli::usage(cli::HELP);
            return std::process::ExitCode::SUCCESS;
        }
        _ => {}
    }
    let result = async {
        if args.first().is_some_and(|x| x == "preapprove") {
            return settings::preapprove(&args);
        }
        let mut app = App {
            store: Store::open()?,
            current: name(&env::var("MAILHUB_NAME").unwrap_or_default()),
            clients: RefCell::new(HashMap::new()),
            streams: RefCell::new(HashMap::new()),
        };
        if args.is_empty() {
            app.serve().await?;
            Ok(0)
        } else {
            app.cli(&args).await
        }
    }
    .await;
    result
        .unwrap_or_else(|e: anyhow::Error| cli::output(error(e)))
        .into()
}
