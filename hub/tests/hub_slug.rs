//! The hub's short name (v2.14.0) in the real server: kept over restarts, announced on
//! `/healthz`, and a standalone hub without a name does not start.

mod support;

use std::process::Command;

use serde_json::{json, Value};
use support::*;

fn data_dir() -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("orgtree-hub-slug-{}", token_hex16()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

async fn health(hub: &std::sync::Arc<mailhub::Hub>) -> Value {
    Call::new("GET", "/healthz").send(hub).await.json()
}

#[tokio::test]
async fn the_short_name_is_kept_and_announced() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hub_slug").await;
    let data = data_dir();
    let start = |vars: &'static [(&'static str, &'static str)]| {
        let (url, data) = (url.clone(), data.clone());
        async move { hub(&url, &data, vars).await }
    };

    let first = start(&[("HUB_NAME", "Star Hub")]).await;
    let h = health(&first).await;
    assert_eq!((&h["name"], &h["slug"], &h["former_slugs"]), (&json!("Star Hub"), &json!("star-hub"), &json!([])));
    let id = h["hub_id"].clone();
    drop(first);

    let renamed = start(&[("HUB_NAME", "Galaxy")]).await;
    let h = health(&renamed).await;
    assert_eq!((&h["name"], &h["slug"]), (&json!("Galaxy"), &json!("star-hub")), "a new name keeps the short name");
    drop(renamed);

    let set = start(&[("HUB_NAME", "Galaxy"), ("HUB_SLUG", "galaxy")]).await;
    let h = health(&set).await;
    assert_eq!((&h["slug"], &h["former_slugs"], &h["hub_id"]), (&json!("galaxy"), &json!(["star-hub"]), &id));
    drop(set);

    // a secure hub tells strangers its name, not its history
    let secure = start(&[("HUB_NAME", "Galaxy"), ("HUB_SECURE", "1")]).await;
    let h = health(&secure).await;
    assert_eq!(h["slug"], json!("galaxy"));
    assert!(h.get("former_slugs").is_none(), "{h}");
    drop(secure);
    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn a_hub_without_a_name_stops_before_it_touches_the_database() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hub_noname").await;
    let data = data_dir();
    let run = |args: &[&str], vars: &[(&str, &str)]| {
        let mut c = Command::new(env!("CARGO_BIN_EXE_orgtree-mailhub"));
        c.args(args).env("HUB_DATABASE_URL", &url).env("HUB_DATA", &data).env("HUB_PORT", "0").env("HUB_BIND", "127.0.0.1").env_remove("HUB_NAME").env_remove("HUB_SLUG");
        c.envs(vars.iter().copied());
        let out = c.output().unwrap();
        (out.status.success(), String::from_utf8_lossy(&out.stderr).into_owned())
    };
    for vars in [&[][..], &[("HUB_NAME", "  ")]] {
        let (ok, err) = run(&["serve"], vars);
        assert!(!ok && err.contains("HUB_NAME is not set: give this hub a name"), "{err}");
    }
    let (ok, err) = run(&["serve"], &[("HUB_NAME", "事務所")]);
    assert!(!ok && err.contains("set HUB_SLUG"), "{err}");
    let db = sql_client(&url).await;
    let made: i64 = db.query_one("SELECT count(*) FROM pg_tables WHERE schemaname = 'mailhub'", &[]).await.unwrap().get(0);
    assert_eq!(made, 0, "a hub that can't start must not prepare or upgrade its database");

    // the operator's commands need no name
    let (ok, err) = run(&["migrate"], &[]);
    assert!(ok, "{err}");
    let (ok, err) = run(&["token", "list", "--json"], &[]);
    assert!(ok, "{err}");
    let _ = std::fs::remove_dir_all(&data);
}
