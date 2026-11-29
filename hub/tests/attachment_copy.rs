//! Copying a stored file (feature `attachment-copy`, v2.6.1): whoever may
//! download an attachment may ask the hub for a copy of their own, to send
//! on in a new message, so forwarding a file never needs its bytes on the
//! forwarder's device (docs/v2-additions.md "Copying a stored file").
//!
//!     HUB_TEST_PG=<folder> cargo test --test attachment_copy -- --nocapture

mod support;

use std::sync::Arc;

use mailhub::Hub;
use serde_json::json;
use support::*;

type Id = (String, String);

async fn register(hub: &Arc<Hub>, name: &str) -> Id {
    let id = (format!("{name}.copy.{}", token_hex3()), token_hex16());
    let r = Call::new("POST", "/api/register")
        .auth(pair(&id.0, &id.1))
        .json(json!({ "slug": id.0, "org_name": name, "username": "copy", "kind": "person" }))
        .send(hub)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    id
}

async fn upload(hub: &Arc<Hub>, who: &Id, name: &str, bytes: &[u8]) -> String {
    let r = Call::new("POST", &format!("/api/attachments?name={name}")).auth(pair(&who.0, &who.1)).content(bytes.to_vec()).send(hub).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()["id"].as_str().unwrap().to_string()
}

async fn send(hub: &Arc<Hub>, from: &Id, to: &Id, id: &str, files: &[&str]) -> Resp {
    Call::new("POST", "/api/send").auth(pair(&from.0, &from.1)).json(json!({ "id": id, "to": to.0, "body": id, "attachments": files })).send(hub).await
}

async fn get(hub: &Arc<Hub>, who: &Id, aid: &str) -> Resp {
    Call::new("GET", &format!("/api/attachments/{aid}")).auth(pair(&who.0, &who.1)).send(hub).await
}

async fn copy(hub: &Arc<Hub>, who: &Id, from: &str) -> Resp {
    Call::new("POST", "/api/attachments/copy").auth(pair(&who.0, &who.1)).json(json!({ "from": from })).send(hub).await
}

async fn delete(hub: &Arc<Hub>, who: &Id, id: &str) -> Resp {
    Call::new("DELETE", &format!("/api/messages/{id}")).auth(pair(&who.0, &who.1)).send(hub).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn attachment_copy() {
    let pg = TestPg::start();
    let url = pg.fresh_db("hubcopy").await;
    let data = std::env::temp_dir().join(format!("orgtree-hub-copy-{}", token_hex16()));
    std::fs::create_dir_all(&data).unwrap();
    let hub = hub(&url, &data, &[("HUB_RETENTION_DAYS", "")]).await;
    let sql = sql_client(&url).await;
    let (ann, bob, carl, dave) = (register(&hub, "ann").await, register(&hub, "bob").await, register(&hub, "carl").await, register(&hub, "dave").await);

    // ------------------------------------------- ann sends bob a file
    let bytes: Vec<u8> = (0..200_000usize).map(|i| (i * 13 % 251) as u8).collect();
    let original = upload(&hub, &ann, "report.pdf", &bytes).await;
    assert_eq!(send(&hub, &ann, &bob, "orig", &[&original]).await.code(), 200);
    let r = get(&hub, &bob, &original).await;
    assert_eq!((r.code(), r.body.to_vec() == bytes), (200, true), "POSITIVE CONTROL: the recipient downloads the file");
    assert_eq!(get(&hub, &carl, &original).await.code(), 403, "POSITIVE CONTROL: a third address may not download it");
    // what forwarding had to do before: the recipient cannot attach the file it was sent
    let r = send(&hub, &bob, &carl, "direct", &[&original]).await;
    assert_eq!(r.code(), 422, "POSITIVE CONTROL: a send still refuses a file its sender does not own: {}", r.text());
    println!("  ok  controls: download by the recipient, 403 for a third address, no send of another's file");

    // ------------------------------------------------------- the feature
    let h = Call::new("GET", "/healthz").send(&hub).await.json();
    assert!(h["features"].as_array().unwrap().contains(&json!("attachment-copy")), "{h}");

    // -------------------------- bob copies it on the hub and forwards it
    let r = copy(&hub, &bob, &original).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let made = r.json();
    let forwarded = made["id"].as_str().unwrap().to_string();
    assert_ne!(forwarded, original);
    assert_eq!((made["bytes"].clone(), made["name"].clone()), (json!(bytes.len()), json!("report.pdf")));
    let row = sql.query_one("SELECT owner_slug, message_id, name, bytes FROM attachments WHERE id = $1", &[&forwarded]).await.unwrap();
    assert_eq!((row.get::<_, String>(0), row.get::<_, Option<String>>(1), row.get::<_, String>(2), row.get::<_, i64>(3)), (bob.0.clone(), None, "report.pdf".to_string(), bytes.len() as i64));
    assert_eq!(get(&hub, &carl, &forwarded).await.code(), 403, "an unsent copy is its owner's alone");
    let r = send(&hub, &bob, &carl, "fwd", &[&forwarded]).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let r = get(&hub, &carl, &forwarded).await;
    assert_eq!((r.code(), r.body.to_vec() == bytes), (200, true), "the new recipient fetches the same bytes");
    assert_eq!(get(&hub, &carl, &original).await.code(), 403, "the forward opened the original to its recipient");
    println!("  ok  the recipient of a file copies it on the hub and sends it on; the third address fetches the same bytes");

    // ------------------------------------------------------ nobody else
    assert_eq!(copy(&hub, &dave, &original).await.code(), 403, "a stranger copied the original");
    assert_eq!(copy(&hub, &dave, &forwarded).await.code(), 403, "a stranger copied the copy");
    assert_eq!(get(&hub, &dave, &forwarded).await.code(), 403, "a stranger fetched the copy");
    assert_eq!(get(&hub, &ann, &forwarded).await.code(), 403, "the original's sender fetched a copy that was not sent to them");
    assert_eq!(Call::new("POST", "/api/attachments/copy").json(json!({ "from": original })).send(&hub).await.code(), 401);
    assert_eq!(copy(&hub, &bob, "0123456789abcdef0123456789abcdef").await.code(), 404);
    assert_eq!(Call::new("POST", "/api/attachments/copy").auth(pair(&bob.0, &bob.1)).json(json!({})).send(&hub).await.code(), 422);
    let count: i64 = sql.query_one("SELECT count(*) FROM attachments", &[]).await.unwrap().get(0);
    assert_eq!(count, 2, "a refused copy left a row");
    println!("  ok  403 for anyone who may not download it, 401 unsigned, 404 unknown, 422 without `from`");

    // ---------------------------------- the sender copies their own file
    let r = copy(&hub, &ann, &original).await;
    assert_eq!(r.code(), 200, "{}", r.text());
    let again = r.json()["id"].as_str().unwrap().to_string();
    assert_eq!(send(&hub, &ann, &dave, "own", &[&again]).await.code(), 200);
    assert_eq!(get(&hub, &dave, &again).await.body.to_vec() == bytes, true);
    println!("  ok  the sender copies a file already bound to a message and sends it again");

    // ------------------------ the original goes; the forward keeps its file
    assert_eq!(delete(&hub, &ann, "orig").await.json()["deleted"], 1);
    assert_eq!(delete(&hub, &bob, "orig").await.json()["deleted"], 1);
    assert!(!data.join("blobs").join(&original).exists(), "POSITIVE CONTROL: the original's file went with its last copy");
    assert_eq!(get(&hub, &bob, &original).await.code(), 404);
    let r = get(&hub, &carl, &forwarded).await;
    assert_eq!((r.code(), r.body.to_vec() == bytes), (200, true), "the forwarded file went with the original");
    println!("  ok  deleting the original message leaves the forwarded file fetchable");

    // ------------------------------------------------ an expired original
    let gone = upload(&hub, &ann, "old.zip", b"old bytes").await;
    assert_eq!(send(&hub, &ann, &bob, "old", &[&gone]).await.code(), 200);
    std::fs::remove_file(data.join("blobs").join(&gone)).unwrap();
    assert_eq!(get(&hub, &bob, &gone).await.code(), 410, "POSITIVE CONTROL: a file whose bytes are gone answers 410");
    let before: i64 = sql.query_one("SELECT count(*) FROM attachments", &[]).await.unwrap().get(0);
    assert_eq!(copy(&hub, &bob, &gone).await.code(), 410);
    let after: i64 = sql.query_one("SELECT count(*) FROM attachments", &[]).await.unwrap().get(0);
    assert_eq!(before, after, "a copy of nothing left a row");
    println!("  ok  410 for a file whose bytes are gone");

    // ------------------------------- a copy never sent goes like an upload
    let unsent = copy(&hub, &bob, &forwarded).await;
    assert_eq!(unsent.code(), 200, "the owner of a copy copies it again: {}", unsent.text());
    let unsent = unsent.json()["id"].as_str().unwrap().to_string();
    sql.execute("UPDATE attachments SET created_at = now() - interval '8 days' WHERE id = $1", &[&unsent]).await.unwrap();
    mailhub::sweep::run_once(&hub).await.unwrap();
    assert!(!data.join("blobs").join(&unsent).exists(), "an unsent copy outlived the week");
    assert_eq!(get(&hub, &carl, &forwarded).await.body.to_vec() == bytes, true, "sweeping one copy took another's bytes");
    println!("  ok  an unsent copy is swept after a week, and takes nobody else's bytes");

    let _ = std::fs::remove_dir_all(&data);
}
