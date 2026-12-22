//! Four independent groups. Every test uses private data and ordinary HTTP handlers.
use super::*;
use std::time::Duration;

async fn fixture(tag: &str) -> (TestPg, String, Arc<Hub>, Id, Id) {
    assert!(std::env::var_os("HUB_TEST_DATABASE_URL").is_none());
    let (pg, url, h) = feed_hub(tag, &[]).await;
    let a = register(&h, "alice").await;
    let b = register(&h, "bob").await;
    (pg, url, h, a, b)
}
async fn upload(h: &Arc<Hub>, a: &Id, name: &str, bytes: &[u8]) -> Value {
    let r = Call::new("POST", &format!("/api/attachments?name={name}"))
        .auth(credentials(a))
        .content(bytes.to_vec())
        .send(h)
        .await;
    assert_eq!(r.code(), 200, "{}", r.text());
    r.json()
}
async fn patch(h: &Arc<Hub>, a: &Id, id: &str, offset: u64, bytes: &[u8]) -> Resp {
    Call::new("PATCH", &format!("/api/uploads/{id}?offset={offset}"))
        .auth(credentials(a))
        .content(bytes.to_vec())
        .send(h)
        .await
}
async fn get(h: &Arc<Hub>, a: &Id, path: &str) -> Resp {
    Call::new("GET", path).auth(credentials(a)).send(h).await
}
fn id(v: &Value) -> &str {
    v["id"].as_str().unwrap()
}
fn descriptor(v: &Value, name: &str, data: &[u8]) -> Value {
    json!({"id":id(v),"name":name,"bytes":data.len(),"sha256":sha256(data)})
}
async fn packet(
    h: &Arc<Hub>,
    a: &Id,
    b: &Id,
    key: &str,
    body: &str,
    part: Option<&Value>,
    files: &[&Value],
) -> Value {
    let mut v = inline(key, &owner(h, a).await, &owner(h, b).await, b, None);
    if let Some(p) = part {
        v["body_part"] = p["id"].clone();
        v["body"] = json!("");
    } else {
        v["body"] = json!(body);
    }
    v["attachments"] = json!(files.iter().map(|f| id(f)).collect::<Vec<_>>());
    resign(&mut v, body, files);
    v
}
fn resign(v: &mut Value, body: &str, files: &[&Value]) {
    resign_bytes(v, body.as_bytes(), files)
}
fn resign_bytes(v: &mut Value, body: &[u8], files: &[&Value]) {
    let c = &v["copy"];
    let input = json!([
        "mailhub/content/v1",
        c["from_owner"],
        c["to_owner"],
        c["conversation"],
        v["id"],
        null,
        SENT,
        null,
        null,
        null,
        sha256(body),
        files
            .iter()
            .map(|f| json!([f["name"], f["bytes"], f["sha256"]]))
            .collect::<Vec<_>>()
    ]);
    v["copy"]["content_digest"] = json!(sha256(&canonical(&input).unwrap()));
}
async fn binding(h: &Hub, file: &Value) -> Option<String> {
    let c = h.db.get().await.unwrap();
    db::query_one(
        &c,
        "SELECT message_id FROM attachments WHERE id=$1",
        &[&id(file)],
    )
    .await
    .unwrap()
    .get(0)
}
async fn journal_count(h: &Hub) -> i64 {
    let c = h.db.get().await.unwrap();
    db::query_one(&c, "SELECT count(*) FROM route_update_log", &[])
        .await
        .unwrap()
        .get(0)
}

mod completion {
    use super::*;
    #[tokio::test]
    async fn raw_normalized_and_forwarded() {
        let (_pg, _, h, a, b) = fixture("rawfiles").await;
        let raw = upload(&h, &a, "../data.bin", b"\x00\xff").await;
        let expected = descriptor(&raw, "data.bin", b"\x00\xff");
        let f = post(&h, &a, "/api/attachments/copy", json!({"from":id(&raw)})).await;
        assert_ne!(id(&f), id(&raw));
        assert_eq!(
            (&raw, &f),
            (&expected, &descriptor(&f, "data.bin", b"\x00\xff"))
        );
        let v = packet(&h, &a, &b, "binary", "", None, &[&expected]).await;
        post(&h, &a, "/api/send", v).await;
        let forward = post(&h, &b, "/api/attachments/copy", json!({"from":id(&raw)})).await;
        let v = packet(&h, &b, &a, "forward", "", None, &[&forward]).await;
        post(&h, &b, "/api/send", v).await;
        assert_eq!(forward["sha256"], expected["sha256"]);
    }
    #[tokio::test]
    async fn resumable_checksum_reset_zero_and_status() {
        let (_pg, _, h, a, _) = fixture("patchfiles").await;
        let u = post(
            &h,
            &a,
            "/api/uploads",
            json!({"name":"../abc","bytes":3,"sha256":sha256(b"abc").to_uppercase()}),
        )
        .await;
        assert_eq!(patch(&h, &a, id(&u), 1, b"c").await.code(), 409);
        let bad = patch(&h, &a, id(&u), 0, b"xyz").await;
        assert_eq!((bad.code(), bad.json()["offset"].clone()), (422, json!(0)));
        let p = patch(&h, &a, id(&u), 0, b"a").await.json();
        assert!(p.get("sha256").is_none());
        let end = patch(&h, &a, id(&u), 1, b"bc").await.json();
        let status = get(&h, &a, &format!("/api/uploads/{}", id(&u)))
            .await
            .json();
        let empty = post(&h, &a, "/api/uploads", json!({"bytes":0})).await;
        assert_eq!(end, status);
        assert_eq!(end["name"], "abc");
        assert_eq!(
            json!([end["sha256"], empty["sha256"]]),
            json!([sha256(b"abc"), sha256(b"")])
        );
    }
    #[tokio::test]
    async fn completed_without_declared_hash() {
        let (_pg, _, h, a, b) = fixture("nohash").await;
        let u = post(&h, &a, "/api/uploads", json!({"name":"x","bytes":3})).await;
        let done = patch(&h, &a, id(&u), 0, b"abc").await;
        assert_eq!(done.code(), 200);
        let status = get(&h, &a, &format!("/api/uploads/{}", id(&u)))
            .await
            .json();
        assert_eq!(done.json(), status);
        assert_eq!(status["sha256"], sha256(b"abc"));
        let v = packet(&h, &a, &b, "complete", "", None, &[&status]).await;
        post(&h, &a, "/api/send", v).await;
        assert_eq!(
            get(&h, &b, &format!("/api/attachments/{}", id(&u)))
                .await
                .text(),
            "abc"
        );
    }
    #[tokio::test]
    async fn renamed_before_commit_and_missing_digest() {
        let (_pg, url, h, a, b) = fixture("recoverfiles").await;
        let u = post(&h, &a, "/api/uploads", json!({"bytes":3})).await;
        let c = sql_client(&url).await;
        let name = id(&u);
        std::fs::create_dir_all(h.cfg.blob_dir()).unwrap();
        let path = h.cfg.uploads_dir().join(format!("{name}.part"));
        std::fs::write(&path, b"abc").unwrap();
        std::fs::rename(path, h.cfg.blob_dir().join(name)).unwrap();
        c.execute("UPDATE uploads SET received=3 WHERE id=$1", &[&name])
            .await
            .unwrap();
        let recovered = get(&h, &a, &format!("/api/uploads/{name}")).await.json();
        assert_eq!(recovered["sha256"], sha256(b"abc"));
        c.execute(
            "UPDATE attachments SET verified_sha256=NULL WHERE id=$1",
            &[&name],
        )
        .await
        .unwrap();
        let v = packet(&h, &a, &b, "rehash", "", None, &[&recovered]).await;
        post(&h, &a, "/api/send", v).await;
        assert_eq!(
            c.query_one(
                "SELECT verified_sha256 FROM attachments WHERE id=$1",
                &[&name]
            )
            .await
            .unwrap()
            .get::<_, String>(0),
            sha256(b"abc")
        );
    }
}
mod identity {
    use super::*;
    #[tokio::test]
    async fn split_body_repeated_ordered_files_two_holders() {
        let (pg, _, left, a, b) = fixture("filesleft").await;
        let url = pg.fresh_db("filesright").await;
        let data = left.cfg.data_dir.join("right");
        std::fs::create_dir_all(&data).unwrap();
        let right = hub(&url, &data, &[]).await;
        for who in [&a, &b] {
            post(
                &right,
                who,
                "/api/register",
                json!({"slug":who.0,"org_name":"fixture","username":"fixture","kind":"person"}),
            )
            .await;
        }
        let text = format!("{}{}", "x".repeat(65535), "\u{1f600}z");
        let mut out = Vec::new();
        for (i, h) in [&left, &right].into_iter().enumerate() {
            let part = upload(h, &a, "body", text.as_bytes()).await;
            let x = descriptor(&upload(h, &a, "x", b"x").await, "x", b"x");
            let y = descriptor(&upload(h, &a, "y", b"y").await, "y", b"y");
            let mut v = packet(
                h,
                &a,
                &b,
                "spilled",
                &text,
                if i == 0 { Some(&part) } else { None },
                &[&x, &y, &x],
            )
            .await;
            v["copy"]["intended_legs"] = json!(2);
            v["copy"]["push_selectors"] = json!({"from":[],"to":[]});
            let sent = post(h, &a, "/api/send", v).await;
            let fact = &sent["route_facts"]["facts"][0];
            assert_eq!(fact["hub_id"], h.hub_id);
            assert!(!sent["route_facts"].to_string().contains(id(&x)));
            let key = Call::new("GET", "/healthz").send(h).await.json()["route_key"]["public_key"]
                .clone();
            let vk = VerifyingKey::from_bytes(
                &B64.decode(key.as_str().unwrap())
                    .unwrap()
                    .try_into()
                    .unwrap(),
            )
            .unwrap();
            let input = canonical(&json!([
                "mailhub/fact/v1",
                fact["hub_id"],
                fact["name"],
                "spilled",
                owner(h, &a).await,
                owner(h, &b).await,
                sent["content_digest"],
                fact["accepted_at"],
                fact["key_version"]
            ]))
            .unwrap();
            vk.verify_strict(
                &input,
                &Signature::from_slice(&B64.decode(fact["signature"].as_str().unwrap()).unwrap())
                    .unwrap(),
            )
            .unwrap();
            for who in [&a, &b] {
                let s = post(h, who, "/api/sync", json!({"device_id":"fixture","wait":0})).await;
                let m = &s["changes"][0]["message"];
                assert_eq!(m["attachments"], json!([x, y, x]));
                assert_eq!(m["body_bytes"], text.len());
                assert_eq!(m["body"].as_str().unwrap().len(), 20000);
            }
            let p = post(h, &b, "/api/poll?wait=0", json!({})).await;
            assert_eq!(p["messages"][0]["attachments"], json!([x, y, x]));
            assert_eq!(get(h, &b, "/api/messages/spilled/body").await.text(), text);
            let range = Call::new("GET", "/api/messages/spilled/body")
                .auth(credentials(&b))
                .header("range", "bytes=65535-")
                .send(h)
                .await;
            assert_eq!(range.code(), 206);
            assert_eq!(range.text(), "\u{1f600}z");
            assert_eq!(
                get(h, &b, &format!("/api/attachments/{}", id(&x)))
                    .await
                    .text(),
                "x"
            );
            out.push((sent, x));
        }
        assert_eq!(out[0].0["content_digest"], out[1].0["content_digest"]);
        assert_ne!(out[0].0["route_facts"], out[1].0["route_facts"]);
        assert_ne!(id(&out[0].1), id(&out[1].1));
    }
    #[tokio::test]
    async fn named_same_digest_distinct_local_handles_and_references() {
        let (pg, _, left, a, b) = fixture("namedleft").await;
        let url = pg.fresh_db("namedright").await;
        let data = left.cfg.data_dir.join("namedright");
        std::fs::create_dir_all(&data).unwrap();
        let right = hub(&url, &data, &[]).await;
        for who in [&a, &b] {
            post(
                &right,
                who,
                "/api/register",
                json!({"slug":who.0,"org_name":"fixture","username":"fixture","kind":"person"}),
            )
            .await;
        }
        post(
            &right,
            &a,
            "/api/threads",
            json!({"with":b.0,"thread":"spare"}),
        )
        .await;
        let mut outcomes = Vec::new();
        let mut handles = Vec::new();
        for h in [&left, &right] {
            let t = post(h, &a, "/api/threads", json!({"with":b.0,"thread":"topic"})).await;
            let f = descriptor(&upload(h, &a, "x", b"x").await, "x", b"x");
            let mut v = packet(h, &a, &b, "same", "", None, &[&f]).await;
            v["copy"]["conversation"] = json!("thread:topic");
            v["copy"]["intended_legs"] = json!(2);
            v["copy"]["push_selectors"] = json!({"from":[],"to":[]});
            v["thread_id"] = json!("topic");
            v["thread_ref"] = t["thread"]["id"].clone();
            resign(&mut v, "", &[&f]);
            let accepted = post(h, &a, "/api/threads/send", v.clone()).await;
            assert_eq!(accepted["thread_ref"], v["thread_ref"]);
            let sync = post(h, &b, "/api/sync", json!({"device_id":"fixture","wait":0})).await;
            let msg = &sync["changes"][0]["message"];
            assert_eq!(msg["thread_ref"], v["thread_ref"]);
            assert_eq!(msg["attachments"], json!([f]));
            assert!(!accepted["route_facts"].to_string().contains(id(&f)));
            outcomes.push(accepted);
            handles.push(f);
        }
        assert_ne!(outcomes[0]["thread_ref"], outcomes[1]["thread_ref"]);
        assert_eq!(outcomes[0]["content_digest"], outcomes[1]["content_digest"]);
        assert_ne!(id(&handles[0]), id(&handles[1]));
        for f in &handles {
            let r = send_copy(
                &right,
                &a,
                packet(&right, &a, &b, "reuse", "", None, &[f]).await,
            )
            .await;
            assert_eq!(r.code(), 422);
        }
    }
    #[tokio::test]
    async fn named_and_replacement_projection() {
        let (_pg, _, h, a, b) = fixture("namedfile").await;
        let t = post(&h, &a, "/api/threads", json!({"with":b.0,"thread":"topic"})).await;
        let f = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        let mut v = packet(&h, &a, &b, "namedfile", "", None, &[&f]).await;
        v["copy"]["conversation"] = json!("thread:topic");
        v["thread_id"] = json!("topic");
        v["thread_ref"] = t["thread"]["id"].clone();
        resign(&mut v, "", &[&f]);
        post(&h, &a, "/api/threads/send", v.clone()).await;
        v["thread_ref"] = json!("stale");
        assert_eq!(
            Call::new("POST", "/api/threads/send")
                .auth(credentials(&a))
                .json(v)
                .send(&h)
                .await
                .code(),
            409
        );
        let data = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        post(
            &h,
            &a,
            "/api/send",
            packet(&h, &a, &b, "mainfile", "", None, &[&data]).await,
        )
        .await;
        let path = format!("/api/history?with={}", a.0);
        let m = get(&h, &b, &path).await.json();
        assert!(m.to_string().contains(&sha256(b"x")));
        let next = replace(&h, &b).await;
        let visible = get(&h, &next, &path).await.json();
        // A copy belongs to the owner it was signed for, not to the address.
        for hidden in ["mainfile", "namedfile", "sha256", "route_facts"] {
            assert!(!visible.to_string().contains(hidden), "{hidden}: {visible}");
        }
        assert_eq!(
            get(&h, &next, &format!("/api/attachments/{}", id(&data)))
                .await
                .code(),
            403
        );
        assert_eq!(
            Call::new("POST", "/api/attachments/copy")
                .auth(credentials(&next))
                .json(json!({"from":id(&data)}))
                .send(&h)
                .await
                .code(),
            403
        );
    }
}
mod replay {
    use super::*;
    #[tokio::test]
    async fn same_preview_changed_suffix_and_tombstone() {
        let (_pg, _, h, a, b) = fixture("bodyretry").await;
        let prefix = "x".repeat(65536);
        let text = format!("{prefix}1");
        let part = upload(&h, &a, "body", text.as_bytes()).await;
        let v = packet(&h, &a, &b, "bodydup", &text, Some(&part), &[]).await;
        let original = post(&h, &a, "/api/send", v.clone()).await;
        let replay = post(
            &h,
            &a,
            "/api/send",
            packet(&h, &a, &b, "bodydup", &text, None, &[]).await,
        )
        .await;
        assert_eq!(replay["duplicate"], true);
        assert_eq!(replay["route_facts"], original["route_facts"]);
        let n = journal_count(&h).await;
        let other = packet(&h, &a, &b, "bodydup", &format!("{prefix}2"), None, &[]).await;
        assert_eq!(send_copy(&h, &a, other.clone()).await.code(), 409);
        assert_eq!(journal_count(&h).await, n);
        post(&h, &a, "/api/messages/bodydup/cancel", json!({})).await;
        let routes = get(&h, &a, "/api/messages/bodydup/routes").await;
        assert_eq!(routes.code(), 200);
        assert!(!routes.text().contains(id(&part)));
        assert_eq!(send_copy(&h, &a, other).await.code(), 409);
    }
    #[tokio::test]
    async fn identical_concurrent_and_restaged_retry() {
        let (_pg, _, h, a, b) = fixture("filedupe").await;
        let x = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        let y = descriptor(&upload(&h, &a, "y", b"y").await, "y", b"y");
        let v = packet(&h, &a, &b, "dup", "", None, &[&x, &y]).await;
        let (one, two) = tokio::join!(send_copy(&h, &a, v.clone()), send_copy(&h, &a, v.clone()));
        assert_eq!((one.code(), two.code()), (200, 200));
        let facts = one.json()["route_facts"].clone();
        assert_eq!(facts, two.json()["route_facts"]);
        assert_ne!(one.json()["duplicate"], two.json()["duplicate"]);
        let n = journal_count(&h).await;
        let fresh = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        let mut retry = v.clone();
        retry["attachments"][0] = fresh["id"].clone();
        let ok = post(&h, &a, "/api/send", retry.clone()).await;
        assert_eq!(ok["duplicate"], true);
        assert_eq!(ok["route_facts"], facts);
        assert_eq!(binding(&h, &fresh).await, None);
        retry["copy"]["generation"] = json!("2");
        assert_eq!(send_copy(&h, &a, retry).await.code(), 409);
        let mut reorder = v.clone();
        reorder["attachments"] = json!([id(&y), id(&x)]);
        assert_eq!(send_copy(&h, &a, reorder.clone()).await.code(), 422);
        resign(&mut reorder, "", &[&y, &x]);
        assert_eq!(send_copy(&h, &a, reorder).await.code(), 409);
        assert_eq!(journal_count(&h).await, n);
        post(&h, &a, "/api/messages/dup/cancel", json!({})).await;
        assert_eq!(
            send_copy(&h, &a, packet(&h, &a, &b, "dup", "", None, &[&fresh]).await)
                .await
                .code(),
            409
        );
        assert_eq!(binding(&h, &fresh).await, None);
    }
    #[tokio::test]
    async fn repeated_handles_count_for_quota_but_retry_survives_lower_cap() {
        let (_pg, _, h, a, b) = fixture("filequota").await;
        let x = descriptor(&upload(&h, &a, "x", b"abc").await, "x", b"abc");
        let v = packet(&h, &a, &b, "cap", "", None, &[&x, &x]).await;
        let f = post(&h, &a, "/api/send", v.clone()).await;
        let mut cfg = h.cfg.clone();
        cfg.max_file_bytes = 5;
        drop(h);
        let h = mailhub::server::prepare(cfg).await.unwrap();
        assert_eq!(
            post(&h, &a, "/api/send", v).await["route_facts"],
            f["route_facts"]
        );
        let y = descriptor(&upload(&h, &a, "x", b"abc").await, "x", b"abc");
        let other = packet(&h, &a, &b, "new", "", None, &[&y, &y]).await;
        let r = send_copy(&h, &a, other).await;
        assert_eq!(r.code(), 413);
        assert_eq!(binding(&h, &y).await, None);
    }
    #[tokio::test]
    async fn replacement_cannot_resume_cancel_or_finalize() {
        let (_pg, url, h, a, _) = fixture("fileowner").await;
        let u = post(&h, &a, "/api/uploads", json!({"bytes":3})).await;
        let saved = post(&h, &a, "/api/uploads", json!({"bytes":1})).await;
        let path = h.cfg.uploads_dir().join(format!("{}.part", id(&saved)));
        std::fs::write(&path, b"x").unwrap();
        let c = sql_client(&url).await;
        c.execute("UPDATE uploads SET received=1 WHERE id=$1", &[&id(&saved)])
            .await
            .unwrap();
        let next = replace(&h, &a).await;
        let path1 = format!("/api/uploads/{}", id(&u));
        let results = [
            get(&h, &next, &path1).await.code(),
            patch(&h, &next, id(&u), 0, b"a").await.code(),
            Call::new("DELETE", &path1)
                .auth(credentials(&next))
                .send(&h)
                .await
                .code(),
            get(&h, &next, &format!("/api/uploads/{}", id(&saved)))
                .await
                .code(),
        ];
        assert_eq!(results, [404; 4]);
        assert_eq!(std::fs::read(path).unwrap(), b"x");
        assert_eq!(
            c.query_one("SELECT count(*) FROM uploads WHERE received=0", &[])
                .await
                .unwrap()
                .get::<_, i64>(0),
            1
        );
    }
    #[tokio::test]
    async fn replacement_cannot_forward_download_or_bind_even_legacy() {
        let (_pg, _, h, a, b) = fixture("filelegacy").await;
        let x = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        let next = replace(&h, &a).await;
        let checks = [
            get(&h, &next, &format!("/api/uploads/{}", id(&x)))
                .await
                .code(),
            get(&h, &next, &format!("/api/attachments/{}", id(&x)))
                .await
                .code(),
            Call::new("POST", "/api/attachments/copy")
                .auth(credentials(&next))
                .json(json!({"from":id(&x)}))
                .send(&h)
                .await
                .code(),
            send_copy(
                &h,
                &next,
                packet(&h, &next, &b, "bad", "", None, &[&x]).await,
            )
            .await
            .code(),
            send_copy(&h, &next, json!({"to":b.0,"body_part":id(&x)}))
                .await
                .code(),
            send_copy(&h, &next, json!({"to":b.0,"attachments":[id(&x)]}))
                .await
                .code(),
        ];
        assert_eq!(checks, [404, 403, 403, 422, 422, 422]);
        assert_eq!(binding(&h, &x).await, None);
    }
}
mod lifetime {
    use super::*;
    /// Checked once, then changed on disk under the same size and date: never sent as checked.
    #[tokio::test]
    async fn bytes_changed_after_their_check_are_never_accepted() {
        let (_pg, _, h, a, b) = fixture("changedfile").await;
        let good = vec![b'a'; 100_000];
        for (n, swap) in [false, true].into_iter().enumerate() {
            let f = upload(&h, &a, "x", &good).await;
            let d = descriptor(&f, "x", &good);
            let path = h.cfg.data_dir.join("blobs").join(id(&f));
            let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
            let date = |p: &std::path::Path| std::fs::File::options().write(true).open(p).unwrap().set_modified(old).unwrap();
            date(&path);
            tokio::time::sleep(std::time::Duration::from_millis(2200)).await;
            let key = format!("changed{n}");
            // refused for its digest, after the hub read the file
            let mut wrong = packet(&h, &a, &b, &key, "", None, &[&d]).await;
            wrong["copy"]["content_digest"] = json!(sha256(b"other"));
            assert_eq!(send_copy(&h, &a, wrong).await.code(), 422);
            if swap {
                let other = path.with_extension("new");
                std::fs::write(&other, vec![b'b'; good.len()]).unwrap();
                std::fs::rename(&other, &path).unwrap();
            } else {
                std::fs::write(&path, vec![b'b'; good.len()]).unwrap();
            }
            date(&path);
            let v = packet(&h, &a, &b, &key, "", None, &[&d]).await;
            assert_eq!(send_copy(&h, &a, v.clone()).await.code(), 422, "swap {swap}");
            std::fs::write(&path, &good).unwrap();
            assert_eq!(send_copy(&h, &a, v).await.code(), 200, "swap {swap}");
        }
    }
    #[tokio::test]
    async fn malformed_and_missing_never_bind() {
        let (_pg, _, h, a, b) = fixture("badfiles").await;
        let mut statuses = Vec::new();
        for suffix in [0, 255, b'b'] {
            let mut raw = vec![b'a'; 65535];
            raw.push(suffix);
            let part = upload(&h, &a, "body", &raw).await;
            let mut v = packet(&h, &a, &b, "badbody", &"a".repeat(65536), Some(&part), &[]).await;
            if suffix != b'b' {
                resign_bytes(&mut v, &raw, &[]);
            }
            let r = send_copy(&h, &a, v).await;
            statuses.push((r.code(), r.json()["code"].clone()));
        }
        let foreign = descriptor(&upload(&h, &b, "x", b"x").await, "x", b"x");
        let taint = descriptor(&upload(&h, &a, "x%00", b"x").await, "x", b"x");
        let missing = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        std::fs::remove_file(h.cfg.blob_dir().join(id(&missing))).unwrap();
        let damaged = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        std::fs::write(h.cfg.blob_dir().join(id(&damaged)), b"z").unwrap();
        let short = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        std::fs::write(h.cfg.blob_dir().join(id(&short)), b"").unwrap();
        let valid = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        for file in [&foreign, &taint, &missing, &damaged, &short, &valid] {
            let part = if id(file) == id(&valid) {
                Some(file)
            } else {
                None
            };
            let r = send_copy(
                &h,
                &a,
                packet(&h, &a, &b, "badfile", "", part, &[file]).await,
            )
            .await;
            statuses.push((r.code(), r.json()["code"].clone()));
            assert_eq!(binding(&h, file).await, None);
        }
        assert_eq!(statuses, vec![(422, json!("invalid_copy")); 9]);
        assert_eq!(journal_count(&h).await, 0);
    }
    #[tokio::test]
    async fn unproven_handle_and_nul_keep_legacy_shape() {
        let (_pg, url, h, a, b) = fixture("oldfiles").await;
        let c = sql_client(&url).await;
        let old = descriptor(&upload(&h, &a, "legacy", b"x").await, "legacy", b"x");
        if db::latest_schema() >= 35 {
            c.execute(
                "UPDATE attachments SET upload_owner=NULL,verified_sha256=NULL WHERE id=$1",
                &[&id(&old)],
            )
            .await
            .unwrap();
        }
        let taint = upload(&h, &a, "a%00b", b"x").await;
        assert_eq!(
            send_copy(&h, &a, packet(&h, &a, &b, "old", "", None, &[&old]).await)
                .await
                .code(),
            422
        );
        post(
            &h,
            &a,
            "/api/send",
            json!({"id":"legacy","to":b.0,"attachments":[id(&old),id(&taint)]}),
        )
        .await;
        let p = post(&h, &b, "/api/poll?wait=0", json!({})).await;
        assert_eq!(
            p["messages"][0]["attachments"],
            json!([{"id":id(&old),"name":"legacy","bytes":1},{"id":id(&taint),"name":"ab","bytes":1}])
        );
    }
    async fn sweep_claim(days: i32) {
        assert!(std::env::var_os("HUB_TEST_DATABASE_URL").is_none());
        let (_pg, url, h) = feed_hub(
            "sweepfiles",
            &[("HUB_RETENTION_DAYS", if days == 8 { "30" } else { "1" })],
        )
        .await;
        let a = register(&h, "alice").await;
        let b = register(&h, "bob").await;
        let mut c = sql_client(&url).await;
        let x = descriptor(&upload(&h, &a, "x", b"x").await, "x", b"x");
        c.execute(
            "UPDATE attachments SET created_at=now()-$1::int*interval '1 day' WHERE id=$2",
            &[&days, &id(&x)],
        )
        .await
        .unwrap();
        let tx = c.transaction().await.unwrap();
        tx.query_one(
            "SELECT id FROM attachments WHERE id=$1 FOR UPDATE",
            &[&id(&x)],
        )
        .await
        .unwrap();
        let sweep =
            tokio::time::timeout(Duration::from_secs(5), mailhub::sweep::run_once(&h)).await;
        tx.commit().await.unwrap();
        assert!(h.cfg.blob_dir().join(id(&x)).exists());
        assert_eq!(sweep.unwrap().unwrap().attachments, 0);
        let v = packet(&h, &a, &b, "swept", "", None, &[&x]).await;
        if days == 8 {
            post(&h, &a, "/api/send", v).await;
            assert_eq!(mailhub::sweep::run_once(&h).await.unwrap().attachments, 0);
            assert!(h.cfg.blob_dir().join(id(&x)).exists());
        } else {
            assert_eq!(mailhub::sweep::run_once(&h).await.unwrap().attachments, 1);
            assert!(!h.cfg.blob_dir().join(id(&x)).exists());
            assert_eq!(send_copy(&h, &a, v).await.code(), 422);
        }
    }
    #[tokio::test]
    async fn unbound_sweep_respects_bind_lock() {
        sweep_claim(8).await;
    }
    #[tokio::test]
    async fn retention_sweep_respects_bind_lock() {
        sweep_claim(2).await;
    }
}
