//! Feed downloads against a hub that goes silent (review m3eb4d185228c, change 2):
//! `download_feed_file` and `feed_body` bound the wait for the answer and for each
//! chunk by the client's request timeout, and fail as a timed-out transport, so the
//! caller resumes with `offset`. A tiny raw HTTP server plays the hub.

#![cfg(not(target_arch = "wasm32"))]

use std::time::{Duration, Instant};

use mailhub_client::{Auth, Error, FeedBodyRequest, FeedDownloadRequest, HubClient, Identity};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const HEALTH: &str = r#"{"ok":true,"name":"stall","hub_id":"96f6f426-1c2b-4a5d-9e8f-0123456789ab","version":"2.11.0","features":["feeds"]}"#;

#[derive(Clone, Copy)]
enum Silence {
    /// Headers and 3 of 10 bytes, then nothing.
    AfterHeaders,
    /// Nothing at all for the download request.
    BeforeHeaders,
}

async fn head(sock: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut one = [0u8; 1];
    while !buf.ends_with(b"\r\n\r\n") {
        if sock.read(&mut one).await.unwrap_or(0) == 0 {
            break;
        }
        buf.push(one[0]);
    }
    String::from_utf8_lossy(&buf).into_owned()
}

async fn serve(mode: Silence) -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = l.accept().await else { return };
            tokio::spawn(async move {
                let req = head(&mut sock).await;
                if req.starts_with("GET /healthz") {
                    let _ = sock
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{HEALTH}",
                                HEALTH.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                    return;
                }
                if let Silence::AfterHeaders = mode {
                    let sha = "0".repeat(64);
                    let _ = sock
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: 10\r\nX-Feed-File-Size: 10\r\nX-Feed-File-SHA256: {sha}\r\n\r\nabc"
                            )
                            .as_bytes(),
                        )
                        .await;
                    let _ = sock.flush().await;
                }
                tokio::time::sleep(Duration::from_secs(3600)).await;
                drop(sock);
            });
        }
    });
    url
}

fn client(url: &str) -> HubClient {
    HubClient::builder(url)
        .unwrap()
        .auth(Auth::Shared(Identity::generate("stall", None).unwrap()))
        .request_timeout(Duration::from_secs(1))
        .build()
        .unwrap()
}

fn timed_out(e: &Error) -> bool {
    matches!(e, Error::Io(io) if io.kind() == std::io::ErrorKind::TimedOut)
}

#[tokio::test]
async fn a_silent_download_fails_as_a_timeout_and_keeps_what_arrived() {
    for mode in [Silence::AfterHeaders, Silence::BeforeHeaders] {
        let url = serve(mode).await;
        let c = client(&url);
        let mut got = Vec::new();
        let start = Instant::now();
        let r = tokio::time::timeout(
            Duration::from_secs(20),
            c.download_feed_file(FeedDownloadRequest::new("build", "p1", "a1"), &mut got),
        )
        .await
        .expect("a silent hub must not hold the download forever");
        let e = r.expect_err("the download cannot finish");
        assert!(timed_out(&e), "expected a timed-out transport, got {e:?}");
        assert!(start.elapsed() < Duration::from_secs(10), "{:?}", start.elapsed());
        match mode {
            Silence::AfterHeaders => assert_eq!(got, b"abc", "the bytes before the silence reach the sink"),
            Silence::BeforeHeaders => assert!(got.is_empty()),
        }
    }
}

#[tokio::test]
async fn a_silent_long_body_fails_as_a_timeout() {
    let url = serve(Silence::AfterHeaders).await;
    let c = client(&url);
    let mut got = Vec::new();
    let r = tokio::time::timeout(Duration::from_secs(20), c.feed_body(FeedBodyRequest::new("build", "p1"), &mut got))
        .await
        .expect("a silent hub must not hold the body forever");
    let e = r.expect_err("the body cannot finish");
    assert!(timed_out(&e), "expected a timed-out transport, got {e:?}");
}
