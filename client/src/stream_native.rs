//! Native WebSocket backend for `GET /api/stream` using `tokio-tungstenite` + shared rustls config.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rustls::ClientConfig;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{Connector, MaybeTlsStream, WebSocketStream};

use crate::auth::Secret;
use crate::rt;
use crate::stream::{OpenError, WelcomeInfo, WsEvent, MAX_ANSWER_BYTES, STREAM_PROTOCOL};

type InnerSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(crate) struct WsSocket {
    ws: Option<InnerSocket>,
}

impl Drop for WsSocket {
    /// Send a clean close frame (code 1000) so the hub does not record an unclean network drop.
    fn drop(&mut self) {
        if let Some(mut ws) = self.ws.take() {
            rt::spawn_detached(async move {
                let frame = CloseFrame {
                    code: CloseCode::Normal,
                    reason: "".into(),
                };
                let _ = rt::timeout(Duration::from_secs(1), ws.close(Some(frame))).await;
            });
        }
    }
}

impl WsSocket {
    pub(crate) async fn connect(
        url: &str,
        auth_header: &str,
        access_token: Option<&Secret>,
        client_label: Option<&str>,
        tls: Arc<ClientConfig>,
        open_timeout: Duration,
    ) -> std::result::Result<(Self, WelcomeInfo), OpenError> {
        let mut req = url
            .into_client_request()
            .map_err(|e| OpenError::Failed(format!("bad_url: {e}")))?;
        req.headers_mut().insert(
            "sec-websocket-protocol",
            STREAM_PROTOCOL
                .parse()
                .map_err(|_| OpenError::Failed("bad_protocol_header".into()))?,
        );
        req.headers_mut().insert(
            "x-org-auth",
            auth_header
                .parse()
                .map_err(|_| OpenError::Failed("bad_auth_header".into()))?,
        );
        if let Some(tok) = access_token {
            req.headers_mut().insert(
                "x-hub-token",
                tok.as_str()
                    .parse()
                    .map_err(|_| OpenError::Failed("bad_hub_token_header".into()))?,
            );
        }

        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_ANSWER_BYTES))
            .max_frame_size(Some(MAX_ANSWER_BYTES));
        let connector = Connector::Rustls(tls);
        let connect_fut = Box::pin(tokio_tungstenite::connect_async_tls_with_config(
            req,
            Some(config),
            false,
            Some(connector),
        ));

        let mut ws = match rt::timeout(open_timeout, connect_fut).await {
            Err(()) => return Err(OpenError::Failed("handshake_timeout".into())),
            Ok(Ok((ws, _resp))) => ws,
            Ok(Err(tungstenite::Error::Http(resp))) => {
                let code = resp.status().as_u16();
                let retry_after = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned);
                let body = resp.body().clone().unwrap_or_default();
                let empty_body = body.is_empty();
                return Err(OpenError::HttpStatus {
                    code,
                    empty_body,
                    body,
                    retry_after,
                });
            }
            Ok(Err(e)) => return Err(OpenError::Failed(format!("handshake_failed: {e}"))),
        };

        // Native clients authenticate via the X-Org-Auth upgrade header; hello must NOT repeat auth.
        let mut hello = json!({ "type": "hello", "v": 1 });
        if let Some(label) = client_label {
            hello["client"] = json!(label);
        }
        if ws.send(Message::Text(hello.to_string().into())).await.is_err() {
            return Err(OpenError::Failed("hello_send_failed".into()));
        }

        let welcome = rt::timeout(open_timeout, async {
            loop {
                match ws.next().await {
                    Some(Ok(Message::Text(t))) => {
                        return Ok(serde_json::from_str::<Value>(t.as_str()).ok());
                    }
                    Some(Ok(Message::Close(f))) => {
                        return Err(f.map(|cf| (u16::from(cf.code), cf.reason.to_string())));
                    }
                    Some(Ok(Message::Binary(_))) => return Err(Some((4400, String::new()))),
                    Some(Ok(_)) => continue,
                    _ => return Err(None),
                }
            }
        })
        .await;

        match welcome {
            Ok(Ok(Some(v))) if v.get("type").and_then(Value::as_str) == Some("welcome") => {
                let info = WelcomeInfo {
                    version: v.get("version").and_then(Value::as_str).map(str::to_string),
                };
                Ok((Self { ws: Some(ws) }, info))
            }
            Ok(Err(Some((code, reason)))) => Err(OpenError::Closed { code, reason }),
            _ => Err(OpenError::Failed("no_welcome".into())),
        }
    }

    pub(crate) async fn send_text(&mut self, text: String) -> std::result::Result<(), Option<u16>> {
        let Some(ws) = self.ws.as_mut() else {
            return Err(None);
        };
        ws.send(Message::Text(text.into())).await.map_err(|_| None)
    }

    pub(crate) async fn recv_event(&mut self) -> WsEvent {
        let Some(ws) = self.ws.as_mut() else {
            return WsEvent::Closed {
                code: None,
                reason: String::new(),
            };
        };
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(t))) => return WsEvent::Text(t.to_string()),
                Some(Ok(Message::Close(f))) => {
                    return match f {
                        Some(cf) => WsEvent::Closed {
                            code: Some(u16::from(cf.code)),
                            reason: cf.reason.to_string(),
                        },
                        None => WsEvent::Closed {
                            code: None,
                            reason: String::new(),
                        },
                    };
                }
                Some(Ok(Message::Binary(_))) => {
                    return WsEvent::Closed {
                        code: Some(4400),
                        reason: String::new(),
                    };
                }
                Some(Ok(_)) => continue,
                Some(Err(_)) | None => {
                    return WsEvent::Closed {
                        code: None,
                        reason: String::new(),
                    };
                }
            }
        }
    }
}
