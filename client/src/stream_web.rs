//! Browser WebSocket backend for `GET /api/stream` on `wasm32-unknown-unknown` (Hubchat Web).
//!
//! Browsers cannot send custom `X-Org-Auth` headers on a WebSocket upgrade, so authentication is
//! sent in the first text frame (`{"type":"hello","v":1,"auth":"...","client":"..."}`) per
//! Mail hub `hub/src/api/stream.rs`.

use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc;
use wasm_bindgen::closure::Closure;
use wasm_bindgen::{JsCast, JsValue};
use web_sys::{CloseEvent, ErrorEvent, Event, MessageEvent, WebSocket};

use crate::auth::Secret;
use crate::rt;
use crate::stream::{OpenError, WelcomeInfo, WsEvent, STREAM_PROTOCOL, WS_TOKEN_PROTO_PREFIX};

enum RawEvent {
    Open,
    Text(String),
    Binary,
    Closed(u16, String),
    Error,
}

pub(crate) struct WsSocket {
    ws: WebSocket,
    rx: mpsc::UnboundedReceiver<RawEvent>,
    // Keep JS callbacks alive until Drop detaches them from the WebSocket.
    _onopen: Closure<dyn FnMut(Event)>,
    _onmessage: Closure<dyn FnMut(MessageEvent)>,
    _onclose: Closure<dyn FnMut(CloseEvent)>,
    _onerror: Closure<dyn FnMut(ErrorEvent)>,
}

impl Drop for WsSocket {
    fn drop(&mut self) {
        self.ws.set_onopen(None);
        self.ws.set_onmessage(None);
        self.ws.set_onclose(None);
        self.ws.set_onerror(None);
        let _ = self.ws.close_with_code(1000);
    }
}

impl WsSocket {
    pub(crate) async fn connect(
        url: &str,
        auth_header: &str,
        access_token: Option<&Secret>,
        client_label: Option<&str>,
        open_timeout: Duration,
    ) -> std::result::Result<(Self, WelcomeInfo), OpenError> {
        let ws = match access_token {
            Some(tok) => {
                let protos = js_sys::Array::new();
                protos.push(&JsValue::from_str(STREAM_PROTOCOL));
                protos.push(&JsValue::from_str(&format!(
                    "{WS_TOKEN_PROTO_PREFIX}{}",
                    tok.as_str()
                )));
                WebSocket::new_with_str_sequence(url, &protos)
            }
            None => WebSocket::new_with_str(url, STREAM_PROTOCOL),
        }
        .map_err(|_| OpenError::Failed("browser_ws_create_failed".into()))?;
        let (tx, mut rx) = mpsc::unbounded_channel();

        let tx_open = tx.clone();
        let onopen = Closure::<dyn FnMut(Event)>::new(move |_ev: Event| {
            let _ = tx_open.send(RawEvent::Open);
        });
        ws.set_onopen(Some(onopen.as_ref().unchecked_ref()));

        let tx_msg = tx.clone();
        let onmessage = Closure::<dyn FnMut(MessageEvent)>::new(move |ev: MessageEvent| {
            if let Some(text) = ev.data().as_string() {
                let _ = tx_msg.send(RawEvent::Text(text));
            } else {
                let _ = tx_msg.send(RawEvent::Binary);
            }
        });
        ws.set_onmessage(Some(onmessage.as_ref().unchecked_ref()));

        let tx_close = tx.clone();
        let onclose = Closure::<dyn FnMut(CloseEvent)>::new(move |ev: CloseEvent| {
            let _ = tx_close.send(RawEvent::Closed(ev.code(), ev.reason()));
        });
        ws.set_onclose(Some(onclose.as_ref().unchecked_ref()));

        let tx_err = tx;
        let onerror = Closure::<dyn FnMut(ErrorEvent)>::new(move |_ev: ErrorEvent| {
            let _ = tx_err.send(RawEvent::Error);
        });
        ws.set_onerror(Some(onerror.as_ref().unchecked_ref()));

        // Wait for WebSocket OPEN handshake.
        let opened = rt::timeout(open_timeout, async {
            loop {
                match rx.recv().await {
                    Some(RawEvent::Open) => return Ok(()),
                    Some(RawEvent::Closed(code, reason)) => return Err(Some((code, reason))),
                    Some(RawEvent::Error) | None => return Err(None),
                    Some(_) => continue,
                }
            }
        })
        .await;

        let mut sock = Self {
            ws,
            rx,
            _onopen: onopen,
            _onmessage: onmessage,
            _onclose: onclose,
            _onerror: onerror,
        };

        match opened {
            Ok(Ok(())) => {}
            Ok(Err(Some((code, reason)))) => return Err(OpenError::Closed { code, reason }),
            Ok(Err(None)) => return Err(OpenError::Failed("browser_ws_handshake_failed".into())),
            Err(()) => return Err(OpenError::Failed("handshake_timeout".into())),
        }

        // Send hello carrying auth (never logged).
        let mut hello = json!({
            "type": "hello",
            "v": 1,
            "auth": auth_header,
        });
        if let Some(label) = client_label {
            hello["client"] = json!(label);
        }
        if sock.ws.send_with_str(&hello.to_string()).is_err() {
            return Err(OpenError::Failed("hello_send_failed".into()));
        }

        // Wait for welcome frame.
        let welcome = rt::timeout(open_timeout, async {
            loop {
                match sock.rx.recv().await {
                    Some(RawEvent::Text(t)) => return Ok(serde_json::from_str::<Value>(&t).ok()),
                    Some(RawEvent::Closed(code, reason)) => return Err(Some((code, reason))),
                    Some(RawEvent::Binary) => return Err(Some((4400, String::new()))),
                    Some(RawEvent::Error) | None => return Err(None),
                    Some(RawEvent::Open) => continue,
                }
            }
        })
        .await;

        match welcome {
            Ok(Ok(Some(v))) if v.get("type").and_then(Value::as_str) == Some("welcome") => {
                let info = WelcomeInfo {
                    version: v.get("version").and_then(Value::as_str).map(str::to_string),
                };
                Ok((sock, info))
            }
            Ok(Err(Some((code, reason)))) => Err(OpenError::Closed { code, reason }),
            _ => Err(OpenError::Failed("no_welcome".into())),
        }
    }

    pub(crate) async fn send_text(&mut self, text: String) -> std::result::Result<(), Option<u16>> {
        self.ws.send_with_str(&text).map_err(|_| None)
    }

    pub(crate) async fn recv_event(&mut self) -> WsEvent {
        loop {
            match self.rx.recv().await {
                Some(RawEvent::Text(t)) => return WsEvent::Text(t),
                Some(RawEvent::Closed(code, reason)) => {
                    return WsEvent::Closed {
                        code: Some(code),
                        reason,
                    };
                }
                Some(RawEvent::Binary) => {
                    return WsEvent::Closed {
                        code: Some(4400),
                        reason: String::new(),
                    };
                }
                Some(RawEvent::Error) | None => {
                    return WsEvent::Closed {
                        code: None,
                        reason: String::new(),
                    };
                }
                Some(RawEvent::Open) => continue,
            }
        }
    }
}
