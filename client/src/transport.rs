//! HTTP transport layer: strict pre-dispatch redirect refusal on both native (`Policy::none()`)
//! and `wasm32` (`RequestInit::set_redirect(RequestRedirect::Manual)`), optional direct-first
//! proxy fallback, shared rustls configuration (native) / direct Fetch API (wasm32), and
//! bounded body reads.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
#[cfg(not(target_arch = "wasm32"))]
use futures_util::StreamExt;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::auth::Secret;
use crate::error::{classify_error, Error, Result};
use crate::tls::TlsConfig;

/// Default maximum size of a JSON API response body (64 MiB, matching `/api/stream` limit).
pub const DEFAULT_MAX_JSON_BYTES: u64 = 64 * 1024 * 1024;

/// Proxy routing policy for native HTTP requests (ignored on wasm32, where the browser owns proxying).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProxyPolicy {
    /// Use the OS/environment proxy settings directly.
    SystemDefault,
    /// Never route through a proxy.
    NoProxy,
    /// Attempt a direct connection first (fast timeout), falling back to the system proxy ONLY on
    /// an initial connect failure before any request bytes are accepted.
    DirectFirstThenSystem { direct_connect_timeout: Duration },
}

impl Default for ProxyPolicy {
    fn default() -> Self {
        Self::SystemDefault
    }
}

impl ProxyPolicy {
    /// Orgtree's default direct-first strategy with a 1-second direct connect timeout.
    pub fn direct_first_default() -> Self {
        Self::DirectFirstThenSystem {
            direct_connect_timeout: Duration::from_secs(1),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Transport {
    /// On native: executes requests with `redirect::Policy::none()`.
    /// On `wasm32`: used ONLY as a `RequestBuilder` factory; actual dispatch goes through
    /// `web_sys` Fetch with `RequestRedirect::Manual` set before dispatch.
    primary: reqwest::Client,
    #[cfg(not(target_arch = "wasm32"))]
    proxy_fallback: Option<reqwest::Client>,
    #[cfg(not(target_arch = "wasm32"))]
    tls: std::sync::Arc<rustls::ClientConfig>,
    access_token: Arc<RwLock<Option<Secret>>>,
    max_json_bytes: u64,
}

#[cfg(not(target_arch = "wasm32"))]
fn is_loopback_host(url: &reqwest::Url) -> bool {
    matches!(
        url.host_str(),
        Some("127.0.0.1" | "localhost" | "::1" | "[::1]")
    )
}

impl Transport {
    pub(crate) fn new(
        tls_config: &TlsConfig,
        proxy: &ProxyPolicy,
        connect_timeout: Duration,
        user_agent: &str,
        max_json_bytes: u64,
        access_token: Arc<RwLock<Option<Secret>>>,
    ) -> Result<Self> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let tls = crate::tls::native::build_client_config(tls_config)?;
            let make = |no_proxy: bool, cto: Duration| -> Result<reqwest::Client> {
                let mut b = crate::tls::native::reqwest_builder(&tls)
                    .redirect(reqwest::redirect::Policy::none())
                    .connect_timeout(cto)
                    .tcp_keepalive(Duration::from_secs(30))
                    .user_agent(user_agent);
                if no_proxy {
                    b = b.no_proxy();
                }
                b.build().map_err(Error::Transport)
            };
            let (primary, proxy_fallback) = match proxy {
                ProxyPolicy::SystemDefault => (make(false, connect_timeout)?, None),
                ProxyPolicy::NoProxy => (make(true, connect_timeout)?, None),
                ProxyPolicy::DirectFirstThenSystem {
                    direct_connect_timeout,
                } => (
                    make(true, *direct_connect_timeout)?,
                    Some(make(false, connect_timeout)?),
                ),
            };
            Ok(Self {
                primary,
                proxy_fallback,
                tls,
                access_token,
                max_json_bytes,
            })
        }
        #[cfg(target_arch = "wasm32")]
        {
            let _ = (tls_config, proxy, connect_timeout, user_agent);
            let primary = reqwest::Client::builder()
                .build()
                .map_err(Error::Transport)?;
            Ok(Self {
                primary,
                access_token,
                max_json_bytes,
            })
        }
    }

    /// Attach `X-Hub-Token` when an access token is configured, skipping
    /// `/api/tokens/redeem` (which redeems an invite without a prior token).
    fn inject_access_token(&self, req: &mut reqwest::Request) {
        if req.url().path() == "/api/tokens/redeem" || req.headers().contains_key("x-hub-token") {
            return;
        }
        let tok = self
            .access_token
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(tok) = tok {
            if let Ok(val) = reqwest::header::HeaderValue::from_str(tok.as_str()) {
                req.headers_mut().insert(
                    reqwest::header::HeaderName::from_static("x-hub-token"),
                    val,
                );
            }
        }
    }

    pub(crate) fn client(&self) -> &reqwest::Client {
        &self.primary
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn tls_config(&self) -> std::sync::Arc<rustls::ClientConfig> {
        self.tls.clone()
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn max_json_bytes(&self) -> u64 {
        self.max_json_bytes
    }

    /// Execute a native request built on `self.client()`, enforcing no-redirect and optional
    /// direct-first proxy fallback ONLY on initial connect error (never for loopback targets).
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn execute(&self, builder: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        let mut req = builder.build().map_err(Error::Transport)?;
        self.inject_access_token(&mut req);
        let url = req.url().clone();
        let replay = if self.proxy_fallback.is_some() && !is_loopback_host(&url) {
            req.try_clone()
        } else {
            None
        };
        let resp = match Box::pin(self.primary.execute(req)).await {
            Err(err)
                if err.is_connect()
                    && err.url() == Some(&url)
                    && replay.is_some() =>
            {
                let proxy = self.proxy_fallback.as_ref().expect("checked");
                Box::pin(proxy.execute(replay.unwrap()))
                    .await
                    .map_err(Error::Transport)?
            }
            res => res.map_err(Error::Transport)?,
        };
        reject_redirect(resp)
    }

    /// Execute a request and return bounded raw bytes on 2xx (or a typed hub [`Error`] on non-2xx / redirect).
    pub(crate) async fn execute_bytes(
        &self,
        builder: reqwest::RequestBuilder,
        max_bytes: u64,
    ) -> Result<Bytes> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let resp = self.execute(builder).await?;
            if !resp.status().is_success() {
                let _: Value = parse_json_response(resp, self.max_json_bytes).await?;
                unreachable!("non-2xx always returns Err");
            }
            read_bounded(resp, max_bytes).await
        }
        #[cfg(target_arch = "wasm32")]
        {
            let mut req = builder.build().map_err(Error::Transport)?;
            self.inject_access_token(&mut req);
            wasm_impl::execute_wasm_bytes(&req, max_bytes, self.max_json_bytes).await
        }
    }

    /// Execute a request and decode a bounded JSON response (or typed hub refusal / redirect error).
    pub(crate) async fn execute_json<T: DeserializeOwned>(
        &self,
        builder: reqwest::RequestBuilder,
    ) -> Result<T> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let resp = self.execute(builder).await?;
            parse_json_response(resp, self.max_json_bytes).await
        }
        #[cfg(target_arch = "wasm32")]
        {
            let bytes = self.execute_bytes(builder, self.max_json_bytes).await?;
            serde_json::from_slice::<T>(&bytes)
                .map_err(|e| Error::NotAHub(format!("invalid JSON response from hub: {e}")))
        }
    }
}

/// Reject any 3xx redirect centrally on native so credentials and responses are never silently redirected.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn reject_redirect(resp: reqwest::Response) -> Result<reqwest::Response> {
    if resp.status().is_redirection() {
        return Err(Error::RedirectRefused {
            status: resp.status().as_u16(),
        });
    }
    Ok(resp)
}

/// Read an HTTP response body into memory with a strict byte ceiling (native).
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn read_bounded(resp: reqwest::Response, max_bytes: u64) -> Result<Bytes> {
    if let Some(len) = resp.content_length() {
        if len > max_bytes {
            return Err(Error::SizeLimitExceeded { limit: max_bytes });
        }
    }
    let mut out = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(Error::Transport)?;
        let next_len = (out.len() as u64).saturating_add(chunk.len() as u64);
        if next_len > max_bytes {
            return Err(Error::SizeLimitExceeded { limit: max_bytes });
        }
        out.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(out))
}

/// Decode a non-2xx hub error body (JSON or fallback text) into a typed [`Error`].
pub(crate) fn decode_error_body(status: u16, retry_after: Option<&str>, bytes: &[u8]) -> Error {
    let body = serde_json::from_slice::<Value>(bytes).unwrap_or_else(|_| {
        let text = String::from_utf8_lossy(bytes).trim().to_string();
        if text.is_empty() {
            Value::Null
        } else {
            Value::String(text)
        }
    });
    classify_error(status, retry_after, body)
}

/// Check response status, read bounded bytes, and decode either `T` or a structured hub [`Error`].
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn parse_json_response<T: DeserializeOwned>(
    resp: reqwest::Response,
    max_bytes: u64,
) -> Result<T> {
    let resp = reject_redirect(resp)?;
    let status = resp.status().as_u16();
    let retry_after = resp
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let bytes = read_bounded(resp, max_bytes).await?;
    if !(200..300).contains(&status) {
        return Err(decode_error_body(status, retry_after.as_deref(), &bytes));
    }
    serde_json::from_slice::<T>(&bytes)
        .map_err(|e| Error::NotAHub(format!("invalid JSON response from hub: {e}")))
}

/// Fetch API redirect mode configured on `web_sys::RequestInit` before dispatch on `wasm32`.
///
/// Production code only constructs [`FetchRedirectMode::Manual`]; `Follow` and `Error` remain
/// modeled so `to_web_sys` and tests stay exhaustive over the Fetch spec values.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FetchRedirectMode {
    Follow,
    Error,
    Manual,
}

impl FetchRedirectMode {
    #[allow(dead_code)]
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            FetchRedirectMode::Follow => "follow",
            FetchRedirectMode::Error => "error",
            FetchRedirectMode::Manual => "manual",
        }
    }

    #[cfg(target_arch = "wasm32")]
    pub(crate) fn to_web_sys(self) -> web_sys::RequestRedirect {
        match self {
            FetchRedirectMode::Follow => web_sys::RequestRedirect::Follow,
            FetchRedirectMode::Error => web_sys::RequestRedirect::Error,
            FetchRedirectMode::Manual => web_sys::RequestRedirect::Manual,
        }
    }
}

/// Request header value held for `wasm32` Fetch dispatch.
///
/// `Debug` unconditionally redacts the value (covering `X-Org-Auth`, `Authorization`,
/// cookies, and any other header values) so credentials can never leak into logs or panics.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct WasmHeaderValue(String);

impl WasmHeaderValue {
    #[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for WasmHeaderValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Target-independent snapshot of the Fetch request prepared for `wasm32` dispatch.
///
/// Built from `reqwest::Request` before handing off to `web_sys::RequestInit`, ensuring
/// `redirect` is unconditionally [`FetchRedirectMode::Manual`] (`"manual"`) before any
/// network dispatch occurs. Its `Debug` impl redacts all header values and reports only
/// `body_len` so neither `X-Org-Auth` credentials nor raw request bodies can leak.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct WasmFetchRequestSpec {
    pub(crate) method: String,
    pub(crate) url: String,
    pub(crate) headers: Vec<(String, WasmHeaderValue)>,
    pub(crate) body: Option<Vec<u8>>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) redirect: FetchRedirectMode,
}

impl std::fmt::Debug for WasmFetchRequestSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmFetchRequestSpec")
            .field("method", &self.method)
            .field("url", &self.url)
            .field("headers", &self.headers)
            .field("body_len", &self.body.as_ref().map(Vec::len))
            .field("timeout", &self.timeout)
            .field("redirect", &self.redirect)
            .finish()
    }
}

impl WasmFetchRequestSpec {
    /// Extract the Fetch request plan from a built `reqwest::Request`, enforcing pre-dispatch
    /// `redirect: "manual"` so browsers never follow 3xx responses or forward `X-Org-Auth`.
    #[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
    pub(crate) fn from_request(req: &reqwest::Request) -> Result<Self> {
        let mut headers = Vec::with_capacity(req.headers().len());
        for (name, value) in req.headers() {
            let val = value
                .to_str()
                .map_err(|_| Error::InvalidInput(format!("non-ASCII header value for '{name}'")))?;
            headers.push((name.as_str().to_string(), WasmHeaderValue(val.to_string())));
        }
        let body = req
            .body()
            .and_then(|b| b.as_bytes())
            .filter(|b| !b.is_empty())
            .map(|b| b.to_vec());
        Ok(Self {
            method: req.method().as_str().to_string(),
            url: req.url().as_str().to_string(),
            headers,
            body,
            timeout: req.timeout().copied(),
            redirect: FetchRedirectMode::Manual,
        })
    }
}

/// Fetch API `Response.type` classification used on `wasm32`.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FetchResponseKind {
    Basic,
    Cors,
    Default,
    Error,
    Opaque,
    OpaqueRedirect,
}

/// Metadata inspected immediately after `fetch()` resolves on `wasm32`.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WasmResponseMeta {
    pub(crate) kind: FetchResponseKind,
    pub(crate) status: u16,
    pub(crate) redirected: bool,
}

/// Enforce redirect refusal on `wasm32` responses returned under `redirect: "manual"`.
///
/// Per WHATWG Fetch, a redirect response with `redirect: "manual"` yields an `opaqueredirect`
/// filtered response (`status == 0`) with zero follow-up requests dispatched. We also reject
/// explicit 3xx status codes and any response with `redirected == true` as defense-in-depth.
#[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
pub(crate) fn reject_wasm_redirect(meta: WasmResponseMeta) -> Result<()> {
    if meta.kind == FetchResponseKind::OpaqueRedirect {
        return Err(Error::RedirectRefused { status: 0 });
    }
    if (300..=399).contains(&meta.status) {
        return Err(Error::RedirectRefused {
            status: meta.status,
        });
    }
    if meta.redirected {
        return Err(Error::RedirectRefused {
            status: meta.status,
        });
    }
    Ok(())
}

#[cfg(target_arch = "wasm32")]
mod wasm_impl {
    use bytes::Bytes;
    use wasm_bindgen::prelude::wasm_bindgen;
    use wasm_bindgen::{JsCast, JsValue};
    use wasm_bindgen_futures::JsFuture;

    use super::{
        decode_error_body, reject_wasm_redirect, FetchResponseKind, WasmFetchRequestSpec,
        WasmResponseMeta,
    };
    use crate::error::{Error, Result};
    use crate::rt;

    #[wasm_bindgen]
    extern "C" {
        #[wasm_bindgen(js_name = fetch)]
        fn global_fetch_with_request(input: &web_sys::Request) -> js_sys::Promise;
    }

    fn dispatch_fetch(req: &web_sys::Request) -> js_sys::Promise {
        let global = js_sys::global();
        if let Ok(true) =
            js_sys::Reflect::has(&global, &JsValue::from_str("ServiceWorkerGlobalScope"))
        {
            global
                .unchecked_into::<web_sys::ServiceWorkerGlobalScope>()
                .fetch_with_request(req)
        } else {
            global_fetch_with_request(req)
        }
    }

    fn js_err(val: JsValue) -> Error {
        let msg = val
            .as_string()
            .or_else(|| js_sys::JSON::stringify(&val).ok().and_then(|s| s.as_string()))
            .unwrap_or_else(|| format!("{val:?}"));
        Error::Fetch(msg)
    }

    struct AbortGuard {
        controller: web_sys::AbortController,
        completed: bool,
    }

    impl AbortGuard {
        fn new() -> Result<Self> {
            let controller = web_sys::AbortController::new().map_err(js_err)?;
            Ok(Self {
                controller,
                completed: false,
            })
        }

        fn signal(&self) -> web_sys::AbortSignal {
            self.controller.signal()
        }

        fn defuse(&mut self) {
            self.completed = true;
        }
    }

    impl Drop for AbortGuard {
        fn drop(&mut self) {
            if !self.completed {
                self.controller.abort();
            }
        }
    }

    fn map_response_kind(rt: web_sys::ResponseType) -> FetchResponseKind {
        match rt {
            web_sys::ResponseType::Basic => FetchResponseKind::Basic,
            web_sys::ResponseType::Cors => FetchResponseKind::Cors,
            web_sys::ResponseType::Default => FetchResponseKind::Default,
            web_sys::ResponseType::Error => FetchResponseKind::Error,
            web_sys::ResponseType::Opaque => FetchResponseKind::Opaque,
            web_sys::ResponseType::Opaqueredirect => FetchResponseKind::OpaqueRedirect,
            _ => FetchResponseKind::Default,
        }
    }

    pub(crate) async fn execute_wasm_bytes(
        req: &reqwest::Request,
        max_bytes: u64,
        max_error_bytes: u64,
    ) -> Result<Bytes> {
        let spec = WasmFetchRequestSpec::from_request(req)?;
        let mut abort = AbortGuard::new()?;

        let js_headers = web_sys::Headers::new().map_err(js_err)?;
        for (name, value) in &spec.headers {
            js_headers.append(name, value.as_str()).map_err(js_err)?;
        }

        let init = web_sys::RequestInit::new();
        init.set_method(&spec.method);
        init.set_headers(&js_headers.into());
        // Pre-dispatch redirect refusal: browsers stop at the first 3xx and return
        // type="opaqueredirect" without sending any follow-up request or leaking X-Org-Auth.
        init.set_redirect(spec.redirect.to_web_sys());
        let signal = abort.signal();
        init.set_signal(Some(&signal));

        if let Some(ref body_bytes) = spec.body {
            let arr = js_sys::Uint8Array::from(body_bytes.as_slice());
            init.set_body(arr.as_ref());
        }

        let js_req =
            web_sys::Request::new_with_str_and_init(&spec.url, &init).map_err(js_err)?;

        let fetch_fut = async {
            let promise = dispatch_fetch(&js_req);
            let val = JsFuture::from(promise).await.map_err(js_err)?;
            val.dyn_into::<web_sys::Response>().map_err(js_err)
        };

        let js_resp = match spec.timeout {
            Some(dur) => match rt::timeout(dur, fetch_fut).await {
                Ok(res) => res?,
                Err(()) => return Err(Error::Fetch(format!("request timed out after {dur:?}"))),
            },
            None => fetch_fut.await?,
        };

        let kind = map_response_kind(js_resp.type_());
        let status = js_resp.status();
        let redirected = js_resp.redirected();
        reject_wasm_redirect(WasmResponseMeta {
            kind,
            status,
            redirected,
        })?;

        match kind {
            FetchResponseKind::Error => {
                return Err(Error::Fetch("browser fetch returned a network error response".into()));
            }
            FetchResponseKind::Opaque => {
                return Err(Error::Fetch(
                    "browser fetch returned an opaque response (check hub CORS / HUB_WEB_ORIGIN)"
                        .into(),
                ));
            }
            _ => {}
        }

        let is_success = (200..300).contains(&status);
        let limit = if is_success { max_bytes } else { max_error_bytes };
        let resp_headers = js_resp.headers();

        if let Ok(Some(cl)) = resp_headers.get("content-length") {
            if let Ok(len) = cl.trim().parse::<u64>() {
                if len > limit {
                    return Err(Error::SizeLimitExceeded { limit });
                }
            }
        }

        let retry_after = resp_headers.get("retry-after").ok().flatten();

        let body_fut = read_wasm_body_bounded(&js_resp, limit);
        let bytes = match spec.timeout {
            Some(dur) => match rt::timeout(dur, body_fut).await {
                Ok(res) => res?,
                Err(()) => return Err(Error::Fetch(format!("response body timed out after {dur:?}"))),
            },
            None => body_fut.await?,
        };

        abort.defuse();

        if !is_success {
            return Err(decode_error_body(status, retry_after.as_deref(), &bytes));
        }
        Ok(bytes)
    }

    async fn read_wasm_body_bounded(resp: &web_sys::Response, max_bytes: u64) -> Result<Bytes> {
        if let Some(stream) = resp.body() {
            let reader = stream
                .get_reader()
                .unchecked_into::<web_sys::ReadableStreamDefaultReader>();
            let mut out = Vec::new();
            loop {
                let result = JsFuture::from(reader.read()).await.map_err(js_err)?;
                let done = js_sys::Reflect::get(&result, &JsValue::from_str("done"))
                    .ok()
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                if done {
                    break;
                }
                let value =
                    js_sys::Reflect::get(&result, &JsValue::from_str("value")).map_err(js_err)?;
                if !value.is_undefined() && !value.is_null() {
                    let chunk = match value.dyn_into::<js_sys::Uint8Array>() {
                        Ok(arr) => arr.to_vec(),
                        Err(other) => js_sys::Uint8Array::new(&other).to_vec(),
                    };
                    let next_len = (out.len() as u64).saturating_add(chunk.len() as u64);
                    if next_len > max_bytes {
                        let _ = reader.cancel();
                        return Err(Error::SizeLimitExceeded { limit: max_bytes });
                    }
                    out.extend_from_slice(&chunk);
                }
            }
            return Ok(Bytes::from(out));
        }

        let ab_promise = resp.array_buffer().map_err(js_err)?;
        let ab = JsFuture::from(ab_promise).await.map_err(js_err)?;
        let bytes = js_sys::Uint8Array::new(&ab).to_vec();
        if bytes.len() as u64 > max_bytes {
            return Err(Error::SizeLimitExceeded { limit: max_bytes });
        }
        Ok(Bytes::from(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wasm_fetch_request_spec_enforces_manual_redirect_before_dispatch() {
        let client = reqwest::Client::new();
        let req = client
            .post("https://hub.example/api/register")
            .header("X-Org-Auth", "bot.a1b2c3:secret-value")
            .json(&serde_json::json!({"slug": "bot.a1b2c3", "org_name": "Bot"}))
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();

        let spec = WasmFetchRequestSpec::from_request(&req).unwrap();
        assert_eq!(spec.method, "POST");
        assert_eq!(spec.url, "https://hub.example/api/register");
        assert_eq!(spec.timeout, Some(Duration::from_secs(15)));
        assert_eq!(
            spec.redirect,
            FetchRedirectMode::Manual,
            "wasm Fetch RequestInit MUST set redirect=\"manual\" before dispatch so the browser never follows redirects or leaks X-Org-Auth"
        );
        assert_eq!(spec.redirect.as_str(), "manual");
        assert!(spec
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("x-org-auth") && v.as_str() == "bot.a1b2c3:secret-value"));
        assert!(spec
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("content-type") && v.as_str().contains("application/json")));
        assert!(spec.body.as_deref().is_some_and(|b| !b.is_empty()));
    }

    #[test]
    fn wasm_redirect_classifier_refuses_opaque_redirect_3xx_and_redirected_flag() {
        // With redirect: "manual", browsers return type="opaqueredirect" with status=0
        // without dispatching any follow-up request.
        let opaque = reject_wasm_redirect(WasmResponseMeta {
            kind: FetchResponseKind::OpaqueRedirect,
            status: 0,
            redirected: false,
        });
        assert!(
            matches!(opaque, Err(Error::RedirectRefused { status: 0 })),
            "opaqueredirect must map to RedirectRefused {{ status: 0 }}, got {opaque:?}"
        );

        // Explicit 3xx statuses must also be refused.
        for code in [301u16, 302, 303, 307, 308] {
            let res = reject_wasm_redirect(WasmResponseMeta {
                kind: FetchResponseKind::Cors,
                status: code,
                redirected: false,
            });
            assert!(
                matches!(res, Err(Error::RedirectRefused { status }) if status == code),
                "expected RedirectRefused({code}), got {res:?}"
            );
        }

        // Defense-in-depth: any response marked redirected=true must be refused even if 200.
        let redirected = reject_wasm_redirect(WasmResponseMeta {
            kind: FetchResponseKind::Cors,
            status: 200,
            redirected: true,
        });
        assert!(
            matches!(redirected, Err(Error::RedirectRefused { status: 200 })),
            "redirected=true must map to RedirectRefused, got {redirected:?}"
        );

        // Normal non-redirect responses (200 and hub error statuses) pass through.
        for (kind, status) in [
            (FetchResponseKind::Cors, 200),
            (FetchResponseKind::Basic, 200),
            (FetchResponseKind::Cors, 401),
            (FetchResponseKind::Cors, 409),
            (FetchResponseKind::Cors, 422),
            (FetchResponseKind::Cors, 429),
        ] {
            let ok = reject_wasm_redirect(WasmResponseMeta {
                kind,
                status,
                redirected: false,
            });
            assert!(ok.is_ok(), "expected Ok for ({kind:?}, {status}), got {ok:?}");
        }
    }

    #[test]
    fn wasm_fetch_request_spec_debug_redacts_credentials_and_body() {
        let secret = "super-secret-token-value-99887766";
        let hub_token = "mht1_super_secret_hub_access_token_xyz123456";
        let auth_header = format!("bot.a1b2c3:{secret}");
        let bearer = "Bearer extra-bearer-token-12345";
        let body_marker = "private-body-marker-445566";

        let client = reqwest::Client::new();
        let req = client
            .post("https://hub.example/api/send")
            .header("X-Org-Auth", &auth_header)
            .header("X-Hub-Token", hub_token)
            .header("Authorization", bearer)
            .json(&serde_json::json!({"to": "peer.123456", "body": body_marker}))
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();

        let spec = WasmFetchRequestSpec::from_request(&req).unwrap();
        let raw_body = spec.body.as_ref().expect("JSON request has a body");
        let raw_body_prefix = format!("{:?}", &raw_body[..raw_body.len().min(8)]);
        let raw_body_prefix_inner = raw_body_prefix.trim_matches(|c| c == '[' || c == ']');

        let compact = format!("{spec:?}");
        let pretty = format!("{spec:#?}");

        for formatted in [&compact, &pretty] {
            assert!(
                !formatted.contains(secret),
                "WasmFetchRequestSpec Debug leaked X-Org-Auth secret: {formatted}"
            );
            assert!(
                !formatted.contains(hub_token),
                "WasmFetchRequestSpec Debug leaked X-Hub-Token: {formatted}"
            );
            assert!(
                !formatted.contains(&auth_header),
                "WasmFetchRequestSpec Debug leaked full X-Org-Auth header: {formatted}"
            );
            assert!(
                !formatted.contains(bearer),
                "WasmFetchRequestSpec Debug leaked Authorization header: {formatted}"
            );
            assert!(
                !formatted.contains(body_marker),
                "WasmFetchRequestSpec Debug leaked body text: {formatted}"
            );
            assert!(
                !formatted.contains(raw_body_prefix_inner),
                "WasmFetchRequestSpec Debug leaked raw body byte slice: {formatted}"
            );
            assert!(
                formatted.contains("[REDACTED]"),
                "WasmFetchRequestSpec Debug should explicitly mark redacted headers: {formatted}"
            );
            assert!(
                formatted.contains("body_len"),
                "WasmFetchRequestSpec Debug should report body_len instead of raw body bytes: {formatted}"
            );
        }

        // Formatting spec.headers directly must also stay redacted via WasmHeaderValue::Debug.
        let headers_dbg = format!("{:?}", spec.headers);
        assert!(
            !headers_dbg.contains(secret)
                && !headers_dbg.contains(hub_token)
                && !headers_dbg.contains(bearer),
            "WasmHeaderValue Debug leaked header value: {headers_dbg}"
        );
        assert!(headers_dbg.contains("[REDACTED]"));

        // Also confirm HubClientBuilder Debug redacts credentials end-to-end.
        let id = crate::Identity::from_parts("bot.a1b2c3", secret).unwrap();
        let builder = crate::HubClient::builder("https://hub.example")
            .unwrap()
            .auth(crate::Auth::Shared(id))
            .access_token(crate::Secret::new(hub_token).unwrap());
        let builder_dbg = format!("{builder:?}");
        assert!(
            !builder_dbg.contains(secret) && !builder_dbg.contains(hub_token),
            "HubClientBuilder Debug leaked secret or hub token: {builder_dbg}"
        );
        assert!(builder_dbg.contains("[REDACTED]"));
    }
}
