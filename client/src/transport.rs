//! HTTP transport layer: strict redirect refusal, optional direct-first proxy fallback,
//! shared rustls configuration (native) / browser fetch (wasm32), and bounded body reads.

use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use serde::de::DeserializeOwned;
use serde_json::Value;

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
    primary: reqwest::Client,
    #[cfg(not(target_arch = "wasm32"))]
    proxy_fallback: Option<reqwest::Client>,
    #[cfg(not(target_arch = "wasm32"))]
    tls: std::sync::Arc<rustls::ClientConfig>,
    max_json_bytes: u64,
}

impl Transport {
    pub(crate) fn new(
        tls_config: &TlsConfig,
        proxy: &ProxyPolicy,
        connect_timeout: Duration,
        user_agent: &str,
        max_json_bytes: u64,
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
                max_json_bytes,
            })
        }
    }

    pub(crate) fn client(&self) -> &reqwest::Client {
        &self.primary
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn tls_config(&self) -> std::sync::Arc<rustls::ClientConfig> {
        self.tls.clone()
    }

    pub(crate) fn max_json_bytes(&self) -> u64 {
        self.max_json_bytes
    }

    /// Execute a request built on `self.client()`, enforcing no-redirect and optional
    /// direct-first proxy fallback ONLY on initial connect error.
    pub(crate) async fn execute(&self, builder: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        let req = builder.build().map_err(Error::Transport)?;
        #[cfg(not(target_arch = "wasm32"))]
        let resp = {
            let url = req.url().clone();
            let replay = if self.proxy_fallback.is_some() {
                req.try_clone()
            } else {
                None
            };
            match Box::pin(self.primary.execute(req)).await {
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
            }
        };
        #[cfg(target_arch = "wasm32")]
        let resp = self.primary.execute(req).await.map_err(Error::Transport)?;

        reject_redirect(resp)
    }

    /// Execute a request and decode a bounded JSON response (or typed hub refusal).
    pub(crate) async fn execute_json<T: DeserializeOwned>(
        &self,
        builder: reqwest::RequestBuilder,
    ) -> Result<T> {
        let resp = self.execute(builder).await?;
        parse_json_response(resp, self.max_json_bytes).await
    }
}

/// Reject any 3xx redirect centrally so credentials and responses are never silently redirected.
pub(crate) fn reject_redirect(resp: reqwest::Response) -> Result<reqwest::Response> {
    if resp.status().is_redirection() {
        return Err(Error::RedirectRefused {
            status: resp.status().as_u16(),
        });
    }
    Ok(resp)
}

/// Read an HTTP response body into memory with a strict byte ceiling.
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

/// Check response status, read bounded bytes, and decode either `T` or a structured hub [`Error`].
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
        let body = serde_json::from_slice::<Value>(&bytes).unwrap_or_else(|_| {
            let text = String::from_utf8_lossy(&bytes).trim().to_string();
            if text.is_empty() {
                Value::Null
            } else {
                Value::String(text)
            }
        });
        return Err(classify_error(status, retry_after.as_deref(), body));
    }
    serde_json::from_slice::<T>(&bytes)
        .map_err(|e| Error::NotAHub(format!("invalid JSON response from hub: {e}")))
}

/// Fetch API redirect mode configured on `web_sys::RequestInit` before dispatch on `wasm32`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FetchRedirectMode {
    Follow,
    Error,
    Manual,
}

impl FetchRedirectMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            FetchRedirectMode::Follow => "follow",
            FetchRedirectMode::Error => "error",
            FetchRedirectMode::Manual => "manual",
        }
    }
}

/// Target-independent snapshot of the Fetch request prepared for `wasm32` dispatch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WasmFetchRequestSpec {
    pub(crate) method: String,
    pub(crate) url: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Option<Vec<u8>>,
    pub(crate) timeout: Option<Duration>,
    pub(crate) redirect: FetchRedirectMode,
}

impl WasmFetchRequestSpec {
    /// Extract the Fetch request plan from a built `reqwest::Request`.
    pub(crate) fn from_request(req: &reqwest::Request) -> Result<Self> {
        let mut headers = Vec::with_capacity(req.headers().len());
        for (name, value) in req.headers() {
            let val = value
                .to_str()
                .map_err(|_| Error::InvalidInput(format!("non-ASCII header value for '{name}'")))?;
            headers.push((name.as_str().to_string(), val.to_string()));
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
            // Pre-fix baseline: reqwest 0.12.28 wasm adapter omits RequestInit.redirect,
            // defaulting to Fetch's Follow mode.
            redirect: FetchRedirectMode::Follow,
        })
    }
}

/// Fetch API `Response.type` classification used on `wasm32`.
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WasmResponseMeta {
    pub(crate) kind: FetchResponseKind,
    pub(crate) status: u16,
    pub(crate) redirected: bool,
}

/// Pre-fix baseline classifier: only checks explicit 3xx status (mirrors old `reject_redirect`).
pub(crate) fn reject_wasm_redirect(meta: WasmResponseMeta) -> Result<()> {
    if (300..=399).contains(&meta.status) {
        return Err(Error::RedirectRefused {
            status: meta.status,
        });
    }
    Ok(())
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
            .any(|(k, v)| k.eq_ignore_ascii_case("x-org-auth") && v == "bot.a1b2c3:secret-value"));
        assert!(spec
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("content-type") && v.contains("application/json")));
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
}
