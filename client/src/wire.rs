//! Native access to unmodified Mail hub replies for protocol bridges.
//! Use the typed methods when preserving unknown fields or exact refusal
//! status and body isn't necessary.
use crate::transport::read_bounded;
use crate::{Error, HubClient, Result};
use bytes::Bytes;
use serde_json::Value;
use std::time::Duration;

impl HubClient {
    /// Authenticated GET (None) or POST (Some) under /api/. Returns the
    /// status and original JSON even on a hub refusal. Redirects still fail.
    pub async fn api_json(
        &self,
        path: &str,
        body: Option<&Value>,
        timeout: Duration,
    ) -> Result<(u16, Value)> {
        self.cancel_token()
            .run(async {
                let route = path.split('?').next().unwrap_or("");
                if !route.starts_with("/api/")
                    || route.contains(['%', '\\', '#'])
                    || route.split('/').any(|s| matches!(s, "." | ".."))
                    || route == "/api/tokens/redeem"
                {
                    return Err(Error::InvalidInput("expected a Mail hub API route".into()));
                }
                let url = self.address().join(path);
                let http = self.transport.client();
                let request = match body {
                    Some(v) => http.post(url).json(v),
                    None => http.get(url),
                };
                let resp = self
                    .transport
                    .execute(
                        request
                            .header("X-Org-Auth", self.auth_header()?)
                            .timeout(timeout),
                    )
                    .await?;
                let status = resp.status().as_u16();
                let bytes = read_bounded(resp, self.transport.max_json_bytes()).await?;
                let value = match serde_json::from_slice(&bytes) {
                    Ok(v) => v,
                    Err(_) if bytes.is_empty() || !(200..300).contains(&status) => {
                        serde_json::json!({})
                    }
                    Err(_) => return Err(Error::NotAHub("invalid JSON response from hub".into())),
                };
                Ok((status, value))
            })
            .await
    }

    /// Like download_attachment_bytes, retaining the untrusted Content-Disposition
    /// header for clients that need the original filename. Never use it as a path.
    pub async fn attachment_with_disposition(
        &self,
        id: &str,
        max_bytes: u64,
    ) -> Result<(Bytes, String)> {
        self.cancel_token()
            .run(async {
                let path = format!("/api/attachments/{}", crate::transfers::encode_seg(id));
                let request = self
                    .transport
                    .client()
                    .get(self.address().join(&path))
                    .header("X-Org-Auth", self.auth_header()?)
                    .timeout(self.request_timeout);
                let resp = self.transport.execute(request).await?;
                if !resp.status().is_success() {
                    crate::transport::parse_json_response::<Value>(
                        resp,
                        self.transport.max_json_bytes(),
                    )
                    .await?;
                    unreachable!()
                }
                let cd = resp
                    .headers()
                    .get("content-disposition")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                Ok((read_bounded(resp, max_bytes).await?, cd))
            })
            .await
    }
}
