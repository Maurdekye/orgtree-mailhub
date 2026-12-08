//! TLS trust configuration shared by HTTP requests and native WebSocket streams.
//!
//! Uses `rustls` with the `ring` crypto provider (never `aws-lc-rs`) and never disables
//! certificate verification. On `wasm32-unknown-unknown`, TLS is owned by the browser.

use std::sync::Arc;

/// Callback returning DER-encoded root CA certificates from the platform trust store
/// (e.g., Android's system trust store handed in by the app shell).
pub type DeviceRootsSource = Arc<dyn Fn() -> Option<Vec<Vec<u8>>> + Send + Sync>;

/// TLS root certificate policy for hub connections.
#[derive(Clone)]
#[non_exhaustive]
pub enum TlsConfig {
    /// Built-in Mozilla `webpki-roots` only.
    WebpkiOnly,
    /// Built-in Mozilla `webpki-roots` plus the desktop OS trust store (lazily read on demand).
    /// On platforms without an OS store reader (e.g. Android), behaves like `WebpkiOnly` unless
    /// `WebpkiAndDeviceRoots` is used.
    WebpkiAndNativeRoots,
    /// Built-in Mozilla `webpki-roots` plus dynamically supplied DER device roots (for Android/tests).
    WebpkiAndDeviceRoots(DeviceRootsSource),
    /// Built-in Mozilla `webpki-roots` plus additional PEM-encoded CA certificate(s).
    CustomCaPem(Vec<u8>),
    /// Trust ONLY the provided PEM-encoded CA certificate(s) (strict pinning / local CA testing).
    CustomCaPemOnly(Vec<u8>),
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self::WebpkiAndNativeRoots
    }
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TlsConfig::WebpkiOnly => f.write_str("TlsConfig::WebpkiOnly"),
            TlsConfig::WebpkiAndNativeRoots => f.write_str("TlsConfig::WebpkiAndNativeRoots"),
            TlsConfig::WebpkiAndDeviceRoots(_) => f.write_str("TlsConfig::WebpkiAndDeviceRoots(..)"),
            TlsConfig::CustomCaPem(pem) => {
                f.debug_tuple("TlsConfig::CustomCaPem").field(&pem.len()).finish()
            }
            TlsConfig::CustomCaPemOnly(pem) => f
                .debug_tuple("TlsConfig::CustomCaPemOnly")
                .field(&pem.len())
                .finish(),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod native {
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::client::WebPkiServerVerifier;
    use rustls::crypto::CryptoProvider;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use rustls::{
        CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    };

    use super::{DeviceRootsSource, TlsConfig};
    use crate::error::{Error, Result};

    const REREAD_MIN: Duration = Duration::from_secs(5);
    const KEEP_TTL: Duration = Duration::from_secs(10 * 60);

    fn public_roots() -> RootCertStore {
        let mut store = RootCertStore::empty();
        store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        store
    }

    fn roots_with_der(extra_der: &[Vec<u8>]) -> (RootCertStore, usize) {
        let mut store = public_roots();
        let mut added = 0usize;
        for der in extra_der {
            if store.add(CertificateDer::from(der.clone())).is_ok() {
                added += 1;
            }
        }
        (store, added)
    }

    fn parse_pem_certs(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
        let mut certs = Vec::new();
        for item in CertificateDer::pem_slice_iter(pem) {
            let cert = item.map_err(|e| {
                Error::InvalidInput(format!("invalid PEM certificate in TlsConfig: {e}"))
            })?;
            certs.push(cert);
        }
        if certs.is_empty() {
            return Err(Error::InvalidInput(
                "TlsConfig PEM bundle contained no valid certificates".into(),
            ));
        }
        Ok(certs)
    }

    fn build_verifier(roots: RootCertStore, provider: &Arc<CryptoProvider>) -> Result<Arc<WebPkiServerVerifier>> {
        WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone())
            .build()
            .map_err(|e| Error::InvalidInput(format!("failed to construct TLS verifier: {e}")))
    }

    #[cfg(all(
        feature = "tls-native",
        any(target_os = "windows", target_os = "macos", target_os = "linux")
    ))]
    fn os_store() -> Option<Vec<Vec<u8>>> {
        let loaded = rustls_native_certs::load_native_certs();
        if loaded.certs.is_empty() {
            return None;
        }
        Some(loaded.certs.into_iter().map(|c| c.as_ref().to_vec()).collect())
    }

    #[cfg(not(all(
        feature = "tls-native",
        any(target_os = "windows", target_os = "macos", target_os = "linux")
    )))]
    fn os_store() -> Option<Vec<Vec<u8>>> {
        None
    }

    struct DeviceState {
        source: DeviceRootsSource,
        both: Option<Arc<WebPkiServerVerifier>>,
        looked: Option<Instant>,
        read: Option<Instant>,
    }

    struct DynamicRootsVerifier {
        provider: Arc<CryptoProvider>,
        public: Arc<WebPkiServerVerifier>,
        device: Mutex<DeviceState>,
    }

    impl std::fmt::Debug for DynamicRootsVerifier {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("DynamicRootsVerifier")
        }
    }

    impl DynamicRootsVerifier {
        fn new(provider: Arc<CryptoProvider>, source: DeviceRootsSource) -> Result<Self> {
            let public = build_verifier(public_roots(), &provider)?;
            Ok(Self {
                provider,
                public,
                device: Mutex::new(DeviceState {
                    source,
                    both: None,
                    looked: None,
                    read: None,
                }),
            })
        }

        fn both(&self, force_reread: bool) -> Option<Arc<WebPkiServerVerifier>> {
            let mut d = self.device.lock().unwrap_or_else(|e| e.into_inner());
            let stale = d.read.is_none_or(|t| t.elapsed() >= KEEP_TTL);
            let due = d.looked.is_none_or(|t| t.elapsed() >= REREAD_MIN);
            if (stale || force_reread) && due {
                let now = Instant::now();
                d.looked = Some(now);
                if let Some(found) = (d.source)() {
                    let (roots, usable) = roots_with_der(&found);
                    tracing::debug!(found = found.len(), usable, "loaded device certificate roots");
                    if let Ok(v) = build_verifier(roots, &self.provider) {
                        d.both = Some(v);
                        d.read = Some(now);
                    }
                }
            }
            d.both.clone()
        }
    }

    impl ServerCertVerifier for DynamicRootsVerifier {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            intermediates: &[CertificateDer<'_>],
            server_name: &ServerName<'_>,
            ocsp_response: &[u8],
            now: UnixTime,
        ) -> std::result::Result<ServerCertVerified, rustls::Error> {
            let first = self.public.verify_server_cert(
                end_entity,
                intermediates,
                server_name,
                ocsp_response,
                now,
            );
            let Err(rustls::Error::InvalidCertificate(_)) = &first else {
                return first;
            };
            let Some(both) = self.both(false) else {
                return first;
            };
            match both.verify_server_cert(
                end_entity,
                intermediates,
                server_name,
                ocsp_response,
                now,
            ) {
                Err(rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer)) => {
                    match self.both(true) {
                        Some(fresh) if !Arc::ptr_eq(&fresh, &both) => fresh.verify_server_cert(
                            end_entity,
                            intermediates,
                            server_name,
                            ocsp_response,
                            now,
                        ),
                        _ => Err(rustls::Error::InvalidCertificate(
                            CertificateError::UnknownIssuer,
                        )),
                    }
                }
                checked => checked,
            }
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            self.public.verify_tls12_signature(message, cert, dss)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            self.public.verify_tls13_signature(message, cert, dss)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.public.supported_verify_schemes()
        }
    }

    /// Build a rustls `ClientConfig` (ring provider) shared by HTTP and WebSocket connections.
    pub(crate) fn build_client_config(cfg: &TlsConfig) -> Result<Arc<ClientConfig>> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::InvalidInput(format!("TLS protocol config failed: {e}")))?;

        let client_cfg = match cfg {
            TlsConfig::WebpkiOnly => builder
                .with_root_certificates(public_roots())
                .with_no_client_auth(),
            TlsConfig::WebpkiAndNativeRoots => {
                let verifier = Arc::new(DynamicRootsVerifier::new(provider, Arc::new(os_store))?);
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(verifier)
                    .with_no_client_auth()
            }
            TlsConfig::WebpkiAndDeviceRoots(source) => {
                let verifier = Arc::new(DynamicRootsVerifier::new(provider, source.clone())?);
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(verifier)
                    .with_no_client_auth()
            }
            TlsConfig::CustomCaPem(pem) => {
                let mut roots = public_roots();
                let mut added = 0usize;
                for cert in parse_pem_certs(pem)? {
                    if roots.add(cert).is_ok() {
                        added += 1;
                    }
                }
                if added == 0 {
                    return Err(Error::InvalidInput(
                        "no usable CA certificates found in CustomCaPem".into(),
                    ));
                }
                builder.with_root_certificates(roots).with_no_client_auth()
            }
            TlsConfig::CustomCaPemOnly(pem) => {
                let mut roots = RootCertStore::empty();
                let mut added = 0usize;
                for cert in parse_pem_certs(pem)? {
                    if roots.add(cert).is_ok() {
                        added += 1;
                    }
                }
                if added == 0 {
                    return Err(Error::InvalidInput(
                        "no usable CA certificates found in CustomCaPemOnly".into(),
                    ));
                }
                builder.with_root_certificates(roots).with_no_client_auth()
            }
        };

        Ok(Arc::new(client_cfg))
    }

    /// Build a `reqwest::ClientBuilder` configured with the shared rustls config and HTTP/1.1 ALPN.
    pub(crate) fn reqwest_builder(tls_cfg: &Arc<ClientConfig>) -> reqwest::ClientBuilder {
        let mut http_cfg = (**tls_cfg).clone();
        http_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        reqwest::Client::builder().use_preconfigured_tls(http_cfg)
    }
}
