// This file is part of Astarte.
//
// Copyright 2026 SECO Mind Srl
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// SPDX-License-Identifier: Apache-2.0

//! TLS configuration for the Astarte device.
//!
//! # Examples
//!
//! ```no_run
//! use astarte_device_tls::TlsConfigBuilder;
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let _config = TlsConfigBuilder::new()
//!         .with_root_pem_file("/path/to/ca-bundle.pem")
//!         .with_crl_pem_file("/path/to/crl.pem")
//!         .build()
//!         .await?;
//!
//!     Ok(())
//! }
//! ```

use std::fmt::{Display, Formatter};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use astarte_device_error::{Error, WrapError};
use rustls::client::{VerifierBuilderError, WantsClientCert, WebPkiServerVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, CertificateRevocationListDer};
use rustls::{ClientConfig, ConfigBuilder, RootCertStore};
use rustls_native_certs::load_native_certs;
use tracing::instrument;
use tracing::{error, info};

// re-export
pub use astarte_device_error;
pub use rustls;

pub mod insecure;

/// Error returned by TLS configuration operations.
pub type TlsError = astarte_device_error::Error<ErrorKind>;

/// Kind of error returned when configuring TLS.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    /// Generic I/O error (e.g., reading a PEM file).
    Io(io::ErrorKind),
    /// Invalid PEM encoding.
    Pem,
    /// Invalid or malformed root CA certificate.
    RootCert,
    /// Invalid or malformed certificate revocation list (CRL).
    Crl,
    /// Failed to configure the TLS verifier or protocol versions.
    Tls,
}

impl Display for ErrorKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            ErrorKind::Io(kind) => write!(f, "I/O error {kind}"),
            ErrorKind::Pem => write!(f, "invalid PEM data"),
            ErrorKind::RootCert => write!(f, "invalid root certificate"),
            ErrorKind::Crl => write!(f, "invalid CRL"),
            ErrorKind::Tls => write!(f, "TLS configuration error"),
        }
    }
}

/// Builder for configuring a rustls [`ClientConfig`] with optional additional root CA
/// certificates and certificate revocation lists (CRLs).
#[derive(Debug, Default, Clone)]
pub struct TlsConfigBuilder {
    provider: Option<Arc<CryptoProvider>>,
    roots: Vec<CertificateDer<'static>>,
    root_pem_file: Option<PathBuf>,
    crls: Vec<CertificateRevocationListDer<'static>>,
    crl_pem_file: Option<PathBuf>,
}

impl TlsConfigBuilder {
    /// Creates a new TLS configuration builder with default settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Configures a custom [`CryptoProvider`].
    ///
    /// If not set, [`CryptoProvider::get_default`] is used, falling back to
    /// [`rustls::crypto::aws_lc_rs::default_provider`].
    #[must_use]
    pub fn with_provider(mut self, provider: Arc<CryptoProvider>) -> Self {
        self.provider = Some(provider);
        self
    }

    /// Adds an additional DER-encoded root CA certificate to trust.
    #[must_use]
    pub fn add_root(mut self, root: CertificateDer<'static>) -> Self {
        self.roots.push(root);
        self
    }

    /// Adds multiple additional DER-encoded root CA certificates to trust.
    #[must_use]
    pub fn add_roots(mut self, roots: impl IntoIterator<Item = CertificateDer<'static>>) -> Self {
        self.roots.extend(roots);
        self
    }

    /// Configures a path to a PEM-encoded file containing one or more additional root CA
    /// certificates to trust.
    ///
    /// The file is read asynchronously when [`TlsConfigBuilder::builder`] or
    /// [`TlsConfigBuilder::build`] is called.
    #[must_use]
    pub fn with_root_pem_file(mut self, path: impl AsRef<Path>) -> Self {
        self.root_pem_file = Some(path.as_ref().to_path_buf());
        self
    }

    /// Adds a DER-encoded certificate revocation list (CRL).
    ///
    /// Note: Configuring external CRLs disables system-managed certificate and CRL/revocation
    /// verification on non Linux platforms, falling back to [`WebPkiServerVerifier`] using native
    /// root certificates plus any configured extra roots and CRLs.
    #[must_use]
    pub fn add_crl(mut self, crl: CertificateRevocationListDer<'static>) -> Self {
        self.crls.push(crl);
        self
    }

    /// Adds multiple DER-encoded certificate revocation lists (CRLs).
    ///
    /// Note: Configuring external CRLs disables system-managed certificate and CRL/revocation
    /// verification on non Linux platforms, falling back to [`WebPkiServerVerifier`] using native
    /// root certificates plus any configured extra roots and CRLs.
    #[must_use]
    pub fn add_crls(
        mut self,
        crls: impl IntoIterator<Item = CertificateRevocationListDer<'static>>,
    ) -> Self {
        self.crls.extend(crls);
        self
    }

    /// Configures a path to a PEM-encoded file containing one or more certificate revocation lists
    /// (CRLs).
    ///
    /// The file is read asynchronously when [`TlsConfigBuilder::builder`] or
    /// [`TlsConfigBuilder::build`] is called.
    ///
    /// Note: Configuring external CRLs disables system-managed certificate and CRL/revocation
    /// verification on non Linux platforms, falling back to [`WebPkiServerVerifier`] using native
    /// root certificates plus any configured extra roots and CRLs.
    #[must_use]
    pub fn with_crl_pem_file(mut self, path: impl AsRef<Path>) -> Self {
        self.crl_pem_file = Some(path.as_ref().to_path_buf());
        self
    }

    /// Returns a configured builder.
    ///
    /// This builder can be used for client authentication.
    ///
    /// # Errors
    ///
    /// Returns an error if a configured PEM file cannot be read or decoded, if an additional root
    /// CA certificate or CRL is invalid, or if the verifier cannot be configured.
    #[instrument(skip_all)]
    pub async fn builder(
        mut self,
    ) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>, TlsError> {
        if let Some(path) = self.root_pem_file.take() {
            load_pem_file(
                &path,
                |bytes| {
                    let mut reader = bytes;
                    rustls_pemfile::certs(&mut reader).collect()
                },
                &mut self.roots,
            )
            .await?;
        }

        if let Some(path) = self.crl_pem_file.take() {
            load_pem_file(
                &path,
                |bytes| {
                    let mut reader = bytes;
                    rustls_pemfile::crls(&mut reader).collect()
                },
                &mut self.crls,
            )
            .await?;
        }

        build_config(self.provider, self.roots, self.crls)
    }

    /// Returns a configured TLS client with no client authentication.
    ///
    /// # Errors
    ///
    /// Returns an error if a configured PEM file cannot be read or decoded, if an additional root
    /// CA certificate or CRL is invalid, or if the verifier cannot be configured.
    #[instrument(skip_all)]
    pub async fn build(self) -> Result<ClientConfig, TlsError> {
        self.builder()
            .await
            .map(ConfigBuilder::<ClientConfig, WantsClientCert>::with_no_client_auth)
    }
}

#[instrument(skip_all, fields(path = %path.display()))]
async fn load_pem_file<T>(
    path: &Path,
    decode: fn(&[u8]) -> Result<Vec<T>, io::Error>,
    out: &mut Vec<T>,
) -> Result<(), TlsError> {
    let bytes = tokio::fs::read(path).await.wrap_err_with(|err| {
        Error::with(ErrorKind::Io(err.kind()), "while reading pem file")
            .set_ctx(path.display().to_string())
    })?;

    let items = decode(&bytes).wrap_err_with(|_| {
        Error::with(ErrorKind::Pem, "while reading pem file").set_ctx(path.display().to_string())
    })?;

    out.extend(items);

    Ok(())
}

/// Returns a configured TLS client.
///
/// # Errors
///
/// If we cannot configure the verifier or read the root CAs.
#[instrument]
pub fn config() -> Result<ClientConfig, TlsError> {
    builder().map(ConfigBuilder::<ClientConfig, WantsClientCert>::with_no_client_auth)
}

/// Returns a configured builder.
///
/// This builder can be used for client authentication.
///
/// # Errors
///
/// If we cannot configure the verifier or read the root CAs.
#[instrument]
pub fn builder() -> Result<ConfigBuilder<ClientConfig, WantsClientCert>, TlsError> {
    build_config(None, Vec::new(), Vec::new())
}

fn build_config(
    provider: Option<Arc<CryptoProvider>>,
    extra_roots: Vec<CertificateDer<'static>>,
    crls: Vec<CertificateRevocationListDer<'static>>,
) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>, TlsError> {
    // This step is to ensure a CryptoProvider is configured also in the tests.
    let provider = provider.unwrap_or_else(|| {
        CryptoProvider::get_default().map_or_else(
            || Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
            Arc::clone,
        )
    });

    #[cfg(feature = "webpki-roots")]
    if cfg!(feature = "webpki-roots") {
        return webpki_roots_with(provider, extra_roots, crls);
    }

    #[cfg(feature = "platform-verifier")]
    if cfg!(feature = "platform-verifier") {
        return platform_verifier(provider, extra_roots, crls);
    }

    native_roots(provider, extra_roots, crls)
}

#[cfg(feature = "platform-verifier")]
#[instrument(skip_all)]
fn platform_verifier(
    provider: Arc<CryptoProvider>,
    extra_roots: Vec<CertificateDer<'static>>,
    crls: Vec<CertificateRevocationListDer<'static>>,
) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>, TlsError> {
    use rustls_platform_verifier::BuilderVerifierExt;

    if !crls.is_empty() {
        tracing::warn!(
            "platform verifier does not support custom CRLs, falling back to native roots verifier"
        );

        return native_roots(provider, extra_roots, crls);
    }

    if extra_roots.is_empty() {
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .wrap_err_msg(ErrorKind::Tls, "while setting TLS protocol versions")?
            .with_platform_verifier()
            .wrap_err_msg(ErrorKind::Tls, "while configuring platform verifier")?;

        info!("tls client configured with platform verifier");

        return Ok(config);
    }

    #[cfg(target_os = "linux")]
    {
        let verifier =
            rustls_platform_verifier::Verifier::new_with_extra_roots(extra_roots, provider.clone())
                .wrap_err_with(|err| match err {
                    rustls::Error::InvalidCertificate(_) => {
                        Error::with(ErrorKind::RootCert, "while adding extra root certificate")
                    }
                    _ => Error::with(ErrorKind::Tls, "while configuring platform verifier"),
                })?;

        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .wrap_err_msg(ErrorKind::Tls, "while setting TLS protocol versions")?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier));

        info!("tls client configured with platform verifier and extra roots");

        Ok(config)
    }

    #[cfg(not(target_os = "linux"))]
    {
        tracing::warn!(
            "platform verifier does not support extra roots, falling back to native roots verifier"
        );

        native_roots(provider, extra_roots, crls)
    }
}

/// Uses the CA bundled at compile time.
///
/// # Errors
///
/// If we cannot configure the verifier or read the root CAs.
#[instrument(skip_all)]
#[cfg(feature = "webpki-roots")]
pub fn webpki(
    provider: Arc<CryptoProvider>,
) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>, TlsError> {
    webpki_roots_with(provider, Vec::new(), Vec::new())
}

#[cfg(feature = "webpki-roots")]
#[instrument(skip_all)]
fn webpki_roots_with(
    provider: Arc<CryptoProvider>,
    extra_roots: Vec<CertificateDer<'static>>,
    crls: Vec<CertificateRevocationListDer<'static>>,
) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>, TlsError> {
    info!("using embedded webpki-roots");

    static ROOTS: std::sync::OnceLock<Arc<RootCertStore>> = std::sync::OnceLock::new();

    let roots = ROOTS.get_or_init(|| {
        let roots = RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        };

        Arc::new(roots)
    });

    let config = build_with_roots(provider, roots, extra_roots, crls)?;

    info!("tls client configured with webpki roots");

    Ok(config)
}

#[instrument(skip_all)]
fn native_roots(
    provider: Arc<CryptoProvider>,
    extra_roots: Vec<CertificateDer<'static>>,
    crls: Vec<CertificateRevocationListDer<'static>>,
) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>, TlsError> {
    static ROOTS: std::sync::OnceLock<Arc<RootCertStore>> = std::sync::OnceLock::new();

    let roots = ROOTS.get_or_init(|| {
        let res = load_native_certs();

        for error in res.errors {
            error!(%error, "couldn't load native certificate");
        }

        let mut roots = RootCertStore::empty();

        let (added, ignored) = roots.add_parsable_certificates(res.certs);

        info!(added, ignored, "native certificates loaded");

        Arc::new(roots)
    });

    let config = build_with_roots(provider, roots, extra_roots, crls)?;

    info!("tls client configured with native roots");

    Ok(config)
}

fn build_with_roots(
    provider: Arc<CryptoProvider>,
    cached_roots: &Arc<RootCertStore>,
    extra_roots: Vec<CertificateDer<'static>>,
    crls: Vec<CertificateRevocationListDer<'static>>,
) -> Result<ConfigBuilder<ClientConfig, WantsClientCert>, TlsError> {
    let roots = if extra_roots.is_empty() {
        Arc::clone(cached_roots)
    } else {
        let mut roots = (**cached_roots).clone();
        for cert in extra_roots {
            roots
                .add(cert)
                .wrap_err_msg(ErrorKind::RootCert, "while adding extra root certificate")?;
        }
        Arc::new(roots)
    };

    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .wrap_err_msg(ErrorKind::Tls, "while setting TLS protocol versions")?;

    if crls.is_empty() {
        let config_builder = builder.with_root_certificates(roots);

        return Ok(config_builder);
    }

    let verifier = WebPkiServerVerifier::builder_with_provider(roots, provider)
        .with_crls(crls)
        .build()
        .wrap_err_with(|err| match err {
            VerifierBuilderError::InvalidCrl(_) => {
                Error::with(ErrorKind::Crl, "while building server certificate verifier")
            }
            _ => Error::with(ErrorKind::Tls, "while building server certificate verifier"),
        })?;

    Ok(builder
        .dangerous()
        .with_custom_certificate_verifier(verifier))
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use rcgen::{
        BasicConstraints, CertificateParams, CertificateRevocationListParams,
        ExtendedKeyUsagePurpose, IsCa, Issuer, KeyIdMethod, KeyPair, KeyUsagePurpose,
        RevocationReason, RevokedCertParams, SerialNumber, date_time_ymd,
    };
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
    use rustls::{CertificateError, ClientConnection, ServerConfig, ServerConnection};

    use super::*;

    struct TestPki {
        ca_der: CertificateDer<'static>,
        ca_pem: String,
        other_ca_pem: String,
        valid_server_cert: CertificateDer<'static>,
        valid_server_key: PrivateKeyDer<'static>,
        revoked_server_cert: CertificateDer<'static>,
        revoked_server_key: PrivateKeyDer<'static>,
        crl_der: CertificateRevocationListDer<'static>,
        crl_pem: String,
    }

    impl TestPki {
        fn generate() -> Self {
            let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
            ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            ca_params.key_usages = vec![
                KeyUsagePurpose::KeyCertSign,
                KeyUsagePurpose::CrlSign,
                KeyUsagePurpose::DigitalSignature,
            ];
            ca_params.not_before = date_time_ymd(2020, 1, 1);
            ca_params.not_after = date_time_ymd(2099, 1, 1);

            let ca_key = KeyPair::generate().unwrap();
            let ca_cert = ca_params.self_signed(&ca_key).unwrap();
            let ca_der = ca_cert.der().clone();
            let ca_pem = ca_cert.pem();
            let issuer = Issuer::new(ca_params, ca_key);

            let mut other_ca_params = CertificateParams::new(Vec::new()).unwrap();
            other_ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            other_ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
            other_ca_params.not_before = date_time_ymd(2020, 1, 1);
            other_ca_params.not_after = date_time_ymd(2099, 1, 1);
            let other_ca_key = KeyPair::generate().unwrap();
            let other_ca_pem = other_ca_params.self_signed(&other_ca_key).unwrap().pem();

            let (valid_server_cert, valid_server_key) = Self::issue_server_cert(&issuer, 1);
            let (revoked_server_cert, revoked_server_key) = Self::issue_server_cert(&issuer, 2);

            let crl = CertificateRevocationListParams {
                this_update: date_time_ymd(2020, 1, 1),
                next_update: date_time_ymd(2099, 1, 1),
                crl_number: SerialNumber::from(1),
                issuing_distribution_point: None,
                revoked_certs: vec![RevokedCertParams {
                    serial_number: SerialNumber::from(2),
                    revocation_time: date_time_ymd(2020, 6, 1),
                    reason_code: Some(RevocationReason::KeyCompromise),
                    invalidity_date: None,
                }],
                key_identifier_method: KeyIdMethod::Sha256,
            }
            .signed_by(&issuer)
            .unwrap();

            let crl_der = crl.der().clone();
            let crl_pem = crl.pem().unwrap();

            Self {
                ca_der,
                ca_pem,
                other_ca_pem,
                valid_server_cert,
                valid_server_key,
                revoked_server_cert,
                revoked_server_key,
                crl_der,
                crl_pem,
            }
        }

        fn issue_server_cert(
            issuer: &Issuer<'_, KeyPair>,
            serial: u64,
        ) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
            let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            params.serial_number = Some(SerialNumber::from(serial));
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
            params.not_before = date_time_ymd(2020, 1, 1);
            params.not_after = date_time_ymd(2099, 1, 1);

            let key = KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, issuer).unwrap();

            (
                cert.der().clone(),
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
            )
        }
    }

    fn handshake(
        client_config: ClientConfig,
        server_cert: CertificateDer<'static>,
        server_key: PrivateKeyDer<'static>,
    ) -> Result<(), rustls::Error> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server_config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![server_cert], server_key)
            .unwrap();

        let mut client = ClientConnection::new(
            Arc::new(client_config),
            ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let mut server = ServerConnection::new(Arc::new(server_config)).unwrap();

        while client.is_handshaking() || server.is_handshaking() {
            let mut c2s = Vec::new();
            while client.wants_write() {
                client.write_tls(&mut c2s).unwrap();
            }
            if !c2s.is_empty() {
                let mut cursor = Cursor::new(c2s);
                server.read_tls(&mut cursor).unwrap();
                server.process_new_packets()?;
            }

            let mut s2c = Vec::new();
            while server.wants_write() {
                server.write_tls(&mut s2c).unwrap();
            }
            if !s2c.is_empty() {
                let mut cursor = Cursor::new(s2c);
                client.read_tls(&mut cursor).unwrap();
                client.process_new_packets()?;
            }
        }

        Ok(())
    }

    #[test]
    fn configure() {
        config().unwrap();
    }

    #[test]
    fn configure_default() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();

        native_roots(Arc::new(provider), Vec::new(), Vec::new()).unwrap();
    }

    #[test]
    #[cfg(feature = "platform-verifier")]
    fn configure_platform_verifier() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();

        platform_verifier(Arc::new(provider), Vec::new(), Vec::new()).unwrap();
    }

    #[test]
    #[cfg(feature = "webpki-roots")]
    fn configure_webpki_roots() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();

        webpki(Arc::new(provider)).unwrap();
    }

    #[tokio::test]
    async fn extra_root_trusted_and_untrusted_without_it() {
        let pki = TestPki::generate();

        let default_cfg = config().unwrap();
        let err = handshake(
            default_cfg,
            pki.valid_server_cert.clone(),
            pki.valid_server_key.clone_key(),
        )
        .unwrap_err();
        assert!(matches!(err, rustls::Error::InvalidCertificate(_)));

        let with_root = TlsConfigBuilder::new()
            .add_root(pki.ca_der.clone())
            .build()
            .await
            .unwrap();
        handshake(
            with_root,
            pki.valid_server_cert.clone(),
            pki.valid_server_key.clone_key(),
        )
        .unwrap();

        let with_roots = TlsConfigBuilder::new()
            .add_roots([pki.ca_der])
            .build()
            .await
            .unwrap();
        handshake(with_roots, pki.valid_server_cert, pki.valid_server_key).unwrap();
    }

    #[tokio::test]
    async fn crl_revokes_certificate_and_allows_valid() {
        let pki = TestPki::generate();

        let cfg = TlsConfigBuilder::new()
            .add_root(pki.ca_der.clone())
            .add_crl(pki.crl_der.clone())
            .build()
            .await
            .unwrap();
        handshake(
            cfg,
            pki.valid_server_cert.clone(),
            pki.valid_server_key.clone_key(),
        )
        .unwrap();

        let cfg = TlsConfigBuilder::new()
            .add_root(pki.ca_der)
            .add_crls([pki.crl_der])
            .build()
            .await
            .unwrap();
        let err = handshake(cfg, pki.revoked_server_cert, pki.revoked_server_key).unwrap_err();
        assert_eq!(
            err,
            rustls::Error::InvalidCertificate(CertificateError::Revoked)
        );
    }

    #[tokio::test]
    async fn pem_files_loaded_lazily_on_build() {
        let pki = TestPki::generate();
        let dir = tempfile::tempdir().unwrap();
        let root_path = dir.path().join("roots.pem");
        let crl_path = dir.path().join("crl.pem");

        // Configure paths before writing files to verify reading happens on build.
        let builder = TlsConfigBuilder::new()
            .with_root_pem_file(&root_path)
            .with_crl_pem_file(&crl_path);

        let bundle = format!("{}{}", pki.other_ca_pem, pki.ca_pem);
        tokio::fs::write(&root_path, bundle).await.unwrap();
        tokio::fs::write(&crl_path, &pki.crl_pem).await.unwrap();

        let cfg = builder.build().await.unwrap();
        handshake(
            cfg.clone(),
            pki.valid_server_cert,
            pki.valid_server_key.clone_key(),
        )
        .unwrap();

        let err = handshake(cfg, pki.revoked_server_cert, pki.revoked_server_key).unwrap_err();
        assert_eq!(
            err,
            rustls::Error::InvalidCertificate(CertificateError::Revoked)
        );
    }

    #[tokio::test]
    async fn error_handling_for_invalid_inputs() {
        let pki = TestPki::generate();
        let dir = tempfile::tempdir().unwrap();

        let missing_root = dir.path().join("missing_root.pem");
        let err = TlsConfigBuilder::new()
            .with_root_pem_file(&missing_root)
            .build()
            .await
            .unwrap_err();
        assert_eq!(*err.kind(), ErrorKind::Io(io::ErrorKind::NotFound));

        let missing_crl = dir.path().join("missing_crl.pem");
        let err = TlsConfigBuilder::new()
            .with_crl_pem_file(&missing_crl)
            .build()
            .await
            .unwrap_err();
        assert_eq!(*err.kind(), ErrorKind::Io(io::ErrorKind::NotFound));

        let bad_pem = dir.path().join("bad.pem");
        tokio::fs::write(
            &bad_pem,
            "-----BEGIN CERTIFICATE-----\nnot-valid-base64!!!\n-----END CERTIFICATE-----\n",
        )
        .await
        .unwrap();
        let err = TlsConfigBuilder::new()
            .with_root_pem_file(&bad_pem)
            .build()
            .await
            .unwrap_err();
        assert_eq!(*err.kind(), ErrorKind::Pem);

        let err = TlsConfigBuilder::new()
            .add_root(CertificateDer::from(vec![1, 2, 3]))
            .build()
            .await
            .unwrap_err();
        assert_eq!(*err.kind(), ErrorKind::RootCert);

        let err = TlsConfigBuilder::new()
            .add_root(pki.ca_der)
            .add_crl(CertificateRevocationListDer::from(vec![1, 2, 3]))
            .build()
            .await
            .unwrap_err();
        assert_eq!(*err.kind(), ErrorKind::Crl);
    }

    #[tokio::test]
    async fn empty_extra_roots_and_crls_succeed() {
        let pki = TestPki::generate();
        let dir = tempfile::tempdir().unwrap();

        TlsConfigBuilder::new()
            .add_roots([])
            .add_crls([])
            .build()
            .await
            .unwrap();

        let empty_pem = dir.path().join("empty.pem");
        tokio::fs::write(&empty_pem, "").await.unwrap();
        TlsConfigBuilder::new()
            .with_root_pem_file(&empty_pem)
            .with_crl_pem_file(&empty_pem)
            .build()
            .await
            .unwrap();

        let wrong_type_crl = dir.path().join("no_crls.pem");
        tokio::fs::write(&wrong_type_crl, &pki.ca_pem)
            .await
            .unwrap();
        let cfg = TlsConfigBuilder::new()
            .with_root_pem_file(&empty_pem)
            .add_root(pki.ca_der)
            .with_crl_pem_file(&wrong_type_crl)
            .build()
            .await
            .unwrap();

        handshake(
            cfg.clone(),
            pki.valid_server_cert,
            pki.valid_server_key.clone_key(),
        )
        .unwrap();
        handshake(cfg, pki.revoked_server_cert, pki.revoked_server_key).unwrap();
    }

    #[test]
    fn backends_support_extra_roots_and_crls() {
        let pki = TestPki::generate();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());

        let native_cfg = native_roots(
            Arc::clone(&provider),
            vec![pki.ca_der.clone()],
            vec![pki.crl_der.clone()],
        )
        .unwrap()
        .with_no_client_auth();
        handshake(
            native_cfg.clone(),
            pki.valid_server_cert.clone(),
            pki.valid_server_key.clone_key(),
        )
        .unwrap();
        assert_eq!(
            handshake(
                native_cfg,
                pki.revoked_server_cert.clone(),
                pki.revoked_server_key.clone_key(),
            )
            .unwrap_err(),
            rustls::Error::InvalidCertificate(CertificateError::Revoked)
        );

        #[cfg(feature = "platform-verifier")]
        {
            let pv_roots_cfg =
                platform_verifier(Arc::clone(&provider), vec![pki.ca_der.clone()], Vec::new())
                    .unwrap()
                    .with_no_client_auth();
            handshake(
                pv_roots_cfg,
                pki.valid_server_cert.clone(),
                pki.valid_server_key.clone_key(),
            )
            .unwrap();

            let pv_crl_cfg = platform_verifier(
                Arc::clone(&provider),
                vec![pki.ca_der.clone()],
                vec![pki.crl_der.clone()],
            )
            .unwrap()
            .with_no_client_auth();
            assert_eq!(
                handshake(
                    pv_crl_cfg,
                    pki.revoked_server_cert.clone(),
                    pki.revoked_server_key.clone_key(),
                )
                .unwrap_err(),
                rustls::Error::InvalidCertificate(CertificateError::Revoked)
            );
        }

        #[cfg(feature = "webpki-roots")]
        {
            let webpki_cfg = webpki_roots_with(provider, vec![pki.ca_der], vec![pki.crl_der])
                .unwrap()
                .with_no_client_auth();
            handshake(
                webpki_cfg.clone(),
                pki.valid_server_cert,
                pki.valid_server_key,
            )
            .unwrap();
            assert_eq!(
                handshake(webpki_cfg, pki.revoked_server_cert, pki.revoked_server_key,)
                    .unwrap_err(),
                rustls::Error::InvalidCertificate(CertificateError::Revoked)
            );
        }
    }
}
