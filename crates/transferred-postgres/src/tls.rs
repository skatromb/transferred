//! rustls connectors for libpq's `sslmode`: `verify-full` checks the server, the rest encrypt only.

use std::sync::Arc;

use log::warn;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, ring, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    ClientConfig, ConfigBuilder, DigitallySignedStruct, Error as TlsError, RootCertStore,
    SignatureScheme, WantsVerifier,
};
use rustls_native_certs::load_native_certs;
use tokio_postgres_rustls::MakeRustlsConnect;
use transferred_core::AnyError;

/// Builds a connector that encrypts but accepts any server certificate.
pub(crate) fn encrypting_connector() -> Result<MakeRustlsConnect, AnyError> {
    let builder = config_builder()?;
    let verifier = AcceptAnyServer(Arc::clone(builder.crypto_provider()));
    let config = builder
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();

    Ok(MakeRustlsConnect::new(config))
}

/// Builds a connector that trusts the platform's CA certificates.
pub(crate) fn verifying_connector() -> Result<MakeRustlsConnect, AnyError> {
    let loaded = load_native_certs();
    let mut roots = RootCertStore::empty();
    let (added, _) = roots.add_parsable_certificates(loaded.certs);
    let errors = loaded.errors;

    if added == 0 {
        return Err(format!(
            "sslmode=verify-full: no usable CA certificate in the platform trust store: {errors:?}"
        )
        .into());
    }

    if !errors.is_empty() {
        warn!(target: "postgres::connection", "skipped unreadable platform CA certificates: {errors:?}");
    }

    let config = config_builder()?
        .with_root_certificates(roots)
        .with_no_client_auth();

    Ok(MakeRustlsConnect::new(config))
}

/// Builder ready to receive a certificate verifier.
type ClientConfigBuilder = ConfigBuilder<ClientConfig, WantsVerifier>;

/// Starts a `ClientConfig` builder with the process default or `ring` provider and safe protocol defaults.
fn config_builder() -> Result<ClientConfigBuilder, TlsError> {
    let provider = CryptoProvider::get_default().map_or_else(
        || {
            #[expect(
                deprecated,
                reason = "avoid aws-lc-rs until ring or another non-AWS provider supports post-quantum"
            )]
            Arc::new(ring::default_provider())
        },
        Arc::clone,
    );

    ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions()
}

/// libpq's `prefer`/`require`: encrypt, but take the server certificate on faith.
#[derive(Debug)]
struct AcceptAnyServer(Arc<CryptoProvider>);

impl ServerCertVerifier for AcceptAnyServer {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer,
        _intermediates: &[CertificateDer],
        _server_name: &ServerName,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
