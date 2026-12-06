//! TLS 1.3 mTLS configuration and deterministic dev CA generation for TCP and QUIC.

use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
    KeyPair, KeyUsagePurpose, PKCS_ED25519, SanType, SerialNumber, date_time_ymd,
};
use rustls::RootCertStore;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;

use super::ALPN;

/// How peer connections authenticate and encrypt.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum TlsMode {
    /// Plaintext TCP (not valid for QUIC, which upgrades to [`TlsMode::SelfSigned`]).
    #[default]
    Disabled,
    /// Deterministic dev CA shared across local/test processes so peers authenticate each other.
    SelfSigned,
    /// Explicit PEM mTLS credentials.
    Custom { ca: PathBuf, cert: PathBuf, key: PathBuf },
}

/// Shared `rustls` server/client configurations with ALPN `quepaxa-transport/1` and mTLS.
#[derive(Clone)]
pub struct TlsConfig {
    pub server: Arc<rustls::ServerConfig>,
    pub client: Arc<rustls::ClientConfig>,
    pub server_name: Option<ServerName<'static>>,
}

impl fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsConfig").field("server_name", &self.server_name).finish_non_exhaustive()
    }
}

/// Fixed SAN/SNI used by `--tls-self-signed` clusters so arbitrary loopback/WAN IPs verify
/// against the deterministic shared dev CA without per-host certs.
pub const DEV_SERVER_NAME: &str = "quepaxa-peer";

/// Fixed 32-byte seeds for the deterministic dev CA and leaf keypairs (RFC 8410 Ed25519).
const DEV_CA_SEED: [u8; 32] = *b"quepaxa-kv-tokio-dev-ca-seed-01!";
const DEV_LEAF_SEED: [u8; 32] = *b"quepaxa-kv-tokio-dev-leaf-seed01";

fn ed25519_pkcs8_der(seed: &[u8; 32]) -> Vec<u8> {
    // RFC 8410 PKCS#8 v1 PrivateKeyInfo wrapping OID 1.3.101.112 (Ed25519) + 32B seed.
    const PREFIX: [u8; 16] =
        [0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20];
    let mut der = Vec::with_capacity(PREFIX.len() + 32);
    der.extend_from_slice(&PREFIX);
    der.extend_from_slice(seed);
    der
}

fn deterministic_dev_pki() -> Result<(CertificateDer<'static>, Vec<CertificateDer<'static>>, Vec<u8>), String>
{
    let ca_der = ed25519_pkcs8_der(&DEV_CA_SEED);
    let ca_key = KeyPair::from_pkcs8_der_and_sign_algo(&PrivatePkcs8KeyDer::from(&ca_der[..]), &PKCS_ED25519)
        .map_err(|e| format!("dev CA key: {e}"))?;
    let leaf_der = ed25519_pkcs8_der(&DEV_LEAF_SEED);
    let leaf_key =
        KeyPair::from_pkcs8_der_and_sign_algo(&PrivatePkcs8KeyDer::from(&leaf_der[..]), &PKCS_ED25519)
            .map_err(|e| format!("dev leaf key: {e}"))?;

    let not_before = date_time_ymd(2024, 1, 1);
    let not_after = date_time_ymd(2035, 1, 1);

    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.serial_number = Some(SerialNumber::from(1u64));
    ca_params.not_before = not_before;
    ca_params.not_after = not_after;
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(DnType::CommonName, "quepaxa-dev-ca");
    ca_params.distinguished_name = ca_dn;
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let ca_cert = ca_params.self_signed(&ca_key).map_err(|e| format!("sign dev CA: {e}"))?;
    let issuer = Issuer::new(ca_params, ca_key);

    let mut leaf_params = CertificateParams::new([DEV_SERVER_NAME.to_owned(), "localhost".to_owned()])
        .map_err(|e| format!("leaf SANs: {e}"))?;
    leaf_params.subject_alt_names.push(SanType::IpAddress("127.0.0.1".parse().expect("v4")));
    leaf_params.subject_alt_names.push(SanType::IpAddress("::1".parse().expect("v6")));
    leaf_params.serial_number = Some(SerialNumber::from(2u64));
    leaf_params.not_before = not_before;
    leaf_params.not_after = not_after;
    let mut leaf_dn = DistinguishedName::new();
    leaf_dn.push(DnType::CommonName, DEV_SERVER_NAME);
    leaf_params.distinguished_name = leaf_dn;
    leaf_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    leaf_params.extended_key_usages =
        vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
    let leaf_cert = leaf_params.signed_by(&leaf_key, &issuer).map_err(|e| format!("sign leaf: {e}"))?;

    Ok((ca_cert.into(), vec![leaf_cert.into()], leaf_der))
}

fn load_pem_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let certs: Vec<_> = CertificateDer::pem_file_iter(path)
        .map_err(|e| format!("open {}: {e}", path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("parse {}: {e}", path.display()))?;
    if certs.is_empty() {
        return Err(format!("{} contains no certificates", path.display()));
    }
    Ok(certs)
}

fn build_rustls_pair(
    ca_certs: Vec<CertificateDer<'static>>,
    cert_chain: Vec<CertificateDer<'static>>,
    key_pkcs8_or_pem: PrivateKeyDer<'static>,
    server_name: Option<ServerName<'static>>,
) -> Result<TlsConfig, String> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut roots = RootCertStore::empty();
    for c in ca_certs {
        roots.add(c).map_err(|e| format!("add CA cert: {e}"))?;
    }
    let roots = Arc::new(roots);
    let client_verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
        .build()
        .map_err(|e| format!("client verifier: {e}"))?;

    let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("server TLS 1.3: {e}"))?
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(cert_chain.clone(), key_pkcs8_or_pem.clone_key())
        .map_err(|e| format!("server cert: {e}"))?;
    server.alpn_protocols = vec![ALPN.to_vec()];
    server.max_early_data_size = 0;

    let mut client = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("client TLS 1.3: {e}"))?
        .with_root_certificates(roots)
        .with_client_auth_cert(cert_chain, key_pkcs8_or_pem)
        .map_err(|e| format!("client cert: {e}"))?;
    client.alpn_protocols = vec![ALPN.to_vec()];

    Ok(TlsConfig { server: Arc::new(server), client: Arc::new(client), server_name })
}

/// Builds a [`TlsConfig`] for `mode`, returning `Ok(None)` for [`TlsMode::Disabled`].
pub fn build_tls_config(mode: &TlsMode) -> Result<Option<TlsConfig>, String> {
    match mode {
        TlsMode::Disabled => Ok(None),
        TlsMode::SelfSigned => {
            let (ca, chain, key_der) = deterministic_dev_pki()?;
            let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der));
            let sni = ServerName::try_from(DEV_SERVER_NAME.to_owned()).expect("valid DNS name");
            build_rustls_pair(vec![ca], chain, key, Some(sni)).map(Some)
        }
        TlsMode::Custom { ca, cert, key } => {
            let ca_certs = load_pem_certs(ca)?;
            let cert_chain = load_pem_certs(cert)?;
            let key =
                PrivateKeyDer::from_pem_file(key).map_err(|e| format!("parse key {}: {e}", key.display()))?;
            build_rustls_pair(ca_certs, cert_chain, key, None).map(Some)
        }
    }
}

/// Builds a [`TlsConfig`] suitable for QUIC (upgrading `Disabled` to `SelfSigned`).
pub fn quic_tls_config(mode: &TlsMode) -> Result<TlsConfig, String> {
    let effective = match mode {
        TlsMode::Disabled => &TlsMode::SelfSigned,
        other => other,
    };
    Ok(build_tls_config(effective)?.expect("SelfSigned/Custom yields Some"))
}

/// Resolves the SNI `ServerName` for dialing `addr`.
pub fn tls_server_name(cfg: &TlsConfig, addr: SocketAddr) -> ServerName<'static> {
    cfg.server_name.clone().unwrap_or_else(|| ServerName::from(addr.ip()))
}
