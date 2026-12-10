//! TLS 1.3 mTLS configuration, X.509 SAN URI node-id binding, and opt-in dev PKI.

use std::fmt;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[cfg(feature = "insecure-dev-tls")]
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer,
    KeyPair, KeyUsagePurpose, PKCS_ED25519, SanType, SerialNumber, date_time_ymd,
};
use rustls::RootCertStore;
#[cfg(feature = "insecure-dev-tls")]
use rustls::pki_types::PrivatePkcs8KeyDer;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::WebPkiClientVerifier;

use super::ALPN;

/// How peer connections authenticate and encrypt.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum TlsMode {
    /// Plaintext TCP (rejected by QUIC, which requires explicit mTLS).
    #[default]
    Disabled,
    /// Deterministic dev CA shared across local/test processes (requires `insecure-dev-tls`).
    #[cfg(feature = "insecure-dev-tls")]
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

/// Canonical SAN URI prefix binding an mTLS leaf certificate to a `NodeId`.
pub const NODE_SAN_URI_PREFIX: &str = "urn:quepaxa:node:";

/// Formats the canonical SAN URI for `node_id` (`urn:quepaxa:node:<id>`).
#[must_use]
pub fn node_san_uri(node_id: u32) -> String {
    format!("{NODE_SAN_URI_PREFIX}{node_id}")
}

/// Verifies that the peer's leaf certificate carries SAN URI `urn:quepaxa:node:<expected_id>`.
#[must_use]
pub fn peer_certs_match_node_id(certs: Option<&[CertificateDer<'_>]>, expected_id: u32) -> bool {
    let Some(leaf) = certs.and_then(|c| c.first()) else {
        return false;
    };
    cert_matches_node_id(leaf, expected_id)
}

/// Extracts X.509 `SubjectAltName` (`2.5.29.17`) URI entries from `cert` and checks for
/// `urn:quepaxa:node:<expected_id>`.
#[must_use]
pub fn cert_matches_node_id(cert: &CertificateDer<'_>, expected_id: u32) -> bool {
    let want = node_san_uri(expected_id);
    extract_san_uris(cert.as_ref()).is_some_and(|uris| uris.contains(&want.as_bytes()))
}

fn read_der_tlv(buf: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let &tag = buf.first()?;
    let &len_b = buf.get(1)?;
    let (len, hdr) = if len_b < 0x80 {
        (usize::from(len_b), 2usize)
    } else {
        let n = usize::from(len_b & 0x7f);
        if n == 0 || n > 4 {
            return None;
        }
        let len_bytes = buf.get(2..2 + n)?;
        let mut len = 0usize;
        for &b in len_bytes {
            len = (len << 8) | usize::from(b);
        }
        (len, 2 + n)
    };
    let end = hdr.checked_add(len)?;
    let val = buf.get(hdr..end)?;
    Some((tag, val, &buf[end..]))
}

fn extract_san_uris(cert_der: &[u8]) -> Option<Vec<&[u8]>> {
    const OID_SAN: [u8; 3] = [0x55, 0x1d, 0x11]; // 2.5.29.17 id-ce-subjectAltName
    let (tag, cert_seq, _) = read_der_tlv(cert_der)?;
    if tag != 0x30 {
        return None;
    }
    let (tbs_tag, mut tbs, _) = read_der_tlv(cert_seq)?;
    if tbs_tag != 0x30 {
        return None;
    }
    while !tbs.is_empty() {
        let (t, val, rest) = read_der_tlv(tbs)?;
        tbs = rest;
        if t != 0xa3 {
            continue;
        }
        let (exts_tag, mut exts, _) = read_der_tlv(val)?;
        if exts_tag != 0x30 {
            return None;
        }
        while !exts.is_empty() {
            let (ext_tag, mut ext, ext_rest) = read_der_tlv(exts)?;
            exts = ext_rest;
            if ext_tag != 0x30 {
                continue;
            }
            let (oid_tag, oid, ext2) = read_der_tlv(ext)?;
            if oid_tag != 0x06 || oid != OID_SAN {
                continue;
            }
            ext = ext2;
            let (mut val_tag, mut ext_val, _) = read_der_tlv(ext)?;
            if val_tag == 0x01 {
                // Skip optional `critical BOOLEAN`.
                let (_, _, next_ext) = read_der_tlv(ext)?;
                let (t2, v2, _) = read_der_tlv(next_ext)?;
                val_tag = t2;
                ext_val = v2;
            }
            if val_tag != 0x04 {
                return None;
            }
            let (gn_seq_tag, mut gns, _) = read_der_tlv(ext_val)?;
            if gn_seq_tag != 0x30 {
                return None;
            }
            let mut uris = Vec::new();
            while !gns.is_empty() {
                let (gn_tag, gn_val, gn_rest) = read_der_tlv(gns)?;
                gns = gn_rest;
                if gn_tag == 0x86 {
                    uris.push(gn_val);
                }
            }
            return Some(uris);
        }
    }
    Some(Vec::new())
}

#[cfg(feature = "insecure-dev-tls")]
/// Fixed SAN/SNI used by `--tls-self-signed` clusters so arbitrary loopback/WAN IPs verify
/// against the deterministic shared dev CA without per-host certs.
pub const DEV_SERVER_NAME: &str = "quepaxa-peer";

#[cfg(feature = "insecure-dev-tls")]
const DEV_CA_SEED: [u8; 32] = *b"quepaxa-kv-tokio-dev-ca-seed-01!";

#[cfg(feature = "insecure-dev-tls")]
fn ed25519_pkcs8_der(seed: &[u8; 32]) -> Vec<u8> {
    const PREFIX: [u8; 16] =
        [0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20];
    let mut der = Vec::with_capacity(PREFIX.len() + 32);
    der.extend_from_slice(&PREFIX);
    der.extend_from_slice(seed);
    der
}

#[cfg(feature = "insecure-dev-tls")]
fn deterministic_dev_pki(
    node_id: u32,
) -> Result<(CertificateDer<'static>, Vec<CertificateDer<'static>>, Vec<u8>), String> {
    let ca_der = ed25519_pkcs8_der(&DEV_CA_SEED);
    let ca_key = KeyPair::from_pkcs8_der_and_sign_algo(&PrivatePkcs8KeyDer::from(&ca_der[..]), &PKCS_ED25519)
        .map_err(|e| format!("dev CA key: {e}"))?;
    let mut leaf_seed = *b"quepaxa-kv-tokio-dev-leaf-seed01";
    let id_le = node_id.to_le_bytes();
    for i in 0..4 {
        leaf_seed[i] ^= id_le[i];
    }
    let leaf_der = ed25519_pkcs8_der(&leaf_seed);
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
        .map_err(|e| format!("dev leaf params: {e}"))?;
    leaf_params.subject_alt_names.push(SanType::IpAddress("127.0.0.1".parse().expect("v4")));
    leaf_params.subject_alt_names.push(SanType::IpAddress("::1".parse().expect("v6")));
    let uri = node_san_uri(node_id).try_into().map_err(|e| format!("dev SAN URI: {e}"))?;
    leaf_params.subject_alt_names.push(SanType::URI(uri));
    leaf_params.serial_number = Some(SerialNumber::from(u64::from(node_id) + 2));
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

/// Builds a [`TlsConfig`] for `mode` bound to `node_id` (checking `urn:quepaxa:node:<id>` SAN URI).
pub fn build_tls_config_for_node(mode: &TlsMode, node_id: u32) -> Result<Option<TlsConfig>, String> {
    match mode {
        TlsMode::Disabled => Ok(None),
        #[cfg(feature = "insecure-dev-tls")]
        TlsMode::SelfSigned => {
            let (ca, chain, key_der) = deterministic_dev_pki(node_id)?;
            let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der));
            let sni = ServerName::try_from(DEV_SERVER_NAME.to_owned()).expect("valid DNS name");
            build_rustls_pair(vec![ca], chain, key, Some(sni)).map(Some)
        }
        TlsMode::Custom { ca, cert, key } => {
            let ca_certs = load_pem_certs(ca)?;
            let cert_chain = load_pem_certs(cert)?;
            let leaf = cert_chain.first().ok_or_else(|| format!("no certificate in {}", cert.display()))?;
            if !cert_matches_node_id(leaf, node_id) {
                return Err(format!(
                    "leaf certificate {} missing SAN URI {}",
                    cert.display(),
                    node_san_uri(node_id)
                ));
            }
            let key =
                PrivateKeyDer::from_pem_file(key).map_err(|e| format!("parse key {}: {e}", key.display()))?;
            build_rustls_pair(ca_certs, cert_chain, key, None).map(Some)
        }
    }
}

/// Builds a [`TlsConfig`] for QUIC; rejects [`TlsMode::Disabled`] with no silent dev fallback (K7).
pub fn quic_tls_config(mode: &TlsMode, node_id: u32) -> Result<TlsConfig, String> {
    build_tls_config_for_node(mode, node_id)?
        .ok_or_else(|| "QUIC requires mTLS (--tls-ca/--tls-cert/--tls-key)".to_owned())
}

/// Resolves the SNI `ServerName` for dialing `addr`.
pub fn tls_server_name(cfg: &TlsConfig, addr: SocketAddr) -> ServerName<'static> {
    cfg.server_name.clone().unwrap_or_else(|| ServerName::from(addr.ip()))
}
