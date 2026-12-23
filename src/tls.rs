//! TLS via rustls (ring provider): standard-mode server certificates and
//! edge-mode client verification (webpki roots, custom CA, skip-verify).

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use std::sync::Arc;

pub fn provider() -> Arc<CryptoProvider> {
    // Ring is chosen over aws-lc-rs for portability (incl. riscv64);
    // the deprecation note is about post-quantum algorithms only.
    #[allow(deprecated)]
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Extract PEM blocks of a given label, base64-decoded.
pub fn pem_blocks(data: &[u8], label: &str) -> Vec<Vec<u8>> {
    let text = String::from_utf8_lossy(data);
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let mut out = Vec::new();
    let mut rest = text.as_ref();
    while let Some(start) = rest.find(&begin) {
        let after = &rest[start + begin.len()..];
        let Some(stop) = after.find(&end) else { break };
        let b64: String = after[..stop]
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        if let Ok(der) = BASE64.decode(b64) {
            out.push(der);
        }
        rest = &after[stop + end.len()..];
    }
    out
}

pub fn load_server_config(cert_path: &str, key_path: &str) -> Result<Arc<ServerConfig>, String> {
    let cert_data = std::fs::read(cert_path)
        .map_err(|e| format!("open {cert_path}: {}", crate::docker::io_reason(&e)))?;
    let key_data = std::fs::read(key_path)
        .map_err(|e| format!("open {key_path}: {}", crate::docker::io_reason(&e)))?;
    let certs: Vec<CertificateDer<'static>> = pem_blocks(&cert_data, "CERTIFICATE")
        .into_iter()
        .map(CertificateDer::from)
        .collect();
    if certs.is_empty() {
        return Err("tls: failed to find any PEM data in certificate input".to_string());
    }
    let key = load_private_key(&key_data)?;
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| e.to_string())?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(config))
}

fn load_private_key(data: &[u8]) -> Result<PrivateKeyDer<'static>, String> {
    for label in ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"] {
        if let Some(der) = pem_blocks(data, label).into_iter().next() {
            return PrivateKeyDer::try_from(der)
                .map_err(|_| "tls: failed to parse private key".to_string());
        }
    }
    Err("tls: failed to find any PEM data in key input".to_string())
}

/// Client config for wss:// edge connections.
pub fn load_client_config(ca_cert: &str, skip_verify: bool) -> Result<Arc<ClientConfig>, String> {
    let builder = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .map_err(|e| e.to_string())?;
    let config = if skip_verify {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifier))
            .with_no_client_auth()
    } else if !ca_cert.is_empty() {
        let ca_data = std::fs::read(ca_cert).map_err(|e| {
            format!(
                "failed to read CA certificate: {}",
                go_read_error(ca_cert, &e)
            )
        })?;
        let certs = pem_blocks(&ca_data, "CERTIFICATE");
        if certs.is_empty() {
            return Err("failed to parse CA certificate".to_string());
        }
        let mut roots = RootCertStore::empty();
        for der in certs {
            roots
                .add(CertificateDer::from(der))
                .map_err(|_| "failed to parse CA certificate".to_string())?;
        }
        crate::log_info!("Using custom CA certificate: {}", ca_cert);
        builder.with_root_certificates(roots).with_no_client_auth()
    } else {
        let roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        builder.with_root_certificates(roots).with_no_client_auth()
    };
    Ok(Arc::new(config))
}

fn go_read_error(path: &str, e: &std::io::Error) -> String {
    format!("open {path}: {}", crate::docker::io_reason(e))
}

#[derive(Debug)]
struct NoVerifier;

impl ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &provider().signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &provider().signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pem_block_extraction() {
        let pem = b"junk\n-----BEGIN CERTIFICATE-----\naGVsbG8=\n-----END CERTIFICATE-----\n-----BEGIN PRIVATE KEY-----\nd29ybGQ=\n-----END PRIVATE KEY-----\n";
        assert_eq!(pem_blocks(pem, "CERTIFICATE"), vec![b"hello".to_vec()]);
        assert_eq!(pem_blocks(pem, "PRIVATE KEY"), vec![b"world".to_vec()]);
        assert!(pem_blocks(pem, "EC PRIVATE KEY").is_empty());
    }

    #[test]
    fn client_config_variants() {
        assert!(load_client_config("", false).is_ok());
        assert!(load_client_config("", true).is_ok());
        let err = load_client_config("/nonexistent/ca.pem", false).unwrap_err();
        assert!(err.starts_with("failed to read CA certificate:"), "{err}");
        let dir = tempfile::tempdir().unwrap();
        let bad = dir.path().join("ca.pem");
        std::fs::write(&bad, b"not a cert").unwrap();
        let err = load_client_config(bad.to_str().unwrap(), false).unwrap_err();
        assert_eq!(err, "failed to parse CA certificate");
    }
}
