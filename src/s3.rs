//! Lightweight S3-compatible object storage client for Rudis.
//!
//! Supports AWS S3, MinIO, Cloudflare R2, and GCS S3-compatible endpoints using
//! AWS Signature Version 4 (SigV4) backed by `ring` (zero extra crate bloat,
//! zero `tokio` runtime in `monoio` shard threads).
//!
//! Used for:
//! 1. **RDB snapshot backup & cold-start restore** (`--s3-snapshot-uri s3://bucket/prefix`)
//! 2. **Tiered Stream / Kafka sealed chunk archival & cold-read fallback**

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::RwLock;
use ring::{digest, hmac};

// ---------------------------------------------------------------------------
// Configuration & URI parsing
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct S3Config {
    /// Base endpoint URL, e.g. `http://127.0.0.1:9000` or `https://s3.us-east-1.amazonaws.com`
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
}

impl S3Config {
    /// Parses `s3://bucket/optional/prefix` and reads credentials/endpoint from env:
    /// - `AWS_ENDPOINT_URL` or `RUDIS_S3_ENDPOINT` (optional; defaults to AWS S3)
    /// - `AWS_REGION` (default `us-east-1`)
    /// - `AWS_ACCESS_KEY_ID` (default empty for anonymous/MinIO test)
    /// - `AWS_SECRET_ACCESS_KEY` (default empty)
    pub fn from_uri(uri: &str) -> Result<Self, String> {
        let rest = uri
            .strip_prefix("s3://")
            .ok_or_else(|| format!("S3 URI must start with s3://, got: {}", uri))?;
        let mut parts = rest.splitn(2, '/');
        let bucket = parts.next().unwrap_or("").trim().to_string();
        if bucket.is_empty() {
            return Err("S3 URI missing bucket name".to_string());
        }
        let prefix = parts.next().unwrap_or("").trim_matches('/').to_string();

        let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string());
        let endpoint = std::env::var("RUDIS_S3_ENDPOINT")
            .or_else(|_| std::env::var("AWS_ENDPOINT_URL"))
            .unwrap_or_else(|_| format!("https://s3.{}.amazonaws.com", region));
        let access_key = std::env::var("AWS_ACCESS_KEY_ID").unwrap_or_default();
        let secret_key = std::env::var("AWS_SECRET_ACCESS_KEY").unwrap_or_default();

        Ok(Self {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            bucket,
            prefix,
            region,
            access_key,
            secret_key,
        })
    }

    pub fn full_key(&self, rel: &str) -> String {
        let rel = rel.trim_start_matches('/');
        if self.prefix.is_empty() {
            rel.to_string()
        } else {
            format!("{}/{}", self.prefix, rel)
        }
    }
}

// ---------------------------------------------------------------------------
// Per-port S3 registry & non-blocking background upload worker
// ---------------------------------------------------------------------------

struct PortS3State {
    config: S3Config,
    uploader: flume::Sender<S3BackgroundOp>,
}

enum S3BackgroundOp {
    Put(String, Vec<u8>),
    Delete(String),
}

static PORT_S3: OnceLock<RwLock<HashMap<u16, Arc<PortS3State>>>> = OnceLock::new();

fn registry() -> &'static RwLock<HashMap<u16, Arc<PortS3State>>> {
    PORT_S3.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Configures S3 object storage for `base_port` and spawns a dedicated background
/// upload worker thread so shard threads never block on S3 network I/O.
pub fn set_s3_config(base_port: u16, cfg: Option<S3Config>) {
    let mut guard = registry().write();
    let Some(config) = cfg else {
        guard.remove(&base_port);
        return;
    };

    let (tx, rx) = flume::bounded::<S3BackgroundOp>(2048);
    for worker_idx in 0..4 {
        let worker_cfg = config.clone();
        let worker_rx = rx.clone();
        let _ = std::thread::Builder::new()
            .name(format!("rudis-s3-{}-{}", base_port, worker_idx))
            .spawn(move || {
                let client = S3Client::new(worker_cfg);
                while let Ok(op) = worker_rx.recv() {
                    match op {
                        S3BackgroundOp::Put(key, data) => {
                            if let Err(e) = client.put_object(&key, &data) {
                                crate::log_warning!(
                                    "S3 background upload failed for '{}': {}",
                                    key,
                                    e
                                );
                            }
                        }
                        S3BackgroundOp::Delete(key) => {
                            if let Err(e) = client.delete_object(&key) {
                                crate::log_warning!(
                                    "S3 background delete failed for '{}': {}",
                                    key,
                                    e
                                );
                            }
                        }
                    }
                }
            });
    }

    guard.insert(
        base_port,
        Arc::new(PortS3State {
            config,
            uploader: tx,
        }),
    );
}

pub fn get_s3_config(base_port: u16) -> Option<S3Config> {
    registry().read().get(&base_port).map(|s| s.config.clone())
}

/// Non-blocking enqueue of a sealed Stream/Kafka chunk for background S3 upload.
pub fn enqueue_chunk_upload(
    base_port: u16,
    stream_key: &str,
    first_offset: u64,
    payload: Vec<u8>,
) -> Option<String> {
    let state = registry().read().get(&base_port).cloned()?;
    let rel = format!(
        "kafka/{}/{:020}.seg",
        stream_key.replace([':', '/'], "_"),
        first_offset
    );
    let full = state.config.full_key(&rel);
    if state
        .uploader
        .try_send(S3BackgroundOp::Put(full.clone(), payload))
        .is_ok()
    {
        Some(full)
    } else {
        None
    }
}

/// Non-blocking enqueue of an expired Stream/Kafka chunk for background S3 deletion.
pub fn enqueue_chunk_delete(base_port: u16, s3_key: String) {
    if let Some(state) = registry().read().get(&base_port).cloned() {
        let _ = state.uploader.try_send(S3BackgroundOp::Delete(s3_key));
    }
}

/// Non-blocking enqueue of an evicted Observability trace bundle (`spans + logs`)
/// for background S3 cold archival under `{prefix}/{rel_key}`.
pub fn enqueue_obs_upload(base_port: u16, rel_key: &str, payload: Vec<u8>) -> Option<String> {
    let state = registry().read().get(&base_port).cloned()?;
    let full = state.config.full_key(rel_key);
    if state
        .uploader
        .try_send(S3BackgroundOp::Put(full.clone(), payload))
        .is_ok()
    {
        Some(full)
    } else {
        None
    }
}

/// Downloads a cold chunk from S3 (fallback when local NVMe cache is absent).
pub fn get_chunk_from_s3(base_port: u16, s3_key: &str) -> Result<Option<Vec<u8>>, String> {
    let Some(cfg) = get_s3_config(base_port) else {
        return Ok(None);
    };
    S3Client::new(cfg).get_object(s3_key)
}

/// Cold-start RDB restore: if `local_rdb` does not exist and S3 is configured,
/// downloads `{prefix}/rdb/latest.rdb` from S3.
pub fn restore_rdb_if_missing(cfg: &S3Config, local_rdb: &Path) -> Result<bool, String> {
    if local_rdb.exists() {
        return Ok(false);
    }
    let key = cfg.full_key("rdb/latest.rdb");
    let client = S3Client::new(cfg.clone());
    match client.get_object(&key)? {
        Some(bytes) => {
            if let Some(parent) = local_rdb.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let tmp = local_rdb.with_extension("rdb.s3tmp");
            std::fs::write(&tmp, &bytes).map_err(|e| format!("write tmp rdb: {}", e))?;
            std::fs::rename(&tmp, local_rdb).map_err(|e| format!("rename rdb: {}", e))?;
            Ok(true)
        }
        None => Ok(false),
    }
}

/// Spawns a non-blocking upload of `local_rdb` to `{prefix}/rdb/latest.rdb`.
pub fn upload_rdb_async(base_port: u16, local_rdb: std::path::PathBuf) {
    let Some(state) = registry().read().get(&base_port).cloned() else {
        return;
    };
    let key = state.config.full_key("rdb/latest.rdb");
    let _ = std::thread::Builder::new()
        .name(format!("rudis-s3-rdb-{}", base_port))
        .spawn(move || match std::fs::read(&local_rdb) {
            Ok(bytes) => {
                if let Err(e) = S3Client::new(state.config.clone()).put_object(&key, &bytes) {
                    crate::log_warning!("S3 RDB upload failed: {}", e);
                } else {
                    crate::log_notice!(
                        "S3 RDB snapshot uploaded ({} bytes) -> s3://{}/{}",
                        bytes.len(),
                        state.config.bucket,
                        key
                    );
                }
            }
            Err(e) => crate::log_warning!("S3 RDB read failed ({:?}): {}", local_rdb, e),
        });
}

// ---------------------------------------------------------------------------
// AWS Signature Version 4 (SigV4) using `ring`
// ---------------------------------------------------------------------------

pub fn sha256_hex(data: &[u8]) -> String {
    let d = digest::digest(&digest::SHA256, data);
    hex_lower(d.as_ref())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let k = hmac::Key::new(hmac::HMAC_SHA256, key);
    hmac::sign(&k, data).as_ref().to_vec()
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

/// Formats UTC epoch seconds as `(YYYYMMDDTHHMMSSZ, YYYYMMDD)` without chrono.
fn utc_amz_timestamps(secs: u64) -> (String, String) {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hour = rem / 3600;
    let min = (rem % 3600) / 60;
    let sec = rem % 60;

    // Civil date from Unix days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };

    let date_stamp = format!("{:04}{:02}{:02}", year, m, d);
    let amz_date = format!("{}T{:02}{:02}{:02}Z", date_stamp, hour, min, sec);
    (amz_date, date_stamp)
}

/// Computes the AWS SigV4 `Authorization` header value.
pub fn sigv4_authorization(
    access_key: &str,
    secret_key: &str,
    region: &str,
    method: &str,
    host: &str,
    canonical_uri: &str,
    canonical_query: &str,
    payload_hash: &str,
    amz_date: &str,
    date_stamp: &str,
) -> String {
    let canonical_headers = format!(
        "host:{}\nx-amz-content-sha256:{}\nx-amz-date:{}\n",
        host, payload_hash, amz_date
    );
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method, canonical_uri, canonical_query, canonical_headers, signed_headers, payload_hash
    );

    let scope = format!("{}/{}/s3/aws4_request", date_stamp, region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{}\n{}\n{}",
        amz_date,
        scope,
        sha256_hex(canonical_request.as_bytes())
    );

    let k_date = hmac_sha256(
        format!("AWS4{}", secret_key).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    format!(
        "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
        access_key, scope, signed_headers, signature
    )
}

// ---------------------------------------------------------------------------
// Minimal HTTP/1.1 + HTTPS (rustls) S3 Client
// ---------------------------------------------------------------------------

pub struct S3Client {
    config: S3Config,
}

impl S3Client {
    pub fn new(config: S3Config) -> Self {
        Self { config }
    }

    pub fn put_object(&self, key: &str, data: &[u8]) -> Result<(), String> {
        let (status, body) = self.request("PUT", key, data)?;
        if (200..300).contains(&status) {
            Ok(())
        } else {
            Err(format!(
                "S3 PUT {} failed with HTTP {}: {}",
                key,
                status,
                String::from_utf8_lossy(&body)
            ))
        }
    }

    pub fn get_object(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
        let (status, body) = self.request("GET", key, &[])?;
        if status == 404 {
            Ok(None)
        } else if (200..300).contains(&status) {
            Ok(Some(body))
        } else {
            Err(format!(
                "S3 GET {} failed with HTTP {}: {}",
                key,
                status,
                String::from_utf8_lossy(&body)
            ))
        }
    }

    pub fn delete_object(&self, key: &str) -> Result<(), String> {
        let (status, body) = self.request("DELETE", key, &[])?;
        if (200..300).contains(&status) || status == 404 {
            Ok(())
        } else {
            Err(format!(
                "S3 DELETE {} failed with HTTP {}: {}",
                key,
                status,
                String::from_utf8_lossy(&body)
            ))
        }
    }

    fn request(&self, method: &str, key: &str, body: &[u8]) -> Result<(u16, Vec<u8>), String> {
        let (use_tls, host_port, host_header) = parse_endpoint(&self.config.endpoint)?;
        let canonical_uri = format!("/{}/{}", self.config.bucket, key.trim_start_matches('/'));
        let payload_hash = sha256_hex(body);
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let (amz_date, date_stamp) = utc_amz_timestamps(now_secs);

        let auth = sigv4_authorization(
            &self.config.access_key,
            &self.config.secret_key,
            &self.config.region,
            method,
            &host_header,
            &canonical_uri,
            "",
            &payload_hash,
            &amz_date,
            &date_stamp,
        );

        let mut req = Vec::with_capacity(512 + body.len());
        let header_str = format!(
            "{method} {canonical_uri} HTTP/1.1\r\n\
             Host: {host_header}\r\n\
             x-amz-date: {amz_date}\r\n\
             x-amz-content-sha256: {payload_hash}\r\n\
             Authorization: {auth}\r\n\
             Content-Length: {len}\r\n\
             Connection: close\r\n\r\n",
            len = body.len()
        );
        req.extend_from_slice(header_str.as_bytes());
        req.extend_from_slice(body);

        let tcp = TcpStream::connect(&host_port)
            .map_err(|e| format!("S3 connect {}: {}", host_port, e))?;
        let _ = tcp.set_read_timeout(Some(Duration::from_secs(30)));
        let _ = tcp.set_write_timeout(Some(Duration::from_secs(30)));

        let raw_resp = if use_tls {
            send_https(tcp, &host_header, &req)?
        } else {
            let mut tcp = tcp;
            tcp.write_all(&req)
                .map_err(|e| format!("S3 HTTP write: {}", e))?;
            let mut resp = Vec::new();
            tcp.read_to_end(&mut resp)
                .map_err(|e| format!("S3 HTTP read: {}", e))?;
            resp
        };

        parse_http_response(&raw_resp)
    }
}

fn parse_endpoint(endpoint: &str) -> Result<(bool, String, String), String> {
    if let Some(rest) = endpoint.strip_prefix("https://") {
        let host = rest.trim_end_matches('/').to_string();
        let host_port = if host.contains(':') {
            host.clone()
        } else {
            format!("{}:443", host)
        };
        Ok((true, host_port, host))
    } else if let Some(rest) = endpoint.strip_prefix("http://") {
        let host = rest.trim_end_matches('/').to_string();
        let host_port = if host.contains(':') {
            host.clone()
        } else {
            format!("{}:80", host)
        };
        Ok((false, host_port, host))
    } else {
        Err(format!("unsupported S3 endpoint scheme: {}", endpoint))
    }
}

fn load_system_root_certs() -> rustls::RootCertStore {
    let mut store = rustls::RootCertStore::empty();
    let candidates = [
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem",
        "/etc/ssl/ca-bundle.pem",
    ];
    for path in candidates {
        if let Ok(pem) = std::fs::read_to_string(path) {
            for der in parse_pem_certificates(&pem) {
                let _ = store.add(rustls_pki_types::CertificateDer::from(der));
            }
            if !store.is_empty() {
                break;
            }
        }
    }
    store
}

fn parse_pem_certificates(pem: &str) -> Vec<Vec<u8>> {
    let mut certs = Vec::new();
    let mut in_cert = false;
    let mut b64 = String::new();
    for line in pem.lines() {
        let t = line.trim();
        if t == "-----BEGIN CERTIFICATE-----" {
            in_cert = true;
            b64.clear();
        } else if t == "-----END CERTIFICATE-----" {
            in_cert = false;
            if let Some(der) = base64_decode(&b64) {
                certs.push(der);
            }
        } else if in_cert {
            b64.push_str(t);
        }
    }
    certs
}

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u32;
    for b in s.bytes() {
        let val = match b {
            b'A'..=b'Z' => (b - b'A') as u32,
            b'a'..=b'z' => (b - b'a' + 26) as u32,
            b'0'..=b'9' => (b - b'0' + 52) as u32,
            b'+' => 62,
            b'/' => 63,
            b'=' | b'\r' | b'\n' | b' ' | b'\t' => continue,
            _ => return None,
        };
        buf = (buf << 6) | val;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    Some(out)
}

fn shared_https_client_config() -> Arc<rustls::ClientConfig> {
    static TLS_CFG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();
    TLS_CFG
        .get_or_init(|| {
            let root_store = load_system_root_certs();
            Arc::new(
                rustls::ClientConfig::builder()
                    .with_root_certificates(root_store)
                    .with_no_client_auth(),
            )
        })
        .clone()
}

fn send_https(tcp: TcpStream, host: &str, req: &[u8]) -> Result<Vec<u8>, String> {
    let server_name_str = host.split(':').next().unwrap_or(host).to_string();
    let server_name = rustls_pki_types::ServerName::try_from(server_name_str)
        .map_err(|e| format!("invalid TLS server name: {}", e))?;
    let config = shared_https_client_config();
    let conn = rustls::ClientConnection::new(config, server_name)
        .map_err(|e| format!("TLS client init: {}", e))?;
    let mut tls = rustls::StreamOwned::new(conn, tcp);
    tls.write_all(req)
        .map_err(|e| format!("S3 HTTPS write: {}", e))?;
    let mut resp = Vec::new();
    tls.read_to_end(&mut resp)
        .map_err(|e| format!("S3 HTTPS read: {}", e))?;
    Ok(resp)
}

fn parse_http_response(raw: &[u8]) -> Result<(u16, Vec<u8>), String> {
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response from S3".to_string())?;
    let head =
        std::str::from_utf8(&raw[..sep]).map_err(|e| format!("invalid HTTP header: {}", e))?;
    let status_line = head
        .lines()
        .next()
        .ok_or_else(|| "empty HTTP status line".to_string())?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("missing status code in '{}'", status_line))?
        .parse()
        .map_err(|e| format!("invalid HTTP status code: {}", e))?;
    Ok((status, raw[sep + 4..].to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::BufRead;
    use std::net::TcpListener;
    use std::sync::Mutex;

    #[test]
    fn test_sigv4_signature_format_and_determinism() {
        let auth = sigv4_authorization(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "us-east-1",
            "GET",
            "examplebucket.s3.amazonaws.com",
            "/test.txt",
            "",
            &sha256_hex(b""),
            "20130524T000000Z",
            "20130524",
        );
        assert!(auth.starts_with(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="
        ));
        assert_eq!(auth.split("Signature=").nth(1).unwrap().len(), 64);
    }

    #[test]
    fn test_s3_client_put_get_delete_and_rdb_restore_against_mock_server() {
        let store: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let store_bg = store.clone();

        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut reader = std::io::BufReader::new(stream);
                let mut req_line = String::new();
                if reader.read_line(&mut req_line).is_err() || req_line.is_empty() {
                    continue;
                }
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("").to_string();
                let path = parts.next().unwrap_or("").to_string();

                let mut content_len = 0usize;
                let mut has_auth = false;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).is_err() || line == "\r\n" || line.is_empty() {
                        break;
                    }
                    let lower = line.to_ascii_lowercase();
                    if lower.starts_with("content-length:") {
                        content_len = line
                            .split(':')
                            .nth(1)
                            .unwrap_or("0")
                            .trim()
                            .parse()
                            .unwrap_or(0);
                    }
                    if lower.starts_with("authorization: aws4-hmac-sha256") {
                        has_auth = true;
                    }
                }
                let mut body = vec![0u8; content_len];
                if content_len > 0 {
                    let _ = reader.read_exact(&mut body);
                }

                let mut stream = reader.into_inner();
                if !has_auth {
                    let _ =
                        stream.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n");
                    continue;
                }
                match method.as_str() {
                    "PUT" => {
                        store_bg.lock().unwrap().insert(path, body);
                        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
                    }
                    "GET" => {
                        if let Some(data) = store_bg.lock().unwrap().get(&path).cloned() {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                                data.len()
                            );
                            let _ = stream.write_all(hdr.as_bytes());
                            let _ = stream.write_all(&data);
                        } else {
                            let _ = stream
                                .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
                        }
                    }
                    "DELETE" => {
                        store_bg.lock().unwrap().remove(&path);
                        let _ = stream
                            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n");
                    }
                    _ => {
                        let _ = stream.write_all(
                            b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n",
                        );
                    }
                }
            }
        });

        let cfg = S3Config {
            endpoint: format!("http://{}", addr),
            bucket: "rudis-test".to_string(),
            prefix: "cluster-a".to_string(),
            region: "us-east-1".to_string(),
            access_key: "test-ak".to_string(),
            secret_key: "test-sk".to_string(),
        };
        let client = S3Client::new(cfg.clone());

        // PUT -> GET -> DELETE round-trip
        let k = cfg.full_key("kafka/orders_0/00000000000000000000.seg");
        client.put_object(&k, b"chunk-payload-bytes").unwrap();
        assert_eq!(
            client.get_object(&k).unwrap().as_deref(),
            Some(b"chunk-payload-bytes".as_slice())
        );
        client.delete_object(&k).unwrap();
        assert_eq!(client.get_object(&k).unwrap(), None);

        // Cold-start RDB restore test
        let rdb_key = cfg.full_key("rdb/latest.rdb");
        client
            .put_object(&rdb_key, b"REDIS0011mock-rdb-bytes")
            .unwrap();
        let tmp_dir = std::env::temp_dir().join(format!("rudis_s3_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        let local_rdb = tmp_dir.join("dump.rdb");
        assert!(restore_rdb_if_missing(&cfg, &local_rdb).unwrap());
        assert_eq!(
            std::fs::read(&local_rdb).unwrap(),
            b"REDIS0011mock-rdb-bytes"
        );
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
