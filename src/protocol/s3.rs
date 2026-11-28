//! Pure AWS Signature Version 4 signing, S3 URL formatting, and HTTP Retry-After parsing.

use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use std::{io, time::Duration};
use url::{Host, Url};

pub const EMPTY_SHA256_HEX: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

pub struct SigningKey<'a> {
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
    pub session_token: Option<&'a str>,
    pub region: &'a str,
}

pub struct RequestTarget {
    pub url: Url,
    pub host: String,
    pub canonical_uri: String,
    pub canonical_query: String,
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

pub fn sha256_hex_and_base64(data: &[u8]) -> (String, String) {
    let digest = Sha256::digest(data);
    (hex(&digest), STANDARD.encode(digest))
}

pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        let digest = Sha256::digest(key);
        block[..32].copy_from_slice(&digest);
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner_pad = [0x36u8; 64];
    let mut outer_pad = [0x5cu8; 64];
    for i in 0..64 {
        inner_pad[i] ^= block[i];
        outer_pad[i] ^= block[i];
    }
    let mut inner = Sha256::new();
    inner.update(inner_pad);
    inner.update(data);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(outer_pad);
    outer.update(inner_digest);
    outer.finalize().into()
}

pub fn uri_encode(input: &str, encode_slash: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        let keep = matches!(
            byte,
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~'
        ) || (!encode_slash && byte == b'/');
        if keep {
            out.push(byte as char);
        } else {
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push('%');
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    out
}

/// Format a non-negative Unix timestamp as `(YYYYMMDD, YYYYMMDDTHHMMSSZ)`.
pub fn format_amz_date(unix_secs: u64) -> (String, String) {
    let days = (unix_secs / 86_400) as i64;
    let secs = unix_secs % 86_400;
    let hour = secs / 3_600;
    let minute = (secs % 3_600) / 60;
    let second = secs % 60;
    let (year, month, day) = civil_from_days(days);
    let date = format!("{year:04}{month:02}{day:02}");
    let timestamp = format!("{date}T{hour:02}{minute:02}{second:02}Z");
    (date, timestamp)
}

/// Build an S3 object URL along with its SigV4 `host`, canonical URI, and canonical query.
pub fn build_request_target(
    endpoint: &Url,
    bucket: &str,
    key: &str,
    path_style: bool,
    version_id: Option<&str>,
) -> io::Result<RequestTarget> {
    if bucket.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "S3 bucket name must not be empty",
        ));
    }
    let key = key.trim_start_matches('/');
    let host_str = endpoint
        .host_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "S3 endpoint missing host"))?;
    let port_suffix = match endpoint.port() {
        Some(port) if port != 443 => format!(":{port}"),
        _ => String::new(),
    };
    let (host, canonical_uri) = if path_style {
        (
            format!("{host_str}{port_suffix}"),
            format!("/{}/{}", uri_encode(bucket, true), uri_encode(key, false)),
        )
    } else {
        if !matches!(endpoint.host(), Some(Host::Domain(_)))
            || bucket
                .bytes()
                .any(|b| !(b.is_ascii_alphanumeric() || b == b'-' || b == b'.'))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "virtual-hosted S3 addressing requires a DNS endpoint and bucket name",
            ));
        }
        (
            format!("{bucket}.{host_str}{port_suffix}"),
            format!("/{}", uri_encode(key, false)),
        )
    };
    let canonical_query = match version_id {
        Some(id) => format!("versionId={}", uri_encode(id, true)),
        None => String::new(),
    };
    let url_str = if canonical_query.is_empty() {
        format!("https://{host}{canonical_uri}")
    } else {
        format!("https://{host}{canonical_uri}?{canonical_query}")
    };
    let url = Url::parse(&url_str)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid S3 request URL"))?;
    Ok(RequestTarget {
        url,
        host,
        canonical_uri,
        canonical_query,
    })
}

/// Produce the SigV4 `Authorization` header value.
/// `headers` must contain lowercase header names (including `host`, `x-amz-content-sha256`,
/// `x-amz-date`, and `x-amz-security-token` if a session token is present).
pub fn sign_v4(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    headers: &[(&str, &str)],
    payload_sha256_hex: &str,
    key: &SigningKey<'_>,
    unix_secs: u64,
) -> String {
    let (date_stamp, amz_date) = format_amz_date(unix_secs);
    let mut sorted: Vec<(&str, &str)> = headers.to_vec();
    sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));

    let mut canonical_headers = String::new();
    let mut signed_headers = String::new();
    for (i, (name, value)) in sorted.iter().enumerate() {
        if i > 0 {
            signed_headers.push(';');
        }
        signed_headers.push_str(name);
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(value.trim());
        canonical_headers.push('\n');
    }

    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_sha256_hex}"
    );
    let credential_scope = format!("{date_stamp}/{}/s3/aws4_request", key.region);
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let mut secret = Vec::with_capacity(4 + key.secret_access_key.len());
    secret.extend_from_slice(b"AWS4");
    secret.extend_from_slice(key.secret_access_key.as_bytes());
    let k_date = hmac_sha256(&secret, date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, key.region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    format!(
        "AWS4-HMAC-SHA256 Credential={}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}",
        key.access_key_id
    )
}

/// Parse an HTTP `Retry-After` header (delta-seconds or RFC 7231 IMF-fixdate).
pub fn parse_retry_after(header: &str, now_unix_secs: u64) -> Option<Duration> {
    let value = header.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let target = parse_imf_fixdate(value)?;
    Some(Duration::from_secs(target.saturating_sub(now_unix_secs)))
}

fn parse_imf_fixdate(value: &str) -> Option<u64> {
    // Format: "Sun, 06 Nov 1994 08:49:37 GMT"
    let (_, rest) = value.split_once(',')?;
    let mut parts = rest.split_whitespace();
    let day: u32 = parts.next()?.parse().ok()?;
    let month: u32 = match parts.next()? {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts.next()?.parse().ok()?;
    let time = parts.next()?;
    if parts.next()? != "GMT" || parts.next().is_some() {
        return None;
    }
    let mut hms = time.split(':');
    let hour: u64 = hms.next()?.parse().ok()?;
    let minute: u64 = hms.next()?.parse().ok()?;
    let second: u64 = hms.next()?.parse().ok()?;
    if hms.next().is_some() || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return None;
    }
    Some((days as u64) * 86_400 + hour * 3_600 + minute * 60 + second)
}

// Howard Hinnant's civil calendar algorithms (public domain).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (y + i64::from(m <= 2), m as u32, d as u32)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = y - i64::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u64;
    let m = u64::from(m);
    let d = u64::from(d);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
