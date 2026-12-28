//! Plivo `X-Plivo-Signature-V3` validation.
//!
//! Plivo signs every webhook (answer, hangup, stream status) and the audio-stream
//! WebSocket upgrade with HMAC-SHA256, keyed on the account Auth Token, over a
//! string built from the URL it called, the POST parameters and a nonce. This is
//! a line-for-line port of `plivo/utils/signature_v3.py` from the official
//! plivo-python SDK (4.x):
//!
//! - **GET** (and the WebSocket upgrade): `scheme://host` + URL-decoded path, then
//!   `?` + the query parameters sorted by name as `k=v` joined with `&` (only when
//!   there are any), then `.` + nonce.
//! - **POST**: the same base URL; when there are POST params it always gets a `?`
//!   (and a `.` after the sorted query, if one exists), followed by every POST
//!   param sorted by name as `name` + `value` with no separators, then `.` + nonce.
//!
//! The signature is base64(HMAC-SHA256(auth_token, string)). The header may carry
//! several comma-separated signatures (during token rotation); any match passes.
//!
//! The URL must be the **public** one Plivo called (e.g. the tunnel's
//! `https://…`), not the local address the request arrived on.

use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// Percent-decode bytes (`%xx`); `plus_as_space` also maps `+` to a space, as
/// form/query decoding does. Invalid escapes are kept literally, and invalid
/// UTF-8 becomes U+FFFD, like Python's `errors="replace"`.
fn percent_decode(s: &str, plus_as_space: bool) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' if plus_as_space => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < b.len() => {
                let hex = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok());
                match hex {
                    Some(v) => {
                        out.push(v);
                        i += 3;
                    }
                    None => {
                        out.push(b'%');
                        i += 1;
                    }
                }
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Decode an `application/x-www-form-urlencoded` body (or a query string) into
/// pairs, keeping the first value of a repeated key.
pub fn parse_form(body: &str) -> Vec<(String, String)> {
    parse_query(body)
}

/// `parse_qs(query, keep_blank_values=True)`, keeping the first value of a
/// repeated key (Plivo signs only the first).
fn parse_query(query: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for field in query.split('&') {
        if field.is_empty() {
            continue;
        }
        let (k, v) = match field.split_once('=') {
            Some((k, v)) => (k, v),
            None => (field, ""),
        };
        let k = percent_decode(k, true);
        let v = percent_decode(v, true);
        if !out.iter().any(|(ek, _)| *ek == k) {
            out.push((k, v));
        }
    }
    out
}

/// Split a URI into (`scheme://netloc` + decoded path, raw query).
fn split_uri(uri: &str) -> (String, &str) {
    let no_frag = uri.split('#').next().unwrap_or(uri);
    let (before_q, query) = match no_frag.split_once('?') {
        Some((a, q)) => (a, q),
        None => (no_frag, ""),
    };
    let (scheme, rest) = before_q.split_once("://").unwrap_or(("", before_q));
    let (netloc, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    let base = if scheme.is_empty() {
        format!("{netloc}{}", percent_decode(path, false))
    } else {
        format!("{scheme}://{netloc}{}", percent_decode(path, false))
    };
    (base, query)
}

/// `construct_get_url(uri, params, empty_post_params)` from the SDK.
fn construct_get_url(uri: &str, params: &[(String, String)], empty_post_params: bool) -> String {
    let (mut base, query) = split_uri(uri);
    // params.update(query) — query values win over same-named params.
    let mut merged: Vec<(String, String)> = params.to_vec();
    for (k, v) in parse_query(query) {
        if let Some(e) = merged.iter_mut().find(|(ek, _)| *ek == k) {
            e.1 = v;
        } else {
            merged.push((k, v));
        }
    }
    merged.sort_by(|a, b| a.0.cmp(&b.0));
    let q = merged.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");
    if !q.is_empty() || !empty_post_params {
        base.push('?');
        base.push_str(&q);
    }
    if !q.is_empty() && !empty_post_params {
        base.push('.');
    }
    base
}

/// The exact string Plivo signs (before `.` + nonce).
pub fn signed_base(method: &str, uri: &str, params: &[(String, String)]) -> String {
    if method.eq_ignore_ascii_case("GET") {
        construct_get_url(uri, params, true)
    } else {
        let mut base = construct_get_url(uri, &[], params.is_empty());
        let mut sorted: Vec<&(String, String)> = params.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        for (k, v) in sorted {
            base.push_str(k);
            base.push_str(v);
        }
        base
    }
}

/// base64(HMAC-SHA256(auth_token, base + "." + nonce)).
pub fn compute_signature(auth_token: &str, base: &str, nonce: &str) -> String {
    let mut mac = HmacSha256::new_from_slice(auth_token.as_bytes()).expect("HMAC accepts any key length");
    mac.update(base.as_bytes());
    mac.update(b".");
    mac.update(nonce.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
}

/// Validate a request Plivo made. `uri` is the public URL Plivo called
/// (including any query string); `params` are the POST form fields (empty for
/// GET and the WebSocket upgrade); `signature_header` is
/// `X-Plivo-Signature-V3` and `nonce` is `X-Plivo-Signature-V3-Nonce`.
pub fn validate_v3_signature(
    method: &str,
    uri: &str,
    nonce: &str,
    auth_token: &str,
    signature_header: &str,
    params: &[(String, String)],
) -> bool {
    if auth_token.is_empty() || nonce.is_empty() || signature_header.is_empty() {
        return false;
    }
    let expected = compute_signature(auth_token, &signed_base(method, uri, params), nonce);
    signature_header
        .split(',')
        .any(|s| constant_time_eq(s.trim().as_bytes(), expected.as_bytes()))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    // Expected strings worked out by hand from plivo-python 4.x's
    // construct_get_url / construct_post_url, not produced by running the SDK.
    // The end-to-end simulator (sim/) signs with an independent implementation
    // that the real SDK has accepted.
    #[test]
    fn base_strings_follow_the_sdk_algorithm() {
        assert_eq!(signed_base("GET", "wss://x.example/plivo/ws/abc", &[]), "wss://x.example/plivo/ws/abc");
        assert_eq!(
            signed_base("GET", "https://x.example/a%20b?z=1&a=2", &[]),
            "https://x.example/a b?a=2&z=1"
        );
        assert_eq!(
            signed_base("POST", "https://x.example/plivo/answer", &p(&[("To", "+91"), ("From", "+92")])),
            "https://x.example/plivo/answer?From+92To+91"
        );
        assert_eq!(
            signed_base("POST", "https://x.example/a?foo=bar", &p(&[("B", "2"), ("A", "1")])),
            "https://x.example/a?foo=bar.A1B2"
        );
        assert_eq!(signed_base("POST", "https://x.example/a", &[]), "https://x.example/a");
    }

    #[test]
    fn signature_roundtrip_and_rotation() {
        let base = signed_base("POST", "https://x.example/plivo/answer", &p(&[("CallUUID", "u1")]));
        let sig = compute_signature("tok", &base, "n1");
        let params = p(&[("CallUUID", "u1")]);
        assert!(validate_v3_signature("POST", "https://x.example/plivo/answer", "n1", "tok", &sig, &params));
        let rotated = format!("AAAA,{sig}");
        assert!(validate_v3_signature("POST", "https://x.example/plivo/answer", "n1", "tok", &rotated, &params));
        assert!(!validate_v3_signature("POST", "https://x.example/plivo/answer", "n2", "tok", &sig, &params));
        assert!(!validate_v3_signature("POST", "https://x.example/plivo/answer", "n1", "other", &sig, &params));
        assert!(!validate_v3_signature("POST", "https://x.example/plivo/answer", "n1", "", &sig, &params));
    }
}
