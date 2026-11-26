use aes::Aes256;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use ctr::cipher::{KeyIvInit, StreamCipherSeek};
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

pub type Aes256Ctr = ctr::Ctr128BE<Aes256>;
type HmacSha256 = Hmac<Sha256>;

const TOKEN_DOMAIN: &[u8] = b"telegate-token-v1\0";

pub const TOKEN_KIND_BOOTSTRAP: u8 = 1;
pub const TOKEN_KIND_SESSION: u8 = 2;
pub const TOKEN_KIND_CSRF: u8 = 3;

pub fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for p in parts {
        hasher.update(p);
    }
    hasher.finalize().into()
}

pub fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    for p in parts {
        mac.update(p);
    }
    mac.finalize().into_bytes().into()
}

pub fn verify_hmac(key: &[u8], msg: &[u8], expected: &[u8]) -> bool {
    if expected.len() != 32 {
        return false;
    }
    let computed = hmac_sha256(key, &[msg]);
    constant_time_eq(&computed, expected)
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn parse_secret(hex_value: &str) -> Option<[u8; 16]> {
    let s = hex_value.trim().to_ascii_lowercase();
    let s = s.strip_prefix("0x").unwrap_or(&s);
    let hex_str = if s.len() == 34 && s.starts_with("dd") {
        &s[2..]
    } else if s.len() == 32 {
        s
    } else {
        return None;
    };
    let bytes = hex::decode(hex_str).ok()?;
    bytes.try_into().ok()
}

pub fn b64u_encode(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

pub fn b64u_decode_strict(s: &str) -> Option<Vec<u8>> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
        return None;
    }
    URL_SAFE_NO_PAD.decode(s).ok()
}

pub fn new_aes_ctr(key: &[u8; 32], iv: &[u8; 16], byte_offset: u64) -> Aes256Ctr {
    let mut cipher = Aes256Ctr::new(key.into(), iv.into());
    if byte_offset > 0 {
        cipher.seek(byte_offset);
    }
    cipher
}

pub fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[allow(dead_code)]
#[derive(Debug, Clone)]
pub struct VerifiedToken {
    pub kind: u8,
    pub mode: u8,
    pub user_slot: u16,
    pub exp: u32,
    pub nonce: [u8; 16],
}

pub fn issue_token(token_key: &[u8; 32], kind: u8, ttl_secs: u32, mode: u8, user_slot: u16) -> String {
    let mut payload = [0u8; 24];
    payload[0] = kind;
    payload[1] = mode;
    payload[2..4].copy_from_slice(&user_slot.to_be_bytes());
    let exp = (unix_now() as u32).saturating_add(ttl_secs);
    payload[4..8].copy_from_slice(&exp.to_be_bytes());
    rand::thread_rng().fill_bytes(&mut payload[8..24]);

    let sig = hmac_sha256(token_key, &[TOKEN_DOMAIN, &payload]);
    let mut full = [0u8; 40];
    full[..24].copy_from_slice(&payload);
    full[24..40].copy_from_slice(&sig[..16]);
    b64u_encode(&full)
}

pub fn verify_token(token_key: &[u8; 32], token: &str, expected_kind: u8) -> Option<VerifiedToken> {
    let raw = b64u_decode_strict(token)?;
    if raw.len() != 40 {
        return None;
    }
    let payload = &raw[..24];
    let sig = &raw[24..40];
    let expected = hmac_sha256(token_key, &[TOKEN_DOMAIN, payload]);
    if !constant_time_eq(sig, &expected[..16]) {
        return None;
    }
    let kind = payload[0];
    if kind != expected_kind {
        return None;
    }
    let mode = payload[1];
    let user_slot = u16::from_be_bytes([payload[2], payload[3]]);
    let exp = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
    if (exp as u64) < unix_now() {
        return None;
    }
    let mut nonce = [0u8; 16];
    nonce.copy_from_slice(&payload[8..24]);
    Some(VerifiedToken {
        kind,
        mode,
        user_slot,
        exp,
        nonce,
    })
}
