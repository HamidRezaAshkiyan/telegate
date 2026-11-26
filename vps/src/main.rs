mod bridge;
mod config;
mod crypto;
mod dc_dialer;
mod decoy;
mod panel;
mod protocol;
mod rate_limit;
mod session;
mod stream;

use crate::bridge::render_bridge_html;
use crate::config::{AppConfig, PORT_MODE_BASE, USER_MODE};
use crate::crypto::{
    b64u_decode_strict, constant_time_eq, issue_token, verify_hmac, verify_token,
    TOKEN_KIND_BOOTSTRAP, TOKEN_KIND_SESSION,
};
use crate::decoy::serve_decoy;
use crate::panel::{handle_users_post, serve_admin_panel, serve_status_page};
use crate::protocol::WELCOME;
use crate::rate_limit::RateLimiter;
use crate::session::{run_ws_session, HttpsSession, HttpsSessionStore};
use axum::body::{to_bytes, Bytes};
use axum::extract::{FromRequestParts, Request, State, WebSocketUpgrade};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::Router;
use dashmap::DashMap;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone)]
struct AppState {
    cfg: Arc<AppConfig>,
    https_sessions: HttpsSessionStore,
    admin_limiter: Arc<RateLimiter>,
    session_limiter: Arc<RateLimiter>,
}

fn extract_host(cfg: &AppConfig, headers: &HeaderMap) -> String {
    if !cfg.public_host.is_empty() {
        return cfg.public_host.clone();
    }
    headers
        .get("x-forwarded-host")
        .or_else(|| headers.get(header::HOST))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost")
        .split(':')
        .next()
        .unwrap_or("localhost")
        .to_ascii_lowercase()
}

fn verify_bridge_secret(secret16: &[u8; 16], msg: &[u8], provided: &[u8]) -> bool {
    if verify_hmac(secret16, msg, provided) {
        return true;
    }
    let mut dd_secret = [0u8; 17];
    dd_secret[0] = 0xdd;
    dd_secret[1..17].copy_from_slice(secret16);
    verify_hmac(&dd_secret, msg, provided)
}

fn match_bridge_capability(cfg: &AppConfig, host: &str, cap: &str) -> Option<(u8, u16)> {
    let provided = b64u_decode_strict(cap)?;
    if provided.len() != 32 {
        return None;
    }
    let msg = format!("tdesktop-web-proxy-bridge-v1\n{host}");
    let msg_bytes = msg.as_bytes();

    if verify_bridge_secret(&cfg.secret_bytes, msg_bytes, &provided) {
        return Some((PORT_MODE_BASE, 0));
    }
    for (_, mode, sec, _) in &cfg.profile_secrets {
        if verify_bridge_secret(sec, msg_bytes, &provided) {
            return Some((*mode, 0));
        }
    }
    if let Ok(guard) = cfg.users.read() {
        for u in guard.iter() {
            if u.revoked {
                continue;
            }
            if let Some(sec) = crypto::parse_secret(&u.secret_hex) {
                if verify_bridge_secret(&sec, msg_bytes, &provided) {
                    return Some((USER_MODE, u.slot));
                }
            }
        }
    }
    None
}

async fn handle_session(
    state: &AppState,
    method: Method,
    headers: &HeaderMap,
    host: &str,
    body: Bytes,
) -> Response {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    if (method == Method::GET || method == Method::HEAD) && auth.is_empty() {
        return serve_decoy(&state.cfg, host, "/").await;
    }
    let Some(token) = auth.strip_prefix("Bearer ") else {
        state.cfg.stats.session_rejects.fetch_add(1, Ordering::Relaxed);
        return StatusCode::NOT_FOUND.into_response();
    };

    if method == Method::DELETE {
        if let Some(v) = verify_token(&state.cfg.token_key, token, TOKEN_KIND_SESSION) {
            if let Some((_, sess)) = state.https_sessions.remove(&v.nonce) {
                sess.close().await;
            }
            return StatusCode::NO_CONTENT.into_response();
        }
        return StatusCode::NOT_FOUND.into_response();
    }

    if method != Method::POST {
        return StatusCode::NOT_FOUND.into_response();
    }
    if !state.session_limiter.allow(host, 60.0, 15.0) {
        state.cfg.stats.rate_limited.fetch_add(1, Ordering::Relaxed);
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }
    let Some(v) = verify_token(&state.cfg.token_key, token, TOKEN_KIND_BOOTSTRAP) else {
        state.cfg.stats.session_rejects.fetch_add(1, Ordering::Relaxed);
        return StatusCode::NOT_FOUND.into_response();
    };
    if !state.cfg.is_user_active(v.user_slot) {
        state.cfg.stats.session_rejects.fetch_add(1, Ordering::Relaxed);
        return StatusCode::NOT_FOUND.into_response();
    }
    if body.as_ref() != [0x10, 0, 0, 0, 0, 0, 0, 1, 1] {
        state.cfg.stats.session_rejects.fetch_add(1, Ordering::Relaxed);
        return StatusCode::NOT_FOUND.into_response();
    }

    let carrier = state
        .cfg
        .profile_for_mode(v.mode)
        .map(|p| p.carrier)
        .unwrap_or(&state.cfg.default_carrier);
    let session_token = issue_token(&state.cfg.token_key, TOKEN_KIND_SESSION, 86_400, v.mode, v.user_slot);

    if carrier == "https" {
        if let (Some(parsed), Some(secret)) = (
            verify_token(&state.cfg.token_key, &session_token, TOKEN_KIND_SESSION),
            state.cfg.resolve_secret(v.mode, v.user_slot),
        ) {
            let sess = HttpsSession::new(state.cfg.clone(), secret);
            state.https_sessions.insert(parsed.nonce, sess);
        }
    }

    state.cfg.stats.session_ok.fetch_add(1, Ordering::Relaxed);
    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(hv) = HeaderValue::from_str(&session_token) {
        resp_headers.insert("x-session-token", hv);
    }
    resp_headers.insert("x-down-cursor", HeaderValue::from_static("0"));
    if let Ok(hv) = HeaderValue::from_str(carrier) {
        resp_headers.insert("x-carrier-mode", hv);
    }
    (StatusCode::OK, resp_headers, Bytes::from_static(&WELCOME)).into_response()
}

async fn handle_https_carrier(
    state: &AppState,
    headers: &HeaderMap,
    direction: &str,
    host: &str,
    body: Bytes,
) -> Response {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if auth.is_empty() {
        return serve_decoy(&state.cfg, host, "/").await;
    }
    let Some(token) = auth.strip_prefix("Bearer ") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(v) = verify_token(&state.cfg.token_key, token, TOKEN_KIND_SESSION) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(sess) = state.https_sessions.get(&v.nonce).map(|r| r.clone()) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    if direction == "up" {
        let seq = headers
            .get("x-up-seq")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let code = sess.handle_up(seq, body).await;
        return StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_REQUEST).into_response();
    }

    let (code, cursor, payload) = sess.handle_down().await;
    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(hv) = HeaderValue::from_str(&cursor.to_string()) {
        resp_headers.insert("x-down-cursor", hv);
    }
    if code == 200 {
        resp_headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
        (StatusCode::OK, resp_headers, payload).into_response()
    } else {
        (StatusCode::NO_CONTENT, resp_headers).into_response()
    }
}

async fn dispatcher(State(state): State<AppState>, req: Request) -> Response {
    state.cfg.inc_req();
    let (mut parts, body_stream) = req.into_parts();
    let method = parts.method.clone();
    let headers = parts.headers.clone();
    let host = extract_host(&state.cfg, &headers);
    let path = parts.uri.path().to_string();
    let query: HashMap<String, String> = parts
        .uri
        .query()
        .map(|q| url::form_urlencoded::parse(q.as_bytes()).into_owned().collect())
        .unwrap_or_default();

    // WebSocket carrier (extract before consuming body)
    if path == state.cfg.ws_path {
        let Ok(ws_upgrade) = WebSocketUpgrade::from_request_parts(&mut parts, &state).await else {
            return serve_decoy(&state.cfg, &host, "/").await;
        };
        let proto = headers
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .trim()
            .to_string();

        let (token, lane_id) = if let Some(t) = proto.strip_prefix("tproxy-v1.") {
            (t.to_string(), 0u32)
        } else if let Some(rest) = proto.strip_prefix("tproxy-lane-v1.") {
            let Some((t, lane_str)) = rest.rsplit_once('.') else {
                return StatusCode::NOT_FOUND.into_response();
            };
            let Ok(id) = lane_str.parse::<u32>() else {
                return StatusCode::NOT_FOUND.into_response();
            };
            if id == 0 || id > 0xffffff {
                return StatusCode::NOT_FOUND.into_response();
            }
            (t.to_string(), id)
        } else {
            return StatusCode::NOT_FOUND.into_response();
        };

        let Some(v) = verify_token(&state.cfg.token_key, &token, TOKEN_KIND_SESSION) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let Some(secret) = state.cfg.resolve_secret(v.mode, v.user_slot) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let cfg = state.cfg.clone();
        return ws_upgrade
            .protocols([proto])
            .on_upgrade(move |socket| run_ws_session(socket, cfg, secret, lane_id));
    }

    let body = to_bytes(body_stream, 16 * 1024 * 1024)
        .await
        .unwrap_or_default();

    // Admin routes
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if !state.cfg.admin_key.is_empty()
        && !segs.is_empty()
        && constant_time_eq(segs[0].as_bytes(), state.cfg.admin_key.as_bytes())
    {
        if !state.admin_limiter.allow(&host, 30.0, 5.0) {
            state.cfg.stats.rate_limited.fetch_add(1, Ordering::Relaxed);
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
        if segs.len() == 1 && method == Method::GET {
            return serve_admin_panel(&state.cfg, &host);
        }
        if segs.len() == 2 && segs[1] == "status" && method == Method::GET {
            let probe = query.get("probe").map(|v| v == "1").unwrap_or(false);
            return serve_status_page(&state.cfg, probe).await;
        }
        if segs.len() == 2 && segs[1] == "users" && method == Method::POST {
            let form_map: HashMap<String, String> = url::form_urlencoded::parse(&body)
                .into_owned()
                .collect();
            return handle_users_post(&state.cfg, form_map);
        }
        return StatusCode::NOT_FOUND.into_response();
    }

    // Bridge handshake: GET /?bridge=<HMAC>
    if path == "/" && method == Method::GET {
        if let Some(cap) = query.get("bridge") {
            if let Some((mode, user_slot)) = match_bridge_capability(&state.cfg, &host, cap) {
                state.cfg.stats.bridge_ok.fetch_add(1, Ordering::Relaxed);
                let bootstrap = issue_token(
                    &state.cfg.token_key,
                    TOKEN_KIND_BOOTSTRAP,
                    3600,
                    mode,
                    user_slot,
                );
                let origin = format!("https://{host}");
                let html = render_bridge_html(
                    &state.cfg,
                    state.cfg.profile_for_mode(mode),
                    &bootstrap,
                    &origin,
                );
                let mut h = HeaderMap::new();
                h.insert(header::CONTENT_TYPE, HeaderValue::from_static("text/html; charset=utf-8"));
                h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                return (StatusCode::OK, h, html).into_response();
            } else {
                state.cfg.stats.bridge_rejects.fetch_add(1, Ordering::Relaxed);
                return serve_decoy(&state.cfg, &host, "/").await;
            }
        }
    }

    // Session endpoint
    if path == state.cfg.session_path {
        return handle_session(&state, method, &headers, &host, body).await;
    }

    // Native HTTPS long-polling carrier
    if path == state.cfg.up_path {
        return handle_https_carrier(&state, &headers, "up", &host, body).await;
    }
    if path == state.cfg.down_path {
        return handle_https_carrier(&state, &headers, "down", &host, body).await;
    }

    serve_decoy(&state.cfg, &host, &path).await
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    let cfg = AppConfig::from_env();
    if cfg.admin_key.len() < 16 {
        tracing::warn!("ADMIN_KEY is missing or < 16 chars! Set ADMIN_KEY env var before production use.");
    }

    let https_sessions: HttpsSessionStore = Arc::new(DashMap::new());
    // Background reaper for idle HTTPS long-polling sessions
    let reaper_store = https_sessions.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        loop {
            tick.tick().await;
            let now = Instant::now();
            let mut expired = Vec::new();
            for entry in reaper_store.iter() {
                if let Ok(last) = entry.value().last_activity.try_lock() {
                    if now.duration_since(*last) > Duration::from_secs(90) {
                        expired.push(*entry.key());
                    }
                }
            }
            for k in expired {
                if let Some((_, sess)) = reaper_store.remove(&k) {
                    sess.close().await;
                }
            }
        }
    });

    let state = AppState {
        cfg: cfg.clone(),
        https_sessions,
        admin_limiter: Arc::new(RateLimiter::new(256)),
        session_limiter: Arc::new(RateLimiter::new(1024)),
    };

    let app = Router::new().fallback(any(dispatcher)).with_state(state);
    let listener = tokio::net::TcpListener::bind(&cfg.listen_addr)
        .await
        .expect("bind listen address");
    tracing::info!("TeleGate Rust VPS v{} listening on {}", config::VERSION, cfg.listen_addr);

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("Shutting down gracefully...");
        })
        .await
        .expect("server error");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::{new_aes_ctr, parse_secret};
    use crate::protocol::{encode_frame, encode_window_frame, parse_frame_batch, FRAME_DATA, FRAME_OPEN};
    use ctr::cipher::StreamCipher;

    #[test]
    fn test_tokens_and_secret_parsing() {
        let sec = parse_secret("dd0123456789abcdef0123456789abcdef").unwrap();
        assert_eq!(sec.len(), 16);
        let key = [0x42u8; 32];
        let tok = issue_token(&key, TOKEN_KIND_SESSION, 3600, 100, 9);
        let v = verify_token(&key, &tok, TOKEN_KIND_SESSION).unwrap();
        assert_eq!(v.mode, 100);
        assert_eq!(v.user_slot, 9);
        assert!(verify_token(&key, &tok, TOKEN_KIND_BOOTSTRAP).is_none());
    }

    #[test]
    fn test_aes_ctr_seek_roundtrip() {
        let key = [0x11u8; 32];
        let iv = [0x22u8; 16];
        let mut c1 = new_aes_ctr(&key, &iv, 56);
        let mut c2 = new_aes_ctr(&key, &iv, 56);
        let orig = b"TeleGate hardware AES-256-CTR test".to_vec();
        let mut buf = orig.clone();
        c1.apply_keystream(&mut buf);
        assert_ne!(buf, orig);
        c2.apply_keystream(&mut buf);
        assert_eq!(buf, orig);
    }

    #[test]
    fn test_frame_batch_roundtrip() {
        let mut raw = Vec::new();
        raw.extend_from_slice(&encode_frame(FRAME_OPEN, 7, &[]));
        raw.extend_from_slice(&encode_frame(FRAME_DATA, 7, b"hello"));
        raw.extend_from_slice(&encode_window_frame(7, 262_144));
        let parsed = parse_frame_batch(Bytes::from(raw)).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].stream_id, 7);
        assert_eq!(parsed[1].payload.as_ref(), b"hello");
    }

    #[test]
    fn test_ssrf_decoy_guard() {
        assert!(decoy::is_unsafe_decoy_host("127.0.0.1", "tg.example.com"));
        assert!(decoy::is_unsafe_decoy_host("169.254.169.254", "tg.example.com"));
        assert!(decoy::is_unsafe_decoy_host("tg.example.com", "tg.example.com"));
        assert!(!decoy::is_unsafe_decoy_host("example.org", "tg.example.com"));
    }
}
