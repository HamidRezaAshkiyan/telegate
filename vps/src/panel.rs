use crate::config::{AppConfig, UserEntry, OPERATOR_PROFILES, VERSION};
use crate::crypto::{issue_token, unix_now, verify_token, TOKEN_KIND_CSRF};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use rand::RngCore;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use tokio::net::TcpStream;

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn fmt_bytes(n: u64) -> String {
    if n < 1024 {
        format!("{n} B")
    } else if n < 1_048_576 {
        format!("{:.1} KiB", n as f64 / 1024.0)
    } else if n < 1_073_741_824 {
        format!("{:.2} MiB", n as f64 / 1_048_576.0)
    } else {
        format!("{:.2} GiB", n as f64 / 1_073_741_824.0)
    }
}

fn html_resp(html: String) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    (StatusCode::OK, headers, html).into_response()
}

const STYLE: &str = r#"
:root{color-scheme:light dark;--bg:#f6f7fb;--card:#fff;--fg:#111827;--muted:#6b7280;--border:#e5e7eb;--brand:#2563eb;--ok:#15803d;--warn:#b45309;--err:#dc2626}
@media(prefers-color-scheme:dark){:root{--bg:#0b1120;--card:#111827;--fg:#f1f5f9;--muted:#94a3b8;--border:#1e293b;--brand:#3b82f6;--ok:#22c55e;--warn:#f59e0b;--err:#ef4444}}
*{box-sizing:border-box}body{margin:0;padding:20px;font-family:system-ui,-apple-system,sans-serif;background:var(--bg);color:var(--fg);line-height:1.55}
.wrap{max-width:860px;margin:0 auto}h1{font-size:22px;margin:0 0 4px}h2{font-size:16px;margin:20px 0 10px}
.card{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px;margin:12px 0}
.muted{color:var(--muted);font-size:13px}.badge{display:inline-block;font-size:11px;font-weight:600;padding:2px 8px;border-radius:999px;background:var(--border);margin-left:6px}
.badge.ok{background:#15803d22;color:var(--ok)}.badge.warn{background:#b4530922;color:var(--warn)}
.btn{display:inline-block;padding:8px 14px;border-radius:8px;border:none;background:var(--brand);color:#fff;font-weight:600;font-size:13px;text-decoration:none;cursor:pointer}
.btn.sec{background:var(--border);color:var(--fg)}.btn.danger{background:var(--err)}
.row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px}
input{padding:8px 10px;border-radius:8px;border:1px solid var(--border);background:var(--bg);color:var(--fg);font:inherit;font-size:13px}
code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;word-break:break-all}
table{width:100%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:8px;border-bottom:1px solid var(--border)}
"#;

pub fn serve_admin_panel(cfg: &AppConfig, host: &str) -> Response {
    let csrf = issue_token(&cfg.token_key, TOKEN_KIND_CSRF, 7200, 0, 0);
    let primary_link = format!("tg://webproxy?server={host}&secret=dd{}", cfg.secret_hex);

    let profile_cards: String = OPERATOR_PROFILES
        .iter()
        .zip(cfg.profile_secrets.iter())
        .map(|(p, (_, _, _, hex_sec))| {
            let link = format!("tg://webproxy?server={host}&secret=dd{hex_sec}");
            format!(
                r#"<div class="card"><div class="row" style="justify-content:space-between"><strong>{}</strong><span class="badge ok">{}</span></div><p class="muted">{}</p><code>{}</code><div class="row" style="margin-top:8px"><a class="btn" href="{}">Connect in Telegram</a><button class="btn sec" type="button" onclick="copyText('{}')">Copy</button></div></div>"#,
                esc(p.label),
                esc(p.id),
                esc(p.summary),
                esc(&link),
                esc(&link),
                esc(&link)
            )
        })
        .collect();

    let users_snapshot = cfg.users.read().map(|g| g.clone()).unwrap_or_default();
    let user_rows: String = users_snapshot
        .iter()
        .map(|u| {
            let link = format!("tg://webproxy?server={host}&secret=dd{}", u.secret_hex);
            let status_badge = if u.revoked {
                r#"<span class="badge warn">Revoked</span>"#
            } else {
                r#"<span class="badge ok">Active</span>"#
            };
            let link_cell = if u.revoked {
                "<span class='muted'>—</span>".to_string()
            } else {
                format!(
                    r#"<a href="{}">tg://webproxy</a> <button class="btn sec" type="button" onclick="copyText('{}')">Copy</button>"#,
                    esc(&link),
                    esc(&link)
                )
            };
            let (act, btn_cls, btn_txt) = if u.revoked {
                ("restore", "sec", "Restore")
            } else {
                ("revoke", "danger", "Revoke")
            };
            format!(
                r#"<tr><td>#{}</td><td>{}</td><td>{}</td><td>{}</td><td><form method="POST" action="/{}/users" style="margin:0"><input type="hidden" name="_csrf" value="{}"><input type="hidden" name="action" value="{act}"><input type="hidden" name="slot" value="{}"><button class="btn {btn_cls}" type="submit">{btn_txt}</button></form></td></tr>"#,
                u.slot,
                esc(&u.label),
                status_badge,
                link_cell,
                esc(&cfg.admin_key),
                esc(&csrf),
                u.slot
            )
        })
        .collect();

    let users_table = if users_snapshot.is_empty() {
        "<p class='muted'>No individual users created yet.</p>".to_string()
    } else {
        format!(
            "<table><thead><tr><th>Slot</th><th>Label</th><th>Status</th><th>Link</th><th>Action</th></tr></thead><tbody>{user_rows}</tbody></table>"
        )
    };

    let html = format!(
        r#"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TeleGate VPS Panel</title><style>{STYLE}</style></head>
<body><div class="wrap">
  <div class="row" style="justify-content:space-between">
    <div><h1>TeleGate Rust VPS v{VERSION}</h1><span class="muted">Host: <code>{}</code></span><span class="badge ok">Native HTTPS &amp; Unlimited WS</span></div>
    <a class="btn sec" href="/{}/status">5-Stage Status</a>
  </div>
  <div class="card">
    <h2>Primary Proxy Link</h2>
    <code>{}</code>
    <div class="row" style="margin-top:10px"><a class="btn" href="{}">Connect in Telegram</a><button class="btn sec" type="button" onclick="copyText('{}')">Copy Link</button></div>
  </div>
  <h2>Operator Profiles</h2>
  <div class="grid">{profile_cards}</div>
  <div class="card">
    <h2>Per-User Revocable Links</h2>
    <form method="POST" action="/{}/users" class="row" style="margin-bottom:12px">
      <input type="hidden" name="_csrf" value="{}">
      <input type="hidden" name="action" value="create">
      <input name="label" placeholder="User label (e.g. Sara-iPhone)" maxlength="32" required>
      <button class="btn" type="submit">Create User Link</button>
    </form>
    {users_table}
  </div>
</div><script>function copyText(t){{navigator.clipboard&&navigator.clipboard.writeText(t).catch(()=>{{}});}}</script></body></html>"#,
        esc(host),
        esc(&cfg.admin_key),
        esc(&primary_link),
        esc(&primary_link),
        esc(&primary_link),
        esc(&cfg.admin_key),
        esc(&csrf)
    );
    html_resp(html)
}

pub fn handle_users_post(cfg: &AppConfig, form: HashMap<String, String>) -> Response {
    let csrf = form.get("_csrf").map(String::as_str).unwrap_or("");
    if verify_token(&cfg.token_key, csrf, TOKEN_KIND_CSRF).is_none() {
        return (StatusCode::FORBIDDEN, "Invalid CSRF token").into_response();
    }
    let action = form.get("action").map(String::as_str).unwrap_or("");
    if let Ok(mut guard) = cfg.users.write() {
        match action {
            "create" => {
                let label = form
                    .get("label")
                    .map(|s| s.trim().chars().take(32).collect::<String>())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "User".into());
                let mut slot = 1u16;
                while guard.iter().any(|u| u.slot == slot) && slot < u16::MAX {
                    slot += 1;
                }
                let mut raw = [0u8; 16];
                rand::thread_rng().fill_bytes(&mut raw);
                guard.push(UserEntry {
                    slot,
                    label,
                    secret_hex: hex::encode(raw),
                    revoked: false,
                    created_at: unix_now(),
                });
            }
            "revoke" | "restore" => {
                if let Some(slot) = form.get("slot").and_then(|s| s.parse::<u16>().ok()) {
                    if let Some(u) = guard.iter_mut().find(|u| u.slot == slot) {
                        u.revoked = action == "revoke";
                    }
                }
            }
            _ => {}
        }
    }
    cfg.save_users();
    Redirect::to(&format!("/{}", cfg.admin_key)).into_response()
}

pub async fn serve_status_page(cfg: &AppConfig, wants_probe: bool) -> Response {
    let probe_html = if wants_probe {
        let targets = [
            (1, "149.154.175.50:443"),
            (2, "149.154.167.51:443"),
            (4, "149.154.167.91:443"),
            (5, "91.108.56.156:443"),
        ];
        let mut rows = String::new();
        for (dc, addr) in targets {
            let t0 = std::time::Instant::now();
            let ok = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                TcpStream::connect(addr),
            )
            .await
            .map(|r| r.is_ok())
            .unwrap_or(false);
            let ms = t0.elapsed().as_millis();
            rows.push_str(&format!(
                r#"<tr><td>DC{dc}</td><td><code>{addr}</code></td><td><span class="badge {}">{}</span></td><td>{ms} ms</td></tr>"#,
                if ok { "ok" } else { "warn" },
                if ok { "Reachable" } else { "Failed" }
            ));
        }
        format!("<table><thead><tr><th>DC</th><th>Endpoint</th><th>Status</th><th>Latency</th></tr></thead><tbody>{rows}</tbody></table>")
    } else {
        "<p class='muted'>Click Run DC Probe to test TCP connectivity from this VPS to Telegram DCs.</p>".to_string()
    };

    let s = &cfg.stats;
    let html = format!(
        r#"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TeleGate VPS Status</title><style>{STYLE}</style></head>
<body><div class="wrap">
  <div class="row" style="justify-content:space-between"><h1>TeleGate VPS 5-Stage Diagnostics</h1><a class="btn sec" href="/{}">Back to Panel</a></div>
  <p class="muted">Uptime: {}s · Rust Tokio runtime · Zero client IP logging</p>
  <div class="card"><table><tbody>
    <tr><th>1. HTTP Requests</th><td>{} total ({} decoy, {} rate-limited)</td></tr>
    <tr><th>2. Bridge Handshake</th><td>{} ok / {} rejected</td></tr>
    <tr><th>3. Session Bootstrap</th><td>{} ok / {} rejected</td></tr>
    <tr><th>4. Active Transports</th><td>{} active ({} lanes, {} mux, {} https)</td></tr>
    <tr><th>5. Telegram DCs</th><td>{} ok ({} IPv6) / {} fails · {} streams</td></tr>
    <tr><th>Traffic</th><td>Up: {} · Down: {}</td></tr>
  </tbody></table></div>
  <div class="card">
    <div class="row" style="justify-content:space-between"><h2 style="margin:0">Stage-5 DC Probe</h2><a class="btn" href="/{}/status?probe=1">Run DC Probe</a></div>
    <div style="margin-top:10px">{probe_html}</div>
  </div>
</div></body></html>"#,
        esc(&cfg.admin_key),
        cfg.uptime_secs(),
        s.requests.load(Ordering::Relaxed),
        s.decoy_served.load(Ordering::Relaxed),
        s.rate_limited.load(Ordering::Relaxed),
        s.bridge_ok.load(Ordering::Relaxed),
        s.bridge_rejects.load(Ordering::Relaxed),
        s.session_ok.load(Ordering::Relaxed),
        s.session_rejects.load(Ordering::Relaxed),
        s.sessions_active.load(Ordering::Relaxed),
        s.ws_lanes.load(Ordering::Relaxed),
        s.ws_mux.load(Ordering::Relaxed),
        s.https_sessions.load(Ordering::Relaxed),
        s.dc_ok.load(Ordering::Relaxed),
        s.dc_ok_ipv6.load(Ordering::Relaxed),
        s.dc_fails.load(Ordering::Relaxed),
        s.streams.load(Ordering::Relaxed),
        fmt_bytes(s.bytes_up.load(Ordering::Relaxed)),
        fmt_bytes(s.bytes_down.load(Ordering::Relaxed)),
        esc(&cfg.admin_key),
    );
    html_resp(html)
}
