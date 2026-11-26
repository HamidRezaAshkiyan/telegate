use crate::config::AppConfig;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use std::sync::atomic::Ordering;

struct DecoyTheme {
    brand: &'static str,
    tagline: &'static str,
    accent: &'static str,
    articles: [(&'static str, &'static str); 3],
}

const THEMES: &[DecoyTheme] = &[
    DecoyTheme {
        brand: "Northwind Telemetry",
        tagline: "Edge observability and lightweight metrics pipelines for modern teams.",
        accent: "#2563eb",
        articles: [
            ("Zero-Copy Ingestion at the Edge", "How regional collectors keep p99 ingest latency below 18ms without stateful queues."),
            ("Structured Log Retention Tiers", "Balancing hot queryability with cold object-store archives for high-volume services."),
            ("TLS 1.3 Session Resumption Notes", "Field measurements from multi-region load balancers across mobile carriers."),
        ],
    },
    DecoyTheme {
        brand: "Cedarfield Notes",
        tagline: "Independent engineering essays on distributed systems, compilers, and storage.",
        accent: "#0f766e",
        articles: [
            ("Compaction Trade-offs in LSM Trees", "Measuring write amplification under mixed point-lookup and range-scan workloads."),
            ("Designing Predictable Rate Limiters", "Token buckets, leaky buckets, and sliding windows compared under bursty traffic."),
            ("Practical IPv6 Dual-Stack Failover", "Lessons learned implementing Happy Eyeballs in high-concurrency network clients."),
        ],
    },
    DecoyTheme {
        brand: "Lumen Craft Studio",
        tagline: "Minimalist industrial lighting, ceramic fixtures, and architectural hardware.",
        accent: "#b45309",
        articles: [
            ("Warm-Dimming LED Diffusers", "Selecting frosted borosilicate lenses for glare-free workspace illumination."),
            ("Brushed Brass Surface Aging", "Natural patina timelines for unlacquered fixtures in coastal environments."),
            ("Acoustic Pendant Series", "Combining recycled felt baffles with high-CRI 97 linear light modules."),
        ],
    },
];

fn fnv1a(s: &str) -> u32 {
    let mut h: u32 = 2166136261;
    for b in s.bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(16777619);
    }
    h
}

pub fn is_unsafe_decoy_host(host: &str, self_host: &str) -> bool {
    let h = host.trim_matches(|c| c == '[' || c == ']').to_ascii_lowercase();
    if h.is_empty() || (!self_host.is_empty() && h == self_host.to_ascii_lowercase()) {
        return true;
    }
    if h == "localhost" || h.ends_with(".localhost") || h.ends_with(".local") || h.ends_with(".internal") {
        return true;
    }
    if h.starts_with("127.")
        || h.starts_with("10.")
        || h.starts_with("192.168.")
        || h.starts_with("169.254.")
        || h.starts_with("0.")
        || h == "::1"
        || h.starts_with("fe80:")
        || h.starts_with("fc")
        || h.starts_with("fd")
    {
        return true;
    }
    false
}

pub async fn serve_decoy(cfg: &AppConfig, self_host: &str, path: &str) -> Response {
    cfg.stats.decoy_served.fetch_add(1, Ordering::Relaxed);

    if !cfg.decoy_url.is_empty() {
        if let Ok(base) = url::Url::parse(&cfg.decoy_url) {
            if base.scheme() == "https" {
                if let Some(h) = base.host_str() {
                    if !is_unsafe_decoy_host(h, self_host) {
                        if let Ok(target) = base.join(path) {
                            if let Ok(res) = cfg.http_client.get(target).send().await {
                                let status = StatusCode::from_u16(res.status().as_u16())
                                    .unwrap_or(StatusCode::OK);
                                if status.is_success() || status.is_redirection() {
                                    let ct = res
                                        .headers()
                                        .get(reqwest::header::CONTENT_TYPE)
                                        .and_then(|v| v.to_str().ok())
                                        .unwrap_or("text/html; charset=utf-8")
                                        .to_string();
                                    if let Ok(bytes) = res.bytes().await {
                                        let mut headers = HeaderMap::new();
                                        if let Ok(v) = HeaderValue::from_str(&ct) {
                                            headers.insert(header::CONTENT_TYPE, v);
                                        }
                                        headers.insert(
                                            header::CACHE_CONTROL,
                                            HeaderValue::from_static("public, max-age=120"),
                                        );
                                        return (status, headers, bytes).into_response();
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let seed = fnv1a(if self_host.is_empty() { "edge" } else { self_host });
    let theme = &THEMES[(seed as usize) % THEMES.len()];
    let cards: String = theme
        .articles
        .iter()
        .enumerate()
        .map(|(idx, (title, desc))| {
            format!(
                r#"<article class="card"><h2>{title}</h2><p>{desc}</p><span class="meta">Note #{}</span></article>"#,
                (seed % 40) as usize + idx + 10
            )
        })
        .collect();

    let html = format!(
        r#"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>{brand}</title>
<style>:root{{color-scheme:light dark;--bg:#f8fafc;--fg:#0f172a;--card:#fff;--muted:#64748b;--accent:{accent};--border:#e2e8f0}}@media(prefers-color-scheme:dark){{:root{{--bg:#0b1120;--fg:#e2e8f0;--card:#111827;--muted:#94a3b8;--border:#1e293b}}}}*{{box-sizing:border-box}}body{{margin:0;font-family:system-ui,-apple-system,sans-serif;background:var(--bg);color:var(--fg);line-height:1.6}}header,main,footer{{max-width:860px;margin:0 auto;padding:24px 20px}}.card{{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:18px;margin:12px 0}}.card h2{{margin:0 0 6px;font-size:18px;color:var(--accent)}}.meta{{font-size:12px;color:var(--muted)}}</style>
</head><body><header><h1>{brand}</h1><p class="meta">{tagline}</p></header><main>{cards}</main><footer><span class="meta">© {brand} · ref:{seed:x}</span></footer></body></html>"#,
        brand = theme.brand,
        tagline = theme.tagline,
        accent = theme.accent,
        cards = cards,
        seed = seed
    );

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("public, max-age=300"),
    );
    (StatusCode::OK, headers, html).into_response()
}
