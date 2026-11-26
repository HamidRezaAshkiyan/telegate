import { STATS } from "./config";

const PERMISSIONS_POLICY =
  "accelerometer=(), autoplay=(), camera=(), clipboard-read=(), clipboard-write=(), display-capture=(), encrypted-media=(), fullscreen=(), geolocation=(), gyroscope=(), hid=(), idle-detection=(), magnetometer=(), microphone=(), midi=(), payment=(), picture-in-picture=(), publickey-credentials-create=(), publickey-credentials-get=(), screen-wake-lock=(), serial=(), usb=(), web-share=(), xr-spatial-tracking=()";

const DECOY_THEMES = [
  {
    brand: "Northwind Telemetry",
    tagline: "Edge observability and lightweight metrics pipelines for modern teams.",
    accent: "#2563eb",
    articles: [
      ["Zero-Copy Ingestion at the Edge", "How regional collectors keep p99 ingest latency below 18ms without stateful queues."],
      ["Structured Log Retention Tiers", "Balancing hot queryability with cold object-store archives for high-volume services."],
      ["TLS 1.3 Session Resumption Notes", "Field measurements from multi-region load balancers across mobile carriers."]
    ]
  },
  {
    brand: "Cedarfield Notes",
    tagline: "Independent engineering essays on distributed systems, compilers, and storage.",
    accent: "#0f766e",
    articles: [
      ["Compaction Trade-offs in LSM Trees", "Measuring write amplification under mixed point-lookup and range-scan workloads."],
      ["Designing Predictable Rate Limiters", "Token buckets, leaky buckets, and sliding windows compared under bursty traffic."],
      ["Practical IPv6 Dual-Stack Failover", "Lessons learned implementing Happy Eyeballs in high-concurrency network clients."]
    ]
  },
  {
    brand: "Lumen Craft Studio",
    tagline: "Minimalist industrial lighting, ceramic fixtures, and architectural hardware.",
    accent: "#b45309",
    articles: [
      ["Warm-Dimming LED Diffusers", "Selecting frosted borosilicate lenses for glare-free workspace illumination."],
      ["Brushed Brass Surface Aging", "Natural patina timelines for unlacquered fixtures in coastal environments."],
      ["Acoustic Pendant Series", "Combining recycled felt baffles with high-CRI 97 linear light modules."]
    ]
  },
  {
    brand: "Boreal Botanicals",
    tagline: "Small-batch herbal infusions, single-origin teas, and seasonal tasting notes.",
    accent: "#15803d",
    articles: [
      ["High-Elevation Spring Harvests", "Why cooler nocturnal temperatures deepen floral aromatics in first-flush leaves."],
      ["Water Mineral Balance for Brewing", "Simple filtration adjustments that bring clarity to delicate oolong infusions."],
      ["Cold-Steep Extraction Guide", "12-hour refrigeration ratios for crisp, low-astringency summer pitchers."]
    ]
  }
];

function hashString(input: string): number {
  let h = 2166136261;
  for (let i = 0; i < input.length; i++) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

function escapeHtml(s: string): string {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

/**
 * Generates a hostname-seeded, non-identical HTML decoy page so censors
 * cannot fingerprint all deployments by a single static HTML hash or size.
 */
function renderDynamicDecoy(host: string): string {
  const dayBucket = Math.floor(Date.now() / 86400000);
  const seed = hashString(`${host || "edge"}:${Math.floor(dayBucket / 7)}`);
  const theme = DECOY_THEMES[seed % DECOY_THEMES.length];
  const year = new Date().getUTCFullYear();
  const buildId = (seed ^ 0x5a3c9e11).toString(36).slice(0, 8);
  const hostTitle = host ? escapeHtml(host.split(".")[0]) : "portal";

  const cards = theme.articles
    .map(
      ([title, desc], idx) =>
        `<article class="card"><h2>${escapeHtml(title)}</h2><p>${escapeHtml(desc)}</p><span class="meta">Note #${(seed % 40) + idx + 10} · ${year}</span></article>`
    )
    .join("");

  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>${escapeHtml(theme.brand)} — ${hostTitle}</title>
<style>
:root{color-scheme:light dark;--bg:#f8fafc;--fg:#0f172a;--card:#ffffff;--muted:#64748b;--accent:${theme.accent};--border:#e2e8f0}
@media(prefers-color-scheme:dark){:root{--bg:#0b1120;--fg:#e2e8f0;--card:#111827;--muted:#94a3b8;--border:#1e293b}}
*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--fg);line-height:1.6}
header{max-width:860px;margin:0 auto;padding:48px 20px 24px}
h1{margin:0 0 8px;font-size:28px;letter-spacing:-.02em}
.tag{color:var(--muted);margin:0;font-size:15px}
main{max-width:860px;margin:0 auto;padding:12px 20px 56px;display:grid;gap:16px}
.card{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:20px}
.card h2{margin:0 0 6px;font-size:18px;color:var(--accent)}
.card p{margin:0 0 10px;font-size:14px}
.meta{font-size:12px;color:var(--muted)}
footer{max-width:860px;margin:0 auto;padding:20px;border-top:1px solid var(--border);color:var(--muted);font-size:12px;display:flex;justify-content:space-between}
</style>
</head>
<body>
<header><h1>${escapeHtml(theme.brand)}</h1><p class="tag">${escapeHtml(theme.tagline)}</p></header>
<main>${cards}</main>
<footer><span>© ${year} ${escapeHtml(theme.brand)}</span><span>ref:${buildId}</span></footer>
</body>
</html>`;
}

/**
 * SSRF & self-loop protection for DECOY_URL.
 */
export function isUnsafeDecoyHost(hostname: string, selfHost: string): boolean {
  const h = hostname.toLowerCase().replace(/^\[|\]$/g, "");
  if (!h) return true;
  if (selfHost && h === selfHost.toLowerCase()) return true;
  if (h === "localhost" || h.endsWith(".localhost") || h.endsWith(".local") || h.endsWith(".internal")) {
    return true;
  }
  // Block IPv4 loopback, RFC1918, link-local, metadata IPs
  if (/^(127\.|10\.|192\.168\.|169\.254\.|0\.|172\.(1[6-9]|2\d|3[01])\.)/.test(h)) return true;
  // Block IPv6 loopback/link-local/ULA
  if (/^(::1|fe80:|fc|fd)/i.test(h)) return true;
  return false;
}

export async function serveDecoy(
  decoyUrl: string,
  method: string,
  reqPath: string,
  selfHost: string
): Promise<Response> {
  STATS.decoyServed++;

  if (decoyUrl) {
    try {
      const target = new URL(decoyUrl);
      if (target.protocol === "https:" && !isUnsafeDecoyHost(target.hostname, selfHost)) {
        const upstream = new URL(reqPath || "/", target.origin);
        const res = await fetch(upstream.toString(), {
          method: method === "HEAD" ? "HEAD" : "GET",
          redirect: "manual",
          headers: { "User-Agent": "Mozilla/5.0 (compatible; EdgeMirror/1.0)" }
        });
        if (res.status >= 200 && res.status < 400) {
          const headers = new Headers();
          const ct = res.headers.get("content-type");
          if (ct) headers.set("Content-Type", ct);
          headers.set("Cache-Control", "public, max-age=120");
          headers.set("X-Content-Type-Options", "nosniff");
          headers.set("Permissions-Policy", PERMISSIONS_POLICY);
          return new Response(method === "HEAD" ? null : res.body, {
            status: res.status,
            headers
          });
        }
      }
    } catch {
      // Fall back cleanly to dynamic built-in decoy
    }
  }

  const html = renderDynamicDecoy(selfHost);
  return new Response(method === "HEAD" ? null : html, {
    status: 200,
    headers: {
      "Content-Type": "text/html; charset=utf-8",
      "Cache-Control": "public, max-age=300",
      "X-Content-Type-Options": "nosniff",
      "Referrer-Policy": "no-referrer",
      "Permissions-Policy": PERMISSIONS_POLICY
    }
  });
}
