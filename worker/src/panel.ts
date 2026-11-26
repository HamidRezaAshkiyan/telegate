import { connect } from "cloudflare:sockets";
import {
  Env,
  ISOLATE_START,
  KV_SETTINGS_KEY,
  KV_USERS_KEY,
  LOG,
  OPERATOR_PROFILES,
  PanelSettings,
  RuntimeConfig,
  STATS,
  TELEGRAM_DCS,
  UserEntry,
  VERSION,
  invalidateKvCache
} from "./config";
import { TOKEN_KIND_CSRF, bytesToHex, issueToken, verifyToken } from "./crypto";

function esc(s: string): string {
  return String(s)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function fmtBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1048576) return `${(n / 1024).toFixed(1)} KiB`;
  if (n < 1073741824) return `${(n / 1048576).toFixed(2)} MiB`;
  return `${(n / 1073741824).toFixed(2)} GiB`;
}

function fmtDuration(ms: number): string {
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  const h = Math.floor(m / 60);
  return `${h}h ${m % 60}m`;
}

function htmlHeaders(): HeadersInit {
  return {
    "Content-Type": "text/html; charset=utf-8",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; form-action 'self'"
  };
}

const STYLE = `
:root{color-scheme:light dark;--bg:#f6f7fb;--card:#fff;--fg:#111827;--muted:#6b7280;--border:#e5e7eb;--brand:#2563eb;--ok:#15803d;--warn:#b45309;--err:#dc2626}
@media(prefers-color-scheme:dark){:root{--bg:#0b1120;--card:#111827;--fg:#f1f5f9;--muted:#94a3b8;--border:#1e293b;--brand:#3b82f6;--ok:#22c55e;--warn:#f59e0b;--err:#ef4444}}
*{box-sizing:border-box}
body{margin:0;padding:20px;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:var(--bg);color:var(--fg);line-height:1.55}
.wrap{max-width:860px;margin:0 auto}
h1{font-size:22px;margin:0 0 4px}
h2{font-size:16px;margin:20px 0 10px}
.card{background:var(--card);border:1px solid var(--border);border-radius:12px;padding:16px;margin:12px 0}
.muted{color:var(--muted);font-size:13px}
.badge{display:inline-block;font-size:11px;font-weight:600;padding:2px 8px;border-radius:999px;background:var(--border);margin-left:6px}
.badge.ok{background:#15803d22;color:var(--ok)}.badge.warn{background:#b4530922;color:var(--warn)}
.btn{display:inline-block;padding:8px 14px;border-radius:8px;border:none;background:var(--brand);color:#fff;font-weight:600;font-size:13px;text-decoration:none;cursor:pointer}
.btn.sec{background:var(--border);color:var(--fg)}.btn.danger{background:var(--err)}
.row{display:flex;gap:8px;flex-wrap:wrap;align-items:center}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px}
input,select,textarea{width:100%;padding:8px 10px;border-radius:8px;border:1px solid var(--border);background:var(--bg);color:var(--fg);font:inherit;font-size:13px}
code{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:12px;word-break:break-all}
table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:8px;border-bottom:1px solid var(--border)}
`;

export function serveSetupPage(host: string): Response {
  const randomBytes = new Uint8Array(18);
  crypto.getRandomValues(randomBytes);
  const suggested = bytesToHex(randomBytes);
  const html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TeleGate Setup</title><style>${STYLE}</style></head>
<body><div class="wrap">
<h1>TeleGate v${VERSION} — Initial Setup</h1>
<p class="muted">Set <code>ADMIN_KEY</code> (at least 16 characters) in Cloudflare Workers → Settings → Variables and Secrets, then redeploy.</p>
<div class="card">
  <h2>Suggested Admin Key</h2>
  <input readonly value="${suggested}" onclick="this.select()">
  <p class="muted">After setting <code>ADMIN_KEY</code> and deploying, open:<br><code>https://${esc(host)}/${suggested}</code></p>
</div>
</div></body></html>`;
  return new Response(html, { status: 200, headers: htmlHeaders() });
}

function tgWebLink(host: string, secretHex: string): string {
  return `tg://webproxy?server=${encodeURIComponent(host)}&secret=dd${secretHex}`;
}

export async function serveAdminPanel(
  cfg: RuntimeConfig,
  host: string,
  notice = ""
): Promise<Response> {
  const csrf = await issueToken(cfg.tokenKey, TOKEN_KIND_CSRF, 7200, 0);
  const hosts = [host, ...cfg.extraHosts.filter((h) => h !== host)];
  const primaryLink = tgWebLink(host, cfg.secretHex);

  const profileCards = OPERATOR_PROFILES.map((p) => {
    const sec = cfg.profileSecrets[p.id];
    const disabled = Boolean(p.requiresDo && !cfg.hasDo);
    const link = tgWebLink(host, sec.hex);
    return `<div class="card" style="${disabled ? "opacity:.6" : ""}">
      <div class="row" style="justify-content:space-between">
        <strong>${esc(p.label)}</strong>
        <span class="badge ${disabled ? "warn" : "ok"}">${disabled ? "Requires PROXY_DO" : esc(p.id)}</span>
      </div>
      <p class="muted">${esc(p.summary)}</p>
      <code>${esc(link)}</code>
      <div class="row" style="margin-top:8px">
        ${disabled ? "" : `<a class="btn" href="${esc(link)}">Connect in Telegram</a>`}
        <button class="btn sec" type="button" onclick="copyText('${esc(link)}')">Copy Link</button>
      </div>
    </div>`;
  }).join("");

  const userRows = cfg.users
    .map((u) => {
      const link = tgWebLink(host, u.secretHex);
      return `<tr>
        <td>#${u.slot}</td>
        <td>${esc(u.label)}</td>
        <td><span class="badge ${u.revoked ? "warn" : "ok"}">${u.revoked ? "Revoked" : "Active"}</span></td>
        <td>${u.revoked ? "<span class='muted'>—</span>" : `<a href="${esc(link)}">tg://webproxy</a> <button class="btn sec" type="button" onclick="copyText('${esc(link)}')">Copy</button>`}</td>
        <td>
          <form method="POST" action="/${esc(cfg.adminKey)}/users" style="margin:0">
            <input type="hidden" name="_csrf" value="${esc(csrf)}">
            <input type="hidden" name="action" value="${u.revoked ? "restore" : "revoke"}">
            <input type="hidden" name="slot" value="${u.slot}">
            <button class="btn ${u.revoked ? "sec" : "danger"}" type="submit">${u.revoked ? "Restore" : "Revoke"}</button>
          </form>
        </td>
      </tr>`;
    })
    .join("");

  const html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TeleGate Panel</title><style>${STYLE}</style></head>
<body><div class="wrap">
  <div class="row" style="justify-content:space-between">
    <div>
      <h1>TeleGate v${VERSION}</h1>
      <span class="muted">Host: <code>${esc(host)}</code></span>
      <span class="badge ${cfg.hasKv ? "ok" : "warn"}">${cfg.hasKv ? "SETTINGS_KV active" : "No KV"}</span>
      <span class="badge ${cfg.hasDo ? "ok" : ""}">${cfg.hasDo ? "PROXY_DO active" : "WS Mode"}</span>
    </div>
    <a class="btn sec" href="/${esc(cfg.adminKey)}/status">5-Stage Status</a>
  </div>

  ${notice ? `<div class="card" style="border-color:var(--ok)"><strong>${esc(notice)}</strong></div>` : ""}
  ${cfg.requestedCarrier === "https" && !cfg.hasDo ? `<div class="card" style="border-color:var(--warn)"><strong>Note:</strong> <code>CARRIER=https</code> requires the optional <code>PROXY_DO</code> SQLite Durable Object binding. Currently using <code>websocket-lanes</code>.</div>` : ""}

  <div class="card">
    <h2>Primary Proxy Link</h2>
    <code>${esc(primaryLink)}</code>
    <div class="row" style="margin-top:10px">
      <a class="btn" href="${esc(primaryLink)}">Connect in Telegram</a>
      <button class="btn sec" type="button" onclick="copyText('${esc(primaryLink)}')">Copy Link</button>
    </div>
    ${hosts.length > 1 ? `<p class="muted" style="margin-top:10px">Extra hosts: ${hosts.slice(1).map((h) => `<code>${esc(h)}</code>`).join(", ")}</p>` : ""}
  </div>

  <h2>Operator Profiles (Zero Extra Setup)</h2>
  <div class="grid">${profileCards}</div>

  <div class="card">
    <h2>Live Global Settings ${cfg.hasKv ? "" : "<span class='badge warn'>Attach SETTINGS_KV to enable</span>"}</h2>
    <form method="POST" action="/${esc(cfg.adminKey)}/settings">
      <input type="hidden" name="_csrf" value="${esc(csrf)}">
      <div class="grid">
        <label>Carrier
          <select name="carrier" ${cfg.hasKv ? "" : "disabled"}>
            <option value="websocket-lanes" ${cfg.requestedCarrier === "websocket-lanes" ? "selected" : ""}>websocket-lanes (default)</option>
            <option value="websocket" ${cfg.requestedCarrier === "websocket" ? "selected" : ""}>websocket (single mux)</option>
            <option value="https" ${cfg.requestedCarrier === "https" ? "selected" : ""}>https (requires PROXY_DO)</option>
          </select>
        </label>
        <label>Speed / Upload Profile
          <select name="speedProfile" ${cfg.hasKv ? "" : "disabled"}>
            <option value="fast" ${cfg.speedProfile === "fast" ? "selected" : ""}>fast (1 MiB)</option>
            <option value="balanced" ${cfg.speedProfile === "balanced" ? "selected" : ""}>balanced (64–128 KiB)</option>
            <option value="low-upload" ${cfg.speedProfile === "low-upload" ? "selected" : ""}>low-upload (32–64 KiB)</option>
          </select>
        </label>
        <label>DC Failover Profile
          <select name="dcProfile" ${cfg.hasKv ? "" : "disabled"}>
            <option value="normal" ${cfg.dcProfile === "normal" ? "selected" : ""}>normal (2.2s / 280ms stagger)</option>
            <option value="tolerant" ${cfg.dcProfile === "tolerant" ? "selected" : ""}>tolerant (3.2s / 350ms stagger)</option>
          </select>
        </label>
        <label>Auto Fallback (lanes → mux)
          <select name="wsAutoFallback" ${cfg.hasKv ? "" : "disabled"}>
            <option value="true" ${cfg.wsAutoFallback ? "selected" : ""}>Enabled</option>
            <option value="false" ${!cfg.wsAutoFallback ? "selected" : ""}>Disabled</option>
          </select>
        </label>
      </div>
      <div class="row" style="margin-top:12px">
        <button class="btn" type="submit" ${cfg.hasKv ? "" : "disabled"}>Save Global Settings</button>
      </div>
    </form>
  </div>

  <div class="card">
    <h2>Per-User Revocable Links ${cfg.hasKv ? "" : "<span class='badge warn'>Attach SETTINGS_KV to enable</span>"}</h2>
    <p class="muted">Create individual links for friends or family. You can revoke any user without breaking anyone else's link.</p>
    <form method="POST" action="/${esc(cfg.adminKey)}/users" class="row" style="margin-bottom:12px">
      <input type="hidden" name="_csrf" value="${esc(csrf)}">
      <input type="hidden" name="action" value="create">
      <input name="label" placeholder="User label (e.g. Sara-iPhone)" maxlength="32" style="max-width:260px" ${cfg.hasKv ? "required" : "disabled"}>
      <button class="btn" type="submit" ${cfg.hasKv ? "" : "disabled"}>Create User Link</button>
    </form>
    ${cfg.users.length ? `<table><thead><tr><th>Slot</th><th>Label</th><th>Status</th><th>Link</th><th>Action</th></tr></thead><tbody>${userRows}</tbody></table>` : `<p class="muted">No individual users created yet.</p>`}
  </div>
</div>
<script>
function copyText(t){navigator.clipboard&&navigator.clipboard.writeText(t).catch(()=>{});}
</script>
</body></html>`;
  return new Response(html, { status: 200, headers: htmlHeaders() });
}

export async function handleSettingsPost(
  request: Request,
  env: Env,
  cfg: RuntimeConfig,
  host: string
): Promise<Response> {
  if (!env.SETTINGS_KV) return serveAdminPanel(cfg, host, "SETTINGS_KV is not bound.");
  const form = await request.formData();
  const csrf = String(form.get("_csrf") || "");
  if (!(await verifyToken(cfg.tokenKey, csrf, TOKEN_KIND_CSRF))) {
    return new Response("Invalid CSRF token", { status: 403 });
  }
  const carrierRaw = String(form.get("carrier") || "websocket-lanes");
  const speedRaw = String(form.get("speedProfile") || "balanced");
  const dcRaw = String(form.get("dcProfile") || "normal");
  const settings: PanelSettings = {
    carrier: carrierRaw === "websocket" || carrierRaw === "https" ? carrierRaw : "websocket-lanes",
    speedProfile: speedRaw === "fast" || speedRaw === "low-upload" ? speedRaw : "balanced",
    dcProfile: dcRaw === "tolerant" ? "tolerant" : "normal",
    wsAutoFallback: String(form.get("wsAutoFallback") || "true") !== "false"
  };
  await env.SETTINGS_KV.put(KV_SETTINGS_KEY, JSON.stringify(settings));
  invalidateKvCache();
  return new Response(null, {
    status: 303,
    headers: { Location: `/${cfg.adminKey}?saved=1` }
  });
}

export async function handleUsersPost(
  request: Request,
  env: Env,
  cfg: RuntimeConfig,
  host: string
): Promise<Response> {
  if (!env.SETTINGS_KV) return serveAdminPanel(cfg, host, "SETTINGS_KV is not bound.");
  const form = await request.formData();
  const csrf = String(form.get("_csrf") || "");
  if (!(await verifyToken(cfg.tokenKey, csrf, TOKEN_KIND_CSRF))) {
    return new Response("Invalid CSRF token", { status: 403 });
  }
  const action = String(form.get("action") || "");
  const users: UserEntry[] = [...cfg.users];

  if (action === "create") {
    const label = String(form.get("label") || "User").trim().slice(0, 32) || "User";
    const usedSlots = new Set(users.map((u) => u.slot));
    let slot = 1;
    while (usedSlots.has(slot) && slot < 65535) slot++;
    const raw = new Uint8Array(16);
    crypto.getRandomValues(raw);
    users.push({
      slot,
      label,
      secretHex: bytesToHex(raw),
      revoked: false,
      createdAt: Date.now()
    });
  } else if (action === "revoke" || action === "restore") {
    const slot = parseInt(String(form.get("slot") || "0"), 10);
    const target = users.find((u) => u.slot === slot);
    if (target) target.revoked = action === "revoke";
  }

  await env.SETTINGS_KV.put(KV_USERS_KEY, JSON.stringify(users));
  invalidateKvCache();
  return new Response(null, {
    status: 303,
    headers: { Location: `/${cfg.adminKey}?saved=1` }
  });
}

async function probeDcs(): Promise<Array<{ dc: number; ip: string; ok: boolean; ms: number }>> {
  const targets = [1, 2, 4, 5].map((dc) => ({ dc, ip: TELEGRAM_DCS[dc].ipv4[0] }));
  return Promise.all(
    targets.map(async ({ dc, ip }) => {
      const t0 = Date.now();
      let sock: Socket | null = null;
      try {
        sock = connect({ hostname: ip, port: 443 }, { secureTransport: "off", allowHalfOpen: false });
        await Promise.race([
          sock.opened,
          new Promise((_, rej) => setTimeout(() => rej(new Error("timeout")), 2500))
        ]);
        try {
          await sock.close();
        } catch {}
        return { dc, ip, ok: true, ms: Date.now() - t0 };
      } catch {
        try {
          sock?.close().catch(() => {});
        } catch {}
        return { dc, ip, ok: false, ms: Date.now() - t0 };
      }
    })
  );
}

export async function serveStatusPage(
  cfg: RuntimeConfig,
  host: string,
  wantsProbe: boolean,
  cfMeta: { colo?: string; httpProtocol?: string; tlsVersion?: string }
): Promise<Response> {
  const probeResults = wantsProbe ? await probeDcs() : null;
  const probeHtml = probeResults
    ? `<table><thead><tr><th>DC</th><th>IP</th><th>Status</th><th>Latency</th></tr></thead><tbody>${probeResults
        .map(
          (r) =>
            `<tr><td>DC${r.dc}</td><td><code>${r.ip}</code></td><td><span class="badge ${r.ok ? "ok" : "warn"}">${r.ok ? "Reachable" : "Failed"}</span></td><td>${r.ms} ms</td></tr>`
        )
        .join("")}</tbody></table>`
    : `<p class="muted">Click below to run an on-demand Stage-5 TCP probe from this Cloudflare PoP to Telegram DCs.</p>`;

  const logsHtml = LOG.slice(-20)
    .reverse()
    .map(
      (l) =>
        `<tr><td>${new Date(l.at).toISOString().slice(11, 19)}</td><td><code>${esc(l.event)}</code></td><td>${esc(l.detail)}</td></tr>`
    )
    .join("");

  const html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TeleGate Status</title><style>${STYLE}</style></head>
<body><div class="wrap">
  <div class="row" style="justify-content:space-between">
    <h1>TeleGate 5-Stage Diagnostics</h1>
    <a class="btn sec" href="/${esc(cfg.adminKey)}">Back to Panel</a>
  </div>
  <p class="muted">Isolate uptime: ${fmtDuration(Date.now() - ISOLATE_START)} · PoP: <code>${esc(cfMeta.colo || "unknown")}</code> · ${esc(cfMeta.httpProtocol || "HTTP")} · ${esc(cfMeta.tlsVersion || "TLS")} · No client IPs or secrets are stored.</p>

  <div class="card">
    <h2>Connection Pipeline</h2>
    <table>
      <tbody>
        <tr><th>1. Edge Requests</th><td>${STATS.requests} total (${STATS.decoyServed} decoy, ${STATS.rateLimited} rate-limited)</td></tr>
        <tr><th>2. Bridge Handshake</th><td>${STATS.bridgeOk} ok / ${STATS.bridgeRejects} rejected</td></tr>
        <tr><th>3. Session Bootstrap</th><td>${STATS.sessionCreateOk} ok / ${STATS.sessionCreateRejects} rejected</td></tr>
        <tr><th>4. Transport (WS / HTTPS)</th><td>${STATS.wsLanesOpened} lanes, ${STATS.wsMuxOpened} mux, ${STATS.httpsSessions} https (${STATS.sessionsActive} active)</td></tr>
        <tr><th>5. Telegram DCs</th><td>${STATS.dcOk} ok / ${STATS.dcFails} fails (${STATS.dcTimeouts} timeouts) · Ports: 443=${STATS.dcOk443}, 80=${STATS.dcOk80}, 5222=${STATS.dcOk5222} · IPv6=${STATS.dcOkIpv6}</td></tr>
        <tr><th>Traffic</th><td>Up: ${fmtBytes(STATS.bytesUp)} · Down: ${fmtBytes(STATS.bytesDown)}</td></tr>
      </tbody>
    </table>
  </div>

  <div class="card">
    <div class="row" style="justify-content:space-between">
      <h2 style="margin:0">Stage-5 DC Probe</h2>
      <a class="btn" href="/${esc(cfg.adminKey)}/status?probe=1">Run DC Probe</a>
    </div>
    <div style="margin-top:10px">${probeHtml}</div>
  </div>

  <div class="card">
    <h2>Recent Sanitized Events</h2>
    ${logsHtml ? `<table><thead><tr><th>UTC</th><th>Event</th><th>Detail</th></tr></thead><tbody>${logsHtml}</tbody></table>` : `<p class="muted">No events recorded in this isolate yet.</p>`}
  </div>
</div></body></html>`;
  return new Response(html, { status: 200, headers: htmlHeaders() });
}
