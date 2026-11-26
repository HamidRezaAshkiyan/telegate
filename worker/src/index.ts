import { renderBridgeHtml } from "./bridge";
import {
  Env,
  OPERATOR_PROFILES,
  PORT_MODE_BASE,
  RuntimeConfig,
  STATS,
  USER_MODE,
  buildRuntimeConfig,
  getIsolateUptimeMs,
  logEvent,
  resolveProfileConfig
} from "./config";
import {
  TOKEN_KIND_BOOTSTRAP,
  TOKEN_KIND_SESSION,
  b64uDecodeStrict,
  bytesToHex,
  issueToken,
  safeEqual,
  verifyToken
} from "./crypto";
import { serveDecoy } from "./decoy";
import { ProxySessionDO } from "./durable-object";
import {
  handleSettingsPost,
  handleUsersPost,
  serveAdminPanel,
  serveSetupPage,
  serveStatusPage
} from "./panel";
import { WELCOME } from "./protocol";
import { adminLimiter, sessionLimiter } from "./rate-limit";
import { WsSession } from "./ws-session";

export { ProxySessionDO };

const te = new TextEncoder();

function notFound(): Response {
  return new Response(null, { status: 404, headers: { "Cache-Control": "no-store" } });
}

function hostAllowed(cfg: RuntimeConfig, host: string): boolean {
  if (cfg.allowedHosts.includes("*")) return true;
  return cfg.allowedHosts.includes(host.toLowerCase());
}

/**
 * Verifies the Telegram WEB Proxy `?bridge=` HMAC-SHA256 capability against:
 * 1) Master secret (mode 10)
 * 2) Deterministic operator profile secrets (modes 20..23)
 * 3) Per-user revocable secrets (mode 100, userSlot >= 1)
 */
async function matchBridgeCapability(
  cfg: RuntimeConfig,
  host: string,
  capability: string
): Promise<{ mode: number; userSlot: number } | null> {
  const provided = b64uDecodeStrict(capability);
  if (!provided || provided.length !== 32) return null;
  const ctx = te.encode(`tdesktop-web-proxy-bridge-v1\n${host}`);

  for (const key of cfg.masterBridgeKeys) {
    if (await crypto.subtle.verify("HMAC", key, provided, ctx)) {
      return { mode: PORT_MODE_BASE, userSlot: 0 };
    }
  }

  for (const prof of OPERATOR_PROFILES) {
    const entry = cfg.profileSecrets[prof.id];
    if (!entry) continue;
    for (const key of entry.keys) {
      if (await crypto.subtle.verify("HMAC", key, provided, ctx)) {
        return { mode: prof.mode, userSlot: 0 };
      }
    }
  }

  for (const [slot, user] of cfg.userKeys.entries()) {
    for (const key of user.keys) {
      if (await crypto.subtle.verify("HMAC", key, provided, ctx)) {
        return { mode: USER_MODE, userSlot: slot };
      }
    }
  }

  return null;
}

function resolveSecret(cfg: RuntimeConfig, mode: number, userSlot: number): Uint8Array | null {
  if (userSlot > 0) {
    return cfg.userKeys.get(userSlot)?.bytes ?? null;
  }
  const prof = OPERATOR_PROFILES.find((p) => p.mode === mode);
  if (prof) return cfg.profileSecrets[prof.id]?.bytes ?? null;
  return cfg.secretBytes;
}

async function handleSession(
  request: Request,
  env: Env,
  cfg: RuntimeConfig,
  host: string
): Promise<Response> {
  const auth = request.headers.get("authorization") || "";
  if ((request.method === "GET" || request.method === "HEAD") && !auth) {
    return serveDecoy(cfg.decoyUrl, request.method, "/", host);
  }
  if (!auth.startsWith("Bearer ") || auth.length <= 7) {
    STATS.sessionCreateRejects++;
    return notFound();
  }
  const token = auth.substring(7);

  if (request.method === "DELETE") {
    const verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_SESSION);
    if (!verified) return notFound();
    if (cfg.hasDo && env.PROXY_DO) {
      try {
        const stub = env.PROXY_DO.get(env.PROXY_DO.idFromName("s:" + bytesToHex(verified.nonce)));
        await stub.fetch(
          new Request("https://do.internal/session", {
            method: "DELETE",
            headers: { Authorization: "Bearer " + token }
          })
        );
      } catch {}
    }
    return new Response(null, { status: 204, headers: { "Cache-Control": "no-store" } });
  }

  if (request.method !== "POST") return notFound();
  if (!sessionLimiter.allow(host, 60, 10)) {
    STATS.rateLimited++;
    return new Response(null, { status: 429, headers: { "Retry-After": "1" } });
  }
  if ((request.headers.get("content-type") || "").toLowerCase() !== "application/octet-stream") {
    STATS.sessionCreateRejects++;
    return notFound();
  }
  const verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_BOOTSTRAP);
  if (!verified) {
    STATS.sessionCreateRejects++;
    return notFound();
  }
  // If this was a per-user token, ensure user has not been revoked
  if (verified.userSlot > 0 && !cfg.userKeys.has(verified.userSlot)) {
    STATS.sessionCreateRejects++;
    logEvent("session_reject", `revoked user slot=${verified.userSlot}`);
    return notFound();
  }

  const body = new Uint8Array(await request.arrayBuffer());
  if (
    body.length !== 9 ||
    body[0] !== 0x10 ||
    body[1] !== 0 ||
    body[2] !== 0 ||
    body[3] !== 0 ||
    body[4] !== 0 ||
    body[5] !== 0 ||
    body[6] !== 0 ||
    body[7] !== 1 ||
    body[8] !== 1
  ) {
    STATS.sessionCreateRejects++;
    return notFound();
  }

  const effective = resolveProfileConfig(cfg, verified.mode);
  const sessionToken = await issueToken(
    cfg.tokenKey,
    TOKEN_KIND_SESSION,
    effective.sessionTtl,
    verified.mode,
    verified.userSlot
  );

  if (effective.carrier === "https" && cfg.hasDo && env.PROXY_DO) {
    const parsed = await verifyToken(cfg.tokenKey, sessionToken, TOKEN_KIND_SESSION);
    if (!parsed) return notFound();
    const stub = env.PROXY_DO.get(env.PROXY_DO.idFromName("s:" + bytesToHex(parsed.nonce)));
    const initRes = await stub.fetch(
      new Request("https://do.internal/init", {
        method: "POST",
        headers: { Authorization: "Bearer " + sessionToken }
      })
    );
    if (initRes.status !== 204) {
      STATS.sessionCreateRejects++;
      return notFound();
    }
    STATS.httpsSessions++;
  }

  STATS.sessionCreateOk++;
  return new Response(WELCOME, {
    status: 200,
    headers: {
      "Content-Type": "application/octet-stream",
      "Cache-Control": "no-store",
      "X-Session-Token": sessionToken,
      "X-Down-Cursor": "0",
      "X-Carrier-Mode": effective.carrier
    }
  });
}

async function handleWebSocket(
  request: Request,
  cfg: RuntimeConfig,
  host: string
): Promise<Response> {
  const upgrade = (request.headers.get("upgrade") || "").toLowerCase();
  if (
    (request.method === "GET" || request.method === "HEAD") &&
    upgrade !== "websocket" &&
    !request.headers.get("sec-websocket-protocol") &&
    !request.headers.get("authorization")
  ) {
    return serveDecoy(cfg.decoyUrl, request.method, "/", host);
  }
  if (request.method !== "GET" || upgrade !== "websocket") return notFound();

  const offered = (request.headers.get("sec-websocket-protocol") || "")
    .split(",")
    .map((v) => v.trim())
    .filter(Boolean);
  if (offered.length !== 1) return notFound();

  const protocol = offered[0];
  let token = "";
  let laneId = 0;
  if (protocol.startsWith("tproxy-v1.")) {
    token = protocol.substring(10);
  } else if (protocol.startsWith("tproxy-lane-v1.")) {
    const rest = protocol.substring(15);
    const dot = rest.lastIndexOf(".");
    if (dot <= 0 || !/^[1-9][0-9]{0,7}$/.test(rest.substring(dot + 1))) return notFound();
    token = rest.substring(0, dot);
    laneId = parseInt(rest.substring(dot + 1), 10);
    if (laneId > 0xffffff) return notFound();
  } else {
    return notFound();
  }

  const verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_SESSION);
  if (!verified) {
    STATS.wsRejects++;
    return notFound();
  }
  const secret = resolveSecret(cfg, verified.mode, verified.userSlot);
  if (!secret) {
    STATS.wsRejects++;
    return notFound();
  }

  const effective = resolveProfileConfig(cfg, verified.mode);
  const pair = new WebSocketPair();
  const [client, server] = [pair[0], pair[1]];
  server.accept();

  const session = new WsSession(server, effective, secret, laneId);
  server.addEventListener("message", (ev) => session.enqueue(ev.data));
  server.addEventListener("close", () => session.dispose());
  server.addEventListener("error", () => session.dispose());

  return new Response(null, {
    status: 101,
    webSocket: client,
    headers: { "Sec-WebSocket-Protocol": protocol }
  });
}

async function handleHttpsCarrier(
  request: Request,
  env: Env,
  cfg: RuntimeConfig,
  direction: "up" | "down",
  host: string
): Promise<Response> {
  const auth = request.headers.get("authorization") || "";
  if ((request.method === "GET" || request.method === "HEAD") && !auth) {
    return serveDecoy(cfg.decoyUrl, request.method, "/", host);
  }
  if (!cfg.hasDo || !env.PROXY_DO || !auth.startsWith("Bearer ")) return notFound();
  const token = auth.substring(7);
  const verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_SESSION);
  if (!verified) return notFound();

  const stub = env.PROXY_DO.get(env.PROXY_DO.idFromName("s:" + bytesToHex(verified.nonce)));
  return stub.fetch(
    new Request(`https://do.internal/${direction}`, {
      method: request.method,
      headers: request.headers,
      body: direction === "up" ? request.body : undefined
    })
  );
}

async function route(request: Request, env: Env): Promise<Response> {
  getIsolateUptimeMs();
  STATS.requests++;
  const url = new URL(request.url);
  const host = url.hostname.toLowerCase();
  const adminKey = (env.ADMIN_KEY || "").trim();

  if (adminKey.length < 16) {
    return serveSetupPage(host);
  }

  const isAdminPath =
    url.pathname === `/${adminKey}` ||
    url.pathname.startsWith(`/${adminKey}/`);
  const cfg = await buildRuntimeConfig(env, isAdminPath);

  if (!hostAllowed(cfg, host)) {
    return serveDecoy(cfg.decoyUrl, request.method, url.pathname, host);
  }

  // Admin panel & status routes (rate-limited, constant-time segment match)
  const segs = url.pathname.split("/").filter(Boolean);
  if (segs.length >= 1 && safeEqual(segs[0], cfg.adminKey)) {
    if (!adminLimiter.allow(host, 30, 5)) {
      STATS.rateLimited++;
      return new Response("Too Many Requests", { status: 429, headers: { "Retry-After": "2" } });
    }
    if (segs.length === 1 && request.method === "GET") {
      const notice = url.searchParams.get("saved") === "1" ? "Saved successfully." : "";
      return serveAdminPanel(cfg, host, notice);
    }
    if (segs.length === 2 && segs[1] === "settings" && request.method === "POST") {
      return handleSettingsPost(request, env, cfg, host);
    }
    if (segs.length === 2 && segs[1] === "users" && request.method === "POST") {
      return handleUsersPost(request, env, cfg, host);
    }
    if (segs.length === 2 && segs[1] === "status" && request.method === "GET") {
      const cf = (request as Request & { cf?: { colo?: string; httpProtocol?: string; tlsVersion?: string } }).cf || {};
      return serveStatusPage(cfg, host, url.searchParams.get("probe") === "1", cf);
    }
    return notFound();
  }

  // Telegram WEB Proxy Bridge Handshake: GET /?bridge=<HMAC>
  const bridgeCap = url.searchParams.get("bridge");
  if (url.pathname === "/" && request.method === "GET" && bridgeCap) {
    const matched = await matchBridgeCapability(cfg, host, bridgeCap);
    if (!matched) {
      STATS.bridgeRejects++;
      // Active-probing defense: invalid ?bridge= returns the normal decoy page
      return serveDecoy(cfg.decoyUrl, request.method, "/", host);
    }
    STATS.bridgeOk++;
    const effective = resolveProfileConfig(cfg, matched.mode);
    const bootstrap = await issueToken(
      cfg.tokenKey,
      TOKEN_KIND_BOOTSTRAP,
      effective.bootstrapTtl,
      matched.mode,
      matched.userSlot
    );
    const html = renderBridgeHtml(effective, bootstrap, url.origin);
    return new Response(html, {
      status: 200,
      headers: {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff"
      }
    });
  }

  // Carrier endpoints
  if (url.pathname === cfg.sessionPath) return handleSession(request, env, cfg, host);
  if (url.pathname === cfg.wsPath) return handleWebSocket(request, cfg, host);
  if (url.pathname === cfg.upPath) return handleHttpsCarrier(request, env, cfg, "up", host);
  if (url.pathname === cfg.downPath) return handleHttpsCarrier(request, env, cfg, "down", host);

  // All other paths return the non-fingerprintable decoy
  return serveDecoy(cfg.decoyUrl, request.method, url.pathname, host);
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    try {
      return await route(request, env);
    } catch (err) {
      if (env.DEBUG === "true" || env.DEBUG === "1") {
        console.error("[telegate] unhandled error:", err instanceof Error ? err.message : "unknown");
      }
      // Top-level Error 1101 shield: never expose Cloudflare crash pages to probes
      return serveDecoy((env.DECOY_URL || "").trim(), "GET", "/", "");
    }
  }
};
