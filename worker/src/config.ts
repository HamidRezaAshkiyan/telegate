import { bytesToHex, concat, hexToBytes, importHmac, parseSecret, sha256 } from "./crypto";

export const VERSION = "1.0.0";
export const PORT_MODE_BASE = 10;
export const PROFILE_MODE_BASE = 20;
export const USER_MODE = 100;
export const WS_SUBREQ_SOFT_LIMIT = 46;
export const KV_SETTINGS_KEY = "telegate_settings_v1";
export const KV_USERS_KEY = "telegate_users_v1";
export const KV_TTL_MS = 15000;

export interface Env {
  ADMIN_KEY?: string;
  SECRET?: string;
  EXTRA_HOSTS?: string;
  DECOY_URL?: string;
  CARRIER?: string;
  SPEED_PROFILE?: string;
  DC_PROFILE?: string;
  WS_AUTO_FALLBACK?: string;
  SESSION_PATH?: string;
  WS_PATH?: string;
  UP_PATH?: string;
  DOWN_PATH?: string;
  HOSTNAME?: string;
  DEBUG?: string;
  SETTINGS_KV?: KVNamespace;
  PROXY_DO?: DurableObjectNamespace;
}

export type CarrierMode = "websocket-lanes" | "websocket" | "https";
export type SpeedPreset = "fast" | "balanced" | "low-upload";
export type DcPreset = "normal" | "tolerant";

export interface PanelSettings {
  carrier: CarrierMode;
  wsAutoFallback: boolean;
  speedProfile: SpeedPreset;
  dcProfile: DcPreset;
}

export interface UserEntry {
  slot: number;       // 1..65535
  label: string;      // Human name e.g. "Ali-Phone"
  secretHex: string;  // 32 hex chars (16 bytes)
  revoked: boolean;
  createdAt: number;
}

export interface OperatorProfile {
  id: string;
  mode: number;
  label: string;
  summary: string;
  carrier: CarrierMode;
  speedProfile: SpeedPreset;
  dcProfile: DcPreset;
  requiresDo?: boolean;
}

export const OPERATOR_PROFILES: OperatorProfile[] = [
  {
    id: "fast",
    mode: PROFILE_MODE_BASE + 0,
    label: "Fast (Home / Wi-Fi)",
    summary: "Multi-channel WebSocket lanes with 1 MiB chunks for maximum throughput.",
    carrier: "websocket-lanes",
    speedProfile: "fast",
    dcProfile: "normal"
  },
  {
    id: "mobile-mux",
    mode: PROFILE_MODE_BASE + 1,
    label: "Mobile Single-Channel (Mux)",
    summary: "Single multiplexed WebSocket with adaptive 32 KiB upload pacing for throttled carriers.",
    carrier: "websocket",
    speedProfile: "low-upload",
    dcProfile: "tolerant"
  },
  {
    id: "mobile-lanes",
    mode: PROFILE_MODE_BASE + 2,
    label: "Mobile Multi-Channel (Lanes)",
    summary: "WebSocket lanes with 64 KiB upload chunks and fast automatic mux fallback.",
    carrier: "websocket-lanes",
    speedProfile: "low-upload",
    dcProfile: "tolerant"
  },
  {
    id: "https-do",
    mode: PROFILE_MODE_BASE + 3,
    label: "HTTPS Long-Polling (DO)",
    summary: "Pure HTTPS transport for networks that block WebSocket upgrades (requires PROXY_DO).",
    carrier: "https",
    speedProfile: "balanced",
    dcProfile: "tolerant",
    requiresDo: true
  }
];

export const SPEED_PRESETS: Record<
  SpeedPreset,
  {
    wsBatchBytes: number;
    wsBufferHighWater: number;
    laneBatchBytes: number;
    laneBufferHighWater: number;
    httpsUpBatch: number;
    httpsDownBatch: number;
    wsInitRetries: number;
    laneOpenTimeoutMs: number;
    idleTimeoutMs: number;
  }
> = {
  fast: {
    wsBatchBytes: 524288,
    wsBufferHighWater: 1048576,
    laneBatchBytes: 1048576,
    laneBufferHighWater: 2097152,
    httpsUpBatch: 262144,
    httpsDownBatch: 524288,
    wsInitRetries: 2,
    laneOpenTimeoutMs: 7500,
    idleTimeoutMs: 60000
  },
  balanced: {
    wsBatchBytes: 65536,
    wsBufferHighWater: 262144,
    laneBatchBytes: 131072,
    laneBufferHighWater: 524288,
    httpsUpBatch: 131072,
    httpsDownBatch: 524288,
    wsInitRetries: 3,
    laneOpenTimeoutMs: 7000,
    idleTimeoutMs: 65000
  },
  "low-upload": {
    wsBatchBytes: 32768,
    wsBufferHighWater: 131072,
    laneBatchBytes: 65536,
    laneBufferHighWater: 262144,
    httpsUpBatch: 65536,
    httpsDownBatch: 393216,
    wsInitRetries: 4,
    laneOpenTimeoutMs: 5500,
    idleTimeoutMs: 75000
  }
};

export const DC_PRESETS: Record<
  DcPreset,
  {
    dcConnectTimeoutMs: number;
    dcTotalTimeoutMs: number;
    dcStaggerMs: number;
    dcWriteTimeoutMs: number;
  }
> = {
  normal: {
    dcConnectTimeoutMs: 2200,
    dcTotalTimeoutMs: 7500,
    dcStaggerMs: 280,
    dcWriteTimeoutMs: 25000
  },
  tolerant: {
    dcConnectTimeoutMs: 3200,
    dcTotalTimeoutMs: 9500,
    dcStaggerMs: 350,
    dcWriteTimeoutMs: 30000
  }
};

/**
 * Official Telegram Data Center IPv4 + IPv6 endpoints (DC1–DC5, DC203).
 */
export const TELEGRAM_DCS: Record<number, { ipv4: string[]; ipv6: string[] }> = {
  1: {
    ipv4: ["149.154.175.50", "149.154.175.53", "149.154.175.54"],
    ipv6: ["2001:b28:f23d:f001::a"]
  },
  2: {
    ipv4: ["149.154.167.51", "149.154.167.50", "149.154.167.40", "149.154.167.41"],
    ipv6: ["2001:67c:4e8:f002::a"]
  },
  3: {
    ipv4: ["149.154.175.100", "149.154.175.101"],
    ipv6: ["2001:b28:f23d:f003::a"]
  },
  4: {
    ipv4: ["149.154.167.91", "149.154.167.92", "149.154.167.90"],
    ipv6: ["2001:67c:4e8:f004::a"]
  },
  5: {
    ipv4: ["91.108.56.156", "91.108.56.165", "91.108.56.170"],
    ipv6: ["2001:b28:f23f:f005::a"]
  },
  203: {
    ipv4: ["91.105.192.110"],
    ipv6: []
  }
};

export interface RuntimeConfig {
  adminKey: string;
  secretBytes: Uint8Array;
  secretHex: string;
  tokenKey: CryptoKey;
  masterBridgeKeys: CryptoKey[];
  profileSecrets: Record<string, { bytes: Uint8Array; hex: string; keys: CryptoKey[] }>;
  users: UserEntry[];
  userKeys: Map<number, { bytes: Uint8Array; keys: CryptoKey[]; entry: UserEntry }>;
  extraHosts: string[];
  allowedHosts: string[];
  decoyUrl: string;
  debug: boolean;
  hasKv: boolean;
  hasDo: boolean;
  carrier: CarrierMode;
  requestedCarrier: CarrierMode;
  wsAutoFallback: boolean;
  speedProfile: SpeedPreset;
  dcProfile: DcPreset;
  sessionPath: string;
  wsPath: string;
  upPath: string;
  downPath: string;
  dcPorts: number[];
  dcConnectTimeoutMs: number;
  dcTotalTimeoutMs: number;
  dcStaggerMs: number;
  dcMaxAttempts: number;
  dcMaxConcurrentDials: number;
  dcWriteTimeoutMs: number;
  wsBatchBytes: number;
  wsBufferHighWater: number;
  laneBatchBytes: number;
  laneBufferHighWater: number;
  httpsUpBatch: number;
  httpsDownBatch: number;
  wsInitRetries: number;
  laneOpenTimeoutMs: number;
  idleTimeoutMs: number;
  bootstrapTtl: number;
  sessionTtl: number;
  maxStreams: number;
  maxQueued: number;
  streamWindow: number;
  windowCoalesceThreshold: number;
  dataChunk: number;
  httpsPollTimeoutMs: number;
  httpsIdleTimeoutMs: number;
  httpsDownDataCap: number;
}

// Lazily initialized on first request (Cloudflare Workers freezes Date.now() to 0 at module top-level)
let isolateStart = 0;
export function getIsolateUptimeMs(): number {
  const now = Date.now();
  if (isolateStart === 0) isolateStart = now;
  return Math.max(0, now - isolateStart);
}
export const STATS = {
  requests: 0,
  decoyServed: 0,
  bridgeOk: 0,
  bridgeRejects: 0,
  sessionCreateOk: 0,
  sessionCreateRejects: 0,
  wsLanesOpened: 0,
  wsMuxOpened: 0,
  wsRejects: 0,
  httpsSessions: 0,
  sessions: 0,
  sessionsActive: 0,
  streams: 0,
  streamsHeaderOk: 0,
  streamsHeaderFail: 0,
  dcAttempts: 0,
  dcOk: 0,
  dcOk443: 0,
  dcOk80: 0,
  dcOk5222: 0,
  dcOkIpv6: 0,
  dcFails: 0,
  dcTimeouts: 0,
  bytesUp: 0,
  bytesDown: 0,
  rateLimited: 0
};

export interface LogEntry {
  at: number;
  event: string;
  detail: string;
}

export const LOG: LogEntry[] = [];
const LOG_LIMIT = 100;

export function sanitizeDetail(detail: string, secrets: string[] = []): string {
  let out = String(detail || "").slice(0, 200);
  for (const s of secrets) {
    if (s && s.length >= 6) out = out.split(s).join("[REDACTED]");
  }
  return out.replace(/Bearer\s+[A-Za-z0-9_.-]+/gi, "Bearer [REDACTED]");
}

export function logEvent(event: string, detail = "", secrets: string[] = []): void {
  if (LOG.length >= LOG_LIMIT) LOG.shift();
  LOG.push({ at: Date.now(), event, detail: sanitizeDetail(detail, secrets) });
}

function cleanPath(raw: string | undefined, fallback: string): string {
  const v = (raw || "").trim();
  if (!v || !v.startsWith("/") || v.includes("?") || v.includes("..")) return fallback;
  return v;
}

function normalizeCarrier(raw: string | undefined): CarrierMode {
  const v = (raw || "").trim().toLowerCase();
  if (v === "websocket" || v === "ws") return "websocket";
  if (v === "https" || v === "http") return "https";
  return "websocket-lanes";
}

function normalizeSpeed(raw: string | undefined): SpeedPreset {
  const v = (raw || "").trim().toLowerCase();
  if (v === "fast" || v === "low-upload") return v;
  return "balanced";
}

function normalizeDc(raw: string | undefined): DcPreset {
  return (raw || "").trim().toLowerCase() === "tolerant" ? "tolerant" : "normal";
}

let cachedSettings: PanelSettings | null = null;
let cachedUsers: UserEntry[] = [];
let kvCachedAt = 0;

export async function loadKvState(
  env: Env,
  forceRefresh = false
): Promise<{ settings: PanelSettings | null; users: UserEntry[] }> {
  if (!env.SETTINGS_KV) return { settings: null, users: [] };
  const now = Date.now();
  if (!forceRefresh && kvCachedAt > 0 && now - kvCachedAt < KV_TTL_MS) {
    return { settings: cachedSettings, users: cachedUsers };
  }
  try {
    const [rawSettings, rawUsers] = await Promise.all([
      env.SETTINGS_KV.get(KV_SETTINGS_KEY, "json") as Promise<Partial<PanelSettings> | null>,
      env.SETTINGS_KV.get(KV_USERS_KEY, "json") as Promise<UserEntry[] | null>
    ]);
    cachedSettings = rawSettings
      ? {
          carrier: normalizeCarrier(rawSettings.carrier),
          wsAutoFallback: rawSettings.wsAutoFallback !== false,
          speedProfile: normalizeSpeed(rawSettings.speedProfile),
          dcProfile: normalizeDc(rawSettings.dcProfile)
        }
      : null;
    cachedUsers = Array.isArray(rawUsers)
      ? rawUsers.filter(
          (u) =>
            u &&
            typeof u.slot === "number" &&
            u.slot >= 1 &&
            u.slot <= 65535 &&
            typeof u.secretHex === "string" &&
            /^[0-9a-f]{32}$/.test(u.secretHex)
        )
      : [];
    kvCachedAt = now;
  } catch {
    // Keep previous cached values on transient KV read error
  }
  return { settings: cachedSettings, users: cachedUsers };
}

export function invalidateKvCache(): void {
  kvCachedAt = 0;
}

const te = new TextEncoder();

export async function buildRuntimeConfig(env: Env, forceRefresh = false): Promise<RuntimeConfig> {
  const adminKey = (env.ADMIN_KEY || "").trim();
  const { settings: kvSettings, users } = await loadKvState(env, forceRefresh);

  let secretBytes = parseSecret(env.SECRET);
  if (!secretBytes) {
    const digest = await sha256(te.encode(`telegate-master-secret-v1\n${adminKey}`));
    secretBytes = digest.subarray(0, 16);
  }
  const secretHex = bytesToHex(secretBytes);

  const tokenRaw = await sha256(te.encode(`telegate-token-key-v1\n${secretHex}\n${adminKey}`));
  const tokenKey = await importHmac(tokenRaw, ["sign", "verify"]);
  // Telegram WEB Proxy clients sign ?bridge= with either the raw 16-byte secret
  // OR the 17-byte dd-prefixed secret (when link uses secret=dd<32hex>).
  const makeBridgeKeys = async (raw16: Uint8Array): Promise<CryptoKey[]> => [
    await importHmac(raw16, ["verify"]),
    await importHmac(concat(Uint8Array.of(0xdd), raw16), ["verify"])
  ];
  const masterBridgeKeys = await makeBridgeKeys(secretBytes);

  const profileSecrets: RuntimeConfig["profileSecrets"] = {};
  for (const prof of OPERATOR_PROFILES) {
    const digest = await sha256(te.encode(`telegate-profile-secret-v1\n${secretHex}\n${prof.id}`));
    const bytes = digest.subarray(0, 16);
    profileSecrets[prof.id] = {
      bytes,
      hex: bytesToHex(bytes),
      keys: await makeBridgeKeys(bytes)
    };
  }

  const userKeys: RuntimeConfig["userKeys"] = new Map();
  for (const entry of users) {
    if (entry.revoked) continue;
    const bytes = hexToBytes(entry.secretHex);
    userKeys.set(entry.slot, {
      bytes,
      keys: await makeBridgeKeys(bytes),
      entry
    });
  }

  const hasDo = Boolean(env.PROXY_DO);
  const requestedCarrier = kvSettings?.carrier ?? normalizeCarrier(env.CARRIER);
  const carrier: CarrierMode =
    requestedCarrier === "https" && !hasDo ? "websocket-lanes" : requestedCarrier;
  const wsAutoFallback =
    kvSettings !== null
      ? kvSettings.wsAutoFallback
      : (env.WS_AUTO_FALLBACK || "true").toLowerCase() !== "false";
  const speedProfile = kvSettings?.speedProfile ?? normalizeSpeed(env.SPEED_PROFILE as string | undefined);
  const dcProfile = kvSettings?.dcProfile ?? normalizeDc(env.DC_PROFILE as string | undefined);
  const sp = SPEED_PRESETS[speedProfile];
  const dp = DC_PRESETS[dcProfile];

  const extraHosts = (env.EXTRA_HOSTS || "")
    .split(",")
    .map((h) => h.trim().toLowerCase())
    .filter(Boolean);
  const allowedHosts = (env.HOSTNAME || "*")
    .split(",")
    .map((h) => h.trim().toLowerCase())
    .filter(Boolean);

  return {
    adminKey,
    secretBytes,
    secretHex,
    tokenKey,
    masterBridgeKeys,
    profileSecrets,
    users,
    userKeys,
    extraHosts,
    allowedHosts,
    decoyUrl: (env.DECOY_URL || "").trim(),
    debug: env.DEBUG === "true" || env.DEBUG === "1",
    hasKv: Boolean(env.SETTINGS_KV),
    hasDo,
    carrier,
    requestedCarrier,
    wsAutoFallback,
    speedProfile,
    dcProfile,
    sessionPath: cleanPath(env.SESSION_PATH, "/api/v1/session"),
    wsPath: cleanPath(env.WS_PATH, "/api/v1/ws"),
    upPath: cleanPath(env.UP_PATH, "/api/v1/up"),
    downPath: cleanPath(env.DOWN_PATH, "/api/v1/down"),
    dcPorts: [443, 80, 5222],
    dcConnectTimeoutMs: dp.dcConnectTimeoutMs,
    dcTotalTimeoutMs: dp.dcTotalTimeoutMs,
    dcStaggerMs: dp.dcStaggerMs,
    dcMaxAttempts: 4,
    dcMaxConcurrentDials: 4,
    dcWriteTimeoutMs: dp.dcWriteTimeoutMs,
    wsBatchBytes: sp.wsBatchBytes,
    wsBufferHighWater: sp.wsBufferHighWater,
    laneBatchBytes: sp.laneBatchBytes,
    laneBufferHighWater: sp.laneBufferHighWater,
    httpsUpBatch: sp.httpsUpBatch,
    httpsDownBatch: sp.httpsDownBatch,
    wsInitRetries: sp.wsInitRetries,
    laneOpenTimeoutMs: sp.laneOpenTimeoutMs,
    idleTimeoutMs: sp.idleTimeoutMs,
    bootstrapTtl: 3600,
    sessionTtl: 86400,
    maxStreams: 6,
    maxQueued: 16 * 1024 * 1024,
    streamWindow: 4 * 1024 * 1024,
    windowCoalesceThreshold: 262144, // Coalesce WINDOW grants up to 256 KiB
    dataChunk: 65536,
    httpsPollTimeoutMs: 25000,
    httpsIdleTimeoutMs: 90000,
    httpsDownDataCap: 4 * 1024 * 1024
  };
}

export function resolveProfileConfig(cfg: RuntimeConfig, mode: number): RuntimeConfig {
  const prof = OPERATOR_PROFILES.find((p) => p.mode === mode);
  if (!prof) return cfg;
  const sp = SPEED_PRESETS[prof.speedProfile];
  const dp = DC_PRESETS[prof.dcProfile];
  const carrier: CarrierMode =
    prof.carrier === "https" && !cfg.hasDo ? "websocket" : prof.carrier;
  return {
    ...cfg,
    carrier,
    speedProfile: prof.speedProfile,
    dcProfile: prof.dcProfile,
    wsBatchBytes: sp.wsBatchBytes,
    wsBufferHighWater: sp.wsBufferHighWater,
    laneBatchBytes: sp.laneBatchBytes,
    laneBufferHighWater: sp.laneBufferHighWater,
    httpsUpBatch: sp.httpsUpBatch,
    httpsDownBatch: sp.httpsDownBatch,
    wsInitRetries: sp.wsInitRetries,
    laneOpenTimeoutMs: sp.laneOpenTimeoutMs,
    idleTimeoutMs: sp.idleTimeoutMs,
    dcConnectTimeoutMs: dp.dcConnectTimeoutMs,
    dcTotalTimeoutMs: dp.dcTotalTimeoutMs,
    dcStaggerMs: dp.dcStaggerMs,
    dcWriteTimeoutMs: dp.dcWriteTimeoutMs
  };
}
