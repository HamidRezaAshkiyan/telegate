import { connect } from "cloudflare:sockets";
import { RuntimeConfig, STATS, TELEGRAM_DCS, logEvent } from "./config";

const DC_COOLDOWN = new Map<string, number>();
const DC_COOLDOWN_TTL_MS = 30000;
const DC_COOLDOWN_LIMIT = 64;

export interface DcEndpoint {
  ip: string;
  port: number;
  isIpv6: boolean;
}

export function markDcCooldown(ip: string, port: number, now = Date.now()): void {
  if (DC_COOLDOWN.size >= DC_COOLDOWN_LIMIT) {
    const first = DC_COOLDOWN.keys().next().value;
    if (first !== undefined) DC_COOLDOWN.delete(first);
  }
  DC_COOLDOWN.set(`${ip}:${port}`, now + DC_COOLDOWN_TTL_MS);
}

export function clearDcCooldown(ip: string, port: number): void {
  DC_COOLDOWN.delete(`${ip}:${port}`);
}

export function isDcCooledDown(ip: string, port: number, now = Date.now()): boolean {
  const until = DC_COOLDOWN.get(`${ip}:${port}`);
  if (!until) return false;
  if (until <= now) {
    DC_COOLDOWN.delete(`${ip}:${port}`);
    return false;
  }
  return true;
}

/**
 * Builds a port-diverse, IPv4+IPv6 failover plan for a Telegram DC.
 * Prioritizes fresh endpoints over cooled-down endpoints, and interleaves
 * IPv4/IPv6 + backup ports (443 -> 80 -> 5222) so a single blocked port
 * never exhausts all attempts.
 */
export function buildDcAttemptPlan(
  dcId: number,
  ports: number[],
  maxAttempts = 4,
  now = Date.now()
): DcEndpoint[] {
  const entry = TELEGRAM_DCS[Math.abs(dcId)];
  if (!entry) return [];

  const allIps: { ip: string; isIpv6: boolean }[] = [];
  const maxLen = Math.max(entry.ipv4.length, entry.ipv6.length);
  // Interleave IPv4 and IPv6 for Happy Eyeballs diversity
  for (let i = 0; i < maxLen; i++) {
    if (i < entry.ipv4.length) allIps.push({ ip: entry.ipv4[i], isIpv6: false });
    if (i < entry.ipv6.length) allIps.push({ ip: entry.ipv6[i], isIpv6: true });
  }

  const fresh: DcEndpoint[] = [];
  const cooled: DcEndpoint[] = [];

  for (let pIdx = 0; pIdx < ports.length; pIdx++) {
    const port = ports[pIdx];
    for (let iIdx = 0; iIdx < allIps.length; iIdx++) {
      const target = allIps[(iIdx + pIdx) % allIps.length];
      const ep: DcEndpoint = { ip: target.ip, port, isIpv6: target.isIpv6 };
      if (isDcCooledDown(ep.ip, ep.port, now)) cooled.push(ep);
      else fresh.push(ep);
    }
  }

  // Pick port-diverse top candidates: 1st port443, 2nd alt IP/IPv6 port443, 3rd port80, 4th port5222
  const ordered = [...fresh, ...cooled];
  const selected: DcEndpoint[] = [];
  const usedKeys = new Set<string>();

  const pushUnique = (ep: DcEndpoint | undefined) => {
    if (!ep) return;
    const k = `${ep.ip}:${ep.port}`;
    if (!usedKeys.has(k) && selected.length < maxAttempts) {
      usedKeys.add(k);
      selected.push(ep);
    }
  };

  // First pick one per port so every backup port is represented
  for (const port of ports) {
    pushUnique(ordered.find((e) => e.port === port && !usedKeys.has(`${e.ip}:${e.port}`)));
  }
  // Fill remaining slots with top fresh endpoints (e.g. IPv6 or secondary IP on 443)
  for (const ep of ordered) {
    if (selected.length >= maxAttempts) break;
    pushUnique(ep);
  }

  return selected;
}

export interface DialContext {
  isDead(): boolean;
  tryReserveSubrequest(): boolean;
  acquireDialSlot(): Promise<boolean>;
  releaseDialSlot(): void;
}

/**
 * Happy Eyeballs (RFC 8305-inspired) staggered parallel DC dialer.
 * Launches the primary candidate immediately; if it hasn't connected within
 * `dcStaggerMs` (e.g. 280ms), launches the next candidate in parallel and races them,
 * immediately closing the losing socket to prevent Cloudflare socket leaks.
 */
export async function dialTelegramDc(
  dcId: number,
  cfg: RuntimeConfig,
  ctx: DialContext
): Promise<Socket> {
  const plan = buildDcAttemptPlan(dcId, cfg.dcPorts, cfg.dcMaxAttempts);
  if (plan.length === 0) throw new Error(`unknown dc=${dcId}`);

  const totalDeadline = Date.now() + cfg.dcTotalTimeoutMs;
  let lastError: unknown = null;

  // Dial in staggered pairs (up to 2 in-flight per stream, respecting session dial semaphore <= 4)
  for (let i = 0; i < plan.length; i += 2) {
    if (ctx.isDead()) throw new Error("stream dead");
    const remaining = totalDeadline - Date.now();
    if (remaining < 350) throw lastError ?? new Error("dc connect budget exceeded");

    const pair = plan.slice(i, i + 2);
    try {
      const winner = await raceStaggeredPair(pair, cfg, ctx, remaining);
      return winner;
    } catch (err) {
      lastError = err;
    }
  }

  logEvent("dc_fail", `dc=${Math.abs(dcId)} attempts=${plan.length}`);
  throw lastError ?? new Error("failed to connect to DC");
}

async function raceStaggeredPair(
  pair: DcEndpoint[],
  cfg: RuntimeConfig,
  ctx: DialContext,
  remainingBudgetMs: number
): Promise<Socket> {
  const attemptTimeout = Math.min(cfg.dcConnectTimeoutMs, remainingBudgetMs);

  const dialOne = async (ep: DcEndpoint): Promise<{ socket: Socket; ep: DcEndpoint }> => {
    if (ctx.isDead()) throw new Error("aborted");
    if (!ctx.tryReserveSubrequest()) throw new Error("subrequest budget reached");

    const acquired = await ctx.acquireDialSlot();
    if (!acquired || ctx.isDead()) {
      if (acquired) ctx.releaseDialSlot();
      throw new Error("dial slot cancelled");
    }

    STATS.dcAttempts++;
    let candidate: Socket | null = null;
    let timer: ReturnType<typeof setTimeout> | null = null;
    try {
      const hostname = ep.isIpv6 ? `[${ep.ip}]` : ep.ip;
      candidate = connect({ hostname, port: ep.port }, { secureTransport: "off", allowHalfOpen: false });
      candidate.closed.catch(() => {});
      candidate.opened.catch(() => {});

      await Promise.race([
        candidate.opened,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("connect timeout")), attemptTimeout);
        })
      ]);

      if (ctx.isDead()) {
        try {
          candidate.close().catch(() => {});
        } catch {}
        throw new Error("stream dead");
      }

      clearDcCooldown(ep.ip, ep.port);
      STATS.dcOk++;
      if (ep.port === 443) STATS.dcOk443++;
      else if (ep.port === 80) STATS.dcOk80++;
      else if (ep.port === 5222) STATS.dcOk5222++;
      if (ep.isIpv6) STATS.dcOkIpv6++;

      return { socket: candidate, ep };
    } catch (err) {
      if (!ctx.isDead()) {
        STATS.dcFails++;
        if (err instanceof Error && /timeout/i.test(err.message)) STATS.dcTimeouts++;
        markDcCooldown(ep.ip, ep.port);
      }
      if (candidate) {
        try {
          candidate.close().catch(() => {});
        } catch {}
      }
      throw err;
    } finally {
      if (timer) clearTimeout(timer);
      ctx.releaseDialSlot();
    }
  };

  if (pair.length === 1) {
    const res = await dialOne(pair[0]);
    return res.socket;
  }

  // Happy Eyeballs stagger: start pair[0] now, start pair[1] after dcStaggerMs unless pair[0] already won
  let settled = false;
  let staggerTimer: ReturnType<typeof setTimeout> | null = null;

  const p1 = dialOne(pair[0]);
  const p2 = new Promise<{ socket: Socket; ep: DcEndpoint }>((resolve, reject) => {
    staggerTimer = setTimeout(() => {
      if (settled || ctx.isDead()) {
        reject(new Error("stagger cancelled"));
        return;
      }
      dialOne(pair[1]).then(resolve, reject);
    }, cfg.dcStaggerMs);
  });

  // Close whichever finishes second so we never leak a Cloudflare socket
  const wrap = (p: Promise<{ socket: Socket; ep: DcEndpoint }>) =>
    p.then((res) => {
      if (settled) {
        try {
          res.socket.close().catch(() => {});
        } catch {}
        throw new Error("lost race");
      }
      settled = true;
      if (staggerTimer) clearTimeout(staggerTimer);
      return res.socket;
    });

  return Promise.any([wrap(p1), wrap(p2)]);
}
