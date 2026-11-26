import { Env, RuntimeConfig, buildRuntimeConfig, resolveProfileConfig } from "./config";
import { TOKEN_KIND_SESSION, verifyToken } from "./crypto";
import {
  EMPTY,
  FRAME_CLOSE,
  FRAME_DATA,
  FRAME_OPEN,
  FRAME_PING,
  FRAME_PONG,
  FRAME_WINDOW,
  encodeFrame,
  parseFrameBatch
} from "./protocol";
import { Stream, StreamSession } from "./stream";

interface QueuedDown {
  bytes: Uint8Array;
  isControl: boolean;
}

/**
 * SQLite Durable Object supporting:
 * 1) True serialized HTTPS long-polling (`CARRIER=https`) for networks that block WebSockets.
 * 2) Idle alarm cleanup so abandoned sessions release sockets & stop billing GB-s.
 */
export class ProxySessionDO implements DurableObject {
  private readonly state: DurableObjectState;
  private readonly env: Env;
  private session: HttpSession | null = null;

  constructor(state: DurableObjectState, env: Env) {
    this.state = state;
    this.env = env;
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const auth = request.headers.get("authorization") || "";
    if (!auth.startsWith("Bearer ")) return new Response(null, { status: 404 });
    const token = auth.substring(7);

    const cfg = await buildRuntimeConfig(this.env);
    const verified = await verifyToken(cfg.tokenKey, token, TOKEN_KIND_SESSION);
    if (!verified) return new Response(null, { status: 404 });

    if (request.method === "DELETE" && url.pathname === "/session") {
      this.session?.dispose();
      this.session = null;
      return new Response(null, { status: 204 });
    }

    if (request.method === "POST" && url.pathname === "/init") {
      const effective = resolveProfileConfig(cfg, verified.mode);
      const secret = this.resolveSecret(cfg, verified.mode, verified.userSlot);
      if (!secret) return new Response(null, { status: 404 });
      this.session?.dispose();
      this.session = new HttpSession(effective, secret, this.state);
      await this.state.storage.setAlarm(Date.now() + effective.httpsIdleTimeoutMs);
      return new Response(null, { status: 204 });
    }

    if (!this.session || this.session.closed) {
      return new Response(null, { status: 404 });
    }

    await this.state.storage.setAlarm(Date.now() + this.session.cfg.httpsIdleTimeoutMs);

    if (request.method === "POST" && url.pathname === "/up") {
      return this.session.handleUp(request);
    }
    if (request.method === "GET" && url.pathname === "/down") {
      return this.session.handleDown(request);
    }
    return new Response(null, { status: 404 });
  }

  async alarm(): Promise<void> {
    if (!this.session) return;
    if (Date.now() - this.session.lastActivity >= this.session.cfg.httpsIdleTimeoutMs) {
      this.session.dispose();
      this.session = null;
    } else {
      await this.state.storage.setAlarm(Date.now() + this.session.cfg.httpsIdleTimeoutMs);
    }
  }

  private resolveSecret(cfg: RuntimeConfig, mode: number, userSlot: number): Uint8Array | null {
    if (userSlot > 0) {
      return cfg.userKeys.get(userSlot)?.bytes ?? null;
    }
    for (const prof of Object.values(cfg.profileSecrets)) {
      void prof;
    }
    const idx = mode - 20;
    const keys = Object.keys(cfg.profileSecrets);
    if (idx >= 0 && idx < keys.length) {
      return cfg.profileSecrets[keys[idx]].bytes;
    }
    return cfg.secretBytes;
  }
}

class HttpSession implements StreamSession {
  readonly cfg: RuntimeConfig;
  readonly secret: Uint8Array;
  private readonly state: DurableObjectState;

  closed = false;
  queued = 0;
  streamCount = 0;
  streams = new Map<number, Stream>();
  lastActivity = Date.now();

  private tombstones = new Set<number>();
  private tombstoneOrder: number[] = [];
  private activeDials = 0;
  private dialWaiters: Array<{ done: boolean; wake: (ok: boolean) => void }> = [];

  private nextUpSeq = 1;
  private downCursor = 0;
  private downQueue: QueuedDown[] = [];
  private downDataBytes = 0;
  private lastBatchCursor = 0;
  private lastBatchBytes: Uint8Array | null = null;
  private pollWaiter: (() => void) | null = null;

  constructor(cfg: RuntimeConfig, secret: Uint8Array, state: DurableObjectState) {
    this.cfg = cfg;
    this.secret = secret;
    this.state = state;
  }

  tryReserveSubrequest(): boolean {
    return true;
  }

  acquireDialSlot(stream: Stream): Promise<boolean> {
    if (this.closed || stream.dead) return Promise.resolve(false);
    if (this.activeDials < this.cfg.dcMaxConcurrentDials) {
      this.activeDials++;
      return Promise.resolve(true);
    }
    return new Promise((resolve) => {
      const waiter = {
        done: false,
        wake: (ok: boolean) => {
          if (waiter.done) return;
          waiter.done = true;
          stream.dialWaitCancel = null;
          resolve(ok);
        }
      };
      stream.dialWaitCancel = () => {
        const idx = this.dialWaiters.indexOf(waiter);
        if (idx >= 0) this.dialWaiters.splice(idx, 1);
        waiter.wake(false);
      };
      this.dialWaiters.push(waiter);
    });
  }

  releaseDialSlot(): void {
    this.activeDials = Math.max(0, this.activeDials - 1);
    while (!this.closed && this.activeDials < this.cfg.dcMaxConcurrentDials && this.dialWaiters.length > 0) {
      const next = this.dialWaiters.shift();
      if (next && !next.done) {
        this.activeDials++;
        next.wake(true);
      }
    }
  }

  sendFrame(bytes: Uint8Array, isControl: boolean): void {
    if (this.closed) return;
    if (!isControl && this.downDataBytes + bytes.length > this.cfg.httpsDownDataCap) {
      return;
    }
    this.downQueue.push({ bytes, isControl });
    if (!isControl) this.downDataBytes += bytes.length;
    this.lastActivity = Date.now();
    if (this.pollWaiter) {
      const fn = this.pollWaiter;
      this.pollWaiter = null;
      fn();
    }
  }

  remember(id: number): void {
    if (this.tombstones.has(id)) return;
    if (this.tombstoneOrder.length >= 4096) {
      const old = this.tombstoneOrder.shift();
      if (old !== undefined) this.tombstones.delete(old);
    }
    this.tombstones.add(id);
    this.tombstoneOrder.push(id);
  }

  onStreamClosed(_id: number): void {}

  trackBackground(promise: Promise<unknown>): void {
    this.state.waitUntil(promise);
  }

  async handleUp(request: Request): Promise<Response> {
    this.lastActivity = Date.now();
    const seq = parseInt(request.headers.get("x-up-seq") || "0", 10);
    if (!Number.isFinite(seq) || seq <= 0) return new Response(null, { status: 400 });
    if (seq < this.nextUpSeq) {
      // Idempotent duplicate retry
      return new Response(null, { status: 204, headers: { "Cache-Control": "no-store" } });
    }
    if (seq > this.nextUpSeq) {
      return new Response(null, {
        status: 503,
        headers: { "Retry-After": "1", "Cache-Control": "no-store" }
      });
    }

    const body = new Uint8Array(await request.arrayBuffer());
    const frames = parseFrameBatch(body);
    if (!frames) return new Response(null, { status: 400 });

    this.nextUpSeq++;
    for (const f of frames) {
      switch (f.type) {
        case FRAME_OPEN:
          if (f.id > 0 && !this.streams.has(f.id) && this.streams.size < this.cfg.maxStreams) {
            this.streams.set(f.id, new Stream(this, f.id));
          } else {
            this.sendFrame(encodeFrame(FRAME_CLOSE, f.id, EMPTY), true);
          }
          break;
        case FRAME_DATA: {
          const s = this.streams.get(f.id);
          if (s) s.feed(f.payload);
          else if (!this.tombstones.has(f.id)) {
            this.sendFrame(encodeFrame(FRAME_CLOSE, f.id, EMPTY), true);
          }
          break;
        }
        case FRAME_CLOSE:
          this.streams.get(f.id)?.kill(false);
          break;
        case FRAME_WINDOW:
          if (f.payload.length === 4) {
            const credit = new DataView(f.payload.buffer, f.payload.byteOffset, 4).getUint32(0, false);
            this.streams.get(f.id)?.addCredit(credit);
          }
          break;
        case FRAME_PING:
          this.sendFrame(encodeFrame(FRAME_PONG, 0, f.payload), true);
          break;
      }
    }
    return new Response(null, { status: 204, headers: { "Cache-Control": "no-store" } });
  }

  async handleDown(request: Request): Promise<Response> {
    this.lastActivity = Date.now();
    const cursor = parseInt(request.headers.get("x-down-cursor") || "0", 10);

    // Replay last batch if client missed response on mobile drop
    if (cursor === this.lastBatchCursor && this.lastBatchBytes && this.downCursor > cursor) {
      return new Response(this.lastBatchBytes, {
        status: 200,
        headers: {
          "Content-Type": "application/octet-stream",
          "Cache-Control": "no-store",
          "X-Down-Cursor": String(this.downCursor)
        }
      });
    }

    if (this.downQueue.length === 0) {
      // Newest-poll-wins: wake any superseded poll
      if (this.pollWaiter) {
        const prev = this.pollWaiter;
        this.pollWaiter = null;
        prev();
      }
      await new Promise<void>((resolve) => {
        const timer = setTimeout(() => {
          if (this.pollWaiter === wake) this.pollWaiter = null;
          resolve();
        }, this.cfg.httpsPollTimeoutMs);
        const wake = () => {
          clearTimeout(timer);
          resolve();
        };
        this.pollWaiter = wake;
      });
    }

    if (this.downQueue.length === 0) {
      return new Response(null, {
        status: 204,
        headers: { "Cache-Control": "no-store", "X-Down-Cursor": String(this.downCursor) }
      });
    }

    const parts: Uint8Array[] = [];
    let total = 0;
    const cap = this.cfg.httpsDownBatch;
    while (this.downQueue.length > 0) {
      const next = this.downQueue[0];
      if (parts.length > 0 && total + next.bytes.length > cap) break;
      this.downQueue.shift();
      if (!next.isControl) this.downDataBytes = Math.max(0, this.downDataBytes - next.bytes.length);
      parts.push(next.bytes);
      total += next.bytes.length;
    }

    const merged = new Uint8Array(total);
    let off = 0;
    for (const p of parts) {
      merged.set(p, off);
      off += p.length;
    }

    this.lastBatchCursor = this.downCursor;
    this.downCursor++;
    this.lastBatchBytes = merged;

    return new Response(merged, {
      status: 200,
      headers: {
        "Content-Type": "application/octet-stream",
        "Cache-Control": "no-store",
        "X-Down-Cursor": String(this.downCursor)
      }
    });
  }

  dispose(): void {
    if (this.closed) return;
    this.closed = true;
    if (this.pollWaiter) {
      const fn = this.pollWaiter;
      this.pollWaiter = null;
      fn();
    }
    for (const w of this.dialWaiters.splice(0)) w.wake(false);
    for (const s of Array.from(this.streams.values())) s.kill(false);
    this.streams.clear();
  }
}
