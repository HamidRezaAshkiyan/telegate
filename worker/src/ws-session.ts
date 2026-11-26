import { RuntimeConfig, STATS, WS_SUBREQ_SOFT_LIMIT, logEvent } from "./config";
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

const REQUEST_LIMIT = 16 * 1024 * 1024;

export class WsSession implements StreamSession {
  readonly laneId: number;
  readonly cfg: RuntimeConfig;
  readonly secret: Uint8Array;
  private readonly ws: WebSocket;

  laneUsed = false;
  streams = new Map<number, Stream>();
  closed = false;
  queued = 0;
  streamCount = 0;

  private tombstones = new Set<number>();
  private tombstoneOrder: number[] = [];
  private chain: Promise<void> = Promise.resolve();
  private lastPong = Date.now();
  private lastActivity = Date.now();
  private activeDials = 0;
  private dialWaiters: Array<{ done: boolean; wake: (ok: boolean) => void }> = [];
  private subrequestsUsed = 0;
  private budgetExhausted = false;
  private keepAliveTimer: ReturnType<typeof setInterval> | null = null;

  constructor(ws: WebSocket, cfg: RuntimeConfig, secret: Uint8Array, laneId = 0) {
    this.ws = ws;
    this.cfg = cfg;
    this.secret = secret;
    this.laneId = laneId;

    STATS.sessions++;
    STATS.sessionsActive++;
    if (laneId > 0) STATS.wsLanesOpened++;
    else STATS.wsMuxOpened++;
    logEvent("session_open", `lane=${laneId} carrier=${cfg.carrier}`);

    this.keepAliveTimer =
      laneId > 0
        ? setInterval(() => {
            if (this.closed || this.ws.readyState !== 1) {
              if (this.keepAliveTimer) clearInterval(this.keepAliveTimer);
              return;
            }
            if (Date.now() - this.lastActivity > 120000) {
              this.shutdown("lane idle watchdog");
            }
          }, 30000)
        : setInterval(() => {
            if (this.closed || this.ws.readyState !== 1) {
              if (this.keepAliveTimer) clearInterval(this.keepAliveTimer);
              return;
            }
            if (Date.now() - Math.max(this.lastPong, this.lastActivity) > 90000) {
              this.shutdown("pong watchdog");
              return;
            }
            try {
              const ping = new Uint8Array(4);
              new DataView(ping.buffer).setUint32(0, Math.floor(Date.now() / 1000), false);
              this.sendFrame(encodeFrame(FRAME_PING, 0, ping), true);
            } catch {}
          }, 25000);
  }

  tryReserveSubrequest(): boolean {
    if (this.subrequestsUsed >= WS_SUBREQ_SOFT_LIMIT) {
      if (!this.laneId) {
        this.budgetExhausted = true;
        logEvent("subreq_budget", "mux rotating ws");
      }
      return false;
    }
    this.subrequestsUsed++;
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

  sendFrame(bytes: Uint8Array, _isControl: boolean): void {
    if (this.closed) return;
    try {
      this.ws.send(bytes);
      this.lastActivity = Date.now();
      STATS.bytesDown += bytes.length;
    } catch {
      this.dispose();
    }
  }

  onStreamClosed(id: number): void {
    if (this.closed) return;
    if (this.laneId > 0 && id === this.laneId) {
      this.dispose();
      try {
        if (this.ws.readyState === 1) this.ws.close(1000, "done");
      } catch {}
      return;
    }
    if (this.laneId === 0 && this.budgetExhausted && this.streams.size === 0) {
      this.dispose();
      try {
        if (this.ws.readyState === 1) this.ws.close(1012, "rotate");
      } catch {}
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

  enqueue(data: unknown): void {
    this.chain = this.chain.then(() => this.handle(data)).catch(() => this.shutdown("handle error"));
  }

  private async handle(data: unknown): Promise<void> {
    if (this.closed) return;
    if (!(data instanceof ArrayBuffer)) {
      this.shutdown("non-binary frame");
      return;
    }
    const bytes = new Uint8Array(data);
    if (bytes.length === 0 || bytes.length > REQUEST_LIMIT) {
      this.shutdown("invalid frame batch size");
      return;
    }
    this.lastActivity = Date.now();
    STATS.bytesUp += bytes.length;

    const frames = parseFrameBatch(bytes);
    if (!frames) {
      this.shutdown("malformed frame batch");
      return;
    }

    for (const f of frames) {
      if (this.laneId > 0 && f.id !== this.laneId && !(f.id === 0 && (f.type === FRAME_PING || f.type === FRAME_PONG))) {
        this.shutdown("lane id mismatch");
        return;
      }

      switch (f.type) {
        case FRAME_OPEN: {
          if (f.id === 0 || f.payload.length !== 0) {
            this.shutdown("bad OPEN");
            return;
          }
          if (this.laneId > 0) {
            if (this.laneUsed) {
              this.shutdown("lane reused");
              return;
            }
            this.laneUsed = true;
            this.streams.set(f.id, new Stream(this, f.id));
            break;
          }
          if (this.budgetExhausted) {
            this.sendFrame(encodeFrame(FRAME_CLOSE, f.id, EMPTY), true);
            if (this.streams.size === 0) {
              this.dispose();
              try {
                if (this.ws.readyState === 1) this.ws.close(1012, "rotate");
              } catch {}
              return;
            }
            break;
          }
          if (this.streams.has(f.id) || this.tombstones.has(f.id) || this.streams.size >= this.cfg.maxStreams) {
            this.sendFrame(encodeFrame(FRAME_CLOSE, f.id, EMPTY), true);
            break;
          }
          this.streams.set(f.id, new Stream(this, f.id));
          break;
        }
        case FRAME_DATA: {
          if (f.id === 0 || f.payload.length === 0) {
            this.shutdown("bad DATA");
            return;
          }
          const stream = this.streams.get(f.id);
          if (stream) stream.feed(f.payload);
          else if (!this.tombstones.has(f.id)) {
            this.sendFrame(encodeFrame(FRAME_CLOSE, f.id, EMPTY), true);
          }
          break;
        }
        case FRAME_CLOSE: {
          if (f.id === 0 || f.payload.length !== 0) {
            this.shutdown("bad CLOSE");
            return;
          }
          this.streams.get(f.id)?.kill(false);
          break;
        }
        case FRAME_WINDOW: {
          if (f.id === 0 || f.payload.length !== 4) {
            this.shutdown("bad WINDOW");
            return;
          }
          const credit = new DataView(f.payload.buffer, f.payload.byteOffset, 4).getUint32(0, false);
          this.streams.get(f.id)?.addCredit(credit);
          break;
        }
        case FRAME_PING: {
          if (f.id !== 0 || f.payload.length > 64) {
            this.shutdown("bad PING");
            return;
          }
          this.sendFrame(encodeFrame(FRAME_PONG, 0, f.payload), true);
          break;
        }
        case FRAME_PONG: {
          if (f.id !== 0) {
            this.shutdown("bad PONG");
            return;
          }
          this.lastPong = Date.now();
          break;
        }
        default:
          this.shutdown("unknown frame type");
          return;
      }
    }
  }

  shutdown(reason = ""): void {
    if (this.closed) return;
    if (reason) logEvent("session_close", reason);
    this.dispose();
    try {
      if (this.ws.readyState === 1) this.ws.close(1000, "closed");
    } catch {}
  }

  dispose(): void {
    if (this.closed) return;
    this.closed = true;
    STATS.sessionsActive = Math.max(0, STATS.sessionsActive - 1);
    if (this.keepAliveTimer) {
      clearInterval(this.keepAliveTimer);
      this.keepAliveTimer = null;
    }
    for (const w of this.dialWaiters.splice(0)) w.wake(false);
    for (const s of Array.from(this.streams.values())) s.kill(false);
    this.streams.clear();
  }
}
