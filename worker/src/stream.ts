import { RuntimeConfig, STATS, logEvent } from "./config";
import { concat, ctrAt, importAes, reverse, sha256 } from "./crypto";
import { dialTelegramDc } from "./dc-dialer";
import {
  EMPTY,
  FRAME_CLOSE,
  FRAME_DATA,
  RingQueue,
  encodeFrame,
  encodeWindowFrame,
  safeDcHeaderPrefix,
  tagKind
} from "./protocol";

export interface StreamSession {
  readonly cfg: RuntimeConfig;
  readonly secret: Uint8Array;
  readonly closed: boolean;
  queued: number;
  streamCount: number;
  streams: Map<number, Stream>;
  sendFrame(bytes: Uint8Array, isControl: boolean): void;
  remember(id: number): void;
  onStreamClosed(id: number): void;
  tryReserveSubrequest(): boolean;
  acquireDialSlot(stream: Stream): Promise<boolean>;
  releaseDialSlot(): void;
  waitDownlinkReady?(stream: Stream): Promise<void>;
  trackBackground?(promise: Promise<unknown>): void;
}

export class Stream {
  readonly session: StreamSession;
  readonly id: number;

  private phase: "header" | "ready" = "header";
  private header = new Uint8Array(64);
  private headerLength = 0;
  dead = false;

  private socket: Socket | null = null;
  private writer: WritableStreamDefaultWriter<Uint8Array> | null = null;
  private reader: ReadableStreamDefaultReader<Uint8Array> | null = null;
  private writeTimer: ReturnType<typeof setTimeout> | null = null;

  private inQueue = new RingQueue<Uint8Array>();
  private inRunning = false;
  private queuedLocal = 0;
  private recvOutstanding = 0;
  private pendingGrant = 0;
  private grantScheduled = false;

  private sendCredit: number;
  private creditResolve: (() => void) | null = null;

  private clientReadKey: CryptoKey | null = null;
  private clientReadIv: Uint8Array | null = null;
  private dcWriteKey: CryptoKey | null = null;
  private dcWriteIv: Uint8Array | null = null;
  private clientReadPos = 64;
  private dcWritePos = 64;
  // Reusable 16-byte AES-CTR counter buffer to avoid per-chunk allocations
  private readonly counterBuf = new Uint8Array(16);

  dialWaitCancel: (() => void) | null = null;
  downlinkWaitCancel: (() => void) | null = null;

  constructor(session: StreamSession, id: number) {
    this.session = session;
    this.id = id;
    this.sendCredit = session.cfg.streamWindow;
    STATS.streams++;
    session.streamCount++;
  }

  feed(payload: Uint8Array): void {
    if (this.dead || payload.length === 0) return;
    this.recvOutstanding += payload.length;
    if (this.recvOutstanding > this.session.cfg.streamWindow + 65536) {
      this.kill(true);
      return;
    }
    // Copy only the subarray slice so the parent WS frame ArrayBuffer can be GC'd
    const copy = payload.slice();
    this.inQueue.push(copy);
    this.queuedLocal += copy.length;
    this.session.queued += copy.length;
    if (this.session.queued > this.session.cfg.maxQueued) {
      this.kill(true);
      return;
    }
    void this.runIn();
  }

  private dequeueReadyBatch(): Uint8Array | null {
    const first = this.inQueue.shift();
    if (!first) return null;
    const maxBatch = this.session.cfg.dataChunk || 65536;
    if (this.inQueue.length === 0 || first.length >= maxBatch) {
      this.queuedLocal -= first.length;
      this.session.queued -= first.length;
      return first;
    }
    const parts: Uint8Array[] = [first];
    let total = first.length;
    while (this.inQueue.length > 0) {
      const next = this.inQueue.peek();
      if (!next || total + next.length > maxBatch) break;
      this.inQueue.shift();
      parts.push(next);
      total += next.length;
    }
    this.queuedLocal -= total;
    this.session.queued -= total;
    const merged = new Uint8Array(total);
    let offset = 0;
    for (const part of parts) {
      merged.set(part, offset);
      offset += part.length;
    }
    return merged;
  }

  private async runIn(): Promise<void> {
    if (this.inRunning || this.dead) return;
    this.inRunning = true;
    try {
      while (!this.dead && this.inQueue.length > 0) {
        if (this.phase === "header") {
          let payload = this.inQueue.peek()!;
          const need = 64 - this.headerLength;
          const take = Math.min(need, payload.length);
          this.header.set(payload.subarray(0, take), this.headerLength);
          this.headerLength += take;
          payload = payload.subarray(take);
          this.queuedLocal -= take;
          this.session.queued -= take;
          if (payload.length > 0) this.inQueue.replaceHead(payload);
          else this.inQueue.shift();
          if (this.headerLength === 64) {
            await this.init();
            this.queueGrant(64, true);
          }
          continue;
        }
        const batch = this.dequeueReadyBatch();
        if (batch) await this.writeToDc(batch);
      }
      // Flush any coalesced WINDOW grant once queue drains
      if (!this.dead && this.pendingGrant > 0) {
        this.flushGrant();
      }
    } catch {
      this.kill(true);
    } finally {
      this.inRunning = false;
      if (!this.dead && this.inQueue.length > 0) void this.runIn();
    }
  }

  private async writeWithTimeout(bytes: Uint8Array): Promise<void> {
    if (this.dead || !this.writer) throw new Error("stream dead");
    const timeoutMs = this.session.cfg.dcWriteTimeoutMs;
    let timer: ReturnType<typeof setTimeout> | null = null;
    try {
      const writePromise = this.writer.write(bytes);
      writePromise.catch(() => {});
      await Promise.race([
        writePromise,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error("dc write timeout")), timeoutMs);
          this.writeTimer = timer;
        })
      ]);
    } finally {
      if (timer) clearTimeout(timer);
      if (this.writeTimer === timer) this.writeTimer = null;
    }
  }

  private async init(): Promise<void> {
    const header = this.header;
    const readKey = await sha256(concat(header.subarray(8, 40), this.session.secret));
    const readIv = header.slice(40, 56);
    this.clientReadKey = await importAes(readKey);
    this.clientReadIv = readIv;

    const tail = await ctrAt(
      this.clientReadKey,
      readIv,
      56,
      header.subarray(56, 64),
      this.counterBuf
    );
    const tag = tail.subarray(0, 4);
    if (!tagKind(tag)) {
      STATS.streamsHeaderFail++;
      logEvent("header_fail", "bad protocol tag");
      throw new Error("bad tag");
    }
    const dcId = new DataView(tail.buffer, tail.byteOffset + 4, 2).getInt16(0, true);
    STATS.streamsHeaderOk++;

    // Fast Mode: align DC->client AES-CTR keystream with what the client expects
    // so downlink bytes pass through with zero encryption CPU cost.
    const reversed = reverse(header.subarray(8, 56));
    const writeKey = await sha256(concat(reversed.subarray(0, 32), this.session.secret));
    const clientWriteIv = reversed.slice(32, 48);
    const dcKeyMaterial = reverse(concat(writeKey, clientWriteIv));
    this.dcWriteKey = await importAes(dcKeyMaterial.subarray(0, 32));
    this.dcWriteIv = dcKeyMaterial.slice(32, 48);
    if (this.dead) return;

    this.clientReadPos = 64;
    this.dcWritePos = 64;

    const socket = await dialTelegramDc(dcId, this.session.cfg, {
      isDead: () => this.dead,
      tryReserveSubrequest: () => this.session.tryReserveSubrequest(),
      acquireDialSlot: () => this.session.acquireDialSlot(this),
      releaseDialSlot: () => this.session.releaseDialSlot()
    });

    this.socket = socket;
    if (this.dead) {
      try {
        await socket.close();
      } catch {}
      return;
    }

    this.writer = socket.writable.getWriter();
    this.reader = socket.readable.getReader();

    const dcHeader = new Uint8Array(64);
    let safe = false;
    for (let i = 0; i < 16 && !safe; i++) {
      crypto.getRandomValues(dcHeader.subarray(0, 8));
      safe = safeDcHeaderPrefix(dcHeader);
    }
    if (!safe) dcHeader.set([0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0], 0);
    dcHeader.set(dcKeyMaterial, 8);
    dcHeader.set(tag, 56);
    const dcView = new DataView(dcHeader.buffer);
    dcView.setInt16(60, dcId, true);
    dcView.setUint16(62, 0, true);

    const encTail = await ctrAt(
      this.dcWriteKey,
      this.dcWriteIv,
      56,
      dcHeader.subarray(56, 64),
      this.counterBuf
    );
    dcHeader.set(encTail, 56);

    await this.writeWithTimeout(dcHeader);
    if (this.dead) return;

    this.phase = "ready";
    const pumpPromise = this.pump().catch(() => this.kill(true));
    if (this.session.trackBackground) this.session.trackBackground(pumpPromise);
  }

  private async writeToDc(payload: Uint8Array): Promise<void> {
    if (this.dead || !this.clientReadKey || !this.clientReadIv || !this.dcWriteKey || !this.dcWriteIv) {
      return;
    }
    const plain = await ctrAt(
      this.clientReadKey,
      this.clientReadIv,
      this.clientReadPos,
      payload,
      this.counterBuf
    );
    this.clientReadPos += payload.length;
    if (this.dead) return;

    const encrypted = await ctrAt(
      this.dcWriteKey,
      this.dcWriteIv,
      this.dcWritePos,
      plain,
      this.counterBuf
    );
    this.dcWritePos += payload.length;

    await this.writeWithTimeout(encrypted);
    this.queueGrant(payload.length, false);
  }

  private async pump(): Promise<void> {
    const reader = this.reader;
    if (!reader) return;
    try {
      while (!this.dead) {
        if (this.sendCredit <= 0) {
          await this.waitCredit();
          continue;
        }
        if (this.session.waitDownlinkReady) {
          await this.session.waitDownlinkReady(this);
          if (this.dead) break;
        }
        const { done, value } = await reader.read();
        if (done) break;
        if (!value || value.length === 0) continue;

        let offset = 0;
        while (offset < value.length && !this.dead) {
          if (this.sendCredit <= 0) {
            await this.waitCredit();
            continue;
          }
          if (this.session.waitDownlinkReady) {
            await this.session.waitDownlinkReady(this);
            if (this.dead) break;
          }
          const size = Math.min(value.length - offset, this.sendCredit, this.session.cfg.dataChunk);
          if (size <= 0) continue;
          const chunk = value.subarray(offset, offset + size);
          this.sendCredit -= size;
          this.session.sendFrame(encodeFrame(FRAME_DATA, this.id, chunk), false);
          offset += size;
        }
      }
    } catch {
      // Closed or reset by DC
    }
    this.kill(true);
  }

  private waitCredit(): Promise<void> {
    if (this.dead || this.sendCredit > 0) return Promise.resolve();
    return new Promise((resolve) => {
      this.creditResolve = resolve;
    });
  }

  addCredit(amount: number): void {
    if (this.dead) return;
    this.sendCredit = Math.min(0xffffffff, this.sendCredit + amount);
    if (this.creditResolve) {
      const fn = this.creditResolve;
      this.creditResolve = null;
      fn();
    }
  }

  /**
   * Coalesces WINDOW credit frames so we don't spam a 12-byte WS frame on every
   * single writeToDc(). Flushes immediately once accumulated >= threshold (256 KiB)
   * or on microtask when the uplink queue finishes draining.
   */
  private queueGrant(amount: number, immediate: boolean): void {
    if (this.dead || amount <= 0) return;
    this.recvOutstanding = Math.max(0, this.recvOutstanding - amount);
    this.pendingGrant += amount;
    if (immediate || this.pendingGrant >= this.session.cfg.windowCoalesceThreshold) {
      this.flushGrant();
    } else if (!this.grantScheduled) {
      this.grantScheduled = true;
      queueMicrotask(() => {
        this.grantScheduled = false;
        if (!this.dead && this.pendingGrant > 0 && this.inQueue.length === 0) {
          this.flushGrant();
        }
      });
    }
  }

  private flushGrant(): void {
    if (this.dead || this.pendingGrant <= 0) return;
    const amt = this.pendingGrant;
    this.pendingGrant = 0;
    this.session.sendFrame(encodeWindowFrame(this.id, amt), true);
  }

  kill(notify: boolean): void {
    if (this.dead) return;
    this.dead = true;
    if (this.writeTimer) {
      clearTimeout(this.writeTimer);
      this.writeTimer = null;
    }
    if (this.dialWaitCancel) {
      const fn = this.dialWaitCancel;
      this.dialWaitCancel = null;
      try {
        fn();
      } catch {}
    }
    if (this.downlinkWaitCancel) {
      const fn = this.downlinkWaitCancel;
      this.downlinkWaitCancel = null;
      try {
        fn();
      } catch {}
    }
    this.session.streams.delete(this.id);
    this.session.remember(this.id);
    this.session.queued = Math.max(0, this.session.queued - this.queuedLocal);
    this.queuedLocal = 0;
    this.inQueue.clear();
    if (this.creditResolve) {
      const fn = this.creditResolve;
      this.creditResolve = null;
      fn();
    }
    if (this.writer) {
      try {
        this.writer.releaseLock();
      } catch {}
      this.writer = null;
    }
    if (this.reader) {
      try {
        this.reader.cancel().catch(() => {});
        this.reader.releaseLock();
      } catch {}
      this.reader = null;
    }
    if (this.socket) {
      try {
        this.socket.close().catch(() => {});
      } catch {}
      this.socket = null;
    }
    if (notify && !this.session.closed) {
      this.session.sendFrame(encodeFrame(FRAME_CLOSE, this.id, EMPTY), true);
    }
    this.session.onStreamClosed(this.id);
  }
}
