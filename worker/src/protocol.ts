export const FRAME_OPEN = 0x01;
export const FRAME_DATA = 0x02;
export const FRAME_CLOSE = 0x03;
export const FRAME_WINDOW = 0x04;
export const FRAME_PING = 0x05;
export const FRAME_PONG = 0x06;

export const WELCOME = new Uint8Array([0x11, 0, 0, 0, 0, 0, 0, 0]);
export const EMPTY = new Uint8Array(0);
export const MAX_FRAME_SIZE = 1048576; // 1 MiB
export const MAX_BATCH_FRAMES = 4096;

/**
 * O(1) amortized FIFO queue replacing Array.shift() (which is O(n)) in hot paths.
 */
export class RingQueue<T> {
  private buf: (T | undefined)[] = [];
  private head = 0;

  get length(): number {
    return this.buf.length - this.head;
  }

  push(item: T): void {
    this.buf.push(item);
  }

  peek(): T | undefined {
    return this.head < this.buf.length ? this.buf[this.head] : undefined;
  }

  replaceHead(item: T): void {
    if (this.head < this.buf.length) {
      this.buf[this.head] = item;
    }
  }

  shift(): T | undefined {
    if (this.head >= this.buf.length) return undefined;
    const item = this.buf[this.head];
    this.buf[this.head] = undefined;
    this.head++;
    if (this.head >= 64 && this.head * 2 >= this.buf.length) {
      this.buf = this.buf.slice(this.head);
      this.head = 0;
    }
    return item;
  }

  clear(): void {
    this.buf.length = 0;
    this.head = 0;
  }
}

export function encodeFrame(type: number, id: number, payload: Uint8Array): Uint8Array {
  const out = new Uint8Array(8 + payload.length);
  out[0] = type & 0xff;
  out[1] = (id >>> 16) & 0xff;
  out[2] = (id >>> 8) & 0xff;
  out[3] = id & 0xff;
  new DataView(out.buffer).setUint32(4, payload.length, false);
  if (payload.length) out.set(payload, 8);
  return out;
}

export function encodeWindowFrame(id: number, amount: number): Uint8Array {
  const out = new Uint8Array(12);
  out[0] = FRAME_WINDOW;
  out[1] = (id >>> 16) & 0xff;
  out[2] = (id >>> 8) & 0xff;
  out[3] = id & 0xff;
  const view = new DataView(out.buffer);
  view.setUint32(4, 4, false);
  view.setUint32(8, amount >>> 0, false);
  return out;
}

export interface DecodedFrame {
  type: number;
  id: number;
  payload: Uint8Array;
}

export function parseFrameBatch(bytes: Uint8Array): DecodedFrame[] | null {
  if (bytes.length === 0) return null;
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const out: DecodedFrame[] = [];
  let offset = 0;
  while (offset < bytes.length) {
    if (bytes.length - offset < 8 || out.length >= MAX_BATCH_FRAMES) return null;
    const type = bytes[offset];
    const id = (bytes[offset + 1] << 16) | (bytes[offset + 2] << 8) | bytes[offset + 3];
    const size = view.getUint32(offset + 4, false);
    const end = offset + 8 + size;
    if (size > MAX_FRAME_SIZE || end > bytes.length) return null;
    out.push({ type, id, payload: bytes.subarray(offset + 8, end) });
    offset = end;
  }
  return out;
}

/**
 * Validates Telegram Obfuscated2 transport protocol tags:
 *   0xeeeeeeee = Intermediate
 *   0xdddddddd = Padded Intermediate
 *   0xefefefef = Abridged
 */
export function tagKind(tag: Uint8Array): "intermediate" | "padded" | "abridged" | null {
  if (tag.length !== 4) return null;
  if (tag[0] === 0xee && tag[1] === 0xee && tag[2] === 0xee && tag[3] === 0xee) return "intermediate";
  if (tag[0] === 0xdd && tag[1] === 0xdd && tag[2] === 0xdd && tag[3] === 0xdd) return "padded";
  if (tag[0] === 0xef && tag[1] === 0xef && tag[2] === 0xef && tag[3] === 0xef) return "abridged";
  return null;
}

/**
 * Telegram DCs reject Obfuscated2 headers whose first bytes collide with
 * HTTP verbs or legacy MTProto prefixes.
 */
export function safeDcHeaderPrefix(bytes: Uint8Array): boolean {
  if (bytes[0] === 0xef) return false;
  const first4 =
    ((bytes[0] << 24) | (bytes[1] << 16) | (bytes[2] << 8) | bytes[3]) >>> 0;
  if (
    first4 === 0x48454144 || // HEAD
    first4 === 0x504f5354 || // POST
    first4 === 0x47455420 || // GET
    first4 === 0x4f505449 || // OPTI
    first4 === 0x16030102 || // TLS ClientHello
    first4 === 0xdddddddd ||
    first4 === 0xeeeeeeee
  ) {
    return false;
  }
  const second4 =
    ((bytes[4] << 24) | (bytes[5] << 16) | (bytes[6] << 8) | bytes[7]) >>> 0;
  return second4 !== 0;
}
