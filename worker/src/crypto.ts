const te = new TextEncoder();
const TOKEN_DOMAIN = te.encode("telegate-token-v1\0");

export const TOKEN_KIND_BOOTSTRAP = 1;
export const TOKEN_KIND_SESSION = 2;
export const TOKEN_KIND_CSRF = 3;

export function concat(...parts: Uint8Array[]): Uint8Array {
  let total = 0;
  for (const p of parts) total += p.length;
  const out = new Uint8Array(total);
  let offset = 0;
  for (const p of parts) {
    out.set(p, offset);
    offset += p.length;
  }
  return out;
}

export function reverse(bytes: Uint8Array): Uint8Array {
  const out = new Uint8Array(bytes.length);
  for (let i = 0; i < bytes.length; i++) {
    out[i] = bytes[bytes.length - 1 - i];
  }
  return out;
}

export function hexToBytes(hex: string): Uint8Array {
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(hex.substring(i * 2, i * 2 + 2), 16);
  }
  return out;
}

export function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i].toString(16).padStart(2, "0");
  }
  return out;
}

export function b64uEncode(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

export function b64uDecodeStrict(value: string): Uint8Array | null {
  if (!value || !/^[A-Za-z0-9_-]+$/.test(value)) return null;
  const pad = value.length % 4;
  if (pad === 1) return null;
  const b64 = value.replace(/-/g, "+").replace(/_/g, "/") + (pad ? "=".repeat(4 - pad) : "");
  try {
    const bin = atob(b64);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
    return out;
  } catch {
    return null;
  }
}

export function safeEqual(a: string, b: string): boolean {
  const ab = te.encode(a);
  const bb = te.encode(b);
  if (ab.length !== bb.length) return false;
  let diff = 0;
  for (let i = 0; i < ab.length; i++) diff |= ab[i] ^ bb[i];
  return diff === 0;
}

export function bytesEqual(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a[i] ^ b[i];
  return diff === 0;
}

export async function sha256(bytes: Uint8Array): Promise<Uint8Array> {
  return new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
}

export function importHmac(raw: Uint8Array, usages: ("sign" | "verify")[]): Promise<CryptoKey> {
  return crypto.subtle.importKey("raw", raw, { name: "HMAC", hash: "SHA-256" }, false, usages);
}

export function importAes(raw: Uint8Array): Promise<CryptoKey> {
  return crypto.subtle.importKey("raw", raw, { name: "AES-CTR" }, false, ["encrypt"]);
}

/**
 * Adds a non-negative integer block offset to a 128-bit big-endian IV,
 * writing into a caller-supplied 16-byte buffer to avoid per-chunk allocations.
 */
export function add128Into(iv: Uint8Array, amount: number, out: Uint8Array): Uint8Array {
  out.set(iv);
  let carry = Math.floor(amount);
  for (let i = 15; i >= 0 && carry > 0; i--) {
    const sum = out[i] + (carry & 0xff);
    out[i] = sum & 0xff;
    carry = Math.floor(carry / 256) + (sum >> 8);
  }
  return out;
}

/**
 * AES-CTR encryption/decryption at an arbitrary byte stream position.
 * Reuses `counterBuf` (16 bytes) when provided to minimize GC pressure in the hot path.
 */
export async function ctrAt(
  key: CryptoKey,
  iv: Uint8Array,
  position: number,
  data: Uint8Array,
  counterBuf?: Uint8Array
): Promise<Uint8Array> {
  const block = Math.floor(position / 16);
  const skip = position % 16;
  const counter = add128Into(iv, block, counterBuf ?? new Uint8Array(16));
  if (skip === 0) {
    return new Uint8Array(
      await crypto.subtle.encrypt({ name: "AES-CTR", counter, length: 64 }, key, data)
    );
  }
  const input = new Uint8Array(skip + data.length);
  input.set(data, skip);
  const out = new Uint8Array(
    await crypto.subtle.encrypt({ name: "AES-CTR", counter, length: 64 }, key, input)
  );
  return out.subarray(skip);
}

export function parseSecret(hexValue: string | undefined): Uint8Array | null {
  if (!hexValue) return null;
  let hex = String(hexValue).trim().toLowerCase();
  if (hex.startsWith("0x")) hex = hex.substring(2);
  if (!/^[0-9a-f]+$/.test(hex)) return null;
  if (hex.length === 32) return hexToBytes(hex);
  if (hex.length === 34 && hex.startsWith("dd")) return hexToBytes(hex.substring(2));
  return null;
}

export interface VerifiedToken {
  kind: number;
  exp: number;
  mode: number;
  userSlot: number;
  nonce: Uint8Array;
}

/**
 * Compact 24-byte payload + 16-byte truncated HMAC-SHA256 = 40-byte signed token.
 * Layout:
 *   [0]     kind (1=bootstrap, 2=session, 3=csrf)
 *   [1]     mode (10=default, 20..23=operator profiles, 100=per-user)
 *   [2..3]  userSlot (u16 BE, 0 = master/profile, >=1 = per-user index)
 *   [4..7]  exp (u32 BE unix seconds)
 *   [8..23] 16-byte random nonce
 */
export async function issueToken(
  tokenKey: CryptoKey,
  kind: number,
  ttlSeconds: number,
  mode: number,
  userSlot = 0
): Promise<string> {
  const payload = new Uint8Array(24);
  const view = new DataView(payload.buffer);
  payload[0] = kind & 0xff;
  payload[1] = mode & 0xff;
  view.setUint16(2, userSlot & 0xffff, false);
  view.setUint32(4, Math.floor(Date.now() / 1000) + ttlSeconds, false);
  crypto.getRandomValues(payload.subarray(8, 24));
  const sigFull = new Uint8Array(
    await crypto.subtle.sign("HMAC", tokenKey, concat(TOKEN_DOMAIN, payload))
  );
  return b64uEncode(concat(payload, sigFull.subarray(0, 16)));
}

export async function verifyToken(
  tokenKey: CryptoKey,
  token: string,
  expectedKind: number
): Promise<VerifiedToken | null> {
  const raw = b64uDecodeStrict(token);
  if (!raw || raw.length !== 40) return null;
  const payload = raw.subarray(0, 24);
  const sig = raw.subarray(24, 40);
  const expectedFull = new Uint8Array(
    await crypto.subtle.sign("HMAC", tokenKey, concat(TOKEN_DOMAIN, payload))
  );
  if (!bytesEqual(sig, expectedFull.subarray(0, 16))) return null;
  const kind = payload[0];
  if (kind !== expectedKind) return null;
  const view = new DataView(payload.buffer, payload.byteOffset, 24);
  const mode = payload[1];
  const userSlot = view.getUint16(2, false);
  const exp = view.getUint32(4, false);
  if (exp < Math.floor(Date.now() / 1000)) return null;
  return { kind, exp, mode, userSlot, nonce: payload.slice(8, 24) };
}
