import { describe, expect, it } from "vitest";
import { renderBridgeHtml } from "../src/bridge";
import { buildRuntimeConfig } from "../src/config";
import {
  TOKEN_KIND_BOOTSTRAP,
  TOKEN_KIND_SESSION,
  add128Into,
  b64uDecodeStrict,
  b64uEncode,
  concat,
  ctrAt,
  importAes,
  importHmac,
  issueToken,
  parseSecret,
  safeEqual,
  verifyToken
} from "../src/crypto";
import { isUnsafeDecoyHost } from "../src/decoy";
import {
  FRAME_DATA,
  FRAME_OPEN,
  FRAME_WINDOW,
  RingQueue,
  encodeFrame,
  encodeWindowFrame,
  parseFrameBatch,
  safeDcHeaderPrefix,
  tagKind
} from "../src/protocol";
import { RateLimiter } from "../src/rate-limit";

describe("TeleGate Crypto & Tokens", () => {
  it("parses 32-hex and dd+32-hex secrets", () => {
    const raw = "0123456789abcdef0123456789abcdef";
    expect(parseSecret(raw)?.length).toBe(16);
    expect(parseSecret("dd" + raw)?.length).toBe(16);
    expect(parseSecret("not-hex")).toBeNull();
    expect(parseSecret("1234")).toBeNull();
  });

  it("round-trips base64url strictly", () => {
    const data = new Uint8Array([0, 1, 2, 253, 254, 255]);
    const enc = b64uEncode(data);
    expect(enc).not.toContain("=");
    expect(b64uDecodeStrict(enc)).toEqual(data);
    expect(b64uDecodeStrict("invalid!@#")).toBeNull();
  });

  it("computes 128-bit counter addition accurately with carry", () => {
    const iv = new Uint8Array(16).fill(0);
    iv[15] = 0xfe;
    const buf = new Uint8Array(16);
    add128Into(iv, 5, buf);
    expect(buf[14]).toBe(1);
    expect(buf[15]).toBe(3);
  });

  it("encrypts and decrypts AES-CTR at unaligned byte offsets", async () => {
    const keyBytes = new Uint8Array(32).fill(0x42);
    const iv = new Uint8Array(16).fill(0x11);
    const key = await importAes(keyBytes);
    const plain = new TextEncoder().encode("Hello TeleGate unaligned AES-CTR!");
    const counterBuf = new Uint8Array(16);
    const enc = await ctrAt(key, iv, 56, plain, counterBuf);
    const dec = await ctrAt(key, iv, 56, enc, counterBuf);
    expect(dec).toEqual(plain);
  });

  it("issues and verifies signed tokens with mode and userSlot", async () => {
    const key = await importHmac(new Uint8Array(32).fill(0x99), ["sign", "verify"]);
    const tok = await issueToken(key, TOKEN_KIND_SESSION, 3600, 100, 7);
    const ok = await verifyToken(key, tok, TOKEN_KIND_SESSION);
    expect(ok).not.toBeNull();
    expect(ok?.mode).toBe(100);
    expect(ok?.userSlot).toBe(7);
    expect(await verifyToken(key, tok, TOKEN_KIND_BOOTSTRAP)).toBeNull();
    expect(await verifyToken(key, tok + "x", TOKEN_KIND_SESSION)).toBeNull();
  });

  it("constant-time string equality works", () => {
    expect(safeEqual("secret123", "secret123")).toBe(true);
    expect(safeEqual("secret123", "secret124")).toBe(false);
    expect(safeEqual("short", "longer")).toBe(false);
  });
});

describe("TeleGate Protocol Framing & RingQueue", () => {
  it("encodes and parses batched binary frames", () => {
    const f1 = encodeFrame(FRAME_OPEN, 42, new Uint8Array(0));
    const f2 = encodeFrame(FRAME_DATA, 42, new Uint8Array([1, 2, 3, 4]));
    const f3 = encodeWindowFrame(42, 262144);
    const batch = new Uint8Array(f1.length + f2.length + f3.length);
    batch.set(f1, 0);
    batch.set(f2, f1.length);
    batch.set(f3, f1.length + f2.length);

    const parsed = parseFrameBatch(batch);
    expect(parsed).toHaveLength(3);
    expect(parsed![0].type).toBe(FRAME_OPEN);
    expect(parsed![0].id).toBe(42);
    expect(parsed![1].type).toBe(FRAME_DATA);
    expect(parsed![1].payload).toEqual(new Uint8Array([1, 2, 3, 4]));
    expect(parsed![2].type).toBe(FRAME_WINDOW);
    expect(new DataView(parsed![2].payload.buffer, parsed![2].payload.byteOffset, 4).getUint32(0, false)).toBe(262144);
  });

  it("maintains FIFO order in RingQueue across compactions", () => {
    const q = new RingQueue<number>();
    for (let i = 0; i < 200; i++) q.push(i);
    for (let i = 0; i < 200; i++) {
      expect(q.shift()).toBe(i);
    }
    expect(q.length).toBe(0);
    expect(q.shift()).toBeUndefined();
  });

  it("validates Telegram Obfuscated2 tags and safe DC header prefixes", () => {
    expect(tagKind(new Uint8Array([0xee, 0xee, 0xee, 0xee]))).toBe("intermediate");
    expect(tagKind(new Uint8Array([0xdd, 0xdd, 0xdd, 0xdd]))).toBe("padded");
    expect(tagKind(new Uint8Array([0xef, 0xef, 0xef, 0xef]))).toBe("abridged");
    expect(tagKind(new Uint8Array([0x00, 0x00, 0x00, 0x00]))).toBeNull();

    // POST prefix must be rejected
    expect(safeDcHeaderPrefix(new Uint8Array([0x50, 0x4f, 0x53, 0x54, 1, 2, 3, 4]))).toBe(false);
    expect(safeDcHeaderPrefix(new Uint8Array([0x12, 0x34, 0x56, 0x78, 1, 2, 3, 4]))).toBe(true);
  });
});

describe("Security Guards", () => {
  it("blocks SSRF / loopback / self-loop decoy hosts", () => {
    expect(isUnsafeDecoyHost("127.0.0.1", "proxy.example.com")).toBe(true);
    expect(isUnsafeDecoyHost("169.254.169.254", "proxy.example.com")).toBe(true);
    expect(isUnsafeDecoyHost("10.0.0.1", "proxy.example.com")).toBe(true);
    expect(isUnsafeDecoyHost("localhost", "proxy.example.com")).toBe(true);
    expect(isUnsafeDecoyHost("proxy.example.com", "proxy.example.com")).toBe(true);
    expect(isUnsafeDecoyHost("example.org", "proxy.example.com")).toBe(false);
  });

  it("enforces token-bucket rate limits", () => {
    const rl = new RateLimiter(8);
    expect(rl.allow("k", 2, 0, 1000)).toBe(true);
    expect(rl.allow("k", 2, 0, 1000)).toBe(true);
    expect(rl.allow("k", 2, 0, 1000)).toBe(false);
    // Refills after 2 seconds at 1/sec
    expect(rl.allow("k", 2, 1, 3000)).toBe(true);
  });

  it("verifies both raw 16-byte and dd-prefixed 17-byte Telegram bridge HMACs", async () => {
    const cfg = await buildRuntimeConfig({ ADMIN_KEY: "test-admin-key-123456" });
    const ctx = new TextEncoder().encode("tdesktop-web-proxy-bridge-v1\ntg.example.com");

    const rawKey = await importHmac(cfg.secretBytes, ["sign"]);
    const rawMac = new Uint8Array(await crypto.subtle.sign("HMAC", rawKey, ctx));
    const ddKey = await importHmac(concat(Uint8Array.of(0xdd), cfg.secretBytes), ["sign"]);
    const ddMac = new Uint8Array(await crypto.subtle.sign("HMAC", ddKey, ctx));

    const verifyAny = async (mac: Uint8Array) => {
      for (const k of cfg.masterBridgeKeys) {
        if (await crypto.subtle.verify("HMAC", k, mac, ctx)) return true;
      }
      return false;
    };

    expect(await verifyAny(rawMac)).toBe(true);
    expect(await verifyAny(ddMac)).toBe(true);
  });

  it("renders Telegram Desktop + Android compatible bridge HTML", async () => {
    const cfg = await buildRuntimeConfig({ ADMIN_KEY: "test-admin-key-123456" });
    const html = renderBridgeHtml(cfg, "boot-token", "https://tg.example.com");
    expect(html).toContain("tproxy-init");
    expect(html).toContain("tproxy-android-init");
    expect(html).toContain("emitData(welcome)");
    expect(html).toContain("port.start()");
  });
});
