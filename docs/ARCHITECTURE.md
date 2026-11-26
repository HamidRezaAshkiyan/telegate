# TeleGate Architecture & Protocol Design

TeleGate implements Telegram's native **WEB Proxy** (`tg://webproxy`) protocol across two optimized runtimes:

1. **Cloudflare Workers (`worker/`)** — Modular TypeScript compiled with `esbuild` into a single-file 94 KB ES Module (`dist/worker.js`).
2. **Self-Hosted VPS (`vps/`)** — Native Rust binary using `tokio`, `axum`, and hardware-accelerated `aes` / `ctr` (AES-NI / ARMv8 Crypto).

---

## 1. High-Level Topology

```text
[ Telegram Client (Desktop / Mobile with WEB Proxy) ]
          │  Embedded WebView → HTTPS / WSS (Port 443)
          ▼
[ Cloudflare Edge (Workers)  OR  Caddy/Nginx → Rust VPS ]
          │
          ├── Active-Probing Defense (Hostname-Seeded Dynamic Decoy / SSRF-Guarded DECOY_URL)
          ├── Token-Bucket Rate Limiter (Admin & Session Endpoints)
          ├── Bridge Handshake: GET /?bridge=<HMAC-SHA256>
          │     └── Verifies Master Secret, Operator Profile (20..23), or Per-User Secret (100)
          ├── Session Bootstrap: POST /api/v1/session (9-byte handshake → 8-byte WELCOME + signed token)
          ├── Carrier Layer:
          │     ├── websocket-lanes (tproxy-lane-v1.<tok>.<laneId>) — isolated stream per WS
          │     ├── websocket mux   (tproxy-v1.<tok>) — single multiplexed WS
          │     └── https polling   (POST /up + GET /down) — DO on Workers, native RAM on Rust VPS
          └── Stream Engine:
                ├── Obfuscated2 Header Decode + Fast Mode Keystream Alignment (~0 CPU downlink)
                ├── O(1) RingQueue + Reusable 16B AES-CTR Counter Buffer (Worker) / Hardware AES-NI (VPS)
                ├── Coalesced WINDOW Credit Grants (256 KiB threshold)
                └── Happy Eyeballs Staggered Parallel DC Dialer (IPv4 + IPv6, Ports 443 → 80 → 5222)
          │
          ▼
[ Official Telegram Data Centers (DC1–DC5, DC203) ]
```

---

## 2. Wire Protocol & Framing

All carrier transports exchange batched binary frames:

```text
┌──────────┬──────────────────┬──────────────────┬────────────────────┐
│ type (1B)│ stream_id (3B BE)│  length (4B BE)  │ payload (length B) │
└──────────┴──────────────────┴──────────────────┴────────────────────┘
```

| Type | Name | Description |
|---|---|---|
| `0x01` | `OPEN` | Opens a new MTProto stream (`length = 0`). |
| `0x02` | `DATA` | Carries Obfuscated2-encrypted MTProto bytes. |
| `0x03` | `CLOSE` | Gracefully closes a stream (`length = 0`). |
| `0x04` | `WINDOW` | Flow-control credit grant (`length = 4`, `u32 BE` bytes). Initial window is 4 MiB. |
| `0x05` | `PING` | Keepalive ping (`stream_id = 0`, payload ≤ 64B). |
| `0x06` | `PONG` | Keepalive pong echoing ping payload (`stream_id = 0`). |

---

## 3. Fast Mode (Zero-Crypto Downlink)

Telegram's Obfuscated2 uses AES-256-CTR in both directions, derived from a 64-byte random header:
- Client → Proxy key: `SHA256(header[8..40] || secret)`, IV: `header[40..56]`
- Proxy → Client key: `SHA256(reverse(header[8..56])[0..32] || secret)`, IV: `reverse(header[8..56])[32..48]`

When dialing the Telegram DC, TeleGate constructs the outbound 64-byte DC header such that:
```text
dcHeader[8..56] = reverse(proxyToClientKey || proxyToClientIV)
```
Because Telegram DCs reverse bytes `8..56` to derive their DC → Proxy encryption key and IV (with no proxy secret), the DC encrypts downlink traffic using the **exact AES-256-CTR keystream the Telegram client expects**. TeleGate therefore forwards downlink TCP reads directly into `DATA` frames with **zero decryption/re-encryption CPU overhead**.

---

## 4. Key Performance Improvements

1. **O(1) `RingQueue` & Reusable Counter Buffers (Worker):** Replaces O(n) `Array.shift()` and eliminates per-chunk 16-byte IV buffer allocations during AES-CTR encryption.
2. **Hardware AES-256-CTR (Rust VPS):** Uses native CPU AES-NI / ARMv8 Crypto extensions via `aes` + `ctr` crates with zero garbage-collection pauses.
3. **Coalesced `WINDOW` Credit Grants:** Instead of emitting a 12-byte WebSocket frame after every single uplink write, TeleGate accumulates consumed bytes and flushes `WINDOW` grants at 256 KiB thresholds or when the uplink queue drains.
4. **Happy Eyeballs Staggered Parallel DC Dialing + IPv6:** Rather than waiting up to 2.2s sequentially on a blocked DC IP/port, TeleGate starts a second candidate (different IP/IPv6 or backup port `80`/`5222`) after 250–280 ms and immediately closes the losing socket.
5. **Adaptive Client Bridge:** The embedded WebView bridge monitors `WebSocket.bufferedAmount` (and HTTPS upload latency) and automatically steps down chunk sizes when mobile carriers throttle uploads, recovering smoothly once congestion clears.

---

## 5. Language Choice Rationale

- **Cloudflare Workers → TypeScript:** Workers run on V8 Isolates where I/O (`cloudflare:sockets`) and `crypto.subtle` (BoringSSL AES-NI) are already native C++. Compiling Rust/Go to WebAssembly adds JS↔WASM buffer copy overhead and larger cold starts without gaining hardware AES-NI inside WASM.
- **Self-Hosted VPS → Rust:** Removes all Cloudflare Workers limits (10 ms CPU, 50 subrequests, 6 concurrent sockets, 100k req/day) while delivering maximum throughput, ~5–15 MB RAM usage, and native in-memory HTTPS long-polling.
