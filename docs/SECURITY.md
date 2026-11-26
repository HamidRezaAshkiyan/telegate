# TeleGate Security, Privacy & Stealth Model

## 1. End-to-End Encryption Guarantee
Telegram encrypts all user traffic with MTProto before it ever reaches the WebView proxy bridge. TeleGate only relays encrypted Obfuscated2 TCP streams to official Telegram Data Centers and **cannot read messages, media, or account metadata**.

## 2. Active-Probing Defense
- Unauthenticated `GET` / `HEAD` requests to `/`, `/?bridge=invalid`, `/api/v1/session`, `/api/v1/ws`, `/api/v1/up`, and `/api/v1/down` all return the **normal 200 HTML decoy page** rather than telltale `404` or JSON signatures.
- **Hostname-Seeded Dynamic Decoy:** Unlike static single-template decoys, TeleGate seeds its decoy theme, article set, accent color, and build reference from your hostname and week bucket so two deployments do not share an identical HTML hash.
- **SSRF & Self-Loop Protection:** `DECOY_URL` strictly requires `https://` and blocks loopback (`127.0.0.0/8`, `::1`), RFC1918 private networks (`10/8`, `172.16/12`, `192.168/16`), link-local / cloud metadata (`169.254.169.254`, `fe80::`), `.local`/`.internal`, and the Worker/VPS's own hostname.

## 3. Per-User Revocable Access
- Rather than sharing a single master secret with everyone, create named per-user links in the admin panel.
- Each user receives an independent 128-bit secret and signed session tokens carrying their `userSlot`.
- Revoking a user immediately blocks both new bridge handshakes and session renewals for that slot without disrupting other users.

## 4. Hardening & Auditability
- **Constant-Time Verification:** `ADMIN_KEY` path comparison, HMAC verification, and token signature checks use constant-time byte comparison.
- **CSRF Protection:** All admin `POST` actions (`/settings`, `/users`) require a short-lived HMAC-SHA256 `_csrf` token.
- **Token-Bucket Rate Limiting:** Admin panel and session bootstrap endpoints are rate-limited to mitigate brute-force and resource exhaustion.
- **Zero Client IP Storage:** `/status` diagnostics record aggregate counters only — no client IP addresses, secrets, or tokens are logged or persisted.
- **Zero Obfuscation:** 100% of the source code (both TypeScript and Rust) is plain, modular, and directly auditable.
