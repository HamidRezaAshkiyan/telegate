# TeleGate — Dual-World Telegram WEB Proxy (`tg://webproxy`)

> High-performance, modular **Telegram WEB Proxy** built for **both worlds**:
> 1. **Serverless Edge (Cloudflare Workers Free)** — Modular **TypeScript** compiled to a single 94 KB `dist/worker.js`.
> 2. **Self-Hosted VPS / Docker** — Native **Rust** (`tokio` + `axum` + hardware AES-NI) with unlimited concurrency and native HTTPS long-polling.

🌐 **Live Guide & Interactive Showcase:** https://hamidrezaashkiyan.github.io/telegate/

---

## Why TeleGate? (Improvements Over ProxyGosha)

TeleGate is inspired by **[ProxyGosha](https://github.com/amirmarandidev/ProxyGosha)** (see [CREDITS.md](CREDITS.md)) and re-architected from the ground up to fix key architectural, performance, and stealth limitations:

| Area | ProxyGosha (v1.5.1) | TeleGate (v1.0.0) |
|---|---|---|
| **Deployment Targets** | Cloudflare Workers only | **Cloudflare Workers (TypeScript)** + **Self-Hosted VPS (Rust)** |
| **Codebase** | 4,499-line single-file JS monolith (231 KB) | Modular TS (`worker/src/`) + Rust (`vps/src/`) with unit tests; still builds single-file `dist/worker.js` (94 KB) |
| **DC Dialing** | Sequential IPv4 failover (up to 2.2s stall per fail) | **Happy Eyeballs** staggered parallel dialing + **IPv6** Telegram DC failover |
| **Hot-Path Overhead** | `Array.shift()` O(n), per-chunk counter allocs, per-write `WINDOW` frames | O(1) `RingQueue`, reusable AES-CTR counter buffers, **256 KiB coalesced `WINDOW` grants** |
| **Multi-User Access** | Shared master/profile secret (revoking breaks everyone) | **Per-user revocable links** (KV on CF Workers, JSON on VPS) |
| **Decoy Camouflage** | Identical static HTML storefront across all deployments | **Hostname-seeded dynamic decoy** + SSRF-guarded `DECOY_URL` mirror |
| **HTTPS Long-Polling** | Requires Durable Object (`PROXY_DO`) | Optional `PROXY_DO` on Workers; **native zero-config RAM sessions on Rust VPS** |
| **Security & Auditability** | Contains obfuscated `BUILD_SEAL` / `unseal()` block | **100% clean auditable code** + token-bucket rate limiting on admin & session endpoints |

---

## Minimal Quick Start

### World 1: Cloudflare Workers (Free, No VPS — 2 Minutes)
1. Open the [Cloudflare Dashboard](https://dash.cloudflare.com/) → **Workers & Pages** → **Create Worker**.
2. Paste [`worker/dist/worker.js`](worker/dist/worker.js) and click **Deploy**. *(Or run `cd worker && npx wrangler deploy`.)*
3. Go to **Settings → Variables and Secrets** → add `ADMIN_KEY` (16+ random characters) → **Deploy**.
4. Attach a **Custom Domain** (recommended; `workers.dev` is blocked in several countries).
5. Open `https://tg.yourdomain.com/YOUR_ADMIN_KEY` and tap **Connect in Telegram**.

📖 Full guide (including optional `SETTINGS_KV` & `PROXY_DO`): **[docs/DEPLOY_CLOUDFLARE.md](docs/DEPLOY_CLOUDFLARE.md)**

---

### World 2: Rust VPS / Docker (Maximum Performance — 1 Command)
```bash
git clone https://github.com/HamidRezaAshkiyan/telegate.git
cd telegate

# macOS / Linux:
./scripts/deploy-vps.sh

# Windows (PowerShell 7):
./scripts/deploy-vps.ps1
```
Put Caddy (sample `vps/Caddyfile.example`) or Nginx in front for automatic HTTPS, or proxy through Cloudflare CDN. Then open `https://tg.yourdomain.com/YOUR_ADMIN_KEY`.

📖 Full guide (Docker, Caddy, systemd, Cloudflare CDN): **[docs/DEPLOY_VPS.md](docs/DEPLOY_VPS.md)**

---

## Documentation

- 🏛️ **[Architecture & Protocol Deep-Dive](docs/ARCHITECTURE.md)** — Wire framing, Fast Mode AES-CTR keystream alignment, Happy Eyeballs, and performance design.
- ☁️ **[Cloudflare Workers Deployment Guide](docs/DEPLOY_CLOUDFLARE.md)** — Zero-CLI paste, Wrangler CLI, KV live settings, and SQLite Durable Objects.
- 🦀 **[Rust VPS Deployment Guide](docs/DEPLOY_VPS.md)** — Docker Compose, native binary, Caddy auto-TLS, and Cloudflare CDN fronting.
- 🛡️ **[Security & Stealth Guide](docs/SECURITY.md)** — Active-probing defense, SSRF guard, per-user revocation, and rate limiting.
- 🙏 **[Credits & Attribution](CREDITS.md)** — Full credit to the original ProxyGosha project.

---

## Development & Testing

```bash
# Worker (TypeScript)
cd worker
npm ci && npm run typecheck && npm test && npm run build

# VPS (Rust)
cd vps
cargo test && cargo build --release
```

## License

MIT — see [LICENSE](LICENSE). Inspired by [amirmarandidev/ProxyGosha](https://github.com/amirmarandidev/ProxyGosha).
