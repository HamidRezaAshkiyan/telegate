# Deploying TeleGate on a VPS (Rust + Docker / Binary)

Running TeleGate's Rust server on your own VPS removes every Cloudflare Workers limit:
- **Unlimited concurrent streams** (no 6-socket cap, no 50-subrequest rotation)
- **Hardware AES-256-CTR** (AES-NI / ARMv8) with ~5–15 MB RAM usage
- **Native HTTPS long-polling in RAM** (no Durable Objects needed)
- Works **directly behind Caddy/Nginx** or **fronted by Cloudflare CDN** (orange cloud)

---

## Option A — 1-Command Docker Compose (Recommended)

```bash
git clone https://github.com/HamidRezaAshkiyan/telegate.git
cd telegate

# macOS / Linux:
./scripts/deploy-vps.sh

# Windows (PowerShell 7):
./scripts/deploy-vps.ps1
```

This generates `vps/.env` with a secure random `ADMIN_KEY` and starts the Rust container on `127.0.0.1:8080`.

### Enable Automatic HTTPS with Caddy
1. Copy `vps/Caddyfile.example` to `vps/Caddyfile` and replace `tg.yourdomain.com` with your domain.
2. Uncomment the `caddy` service and volumes in `vps/docker-compose.yml`.
3. Run `docker compose up -d`.
4. Open `https://tg.yourdomain.com/YOUR_ADMIN_KEY`.

---

## Option B — Native Rust Binary (No Docker)

```bash
cd vps
cargo build --release
# Binary is at target/release/telegate-vps (~6 MB)

ADMIN_KEY="your-super-secret-admin-key-16plus" \
PUBLIC_HOST="tg.yourdomain.com" \
LISTEN_ADDR="127.0.0.1:8080" \
DATA_DIR="/var/lib/telegate" \
./target/release/telegate-vps
```

### Fronting with Cloudflare CDN (Optional)
If your VPS IP is filtered in your region:
1. Point your domain's `A` / `AAAA` record to your VPS with **Cloudflare Proxy (Orange Cloud) ON**.
2. Set Cloudflare SSL/TLS mode to **Full (strict)** (with Caddy auto-TLS or a Cloudflare Origin Certificate).
3. Ensure **WebSockets** are enabled under Cloudflare Dashboard → **Network → WebSockets**.
4. Telegram clients will connect to Cloudflare's Anycast edge, which proxies cleanly to your Rust VPS!

---

## Environment Variables Reference

| Variable | Default | Description |
|---|---|---|
| `ADMIN_KEY` | *(required)* | Admin panel password (16+ chars). |
| `LISTEN_ADDR` | `0.0.0.0:8080` | Bind address (use `127.0.0.1:8080` behind Caddy/Nginx). |
| `PUBLIC_HOST` | *(from Host header)* | Explicit domain name used for generating `tg://webproxy` links. |
| `SECRET` | Derived | Fixed 32-hex (or `dd` + 32-hex) master secret. |
| `DECOY_URL` | Dynamic built-in | Permitted `https://` site to reverse-proxy for normal visitors. |
| `CARRIER` | `websocket-lanes` | Default carrier (`websocket-lanes`, `websocket`, or `https`). |
| `DATA_DIR` | `.` | Directory where `telegate_users.json` (per-user revocable links) is persisted. |
| `SESSION_PATH`, `WS_PATH`, `UP_PATH`, `DOWN_PATH` | `/api/v1/*` | Custom carrier paths. |
