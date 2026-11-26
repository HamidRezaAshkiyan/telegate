# Deploying TeleGate on Cloudflare Workers (Free Tier)

Zero server costs, 100,000 free requests/day, global Cloudflare Anycast edge.

---

## Option A — 2-Minute Dashboard Paste (No CLI Required)

1. Sign in to the [Cloudflare Dashboard](https://dash.cloudflare.com/) → **Workers & Pages** → **Create** → **Create Worker**.
2. Name it (e.g. `telegate`) and click **Deploy**.
3. Click **Edit code**, delete the placeholder code, paste the entire contents of [`worker/dist/worker.js`](../worker/dist/worker.js), and click **Deploy**.
4. Go to **Settings → Variables and Secrets → Add**:
   - **Type:** Secret (or Text)
   - **Name:** `ADMIN_KEY`
   - **Value:** Any random password with **at least 16 characters** (letters + digits)
   - Click **Deploy**.
5. **Attach a Custom Domain (Strongly Recommended):**
   - `workers.dev` is blocked in Iran, China, Russia, and several other networks.
   - Go to **Settings → Domains & Routes → Add → Custom Domain** and attach e.g. `tg.yourdomain.com`.
6. Open your Admin Panel:
   ```text
   https://tg.yourdomain.com/YOUR_ADMIN_KEY
   ```
   Tap **Connect in Telegram** (or pick an Operator Profile like **Mobile Single-Channel** for restricted mobile networks).

---

## Option B — Wrangler CLI Deploy

```bash
cd worker
npm ci
npx wrangler secret put ADMIN_KEY
npx wrangler deploy
```

To rebuild `dist/worker.js` locally:
- **macOS / Linux:** `./scripts/build-worker.sh`
- **Windows (PowerShell 7):** `./scripts/build-worker.ps1`

---

## Optional Free Bindings

### 1. Live Global Settings & Per-User Revocable Links (`SETTINGS_KV`)
Workers KV is 100% free (100k reads/day, 1k writes/day):
1. Cloudflare Dashboard → **Storage & Databases → KV** → **Create** (e.g. `telegate-kv`).
2. Worker → **Settings → Bindings → Add → KV Namespace**:
   - **Variable name:** `SETTINGS_KV` (exact uppercase)
   - Select your namespace → **Deploy**.
3. Reload your panel to enable live settings and **create/revoke individual user links**.

### 2. True HTTPS Long-Polling Mode (`PROXY_DO`)
For networks that block WebSockets completely while allowing HTTPS:
1. Uncomment the `[[durable_objects.bindings]]` and `[[migrations]]` sections in `worker/wrangler.toml`.
2. Deploy with `cd worker && npx wrangler deploy`.
3. Use the **HTTPS Long-Polling (DO)** profile in your panel.

---

## Environment Variables Reference

| Variable | Required | Default | Description |
|---|---|---|---|
| `ADMIN_KEY` | **Yes** | — | Admin panel password (16+ chars). |
| `SECRET` | No | Derived | Fixed 32-hex (or `dd` + 32-hex) master secret so rotating `ADMIN_KEY` keeps existing links working. |
| `DECOY_URL` | No | Dynamic built-in | Permitted `https://` site to mirror for unauthenticated visitors (SSRF-guarded). |
| `EXTRA_HOSTS` | No | — | Comma-separated additional custom domains attached to this Worker. |
| `CARRIER` | No | `websocket-lanes` | `websocket-lanes`, `websocket`, or `https` (requires `PROXY_DO`). |
| `WS_AUTO_FALLBACK` | No | `true` | Set `false` to disable automatic `websocket-lanes → websocket` fallback. |
| `SESSION_PATH`, `WS_PATH`, `UP_PATH`, `DOWN_PATH` | No | `/api/v1/*` | Custom carrier paths for extra stealth. |
| `HOSTNAME` | No | `*` | Comma-separated allowed hostnames. |
