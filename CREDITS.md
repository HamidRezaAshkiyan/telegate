# Credits & Attribution

**TeleGate** was inspired by and builds upon the pioneering work of **[ProxyGosha](https://github.com/amirmarandidev/ProxyGosha)** by **[Amir Marandi (@amirmarandidev)](https://github.com/amirmarandidev)** (MIT License).

## What ProxyGosha Pioneered
- Accessible, zero-cost Telegram `WEB` proxy (`tg://webproxy`) deployment on Cloudflare Workers.
- Fast Mode downlink Obfuscated2 keystream alignment (~0 CPU passthrough on downloads).
- Per-operator network profiles (`fast`, `mobile-mux`, `mobile-lanes`, `https-do`) for restricted mobile carriers.
- 5-stage connection diagnostics (`/status`) and active-probing decoy defense.

## What TeleGate Adds & Re-Architects
- **Dual-world architecture**:
  - **Modular TypeScript Cloudflare Worker** (`worker/`) with unit tests and a single-file `dist/worker.js` build target (94 KB vs 231 KB).
  - **High-performance Rust VPS Server** (`vps/`) with Tokio, Axum, hardware-accelerated AES-256-CTR (AES-NI / ARMv8), unlimited streams, and native in-memory HTTPS long-polling (no Durable Objects required).
- **Performance & Networking**:
  - `RingQueue` (O(1) dequeue), reusable 16-byte AES-CTR counter buffers, and coalesced `WINDOW` credit grants (256 KiB threshold).
  - **Happy Eyeballs** staggered parallel DC dialing + **IPv6** Telegram DC failover.
  - Adaptive WebView bridge uplink chunk downshift on congested mobile links.
- **Stealth, Security & Multi-User**:
  - Hostname-seeded dynamic decoy generator (no identical static HTML fingerprint across deployments).
  - **Per-user revocable links** (add/revoke individual users without breaking anyone else's link).
  - Token-bucket rate limiting on admin and session endpoints, and 100% transparent, auditable code with zero obfuscated blocks.

If you find TeleGate useful, please also star and support the original **[ProxyGosha](https://github.com/amirmarandidev/ProxyGosha)** repository!
