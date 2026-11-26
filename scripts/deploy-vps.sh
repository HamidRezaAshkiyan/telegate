#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VPS_DIR="$SCRIPT_DIR/../vps"
ENV_FILE="$VPS_DIR/.env"

if [[ ! -f "$ENV_FILE" ]]; then
  ADMIN_KEY="$(openssl rand -hex 18)"
  cat > "$ENV_FILE" <<EOF
ADMIN_KEY=$ADMIN_KEY
PUBLIC_HOST=tg.yourdomain.com
CARRIER=websocket-lanes
EOF
  echo "Generated $ENV_FILE with a random ADMIN_KEY."
  echo "Edit PUBLIC_HOST in $ENV_FILE before exposing publicly."
fi

cd "$VPS_DIR"
docker compose up -d --build
echo ""
echo "TeleGate Rust VPS is running on 127.0.0.1:8080."
echo "Panel URL: https://<YOUR_DOMAIN>/$(grep '^ADMIN_KEY=' "$ENV_FILE" | cut -d= -f2)"
