#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKER_DIR="$SCRIPT_DIR/../worker"

cd "$WORKER_DIR"
npm ci
npm run typecheck
npm test
npm run build

echo ""
echo "Built single-file Cloudflare Worker: $WORKER_DIR/dist/worker.js"
ls -lh "$WORKER_DIR/dist/worker.js"
