#!/usr/bin/env bash
# 本机无 Docker 时的本地启动（需要已安装 flask、requests）。
# 用法: ./scripts/run_local.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="${PYTHONPATH:-}:$(pwd)/.pylibs/lib/python3.11/site-packages"

python3 services/upstream/app.py >/tmp/thumb_upstream.log 2>&1 &
UP_PID=$!
UPSTREAM_BASE=http://127.0.0.1:8000 python3 services/gateway/app.py >/tmp/thumb_gateway.log 2>&1 &
GW_PID=$!
echo "upstream pid=$UP_PID (log /tmp/thumb_upstream.log)"
echo "gateway  pid=$GW_PID (log /tmp/thumb_gateway.log)"
echo "open http://127.0.0.1:8080"
trap 'kill $UP_PID $GW_PID 2>/dev/null || true' INT TERM
wait
