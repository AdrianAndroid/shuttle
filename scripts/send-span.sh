#!/usr/bin/env bash
# 发一个最小 OTLP span，验证采集链路。用法：
#   ./send-span.sh [endpoint] [额外参数...]
# 例：./send-span.sh http://192.168.2.2:8099/v1/traces -session s-001 -model ark-code-latest
set -euo pipefail

ADDR="${1:-http://127.0.0.1:8099/v1/traces}"
shift || true

IMAGE="${SHUTTLE_IMAGE:-lattice/shuttle:dev}"

docker run --rm --network host --entrypoint /usr/local/bin/sendspan "$IMAGE" -addr "$ADDR" "$@"
