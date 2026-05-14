#!/usr/bin/env bash
set -euo pipefail

TARGET_IP="${TARGET_IP:-10.0.0.3}"
TARGET_PORT="${TARGET_PORT:-80}"
WORKERS="${WORKERS:-64}"
SECONDS="${SECONDS:-0}"
BODY_BYTES="${BODY_BYTES:-4096}"

worker() {
  if [[ "$SECONDS" != "0" ]]; then
    timeout "$SECONDS" bash -lc "while :; do
      exec 3<>/dev/tcp/${TARGET_IP}/${TARGET_PORT} || continue
      printf 'POST / HTTP/1.1\r\nHost: %s\r\nConnection: close\r\nContent-Length: %s\r\n\r\n' '${TARGET_IP}' '${BODY_BYTES}' >&3
      head -c '${BODY_BYTES}' /dev/zero >&3
      cat <&3 >/dev/null 2>&1 || true
      exec 3<&-; exec 3>&-
    done"
  else
    bash -lc "while :; do
    exec 3<>/dev/tcp/${TARGET_IP}/${TARGET_PORT} || continue
    printf 'POST / HTTP/1.1\r\nHost: %s\r\nConnection: close\r\nContent-Length: %s\r\n\r\n' '${TARGET_IP}' '${BODY_BYTES}' >&3
    head -c '${BODY_BYTES}' /dev/zero >&3
    cat <&3 >/dev/null 2>&1 || true
    exec 3<&-; exec 3>&-
  done"
  fi
}

pids=()
for _ in $(seq 1 "$WORKERS"); do
  worker &
  pids+=("$!")
done

# Wait for all workers (they stop automatically due to timeout)
wait "${pids[@]}"
echo "done: workers=${WORKERS} seconds=${SECONDS} target=${TARGET_IP}:${TARGET_PORT} body=${BODY_BYTES}"
