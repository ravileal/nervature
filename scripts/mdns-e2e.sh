#!/usr/bin/env bash
# E2E local do backend mDNS none: sobe, responde /health e desliga limpo.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN="${BIN:-target/debug/nervature}"
PORT="${PORT:-18095}"
TMPDIR="$(mktemp -d)"
PID=""

cleanup() {
  if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
    kill -TERM "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
  fi
  rm -rf "$TMPDIR"
}
trap cleanup EXIT

if [ ! -x "$BIN" ]; then
  echo "FALHA: binário $BIN não encontrado (rode cargo build --bin nervature)" >&2
  exit 1
fi

"$BIN" --port "$PORT" --db "$TMPDIR/hub.db" --mdns-backend none \
  >"$TMPDIR/hub.log" 2>&1 &
PID=$!

# Prontidão por polling de /health, nunca sleep cego fixo.
ready=0
deadline=$((SECONDS + 10))
while [ "$SECONDS" -lt "$deadline" ]; do
  if ! kill -0 "$PID" 2>/dev/null; then
    echo "FALHA: processo saiu antes de ficar pronto" >&2
    cat "$TMPDIR/hub.log" >&2
    exit 1
  fi
  if curl -fsS "http://127.0.0.1:$PORT/health" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.1
done
if [ "$ready" -ne 1 ]; then
  echo "FALHA: /health não respondeu em 10s" >&2
  cat "$TMPDIR/hub.log" >&2
  exit 1
fi
health="$(curl -fsS "http://127.0.0.1:$PORT/health")"

kill -TERM "$PID"
set +e
wait "$PID"
exit_code=$?
set -e
PID=""

if [ "$exit_code" -ne 0 ]; then
  echo "FALHA: shutdown com código $exit_code" >&2
  cat "$TMPDIR/hub.log" >&2
  exit 1
fi
if grep -q 'mdns runtime failure' "$TMPDIR/hub.log"; then
  echo "FALHA: warn inesperado de runtime mDNS" >&2
  cat "$TMPDIR/hub.log" >&2
  exit 1
fi
if ! grep -q 'servidor http encerrado' "$TMPDIR/hub.log"; then
  echo "FALHA: shutdown limpo não registrado" >&2
  cat "$TMPDIR/hub.log" >&2
  exit 1
fi

printf 'port=%s health=%s exit=%s\n' "$PORT" "$health" "$exit_code"
printf 'mdns-e2e OK: none backend subiu, atendeu /health e desligou sem warn de runtime\n'
