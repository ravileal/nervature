#!/usr/bin/env bash
# E2E real do `nrv chat wait` contra o hub 8097 já deployado.
# Uso: bash scripts/nrv-chat-wait-e2e.sh   (NRV/BASE_URL podem sobrescrever)
set -euo pipefail

NRV="${NRV:-$(pwd)/target/debug/nrv}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8097}"
TOKEN_FILE="/home/ravi/.config/event-hub/mesh-token"
CHANNEL="wait-e2e-$$-$RANDOM"

export NERVATURE_TOKEN="$(cat "$TOKEN_FILE")"

seed="$($NRV --base-url "$BASE_URL" chat send "$CHANNEL" --name seed --text 'primeira mensagem')"
seed_id="$(printf '%s\n' "$seed" | awk '/^id /{print $2; exit}')"
new="$($NRV --base-url "$BASE_URL" chat send "$CHANNEL" --name sender --text 'mensagem nova')"
new_id="$(printf '%s\n' "$new" | awk '/^id /{print $2; exit}')"

out="$($NRV --base-url "$BASE_URL" chat wait "$CHANNEL" --name reader --since "$seed_id" --timeout 5)"

matches="$(printf '%s\n' "$out" | grep -c "id $new_id from sender text mensagem nova" || true)"
if [ "$matches" -ne 1 ]; then
  echo "FALHA: esperava exatamente 1 linha com id $new_id, obtive $matches" >&2
  printf '%s\n' "$out" >&2
  exit 1
fi
if printf '%s\n' "$out" | grep -q 'primeira mensagem'; then
  echo "FALHA: mensagem anterior ao since foi impressa" >&2
  exit 1
fi

printf 'channel=%s seed_id=%s new_id=%s\n' "$CHANNEL" "$seed_id" "$new_id"
printf '%s\n' "$out"
