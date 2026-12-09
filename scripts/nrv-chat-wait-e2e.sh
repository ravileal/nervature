#!/usr/bin/env bash
# E2E real do `nrv chat wait` contra o hub 8097 já deployado.
# Uso: bash scripts/nrv-chat-wait-e2e.sh   (NRV pode sobrescrever o binário)
set -euo pipefail

NRV="${NRV:-$(pwd)/target/debug/nrv}"
TOKEN_FILE="/home/ravi/.config/event-hub/mesh-token"
CHANNEL="wait-e2e-$$-$RANDOM"

export NERVATURE_TOKEN="$(cat "$TOKEN_FILE")"

seed="$($NRV chat send "$CHANNEL" --name seed --text 'primeira mensagem')"
seed_id="$(printf '%s\n' "$seed" | awk '/^id /{print $2; exit}')"
new="$($NRV chat send "$CHANNEL" --name sender --text 'mensagem nova')"
new_id="$(printf '%s\n' "$new" | awk '/^id /{print $2; exit}')"

out="$($NRV chat wait "$CHANNEL" --name reader --since "$seed_id" --timeout 5)"

printf '%s\n' "$out" | grep -q "id $new_id from sender text mensagem nova"
if printf '%s\n' "$out" | grep -q 'primeira mensagem'; then
  echo "FALHA: mensagem anterior ao since foi impressa" >&2
  exit 1
fi

printf 'channel=%s seed_id=%s new_id=%s\n' "$CHANNEL" "$seed_id" "$new_id"
printf '%s\n' "$out"
