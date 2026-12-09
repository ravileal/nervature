#!/usr/bin/env bash
# Gate do submódulo mdns: exige a feature de teste e contagem mínima de casos.
set -euo pipefail
cd "$(dirname "$0")/.."

CARGO="${CARGO:-/home/ravi/.cargo/bin/cargo}"
MIN_TESTS="${MIN_TESTS:-7}"

output="$($CARGO test --features mdns-fake --test mdns_lifecycle 2>&1)"
printf '%s\n' "$output"

result="$(printf '%s\n' "$output" | grep 'test result:' | tail -1 || true)"
passed="$(printf '%s' "$result" | sed -nE 's/.*([0-9]+) passed.*/\1/p')"
if [ -z "$passed" ] || [ "$passed" -lt "$MIN_TESTS" ]; then
  echo "FALHA: gate mdns com ${passed:-0} testes, mínimo $MIN_TESTS" >&2
  exit 1
fi
printf 'mdns gate OK: %s testes (mínimo %s)\n' "$passed" "$MIN_TESTS"
