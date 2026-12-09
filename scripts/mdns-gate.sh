#!/usr/bin/env bash
# Gate do submódulo mDNS: exige contagem mínima no modo padrão E com a feature.
set -euo pipefail
cd "$(dirname "$0")/.."

CARGO="${CARGO:-cargo}"
MIN_DEFAULT_TESTS="${MIN_DEFAULT_TESTS:-5}"
MIN_TESTS="${MIN_TESTS:-7}"

check_mode() {
  local label="$1" minimum="$2"
  shift 2
  echo "== $label =="
  local output result passed failed
  output="$($CARGO test "$@" --test mdns_lifecycle 2>&1)" || {
    printf '%s\n' "$output"
    echo "FALHA: $label não compilou/rodou" >&2
    exit 1
  }
  printf '%s\n' "$output"
  result="$(printf '%s\n' "$output" | grep 'test result:' | tail -1 || true)"
  passed="$(printf '%s' "$result" | sed -nE 's/.*([0-9]+) passed.*/\1/p')"
  failed="$(printf '%s' "$result" | sed -nE 's/.*([0-9]+) failed.*/\1/p')"
  if [ -z "$passed" ] || [ "$passed" -lt "$minimum" ] || [ "${failed:-1}" -ne 0 ]; then
    echo "FALHA: $label com ${passed:-0} testes (${failed:-?} falhas), mínimo $minimum" >&2
    exit 1
  fi
  CHECKED_PASSED="$passed"
}

check_mode "default" "$MIN_DEFAULT_TESTS"
DEFAULT_PASSED="$CHECKED_PASSED"
check_mode "feature mdns-fake" "$MIN_TESTS" --features mdns-fake
FEATURE_PASSED="$CHECKED_PASSED"

printf 'mdns gate OK: default=%s (mínimo %s), feature=%s (mínimo %s)\n' \
  "$DEFAULT_PASSED" "$MIN_DEFAULT_TESTS" "$FEATURE_PASSED" "$MIN_TESTS"
