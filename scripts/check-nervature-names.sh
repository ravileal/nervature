#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
fail=0
check() {
  local file="$1" pattern="$2"
  [[ -f "$root/$file" ]] || { echo "FALHA: arquivo ausente: $file"; fail=1; return; }
  if grep -qiE "$pattern" "$root/$file" 2>/dev/null; then
    echo "FALHA: $file ainda contém $pattern"
    fail=1
  fi
}
check_package() {
  local file="$1" pattern="$2"
  [[ -f "$root/$file" ]] || { echo "FALHA: arquivo ausente: $file"; fail=1; return; }
  local section
  section="$(awk '/^\[package\]/{p=1;next} /^\[/{p=0} p' "$root/$file")"
  if grep -qiE "$pattern" <<<"$section"; then
    echo "FALHA: $file ([package]) ainda contém $pattern"
    fail=1
  fi
}
check_package Cargo.toml '^name = "event-hub"$'
check_package Cargo.toml '^name = "event_hub"$'
check packages/npm/package.json '"name": "@ravileal/event-hub"'
check packages/python/pyproject.toml '^name = "full-event-hub"$'
check front/index.html '<title>Event Hub'
check README.md '^# event-hub$'
exit "$fail"
