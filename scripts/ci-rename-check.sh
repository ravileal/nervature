#!/usr/bin/env bash
# Guard the ci.yml -> ci.local.yml rename.
# release.yml MUST keep its name: PyPI trusted publishers for `nervature` and
# `full-event-hub` were registered with workflow file "release.yml", so
# renaming it changes the OIDC identity and breaks publishing.
set -uo pipefail

cd "$(git rev-parse --show-toplevel)" || exit 1

fail=0
note() { printf '[ci-rename-check] %s\n' "$*"; }
bad() { printf '[ci-rename-check] FAIL: %s\n' "$*" >&2; fail=1; }

CI_OLD=.github/workflows/ci.yml
CI_NEW=.github/workflows/ci.local.yml
RELEASE=.github/workflows/release.yml
RELEASE_RENAMED=.github/workflows/release.local.yml

# 1. the CI rename must be complete
[[ -e "$CI_OLD" ]] && bad "old workflow still exists: $CI_OLD"
[[ -f "$CI_NEW" ]] || bad "new workflow missing: $CI_NEW"

# 2. the release workflow identity is OIDC-bound: keep the original, no alias
[[ -f "$RELEASE" ]] || bad "release workflow missing (PyPI OIDC needs release.yml): $RELEASE"
[[ -e "$RELEASE_RENAMED" ]] && bad "release workflow renamed (breaks PyPI OIDC): $RELEASE_RENAMED"

# 3. no tracked file may still point at the old CI path or at the orphan alias.
#    Exceptions are the rename record itself (this guard, spec, plan, historical
#    plans, TODO) and build/vendor trees — documented in the spec, "Exceções
#    do guard". They describe the rename; they are not live references.
skip() {
  case "$1" in
    scripts/ci-rename-check.sh) return 0 ;;
    docs/superpowers/specs/2026-12-09-ci-local-rename-design.md) return 0 ;;
    docs/superpowers/plans/2026-12-09-ci-local-rename.md) return 0 ;;
    docs/superpowers/plans/2026-12-08-nervature-rename.md) return 0 ;;
    TODO.md|TODO.ci-rename.md) return 0 ;;
    node_modules/*|target/*|.git/*) return 0 ;;
    *) return 1 ;;
  esac
}

# A failed enumeration must close the gate, never be read as "no stale refs".
if ! tracked=$(git ls-files 2>&1); then
  bad "git ls-files failed — cannot verify tracked references"
  printf '%s\n' "$tracked" >&2
else
  while IFS= read -r f; do
    skip "$f" && continue
    hits=$(grep -nE 'ci\.yml|release\.local\.yml' -I -- "$f" 2>/dev/null || true)
    [[ -n "$hits" ]] || continue
    bad "stale workflow reference in $f"
    printf '%s\n' "$hits" >&2
  done <<< "$tracked"
fi

# 4. YAML validation: an unavailable validator is NOT an invalid YAML.
validator_ok=1
if ! command -v python3 >/dev/null 2>&1; then
  bad "YAML validator unavailable: python3 not found"
  validator_ok=0
elif ! python3 -c 'import yaml' >/dev/null 2>&1; then
  bad "YAML validator unavailable: PyYAML not importable"
  validator_ok=0
fi
if ((validator_ok)); then
  for f in "$CI_NEW" "$RELEASE"; do
    [[ -f "$f" ]] || continue
    if ! python3 -c 'import sys, yaml; yaml.safe_load(open(sys.argv[1], encoding="utf-8"))' "$f" >/dev/null 2>&1; then
      bad "invalid YAML: $f"
    fi
  done
fi

if ((fail)); then
  note "RED — CI rename incomplete or release identity changed"
  exit 1
fi
note "GREEN — ci.local.yml in place, ci.yml gone, release.yml kept, no stale refs, YAML valid"
