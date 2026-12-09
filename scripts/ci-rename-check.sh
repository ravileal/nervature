#!/usr/bin/env bash
# Guard the ci.local.yml / release.local.yml workflow rename.
# Fails when old paths survive, new paths are missing, a tracked file still
# points at an old workflow path, or a renamed workflow has invalid YAML.
set -uo pipefail

cd "$(git rev-parse --show-toplevel)" || exit 1

fail=0
note() { printf '[ci-rename-check] %s\n' "$*"; }
bad() { printf '[ci-rename-check] FAIL: %s\n' "$*" >&2; fail=1; }

OLD=(.github/workflows/ci.yml .github/workflows/release.yml)
NEW=(.github/workflows/ci.local.yml .github/workflows/release.local.yml)

# 1. old workflow files must be gone
for f in "${OLD[@]}"; do
  [[ -e "$f" ]] && bad "old workflow still exists: $f"
done

# 2. new workflow files must be present
for f in "${NEW[@]}"; do
  [[ -f "$f" ]] || bad "new workflow missing: $f"
done

# 3. no tracked file may still reference an old workflow path.
#    Excluded: this guard (it spells the patterns), the spec/plan that record
#    the rename, historical plans and TODO lists, and build/vendor trees.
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
while IFS= read -r f; do
  skip "$f" && continue
  if grep -nIE 'ci\.yml|release\.yml' -I -- "$f" >/dev/null 2>&1; then
    bad "stale workflow reference in $f"
    grep -nIE 'ci\.yml|release\.yml' -I -- "$f" >&2
  fi
done < <(git ls-files)

# 4. renamed workflows must parse as YAML
for f in "${NEW[@]}"; do
  [[ -f "$f" ]] || continue
  if ! python3 -c 'import sys, yaml; yaml.safe_load(open(sys.argv[1], encoding="utf-8"))' "$f" 2>/dev/null; then
    bad "invalid YAML: $f"
  fi
done

if ((fail)); then
  note "RED — rename incomplete"
  exit 1
fi
note "GREEN — old names absent, new names present, no stale refs, YAML valid"
