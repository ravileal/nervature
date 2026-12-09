#!/usr/bin/env bash
# Verificação read-only da integração OTel (A+C): artefatos, stacks e suítes.
# Nunca sobe container, nunca toca /opt/stacks, nunca faz deploy ou push.
set -euo pipefail
cd "$(dirname "$0")/.."

CARGO="${CARGO:-cargo}"
STACKS_ROOT="${STACKS_ROOT:-/opt/stacks}"
TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT

fail() {
  echo "FALHA: $*" >&2
  exit 1
}

# 1. YAML de referência precisa parsear e trocar a tag do executor.
python3 - <<'PY'
import yaml

path = "docker/docker-compose.hub-otel.yml"
with open(path) as handle:
    doc = yaml.safe_load(handle)
assert isinstance(doc, dict), path
hub = doc.get("services", {}).get("hub")
assert hub is not None, f"serviço hub ausente em {path}"
command = hub.get("command") or []
assert "hub-executor:local-otel" in command, f"tag não trocada: {command}"
print("YAML_OK")
PY

# 2. Dockerfile: comentários não contam. Cada marcador precisa estar em código.
check_dockerfile() {
  local file="$1"
  local body
  body="$(grep -v '^[[:space:]]*#' "$file")"
  local marker
  for marker in \
    'FROM hub-executor:local' \
    'opentelemetry-sdk' \
    'TRACEPARENT' \
    'nervature.executor.task' \
    '"service.name": "nervature"' \
    'OTEL_EXPORTER_OTLP_ENDPOINT'; do
    grep -qF -- "$marker" <<<"$body" || return 1
  done
}

DOCKERFILE="${DOCKERFILE:-docker/Dockerfile.hub-executor-otel}"
check_dockerfile "$DOCKERFILE" || fail "Dockerfile sem marcadores de código obrigatórios"
# A documentação do endpoint é comentário de propósito: o hub só injeta TRACEPARENT.
grep -qF -- '--executor-env OTEL_EXPORTER_OTLP_ENDPOINT' "$DOCKERFILE" \
  || fail "documentação de --executor-env ausente no Dockerfile"
grep -qF -- '--executor-env OTEL_EXPORTER_OTLP_ENDPOINT' docker/docker-compose.hub-otel.yml \
  || fail "documentação de --executor-env ausente no compose"

# Sonda: sem o corpo Python, a validação precisa falhar (comentários não bastam).
awk '
  /^RUN cat > \/otel-entrypoint.py/ { skip = 1; next }
  skip && /^PY$/ { skip = 0; next }
  !skip { print }
' "$DOCKERFILE" >"$TMPDIR/Dockerfile.sem-corpo"
if check_dockerfile "$TMPDIR/Dockerfile.sem-corpo"; then
  fail "sonda: Dockerfile sem corpo Python passou na validação"
fi
echo DOCKERFILE_OK

# 3. /opt/stacks intacto: paths obrigatórios e nenhum marcador desta task.
check_stacks() {
  local root="$1"
  local stack_file
  for stack_file in \
    "$root/anime2/setup.sh" \
    "$root/anime2/docker-compose.hub.yml" \
    "$root/plex/docker-compose.hub.yml"; do
    [ -f "$stack_file" ] || return 1
    if grep -qiE 'hub-executor:local-otel|TRACEPARENT|nervature\.executor\.task' "$stack_file"; then
      return 1
    fi
  done
  if git -C "$root/anime2" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    local stack_diff
    stack_diff="$(git -C "$root/anime2" diff -- setup.sh docker-compose.hub.yml \
      | grep -iE 'traceparent|local-otel|nervature\.executor\.task' || true)"
    [ -z "$stack_diff" ] || return 1
  fi
}

check_stacks "$STACKS_ROOT" || fail "stacks ausentes ou tocados por esta task: $STACKS_ROOT"
if check_stacks "$TMPDIR/stack-inexistente"; then
  fail "sonda: paths de stack inexistentes passaram na validação"
fi
echo STACKS_OK

# 4. Nenhum container novo de observabilidade.
containers="$(docker ps -a --format '{{.Names}}' | grep -iE 'otel|jaeger|tempo' || true)"
[ -z "$containers" ] || fail "containers de observabilidade presentes: $containers"
echo CONTAINERS_OK

# 5. Suítes nas duas configurações de feature.
check_suite() {
  local label="$1"
  shift
  "$CARGO" test --no-fail-fast --quiet "$@" -- --test-threads=1 \
    >"$TMPDIR/$label.out" 2>&1 || fail "$label falhou"
  python3 - "$label" "$TMPDIR/$label.out" <<'PY'
import re
import sys

label, path = sys.argv[1:]
lines = [line for line in open(path) if "test result:" in line]
passed = sum(int(re.search(r"(\d+) passed", line).group(1)) for line in lines)
failed = sum(int(re.search(r"(\d+) failed", line).group(1)) for line in lines)
# Baselines acompanham a suíte após o merge do span store.
expected = {"SEM_FEATURE": (608, 0), "COM_FEATURE": (609, 0)}[label]
assert (passed, failed) == expected, (label, passed, failed, expected)
print(f"{label} {passed}/{failed}")
PY
}

check_suite SEM_FEATURE
check_suite COM_FEATURE --features otel-mock
echo OK
