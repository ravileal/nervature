#!/usr/bin/env bash
# Verificação read-only da integração OTel (A+C): artefatos, stacks e suítes.
# Nunca sobe container, nunca toca /opt/stacks, nunca faz deploy ou push.
set -euo pipefail
cd "$(dirname "$0")/.."

CARGO="${CARGO:-cargo}"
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

# 2. Dockerfile de referência: derivado da imagem atual, com SDK e contexto W3C.
DOCKERFILE="docker/Dockerfile.hub-executor-otel"
grep -q '^FROM hub-executor:local' "$DOCKERFILE" || fail "Dockerfile não deriva de hub-executor:local"
grep -q 'opentelemetry-sdk' "$DOCKERFILE" || fail "SDK OTel ausente no Dockerfile"
grep -q 'TRACEPARENT' "$DOCKERFILE" || fail "leitura de TRACEPARENT ausente"
grep -q 'nervature.executor.task' "$DOCKERFILE" || fail "span filho ausente"
grep -q '"service.name": "nervature"' "$DOCKERFILE" || fail "service name ausente"
grep -q 'OTEL_EXPORTER_OTLP_ENDPOINT' "$DOCKERFILE" || fail "endpoint OTLP ausente"
echo DOCKERFILE_OK

# 3. /opt/stacks intacto: nenhum marcador desta task nos arquivos reais, nem no diff local.
for stack_file in \
  /opt/stacks/anime2/setup.sh \
  /opt/stacks/anime2/docker-compose.hub.yml \
  /opt/stacks/plex/docker-compose.hub.yml; do
  [ -f "$stack_file" ] || continue
  if grep -qiE 'hub-executor:local-otel|TRACEPARENT|nervature\.executor\.task' "$stack_file"; then
    fail "stack tocado por esta task: $stack_file"
  fi
done
if git -C /opt/stacks/anime2 rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  stack_diff="$(git -C /opt/stacks/anime2 diff -- setup.sh docker-compose.hub.yml \
    | grep -iE 'traceparent|local-otel|nervature\.executor\.task' || true)"
  [ -z "$stack_diff" ] || fail "diff OTel em /opt/stacks/anime2: $stack_diff"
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
expected = {"SEM_FEATURE": (591, 0), "COM_FEATURE": (592, 0)}[label]
assert (passed, failed) == expected, (label, passed, failed, expected)
print(f"{label} {passed}/{failed}")
PY
}

check_suite SEM_FEATURE
check_suite COM_FEATURE --features otel-mock
echo OK
