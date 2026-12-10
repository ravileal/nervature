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
    'TRACEPARENT' \
    'nervature.executor.task' \
    '/trace/spans/ingest' \
    'x-mesh-token' \
    'urllib.request' \
    'NERVATURE_HUB_URL'; do
    grep -qF -- "$marker" <<<"$body" || return 1
  done
}

DOCKERFILE="${DOCKERFILE:-docker/Dockerfile.hub-executor-otel}"
check_dockerfile "$DOCKERFILE" || fail "Dockerfile sem marcadores de código obrigatórios"
# A documentação do endpoint é comentário de propósito: o hub só injeta TRACEPARENT.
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

# 3. /opt/stacks: rollout OTel autorizado no anime2 (whitelist), plex fail-closed.
check_stacks() {
  local root="$1"
  local stack_file
  for stack_file in \
    "$root/anime2/setup.sh" \
    "$root/anime2/docker-compose.hub.yml" \
    "$root/plex/docker-compose.hub.yml"; do
    [ -f "$stack_file" ] || return 1
  done
  python3 - "$root" <<'PY'
import re
import subprocess
import sys

root = sys.argv[1]
anime2 = f"{root}/anime2"
# Detecta marcadores concretos de configuração; prosa em comentário não é marcador.
otel = re.compile(
    r"(?i:hub-executor:local-otel|TRACEPARENT|nervature\.executor\.[A-Za-z0-9_.-]+"
    r"|--otel-[A-Za-z0-9-]+|OTEL_[A-Z0-9_]+|NERVATURE_(?:TOKEN|HUB_URL))"
    r"|OTLP[A-Z0-9_]*|opentelemetry(?:[-_][A-Za-z0-9-]+)?"
)
autorizados = {
    "hub-executor:local-otel", "TRACEPARENT", "nervature.executor.task",
    "--otel-enabled", "--otel-endpoint", "--otel-sample",
    "--executor-env OTEL_EXPORTER_OTLP_ENDPOINT",
    "NERVATURE_TOKEN", "NERVATURE_HUB_URL", "OTEL_EXPORTER_OTLP_ENDPOINT",
}


def nao_autorizados(texto):
    return sorted({token for token in otel.findall(texto) if token not in autorizados})


for nome in ("setup.sh", "docker-compose.hub.yml"):
    with open(f"{anime2}/{nome}") as handle:
        ruins = nao_autorizados(handle.read())
    if ruins:
        print(f"anime2/{nome}: marcadores não autorizados: {ruins}", file=sys.stderr)
        sys.exit(1)

# O diff é evidência do rollout: qualquer marcador fora da whitelist reprova.
if subprocess.run(
    ["git", "-C", anime2, "rev-parse", "--is-inside-work-tree"],
    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
).returncode == 0:
    diff = subprocess.run(
        ["git", "-C", anime2, "diff", "HEAD", "--", "setup.sh", "docker-compose.hub.yml"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
    )
    if diff.returncode != 0:
        sys.exit(1)
    ruins = nao_autorizados(diff.stdout)
    if ruins:
        print(f"diff anime2: marcadores não autorizados: {ruins}", file=sys.stderr)
        sys.exit(1)

# Plex permanece fail-closed para qualquer marcador OTel.
with open(f"{root}/plex/docker-compose.hub.yml") as handle:
    ruins = sorted(set(otel.findall(handle.read())))
if ruins:
    print(f"plex: marcadores OTel presentes: {ruins}", file=sys.stderr)
    sys.exit(1)
PY
}

check_stacks "$STACKS_ROOT" || fail "stacks ausentes ou marcadores OTel não autorizados: $STACKS_ROOT"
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
# Baselines medidos após o merge do hub como backend de traces (609/0 e 610/0).
expected = {"SEM_FEATURE": (609, 0), "COM_FEATURE": (610, 0)}[label]
assert (passed, failed) == expected, (label, passed, failed, expected)
print(f"{label} {passed}/{failed}")
PY
}

check_suite SEM_FEATURE
check_suite COM_FEATURE --features otel-mock
echo OK
