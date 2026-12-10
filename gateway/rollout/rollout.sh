#!/usr/bin/env bash
# Rollout A do hub gateway no stack anime2 (ou em copia sintetica).
#
# Funde o compose real do stack com o overlay gateway/rollout/docker-compose.hub.yml,
# grava o resultado em <stack>/docker-compose.gateway.yml com backup timestampado do
# estado SEM gateway, e aplica primeiro um unico alvo (--only) validando o health via
# VIP antes de qualquer ampliacao. Nunca toca os containers dos alvos: so sobe
# `gateway` e `route-init-<alvo>` com --no-deps.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
OVERLAY="$SCRIPT_DIR/docker-compose.hub.yml"
PROBE_IMAGE="${ROLLOUT_PROBE_IMAGE:-python:3.12-alpine}"
GATEWAY_SRC="${GATEWAY_SRC:-$REPO_ROOT/gateway}"
COMPOSE_NAME="${ROLLOUT_COMPOSE_NAME:-docker-compose.gateway.yml}"
MARKER_NAME=".gateway-rollout.json"

STACK_DIR=""
TARGETS_FILE="$SCRIPT_DIR/targets.anime2.json"
ONLY=""
ALL=0
DRY=0
BASES=()

usage() {
  cat <<'EOF'
uso: rollout.sh --stack <dir> [--only <alvo> | --all] [--targets <json>]
                 [--base <compose> ...] [--dry-run]

  --stack    diretorio do stack (obrigatorio)
  --only     aplica gateway + route-init somente nesse alvo e valida antes de ampliar
  --all      aplica todos os alvos em sequencia, cada um validado antes do proximo
  --targets  JSON de alvos (default: gateway/rollout/targets.anime2.json)
  --base     compose base do stack; repetivel (default: <stack>/docker-compose.yml)
  --dry-run  renderiza e mostra o plano, sem subir/alterar nada
EOF
}

info() { printf 'ROLLOUT_STEP %s\n' "$1"; }
ok() { printf 'ROLLOUT_OK %s\n' "$1"; }
die() { printf 'ROLLOUT_FAIL %s\n' "$1"; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --stack) STACK_DIR="${2:-}"; shift 2 ;;
    --only) ONLY="${2:-}"; shift 2 ;;
    --all) ALL=1; shift ;;
    --targets) TARGETS_FILE="${2:-}"; shift 2 ;;
    --base) BASES+=("${2:-}"); shift 2 ;;
    --dry-run) DRY=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage; die "argumento desconhecido: $1" ;;
  esac
done

[ -n "$STACK_DIR" ] || { usage; die "faltou --stack"; }
[ -d "$STACK_DIR" ] || die "stack ausente: $STACK_DIR"
[ -f "$TARGETS_FILE" ] || die "targets ausente: $TARGETS_FILE"
[ -f "$OVERLAY" ] || die "overlay ausente: $OVERLAY"
[ -d "$GATEWAY_SRC" ] || die "gateway src ausente: $GATEWAY_SRC"
command -v python3 >/dev/null || die "python3 ausente"
command -v docker >/dev/null || die "docker ausente"

STACK_DIR="$(cd "$STACK_DIR" && pwd)"
COMPOSE_FILE="$STACK_DIR/$COMPOSE_NAME"
MARKER="$STACK_DIR/$MARKER_NAME"

if [ ${#BASES[@]} -eq 0 ]; then
  if [ -f "$STACK_DIR/docker-compose.yml" ]; then
    BASES=("$STACK_DIR/docker-compose.yml")
  else
    die "sem --base e sem $STACK_DIR/docker-compose.yml"
  fi
fi
BASE_ARGS=()
for base in "${BASES[@]}"; do
  [ -f "$base" ] || die "compose base ausente: $base"
  BASE_ARGS+=(-f "$base")
done

TMP="$(mktemp -d "${TMPDIR:-/tmp}/gw-rollout.XXXXXX")" || die "mktemp falhou"
trap 'rm -rf "$TMP"' EXIT

# --- 1. Alvos: uma fonte so (targets.anime2.json) vira env do compose. ----------
python3 - "$TARGETS_FILE" "$TMP/targets.sh" "$TMP/gateway-targets.json" "$ONLY" "$ALL" <<'PY' || die "targets invalido"
import json
import shlex
import sys

path, shell_out, targets_out = sys.argv[1], sys.argv[2], sys.argv[3]
only, all_flag = sys.argv[4], sys.argv[5]
with open(path, encoding="utf-8") as fh:
    doc = json.load(fh)

targets = doc.get("targets") or []
if not targets:
    raise SystemExit("targets vazio")

# M2: so alvo explicitamente confirmed=true pode receber o rollout, tanto em
# --only quanto em --all. Recusa aqui, antes de qualquer chamada ao docker.
if only:
    selected = [t for t in targets if str(t["service"]) == only]
elif all_flag == "1":
    selected = list(targets)
else:
    selected = []
unconfirmed = [str(t["service"]) for t in selected if t.get("confirmed") is not True]
if unconfirmed:
    raise SystemExit(
        "alvo nao confirmado: %s (confirmed != true); rollout recusado. "
        "Confirme o alvo no JSON ou use --only em alvo confirmado."
        % ", ".join(unconfirmed)
    )

def key(service):
    return service.upper().replace("-", "_")

lines = []
def put(name, value):
    lines.append("%s=%s" % (name, shlex.quote(str(value))))

put("TARGET_PROJECT", doc.get("project", "anime2"))
put("TARGET_NETWORK", doc.get("network", "anime2_media_net"))
put("TARGET_HUB_SERVICE", doc.get("hub_service", "hub"))
put("TARGET_HUB_IP", doc.get("hub_ip", ""))
put("TARGET_SERVICES", " ".join(str(t["service"]) for t in targets))
put("TARGET_COUNT", len(targets))

items = []
for target in targets:
    service = str(target["service"])
    k = key(service)
    vip = str(target["vip"])
    backend_host = str(target["ip"])
    dport = int(target.get("dport", target.get("backend_port")))
    backend_port = int(target.get("backend_port", dport))
    health_port = int(target.get("health_port", backend_port))
    health_path = str(target.get("health_path", "/health"))
    accept = " ".join(str(a) for a in target.get("health_accept", [200]))
    put("ROUTE_TARGET_%s" % k, service)
    put("VIP_%s" % k, vip)
    put("TARGET_IP_%s" % k, backend_host)
    put("DPORT_%s" % k, dport)
    put("BACKEND_PORT_%s" % k, backend_port)
    put("HEALTH_PORT_%s" % k, health_port)
    put("HEALTH_PATH_%s" % k, health_path)
    put("HEALTH_ACCEPT_%s" % k, accept)
    put("ROUTES_%s" % k, "%s=%s" % (vip, doc.get("hub_ip", "")))
    items.append({
        "vip": vip,
        "dport": dport,
        "backend_host": backend_host,
        "backend_port": backend_port,
    })

# Compatibilidade com o proxy de 1 alvo da develop: o primeiro alvo da lista
# alimenta as variaveis legadas. O proxy generalizado da F1 ignora isso quando
# GATEWAY_TARGETS esta presente.
first = targets[0]
put("GATEWAY_VIP_LEGACY", str(first["vip"]))
put("GATEWAY_ALVO_HOST_LEGACY", str(first["ip"]))
put("GATEWAY_ALVO_PORT_LEGACY", int(first.get("backend_port", first.get("dport"))))

with open(shell_out, "w", encoding="utf-8") as fh:
    fh.write("\n".join(lines) + "\n")
with open(targets_out, "w", encoding="utf-8") as fh:
    json.dump(items, fh, separators=(",", ":"))
    fh.write("\n")
PY

# shellcheck disable=SC1090
. "$TMP/targets.sh"
GATEWAY_TARGETS="$(cat "$TMP/gateway-targets.json")"
export GATEWAY_TARGETS GATEWAY_VIP_LEGACY GATEWAY_ALVO_HOST_LEGACY GATEWAY_ALVO_PORT_LEGACY
export HUB_IP="$TARGET_HUB_IP"
for svc in $TARGET_SERVICES; do
  k="$(printf '%s' "$svc" | tr 'a-z-' 'A-Z_')"
  for prefix in ROUTE_TARGET VIP TARGET_IP DPORT BACKEND_PORT HEALTH_PORT HEALTH_PATH HEALTH_ACCEPT ROUTES; do
    eval "export ${prefix}_${k}"
  done
done

# --- 1b. Span ingest: token e endpoint resolvidos aqui, fora de log/URL. ------
# Precedencia: MESH_TOKEN do ambiente; senao o arquivo do hub (0600 na origem).
# Sem token o span tomaria 401 no hub real, entao o rollout falha fechado.
GATEWAY_INGEST_URL="${GATEWAY_INGEST_URL:-http://172.23.0.2:8095/trace/spans/ingest}"
MESH_TOKEN_FILE="${MESH_TOKEN_FILE:-/home/ravi/.config/event-hub/mesh-token}"
if [ -z "${MESH_TOKEN:-}" ] && [ -r "$MESH_TOKEN_FILE" ]; then
  MESH_TOKEN="$(tr -d '\r\n' < "$MESH_TOKEN_FILE")"
fi
[ -n "${MESH_TOKEN:-}" ] ||
  die "MESH_TOKEN ausente (defina MESH_TOKEN ou MESH_TOKEN_FILE=$MESH_TOKEN_FILE; sem ele o span toma 401)"
export MESH_TOKEN GATEWAY_INGEST_URL
info "span ingest url=$GATEWAY_INGEST_URL token_sha256=$(printf '%s' "$MESH_TOKEN" | sha256sum | cut -d' ' -f1)"

# --- 2. Validacoes de intencao antes de tocar em qualquer coisa. ----------------
if [ -n "$ONLY" ]; then
  case " $TARGET_SERVICES " in
    *" $ONLY "*) ;;
    *) die "alvo desconhecido em --only: $ONLY (declarados: $TARGET_SERVICES)" ;;
  esac
elif [ "$ALL" -ne 1 ]; then
  usage
  die "use --only <alvo> (rollout em 1 alvo) ou --all (ampliacao sequencial)"
fi

docker network inspect "$TARGET_NETWORK" >/dev/null 2>&1 ||
  die "rede $TARGET_NETWORK ausente"

compose_base() {
  docker compose -p "$TARGET_PROJECT" --project-directory "$STACK_DIR" "${BASE_ARGS[@]}" "$@"
}
compose_rollout() {
  docker compose -p "$TARGET_PROJECT" --project-directory "$STACK_DIR" -f "$COMPOSE_FILE" "$@"
}

# --- 3. Renderizacao: estado SEM gateway (backup) e estado COM gateway. ---------
info "render plain (sem gateway)"
compose_base config > "$TMP/plain.yml" 2>"$TMP/plain.err" ||
  { cat "$TMP/plain.err" >&2; die "render do compose base falhou"; }
[ -s "$TMP/plain.yml" ] || die "render do compose base vazio"

info "render rollout (com gateway + route-init)"
compose_base -f "$OVERLAY" config > "$TMP/merged.yml" 2>"$TMP/merged.err" ||
  { cat "$TMP/merged.err" >&2; die "render do overlay falhou"; }

for svc in $TARGET_SERVICES; do
  grep -q "^  route-init-${svc}:" "$TMP/merged.yml" ||
    die "overlay sem route-init-${svc} (servico do alvo ausente no compose base?)"
done
grep -q "^  gateway:" "$TMP/merged.yml" || die "overlay sem servico gateway"

# O token nunca pode ficar gravado no compose do stack: devolve o placeholder e
# resolve no `up` a partir do ambiente exportado. O stack real ja carrega o token
# em outros servicos (compose pre-existente), entao a garantia e do bloco
# `gateway`: se o valor sobreviver la, o rollout aborta em vez de gravar segredo.
python3 - "$TMP/merged.yml" "$MESH_TOKEN" <<'PY' || die "sanitizacao do token no compose falhou"
import re
import sys

path, token = sys.argv[1], sys.argv[2]
with open(path, encoding="utf-8") as fh:
    text = fh.read()
text, count = re.subn(
    r"(?m)^(\s*)MESH_TOKEN:.*$", r'\1MESH_TOKEN: "${MESH_TOKEN:-}"', text
)
if count != 1:
    raise SystemExit("MESH_TOKEN renderizado %d vez(es), esperado 1" % count)

lines = text.splitlines()
start = None
for index, line in enumerate(lines):
    if re.match(r"^  gateway:\s*$", line):
        start = index + 1
        break
if start is None:
    raise SystemExit("servico gateway ausente no compose renderizado")
end = len(lines)
for index in range(start, len(lines)):
    if re.match(r"^  [A-Za-z0-9_.-]+:\s*$", lines[index]):
        end = index
        break
if token and token in "\n".join(lines[start:end]):
    raise SystemExit("token presente no bloco do gateway")
with open(path, "w", encoding="utf-8") as fh:
    fh.write(text)
PY

if [ -n "$ONLY" ]; then SELECTED="$ONLY"; else SELECTED="$TARGET_SERVICES"; fi
info "plano only=[${ONLY:-}] apply=[$SELECTED] project=$TARGET_PROJECT network=$TARGET_NETWORK"

if [ "$DRY" -eq 1 ]; then
  ok "dry-run only=[${ONLY:-}] apply=[$SELECTED] compose=$COMPOSE_NAME"
  exit 0
fi

# --- 4. Backup timestampado + marker (fail-closed do rollback depende dele). ----
ts="$(date -u +%Y%m%dT%H%M%SZ)"
backup=""
if [ -f "$MARKER" ]; then
  backup="$(python3 - "$MARKER" <<'PY'
import json, sys
try:
    print(json.load(open(sys.argv[1], encoding="utf-8")).get("backup", ""))
except Exception:
    print("")
PY
)"
fi
if [ -z "$backup" ] || [ ! -s "$backup" ]; then
  backup="$COMPOSE_FILE.rollback-$ts.bak"
  # M9: o plain preserva tokens literais de servicos legados; cria ja em 0600.
  install -m 0600 "$TMP/plain.yml" "$backup" || die "backup falhou: $backup"
  info "backup criado $(basename "$backup")"
else
  info "backup existente reutilizado $(basename "$backup")"
fi
chmod 0600 "$backup" || die "chmod do backup falhou: $backup"

# Codigo do gateway dentro do stack: uma vez por rollout, com backup do que havia.
code_dir="$STACK_DIR/gateway"
code_backup=""
if [ ! -f "$MARKER" ]; then
  if [ -e "$code_dir" ]; then
    code_backup="$STACK_DIR/gateway.rollback-$ts.bak"
    cp -a "$code_dir" "$code_backup" || die "backup do codigo falhou: $code_backup"
    info "backup do codigo $(basename "$code_backup")"
  fi
fi
if [ -f "$MARKER" ]; then
  code_backup="$(python3 - "$MARKER" <<'PY'
import json, sys
try:
    print(json.load(open(sys.argv[1], encoding="utf-8")).get("code_backup") or "")
except Exception:
    print("")
PY
)"
fi
mkdir -p "$code_dir" || die "mkdir code_dir falhou"
for f in hub-proxy.py nftables.conf route-init.sh; do
  [ -f "$GATEWAY_SRC/$f" ] || die "codigo ausente: $GATEWAY_SRC/$f"
  cp "$GATEWAY_SRC/$f" "$code_dir/$f" || die "stage falhou: $f"
done
python3 - "$MARKER" "$COMPOSE_NAME" "$backup" "$code_dir" "$code_backup" \
  "$TARGET_PROJECT" "$TARGET_NETWORK" "$TARGET_HUB_SERVICE" "$TARGET_HUB_IP" \
  "$TARGET_SERVICES" "$TMP/targets.sh" <<'PY' || die "marker falhou"
import json
import sys
import time

(marker, compose, backup, code_dir, code_backup,
 project, network, hub_service, hub_ip, services, shell_env) = sys.argv[1:12]

vips = {}
with open(shell_env, encoding="utf-8") as fh:
    for line in fh:
        line = line.strip()
        if not line or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip().strip("'\"")
        if key.startswith("VIP_"):
            vips[key[4:].lower().replace("_", "-")] = value

doc = {
    "applied_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "compose": compose,
    "backup": backup,
    "code_dir": code_dir,
    "code_backup": code_backup or None,
    "project": project,
    "network": network,
    "hub_service": hub_service,
    "hub_ip": hub_ip,
    "targets": services.split(),
    "vips": vips,
}
with open(marker, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY

# Marker antes do compose: se a escrita do compose falhar, o rollback ainda
# encontra backup+marker e desfaz o estado em vez de responder skip=no-marker.
# M9: o compose gerado preserva tokens literais de servicos pre-existentes, entao
# nasce 0600 (nunca ha janela legivel por grupo/outros) e o mv preserve o modo.
install -m 0600 "$TMP/merged.yml" "$COMPOSE_FILE.tmp.$$" ||
  die "escrita do compose falhou"
chmod 0600 "$COMPOSE_FILE.tmp.$$" || die "chmod do compose falhou"
mv "$COMPOSE_FILE.tmp.$$" "$COMPOSE_FILE" || die "mv do compose falhou"
chmod 0600 "$COMPOSE_FILE" || die "chmod do compose falhou"
info "compose gravado $COMPOSE_NAME (modo 0600)"

# --- 5. Aplicacao: gateway primeiro, depois um alvo por vez com gate. -----------
hub_cid="$(compose_rollout ps -q "$TARGET_HUB_SERVICE" 2>/dev/null | head -1)"
[ -n "$hub_cid" ] || die "servico do hub ($TARGET_HUB_SERVICE) nao esta rodando"

info "up gateway (netns service:$TARGET_HUB_SERVICE)"
compose_rollout up -d --no-deps gateway >/dev/null 2>&1 ||
  die "gateway nao subiu (rollback disponivel: gateway/rollback.sh)"

ready=0
for _i in $(seq 1 "${ROLLOUT_READY_TIMEOUT:-90}"); do
  # Log em arquivo: `logs | grep -q` fecha o pipe no primeiro match e, sob
  # `set -o pipefail`, o SIGPIPE do compose logs (141) derruba o pipeline; com
  # log grande o gateway esta READY ha minutos e o rollout abortava em 90s.
  compose_rollout logs --no-color gateway >"$TMP/gateway.log" 2>&1 || true
  if grep -q 'READY hub proxy' "$TMP/gateway.log"; then
    ready=1
    break
  fi
  sleep 1
done
[ "$ready" -eq 1 ] || {
  tail -5 "$TMP/gateway.log" >&2
  die "gateway sem READY"
}
info "gateway READY"

getv() { eval "printf '%s' \"\${$1:-}\""; }

route_present() { # <servico-alvo> <vip>
  local cid svc vip
  svc="$1"; vip="$2"
  cid="$(compose_rollout ps -q "$svc" 2>/dev/null | head -1)"
  [ -n "$cid" ] || return 1
  timeout 45 docker run --rm --network "container:$cid" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys
octets = [int(x) for x in sys.argv[1].split(".")]
target = octets[0] | (octets[1] << 8) | (octets[2] << 16) | (octets[3] << 24)
for line in open("/proc/net/route").read().splitlines()[1:]:
    fields = line.split()
    if len(fields) > 1 and fields[1].upper() == "%08X" % target:
        print("ROUTE_PRESENT")
        sys.exit(0)
sys.exit(1)
' "$vip" >/dev/null 2>&1
}

probe_http() { # <servico-alvo> <url> <accept>
  local cid
  cid="$(compose_rollout ps -q "$1" 2>/dev/null | head -1)"
  [ -n "$cid" ] || return 1
  timeout 45 docker run --rm --network "container:$cid" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys, urllib.request
url = sys.argv[1]
accept = {int(x) for x in sys.argv[2].split()}
try:
    with urllib.request.urlopen(url, timeout=5) as resp:
        print("HTTP_STATUS=%d" % resp.status)
        sys.exit(0 if resp.status in accept else 1)
except Exception as exc:
    print("HTTP_STATUS=ERR type=%s" % type(exc).__name__)
    sys.exit(1)
' "$2" "$3"
}

validated=0
for svc in $SELECTED; do
  k="$(printf '%s' "$svc" | tr 'a-z-' 'A-Z_')"
  vip="$(getv "VIP_$k")"
  hport="$(getv "HEALTH_PORT_$k")"
  hpath="$(getv "HEALTH_PATH_$k")"
  accept="$(getv "HEALTH_ACCEPT_$k")"

  info "up route-init-$svc rota ${vip}/32"
  compose_rollout up -d --no-deps "route-init-$svc" >/dev/null 2>&1 ||
    die "route-init-$svc nao subiu"

  present=0
  for _i in $(seq 1 "${ROLLOUT_ROUTE_TIMEOUT:-30}"); do
    if route_present "$svc" "$vip"; then present=1; break; fi
    sleep 1
  done
  [ "$present" -eq 1 ] || {
    compose_rollout logs --no-color "route-init-$svc" 2>&1 | tail -5 >&2
    die "rota ${vip}/32 ausente em $svc"
  }

  url="http://${vip}:${hport}${hpath}"
  if probe_http "$svc" "$url" "$accept"; then
    info "health $svc url=$url ok"
    validated=$((validated + 1))
  else
    die "health via VIP falhou service=$svc url=$url (ampliacao bloqueada)"
  fi
done

ok "only=[${ONLY:-}] validated=$validated selected=[$SELECTED] compose=$COMPOSE_NAME"
