#!/usr/bin/env bash
# Prova sintetica do rollout A (gateway + rotas /32) e do rollback adaptado.
#
# Nada de producao: projeto/rede gw-f2-*, containers gw-f2-*, alvos falsos.
# ANTES   -> alvos diretos, sem gateway, sem rota /32, sem NET_ADMIN.
# DURANTE -> rollout em 1 alvo (translator) valida health via VIP; os demais
#            alvos continuam sem rota (assercao negativa).
# DEPOIS  -> rollback restaura o compose, remove containers/rotas/nft, alvos
#            seguem de pe e respondem direto; fail-closed antes de tocar em nada.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Lane configuravel: o default preserva gw-f2-* (suite historica); a prova da F9
# roda com GW_LANE_* em gw-f9-* para nunca colidir com a lane do rollout real.
PROJECT="${GW_LANE_PROJECT:-gw-f2-rollout}"
NETWORK="${GW_LANE_NETWORK:-gw-f2-net}"
LANE_PREFIX="${GW_LANE_PREFIX:-gw-f2-}"
LANE_SUBNETS="${GW_LANE_SUBNETS:-172.31 172.32}"
PROBE_IMAGE="python:3.12-alpine"
RUN_TARGET_ROLLBACK="${RUN_TARGET_ROLLBACK:-0}"
RUN_HUB_MODE_ROLLBACK="${RUN_HUB_MODE_ROLLBACK:-0}"
PASS=0
FAIL=0

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
finish() { printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"; [ "$FAIL" -eq 0 ]; }

TMP="$(mktemp -d "${TMPDIR:-/tmp}/${LANE_PREFIX}test.XXXXXX")"
STACK="$TMP/stack"
TARGETS_JSON="$TMP/targets.json"
TOKEN_FILE="${MESH_TOKEN_FILE:-/home/ravi/.config/event-hub/mesh-token}"
# Nunca apontar o GATEWAY_INGEST_URL da lane para o hub real: o sink local do
# proprio proxy (127.0.0.1:18082) valida o token e nao sai do container.
LANE_INGEST="${F2_INGEST_URL:-http://127.0.0.1:18082/trace/spans/ingest}"
TOKEN=""
TOKEN_SHA=""
if [ -r "$TOKEN_FILE" ]; then
  TOKEN="$(tr -d '\r\n' < "$TOKEN_FILE")"
  [ -n "$TOKEN" ] && TOKEN_SHA="$(printf '%s' "$TOKEN" | sha256sum | cut -d' ' -f1)"
fi
export GATEWAY_INGEST_URL="$LANE_INGEST"

purge() {
  docker ps -aq --filter "label=com.docker.compose.project=$PROJECT" 2>/dev/null |
    xargs -r docker rm -f >/dev/null 2>&1 || true
  docker ps -aq --filter "name=$LANE_PREFIX" 2>/dev/null |
    xargs -r docker rm -f >/dev/null 2>&1 || true
  docker network rm "$NETWORK" >/dev/null 2>&1 || true
}
cleanup() { purge; rm -rf "$TMP"; }
trap cleanup EXIT

dcb() { docker compose -p "$PROJECT" -f "$STACK/docker-compose.yml" "$@"; }
dcr() { docker compose -p "$PROJECT" -f "$STACK/docker-compose.gateway.yml" "$@"; }

cid_of() { dcb ps -q "$1" 2>/dev/null | head -1; }

net_admin_count() {
  local n=0 cid
  for cid in $(docker ps -aq --filter "label=com.docker.compose.project=$PROJECT" 2>/dev/null); do
    case "$(docker inspect -f '{{json .HostConfig.CapAdd}}' "$cid" 2>/dev/null)" in
      *NET_ADMIN*) n=$((n + 1)) ;;
    esac
  done
  printf '%s' "$n"
}

route_present() { # <cid> <vip>; 0 presente, 1 ausente medido, 2 medicao falhou
  local out
  out="$(timeout 45 docker run --rm --network "container:$1" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys
octets = [int(x) for x in sys.argv[1].split(".")]
target = octets[0] | (octets[1] << 8) | (octets[2] << 16) | (octets[3] << 24)
for line in open("/proc/net/route").read().splitlines()[1:]:
    fields = line.split()
    if len(fields) > 1 and fields[1].upper() == "%08X" % target:
        print("ROUTE_PRESENT")
        sys.exit(0)
print("ROUTE_ABSENT")
sys.exit(0)
' "$2" 2>/dev/null)" || return 2
  case "$out" in
    *ROUTE_PRESENT*) return 0 ;;
    *ROUTE_ABSENT*) return 1 ;;
    *) return 2 ;;
  esac
}

http_in_netns() { # <cid> <url> <timeout>
  timeout 45 docker run --rm --network "container:$1" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys, urllib.request
try:
    with urllib.request.urlopen(sys.argv[1], timeout=float(sys.argv[2])) as resp:
        print("HTTP_STATUS=%d" % resp.status)
        sys.exit(0 if 200 <= resp.status < 300 else 1)
except Exception as exc:
    print("HTTP_STATUS=ERR type=%s" % type(exc).__name__)
    sys.exit(1)
' "$2" "$3"
}

direct_http() { # <servico> <porta> <path>
  local cid
  cid="$(cid_of "$1")"
  [ -n "$cid" ] || return 1
  docker exec "$cid" python3 -c '
import sys, urllib.request
with urllib.request.urlopen("http://127.0.0.1:%s%s" % (sys.argv[1], sys.argv[2]), timeout=5) as resp:
    sys.exit(0 if resp.status == 200 else 1)
' "$2" "$3" >/dev/null 2>&1
}

flood_gateway_logs() { # <cid do alvo> <url via VIP> <n>
  # Regressao do readiness do rollout: com log grande, o antigo
  # `logs | grep -q` morria por SIGPIPE sob pipefail (141), o loop esperava 90s
  # e o rollout falhava com "gateway sem READY".
  docker run --rm --network "container:$1" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys, urllib.request
url, count = sys.argv[1], int(sys.argv[2])
for _ in range(count):
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            resp.read()
    except Exception:
        pass
' "$2" "$3" >/dev/null 2>&1
}

# `env` resolvido pelo PATH e' o wrapper quebrado ~/.local/bin/env (sem
# `exec "$@"`, no-op silencioso: EXIT=0 e zero saida). O harness usa o binario
# absoluto para nao depender do PATH do host; o wrapper do host e' reportado ao
# manager e nao e' corrigido por este executor.
rollout() {
  /usr/bin/env NAME_PREFIX="$LANE_PREFIX" GATEWAY_SRC="${F2_GATEWAY_SRC:-$ROOT/gateway}" \
    MESH_TOKEN_FILE="${MESH_TOKEN_FILE:-$TOKEN_FILE}" \
    GATEWAY_INGEST_URL="${GATEWAY_INGEST_URL:-$LANE_INGEST}" \
    bash "$ROOT/gateway/rollout/rollout.sh" --stack "$STACK" \
    --targets "${TARGETS_FOR_CALL:-$TARGETS_JSON}" "$@"
}

ingest_probe() { # <token> -> INGEST_STATUS=<n>; token so via stdin, nunca argv
  printf '%s' "$1" | timeout 45 docker exec -i "$GW_CID" python3 -c '
import sys, urllib.request, urllib.error
token = sys.stdin.read().strip()
url = "http://127.0.0.1:%s/trace/spans/ingest" % sys.argv[1]
req = urllib.request.Request(
    url, data=b"{\"spans\":[]}",
    headers={"Content-Type": "application/json", "x-mesh-token": token},
    method="POST")
try:
    with urllib.request.urlopen(req, timeout=5) as resp:
        print("INGEST_STATUS=%d" % resp.status)
except urllib.error.HTTPError as exc:
    print("INGEST_STATUS=%d" % exc.code)
' 18082 2>&1
}

rollback() {
  /usr/bin/env ROLLBACK_STACK_DIR="$STACK" \
    ROLLBACK_HEALTH_SERVICE=translator \
    ROLLBACK_HEALTH_PORT=8080 \
    ROLLBACK_HEALTH_PATH=/health \
    ROLLBACK_DIRECT_URL="http://${TRACKER_IP}:8481/health" \
    ROLLBACK_PROBE_IMAGE="${RB_PROBE_IMAGE:-$PROBE_IMAGE}" \
    bash "${F9_ROLLBACK_SH:-$ROOT/gateway/rollback.sh}"
}

rollback_only_nofile() { # <alvo>, sem ROLLBACK_TARGETS_FILE
  /usr/bin/env ROLLBACK_STACK_DIR="$STACK" \
    ROLLBACK_HEALTH_SERVICE=translator \
    ROLLBACK_HEALTH_PORT=8080 \
    ROLLBACK_HEALTH_PATH=/health \
    ROLLBACK_DIRECT_URL="http://${TRACKER_IP}:8481/health" \
    ROLLBACK_PROBE_IMAGE="${RB_PROBE_IMAGE:-$PROBE_IMAGE}" \
    bash "${F9_ROLLBACK_SH:-$ROOT/gateway/rollback.sh}" --only "$1"
}

rollback_only() { # <alvo>
  /usr/bin/env ROLLBACK_STACK_DIR="$STACK" \
    ROLLBACK_HEALTH_SERVICE=translator \
    ROLLBACK_HEALTH_PORT=8080 \
    ROLLBACK_HEALTH_PATH=/health \
    ROLLBACK_DIRECT_URL="http://${TRACKER_IP}:8481/health" \
    ROLLBACK_TARGETS_FILE="$TARGETS_JSON" \
    ROLLBACK_PROBE_IMAGE="${RB_PROBE_IMAGE:-$PROBE_IMAGE}" \
    bash "${F9_ROLLBACK_SH:-$ROOT/gateway/rollback.sh}" --only "$1"
}

marker_targets() {
  python3 - "$MARKER" <<'PY'
import json, sys
try:
    print(" ".join(json.load(open(sys.argv[1], encoding="utf-8")).get("targets", [])))
except Exception:
    print("")
PY
}

gw_targets_json() {
  local cid
  cid="$(dcr ps -q gateway 2>/dev/null | head -1)"
  [ -n "$cid" ] || return 1
  docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$cid" |
    sed -n 's/^GATEWAY_TARGETS=//p' | head -1
}

gw_has_vip() { # <vip>: 0 tem, 1 nao tem, 2 medicao falhou
  local payload
  payload="$(gw_targets_json)" || return 2
  python3 -c '
import json, sys
try:
    items = json.loads(sys.argv[1] or "[]")
except ValueError:
    sys.exit(2)
sys.exit(0 if sys.argv[2] in [str(i.get("vip")) for i in items if isinstance(i, dict)] else 1)
' "$payload" "$1"
}

flood_gateway_logs() { # <cid> <url> <n>: conexoes sem traceparent geram log por request
  # Container destacado + `docker wait` com timeout: mesmo se o cliente travar
  # (VIP fora, docker lento), o `rm -f` final mata o flood e nao sobra orfao.
  local name="${LANE_PREFIX}flood-$$"
  docker run -d --name "$name" --network "container:$1" --entrypoint python3 \
    "$PROBE_IMAGE" -c '
import sys, urllib.request
n = int(sys.argv[2])
for _ in range(n):
    try:
        with urllib.request.urlopen(sys.argv[1], timeout=1) as resp:
            resp.read()
    except Exception:
        pass
' "$2" "$3" >/dev/null 2>&1 || return 0
  timeout -k 5 60 docker wait "$name" >/dev/null 2>&1 || true
  docker rm -f "$name" >/dev/null 2>&1 || true
  return 0
}

log_shim_dir() { # cria um `docker` que devolve log de gateway > 64KB com READY no inicio
  local dir="$TMP/logshim"
  mkdir -p "$dir"
  cat > "$dir/docker" <<'SHIM'
#!/bin/bash
# Shim de `docker` da regressao SIGPIPE: no verbo `logs` emite um log de gateway
# acima de 64KB com a linha READY no inicio — o estado real de um gateway que ja
# subiu e recebe trafego quando o restart e' verificado. Todo o resto delega.
for arg in "$@"; do
  if [ "$arg" = "logs" ]; then
    printf 'READY hub proxy listen=15001 vips=10.99.0.100 targets=1 tproxy=1\n'
    i=0
    while [ "$i" -lt 4000 ]; do
      printf 'relay original_dst=10.99.0.100:80 via=original_dst vip=10.99.0.100 backend=pad up=120 down=2048 n=%05d\n' "$i"
      i=$((i + 1))
    done
    exit 0
  fi
done
exec /usr/bin/docker "$@"
SHIM
  chmod +x "$dir/docker"
  printf '%s' "$dir"
}

prod_snapshot() {
  docker ps -a --format '{{.ID}} {{.Names}}' |
    awk '$2 ~ /^anime2-/ {print}' | sort
}

# --- 0. Subnet livre, sem tocar em anime2_media_net. ---------------------------
for prefix in $LANE_SUBNETS; do
  probe="${LANE_PREFIX}probe-$$"
  if docker network create --driver bridge --subnet "${prefix}.0.0/16" --gateway "${prefix}.0.1" "$probe" >/dev/null 2>&1; then
    docker network rm "$probe" >/dev/null 2>&1 || true
    PREFIX="$prefix"
    break
  fi
done
[ -n "${PREFIX:-}" ] || { fail "nenhuma subnet de teste livre"; finish; exit 1; }

HUB_IP="${PREFIX}.0.2"
NGINX_IP="${PREFIX}.0.3"
TRANSLATOR_IP="${PREFIX}.0.6"
TRANSMISSION_IP="${PREFIX}.0.7"
TRACKER_IP="${PREFIX}.0.9"
VIP_TRANSLATOR="10.99.0.100"
VIP_NGINX="10.99.0.101"
VIP_TRANSMISSION="10.99.0.102"
VIP_TRACKER="10.99.0.103"

export NAME_PREFIX="$LANE_PREFIX"
export F2_SUBNET="${PREFIX}.0.0/16"
export F2_GATEWAY="${PREFIX}.0.1"
export F2_NETWORK="$NETWORK"
export F2_HUB_IP="$HUB_IP"
export F2_NGINX_IP="$NGINX_IP"
export F2_TRANSLATOR_IP="$TRANSLATOR_IP"
export F2_TRANSMISSION_IP="$TRANSMISSION_IP"
export F2_ANIME_TRACKER_IP="$TRACKER_IP"

mkdir -p "$STACK/health"
cp "$ROOT/tests/fixtures/rollout/docker-compose.yml" "$STACK/docker-compose.yml"
cp "$ROOT/tests/fixtures/rollout/target_health.py" "$STACK/health/target_health.py"
# M8: o stack real ja carrega o token em outros servicos (compose pre-existente).
# O fixture tem um servico legado com esse token: o rollout nao pode abortar por
# ocorrencia alheia, mas o bloco do gateway tem de ficar sem o valor.
export F2_LEGACY_TOKEN="$TOKEN"
export F2_LEGACY_IP="${PREFIX}.0.10"

# M9: o compose gerado preserva tokens literais de servicos legados; ele (e o
# backup com o mesmo conteudo) nao podem ficar legiveis por grupo/outros.
BASE_COMPOSE="$STACK/docker-compose.yml"
GW_COMPOSE="$STACK/docker-compose.gateway.yml"
BASE_MODE_BEFORE="$(stat -c '%a' "$BASE_COMPOSE")"
BASE_HASH_BEFORE="$(sha256sum "$BASE_COMPOSE" | cut -d' ' -f1)"

python3 - "$TARGETS_JSON" "$HUB_IP" "$NGINX_IP" "$TRANSLATOR_IP" "$TRANSMISSION_IP" "$TRACKER_IP" "$PROJECT" "$NETWORK" <<'PY'
import json
import sys

out, hub, nginx, translator, transmission, tracker = sys.argv[1:7]
doc = {
    "project": "%s" % sys.argv[7],
    "network": "%s" % sys.argv[8],
    "hub_service": "hub",
    "hub_ip": hub,
    "targets": [
        {"service": "translator", "ip": translator, "vip": "10.99.0.100", "dport": 8080,
         "backend_port": 8080, "health_port": 8080, "health_path": "/health",
         "health_accept": [200], "confirmed": True},
        {"service": "nginx", "ip": nginx, "vip": "10.99.0.101", "dport": 80,
         "backend_port": 80, "health_port": 80, "health_path": "/health",
         "health_accept": [200], "confirmed": True},
        {"service": "transmission", "ip": transmission, "vip": "10.99.0.102", "dport": 9091,
         "backend_port": 9091, "health_port": 9091, "health_path": "/health",
         "health_accept": [200], "confirmed": True},
        {"service": "anime-tracker", "ip": tracker, "vip": "10.99.0.103", "dport": 8481,
         "backend_port": 8481, "health_port": 8481, "health_path": "/health",
         "health_accept": [200], "confirmed": True},
    ],
}
with open(out, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY

PROD_BEFORE="$(prod_snapshot)"

# route-init: caminhos proibidos precisam ser rejeitados antes do `ip route`.
RI_TOKEN_OK=1
R_OUT="$(timeout 45 docker run --rm -v "$ROOT/gateway:/gateway:ro" \
  -e ROUTES="999.0.0.1=$HUB_IP" --entrypoint sh "$PROBE_IMAGE" \
  -c "sh /gateway/route-init.sh" 2>&1)"
[ $? -ne 0 ] && printf '%s\n' "$R_OUT" | grep -q 'ROUTE reject' || RI_TOKEN_OK=0
R_OUT="$(timeout 45 docker run --rm -v "$ROOT/gateway:/gateway:ro" \
  -e ROUTES="sempareado" --entrypoint sh "$PROBE_IMAGE" \
  -c "sh /gateway/route-init.sh" 2>&1)"
[ $? -ne 0 ] && printf '%s\n' "$R_OUT" | grep -q 'ROUTE reject' || RI_TOKEN_OK=0
R_OUT="$(timeout 45 docker run --rm -v "$ROOT/gateway:/gateway:ro" \
  -e ROUTE_ENABLE=0 -e ROUTES="10.99.0.100=$HUB_IP" --entrypoint sh "$PROBE_IMAGE" \
  -c "sh /gateway/route-init.sh" 2>&1)"
[ $? -eq 0 ] && printf '%s\n' "$R_OUT" | grep -q 'ROUTE skipped' || RI_TOKEN_OK=0
[ "$RI_TOKEN_OK" -eq 1 ] &&
  pass "route-init rejeita IPv4/par invalido e respeita ROUTE_ENABLE=0" ||
  fail "route-init aceitou caminho proibido"

purge >/dev/null 2>&1

# --- 1. ANTES: stack de pe, direto nos alvos, sem gateway. ---------------------
if ! dcb up -d hub nginx translator transmission anime-tracker >"$TMP/stack-up.log" 2>&1; then
  tail -6 "$TMP/stack-up.log"
  fail "stack fixture nao subiu"
  finish
  exit 1
fi

ready=1
for svc_port in "translator 8080" "nginx 80" "transmission 9091" "anime-tracker 8481"; do
  set -- $svc_port
  ok=0
  for _i in $(seq 1 60); do
    if direct_http "$1" "$2" /health; then ok=1; break; fi
    sleep 1
  done
  [ "$ok" -eq 1 ] || ready=0
done
[ "$ready" -eq 1 ] && pass "ANTES 4 alvos diretos respondem 200" || fail "ANTES alvo direto nao respondeu"

TRANSLATOR_CID="$(cid_of translator)"
NGINX_CID="$(cid_of nginx)"
TRANSMISSION_CID="$(cid_of transmission)"
TRACKER_CID="$(cid_of anime-tracker)"
HUB_CID="$(cid_of hub)"
for cid in "$TRANSLATOR_CID" "$NGINX_CID" "$TRANSMISSION_CID" "$TRACKER_CID" "$HUB_CID"; do
  [ -n "$cid" ] || { fail "ANTES container base sem cid"; finish; exit 1; }
done

hub_netns_sh() { # <script> roda no netns do hub com o que o rollback precisa
  timeout 45 docker run --rm --network "container:$HUB_CID" --cap-add NET_ADMIN \
    --entrypoint sh "$PROBE_IMAGE" \
    -c "apk add --no-cache nftables iproute2 >/dev/null 2>&1; $1"
}
hub_state() {
  local out
  out="$(hub_netns_sh '
r="$(ip rule show 2>&1)" || { echo RULES_FAIL; }
printf "%s\n" "$r"
echo T100
t="$(ip route show table 100 2>&1)"; trc=$?
if [ "$trc" -ne 0 ] && ! printf "%s" "$t" | grep -q "FIB table does not exist"; then
  echo T100_FAIL
fi
printf "%s\n" "$t"
echo NFT
n="$(nft list table ip hub_gateway 2>&1)"; nrc=$?
if [ "$nrc" -ne 0 ] && ! printf "%s" "$n" | grep -q "No such file or directory"; then
  echo NFT_FAIL
fi
printf "%s\n" "$n"')" || return 1
  printf '%s\n' "$out" | grep -q '^T100$' || return 1
  printf '%s\n' "$out" | grep -q '^NFT$' || return 1
  printf '%s\n' "$out" | grep -q '_FAIL' && return 1
  printf '%s\n' "$out"
}

[ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway)" ] &&
  pass "ANTES sem container gateway" || fail "ANTES gateway ja existia"
[ ! -e "$GW_COMPOSE" ] && pass "ANTES compose gerado ausente" || fail "ANTES compose gerado ja existia"
route_present "$TRANSLATOR_CID" "$VIP_TRANSLATOR"
rrc=$?
if [ "$rrc" -eq 2 ]; then
  fail "ANTES nao foi possivel medir a rota /32"
elif [ "$rrc" -eq 0 ]; then
  fail "ANTES rota /32 presente sem rollout"
else
  pass "ANTES nenhuma rota /32 para o VIP"
fi
HUB_MEASURED=1
HUB_STATE="$(hub_state)" || HUB_MEASURED=0
ANTES_HUB_OK=1
for vip in "$VIP_TRANSLATOR" "$VIP_NGINX" "$VIP_TRANSMISSION" "$VIP_TRACKER"; do
  printf '%s\n' "$HUB_STATE" | grep -q "$vip" && ANTES_HUB_OK=0
done
printf '%s\n' "$HUB_STATE" | grep -q '^table ip hub_gateway' && ANTES_HUB_OK=0
[ "$HUB_MEASURED" -eq 1 ] && [ "$ANTES_HUB_OK" -eq 1 ] &&
  pass "ANTES netns do hub sem ip rule/table 100/nft" || fail "ANTES residuo de gateway no netns do hub (medido=$HUB_MEASURED)"
http_in_netns "$TRANSLATOR_CID" "http://${VIP_TRANSLATOR}:8080/health" 2 &&
  fail "ANTES VIP acessivel sem rota (nao deveria)" || pass "ANTES VIP nao interceptado (sem rota)"
[ "$(net_admin_count)" -eq 0 ] &&
  pass "ANTES nenhum container com NET_ADMIN" || fail "ANTES NET_ADMIN inesperado"

# --- 1b. M2: alvo nao confirmado nao executa, em --only e em --all. ------------
UNCONFIRMED="$TMP/targets-unconfirmed.json"
python3 - "$TARGETS_JSON" "$UNCONFIRMED" <<'PY'
import json
import sys

doc = json.load(open(sys.argv[1], encoding="utf-8"))
for target in doc["targets"]:
    if target["service"] == "nginx":
        target["confirmed"] = False
with open(sys.argv[2], "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY

M2_OK=1
OUT_UNC="$(TARGETS_FOR_CALL="$UNCONFIRMED" rollout --only nginx --dry-run 2>&1)"
RC=$?
[ "$RC" -ne 0 ] || M2_OK=0
printf '%s\n' "$OUT_UNC" | grep -q 'nao confirmado' || M2_OK=0
printf '%s\n' "$OUT_UNC" | grep -q 'nginx' || M2_OK=0
[ "$M2_OK" -eq 1 ] && pass "M2 --only recusa alvo confirmed!=true nomeando o alvo" ||
  fail "M2 --only aceitou alvo nao confirmado ou nao nomeou o alvo"

M2_OK=1
OUT_UNC="$(TARGETS_FOR_CALL="$UNCONFIRMED" rollout --all --dry-run 2>&1)"
RC=$?
[ "$RC" -ne 0 ] || M2_OK=0
printf '%s\n' "$OUT_UNC" | grep -q 'nao confirmado' || M2_OK=0
printf '%s\n' "$OUT_UNC" | grep -q 'nginx' || M2_OK=0
[ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway)" ] || M2_OK=0
[ ! -f "$STACK/docker-compose.gateway.yml" ] || M2_OK=0
[ "$M2_OK" -eq 1 ] && pass "M2 --all recusa alvo confirmed!=true sem criar artefato" ||
  fail "M2 --all aceitou alvo nao confirmado"

M2_OK=1
OUT_UNC="$(TARGETS_FOR_CALL="$UNCONFIRMED" rollout --only translator --dry-run 2>&1)"
RC=$?
[ "$RC" -eq 0 ] || M2_OK=0
printf '%s\n' "$OUT_UNC" | grep -q 'only=\[translator\]' || M2_OK=0
[ "$M2_OK" -eq 1 ] && pass "M2 --only em alvo confirmado segue permitido" ||
  fail "M2 --only em alvo confirmado foi recusado"

# --- 1c. M3: MESH_TOKEN e GATEWAY_INGEST_URL resolvidos e fail-closed. --------
M3_OK=1
OUT_TOK="$(MESH_TOKEN= MESH_TOKEN_FILE="$TMP/sem-token" rollout --only translator --dry-run 2>&1)"
RC=$?
[ "$RC" -ne 0 ] || M3_OK=0
printf '%s\n' "$OUT_TOK" | grep -q 'ROLLOUT_FAIL MESH_TOKEN' || M3_OK=0
[ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway)" ] || M3_OK=0
[ "$M3_OK" -eq 1 ] && pass "M3 sem token falha fechado antes de tocar em container" ||
  fail "M3 rodou sem MESH_TOKEN"

if [ -n "$TOKEN_SHA" ]; then
  M3_OK=1
  OUT_TOK="$(MESH_TOKEN= MESH_TOKEN_FILE="$TOKEN_FILE" rollout --only translator --dry-run 2>&1)"
  RC=$?
  [ "$RC" -eq 0 ] || M3_OK=0
  printf '%s\n' "$OUT_TOK" | grep -q "token_sha256=$TOKEN_SHA" || M3_OK=0
  printf '%s\n' "$OUT_TOK" | grep -qF -- "$TOKEN" && M3_OK=0
  [ "$M3_OK" -eq 1 ] && pass "M3 token do arquivo resolvido (sha256 no log, valor ausente)" ||
    fail "M3 token do arquivo nao resolvido ou vazou no log"
else
  fail "M3 token do hub indisponivel em $TOKEN_FILE (medicao falhou)"
fi

DUMMY_TOKEN="lane-token-$$"
M3_OK=1
OUT_TOK="$(MESH_TOKEN="$DUMMY_TOKEN" MESH_TOKEN_FILE="$TMP/sem-token" rollout --only translator --dry-run 2>&1)"
RC=$?
[ "$RC" -eq 0 ] || M3_OK=0
printf '%s\n' "$OUT_TOK" | grep -q "token_sha256=$(printf '%s' "$DUMMY_TOKEN" | sha256sum | cut -d' ' -f1)" || M3_OK=0
printf '%s\n' "$OUT_TOK" | grep -qF -- "$DUMMY_TOKEN" && M3_OK=0
[ "$M3_OK" -eq 1 ] && pass "M3 MESH_TOKEN do ambiente tem precedencia sobre o arquivo" ||
  fail "M3 token do ambiente nao usado"

M3_OK=1
OUT_URL="$(/usr/bin/env -u GATEWAY_INGEST_URL MESH_TOKEN_FILE="$TOKEN_FILE" \
  bash "$ROOT/gateway/rollout/rollout.sh" --stack "$STACK" --targets "$TARGETS_JSON" \
  --only translator --dry-run 2>&1)"
RC=$?
[ "$RC" -eq 0 ] || M3_OK=0
printf '%s\n' "$OUT_URL" | grep -q 'url=http://172.23.0.2:8095/trace/spans/ingest' || M3_OK=0
[ "$M3_OK" -eq 1 ] && pass "M3 GATEWAY_INGEST_URL default aponta para o hub real" ||
  fail "M3 default do GATEWAY_INGEST_URL errado"

# --- 2. DURANTE: rollout em 1 alvo, health via VIP antes de ampliar. -----------
OUT_ROLLOUT="$(rollout --only translator 2>&1)"
RC=$?
[ "$RC" -eq 0 ] && pass "DURANTE rollout --only translator EXIT=0" || { fail "DURANTE rollout falhou rc=$RC"; printf '%s\n' "$OUT_ROLLOUT" | tail -8; }
printf '%s\n' "$OUT_ROLLOUT" | grep -q 'validated=1' &&
  pass "DURANTE rollout reportou validated=1" || fail "DURANTE rollout sem validated=1"

MARKER="$STACK/.gateway-rollout.json"
[ -f "$MARKER" ] && pass "DURANTE marker do rollout gravado" || fail "DURANTE marker ausente"
[ -f "$STACK/docker-compose.gateway.yml" ] && pass "DURANTE compose de rollout gravado" || fail "DURANTE compose de rollout ausente"
BACKUP="$(python3 - "$MARKER" <<'PY'
import json, sys
try:
    print(json.load(open(sys.argv[1], encoding="utf-8")).get("backup", ""))
except Exception:
    print("")
PY
)"
[ -s "$BACKUP" ] && pass "DURANTE backup timestampado existe" || fail "DURANTE backup timestampado ausente"

# M9: compose gerado e backup carregam tokens literais de servicos legados.
if [ -f "$GW_COMPOSE" ]; then
  GW_MODE="$(stat -c '%a' "$GW_COMPOSE")"
  [ "$GW_MODE" = "600" ] &&
    pass "M9 compose gerado modo 600" || fail "M9 compose gerado modo $GW_MODE != 600"
  [ $(( 0$GW_MODE & 077 )) -eq 0 ] &&
    pass "M9 compose gerado sem bits de grupo/outros" ||
    fail "M9 compose gerado legivel por grupo/outros (modo $GW_MODE)"
  dcr config -q >/dev/null 2>&1 &&
    pass "M9 compose gerado 0600 continua valido no compose config" ||
    fail "M9 compose 0600 invalido no compose config"
else
  fail "M9 compose gerado ausente para medir modo"
fi
if [ -s "$BACKUP" ]; then
  BK_MODE="$(stat -c '%a' "$BACKUP")"
  [ "$BK_MODE" = "600" ] &&
    pass "M9 backup do rollout modo 600" || fail "M9 backup do rollout modo $BK_MODE != 600"
else
  fail "M9 backup ausente para medir modo"
fi
[ "$(stat -c '%a' "$BASE_COMPOSE")" = "$BASE_MODE_BEFORE" ] &&
  [ "$(sha256sum "$BASE_COMPOSE" | cut -d' ' -f1)" = "$BASE_HASH_BEFORE" ] &&
  pass "M9 rollout nao tocou o compose original (modo $BASE_MODE_BEFORE, hash)" ||
  fail "M9 rollout alterou o compose original do stack"

[ -n "$(dcr ps -q gateway 2>/dev/null | head -1)" ] && pass "DURANTE gateway rodando" || fail "DURANTE gateway nao subiu"
dcr logs --no-color gateway >"$TMP/gateway-ready.log" 2>&1
grep -q 'READY hub proxy' "$TMP/gateway-ready.log" &&
  pass "DURANTE gateway READY" || fail "DURANTE gateway sem READY"

GW_CID="$(dcr ps -q gateway 2>/dev/null | head -1)"
GW_ENV="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$GW_CID" 2>/dev/null)"
M3_OK=1
[ -n "$GW_CID" ] || M3_OK=0
[ -n "$TOKEN_SHA" ] || M3_OK=0
[ "$(printf '%s' "$(printf '%s\n' "$GW_ENV" | sed -n 's/^MESH_TOKEN=//p' | head -1)" | sha256sum | cut -d' ' -f1)" = "$TOKEN_SHA" ] || M3_OK=0
[ "$(printf '%s\n' "$GW_ENV" | sed -n 's/^INGEST_URL=//p' | head -1)" = "$LANE_INGEST" ] || M3_OK=0
[ "$M3_OK" -eq 1 ] && pass "M3 gateway com token do hub (sha256) e INGEST_URL da lane" ||
  fail "M3 gateway sem token do hub ou INGEST_URL errado"

GW_BLOCK="$(python3 - "$STACK/docker-compose.gateway.yml" <<'PY'
import re
import sys

lines = open(sys.argv[1], encoding="utf-8").read().splitlines()
start = None
for index, line in enumerate(lines):
    if re.match(r"^  gateway:\s*$", line):
        start = index
        break
if start is None:
    raise SystemExit(1)
end = len(lines)
for index in range(start + 1, len(lines)):
    if re.match(r"^  [A-Za-z0-9_.-]+:\s*$", lines[index]):
        end = index
        break
print("\n".join(lines[start:end]))
PY
)" || GW_BLOCK=""
M3_OK=1
[ -n "$GW_BLOCK" ] || M3_OK=0
printf '%s\n' "$GW_BLOCK" | grep -qF 'MESH_TOKEN: "${MESH_TOKEN:-}"' || M3_OK=0
if [ -n "$TOKEN" ] && printf '%s\n' "$GW_BLOCK" | grep -qF -- "$TOKEN"; then M3_OK=0; fi
[ "$M3_OK" -eq 1 ] && pass "M3 bloco do gateway com placeholder, sem o token" ||
  fail "M3 token gravado no bloco do gateway ou placeholder ausente"

M3_OK=1
if [ -n "$TOKEN" ] && grep -qF -- "$TOKEN" "$STACK/docker-compose.gateway.yml"; then
  : # token alheio preservado e rollout concluido: M8 ok
else
  M3_OK=0
fi
[ "$M3_OK" -eq 1 ] && pass "M8 render preserva token de outro servico sem abortar" ||
  fail "M8 rollout abortou em token alheio ou o perdeu"

OUT_ING="$(ingest_probe "$TOKEN")"
printf '%s\n' "$OUT_ING" | grep -q 'INGEST_STATUS=200' &&
  pass "M3 POST /trace/spans/ingest com token do hub -> 200" ||
  fail "M3 POST com token correto nao retornou 200 ($OUT_ING)"
OUT_ING="$(ingest_probe "lane-wrong-token-$$")"
printf '%s\n' "$OUT_ING" | grep -q 'INGEST_STATUS=401' &&
  pass "M3 POST com token errado -> 401" ||
  fail "M3 POST com token errado nao retornou 401"

route_present "$TRANSLATOR_CID" "$VIP_TRANSLATOR"
rrc=$?
if [ "$rrc" -eq 0 ]; then
  pass "DURANTE rota ${VIP_TRANSLATOR}/32 no netns do translator"
else
  fail "DURANTE rota /32 ausente ou nao medida no translator (rc=$rrc)"
fi
http_in_netns "$TRANSLATOR_CID" "http://${VIP_TRANSLATOR}:8080/health" 5 &&
  pass "DURANTE health via VIP 200 (translator)" || fail "DURANTE health via VIP falhou (translator)"

HUB_MEASURED=1
HUB_STATE="$(hub_state)" || HUB_MEASURED=0
HUB_OK=1
printf '%s\n' "$HUB_STATE" | grep -q "to ${VIP_TRANSLATOR} " || HUB_OK=0
printf '%s\n' "$HUB_STATE" | sed -n '/^T100$/,/^NFT$/p' | grep -q "$VIP_TRANSLATOR" || HUB_OK=0
printf '%s\n' "$HUB_STATE" | grep -q '^table ip hub_gateway' || HUB_OK=0
[ "$HUB_MEASURED" -eq 1 ] && [ "$HUB_OK" -eq 1 ] &&
  pass "DURANTE hub com ip rule, tabela 100 e nft do VIP" || fail "DURANTE hub sem efeito do gateway (medido=$HUB_MEASURED)"

route_present "$NGINX_CID" "$VIP_NGINX"
rrc=$?
if [ "$rrc" -eq 2 ]; then
  fail "DURANTE nao foi possivel medir rota do alvo nao aplicado"
elif [ "$rrc" -eq 0 ]; then
  fail "DURANTE rota /32 apareceu em alvo nao aplicado"
else
  pass "DURANTE alvo nao aplicado sem rota /32"
fi
http_in_netns "$NGINX_CID" "http://${VIP_NGINX}:80/health" 2 &&
  fail "DURANTE VIP de alvo nao aplicado acessivel" || pass "DURANTE alvo nao aplicado nao interceptado"
[ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway-route-init-nginx)" ] &&
  pass "DURANTE route-init apenas do alvo aplicado" || fail "DURANTE sidecar de outro alvo subiu"

[ "$(net_admin_count)" -eq 2 ] &&
  pass "DURANTE NET_ADMIN somente em gateway + route-init do alvo" || fail "DURANTE NET_ADMIN em container indevido"

[ "$(cid_of translator)" = "$TRANSLATOR_CID" ] && [ "$(cid_of nginx)" = "$NGINX_CID" ] &&
  [ "$(cid_of anime-tracker)" = "$TRACKER_CID" ] && [ "$(cid_of hub)" = "$HUB_CID" ] &&
  pass "DURANTE alvos e hub nao foram recriados" || fail "DURANTE rollout recriou alvo/hub"

# --- 3. Gate de ampliacao: depende do proxy generalizado da F1. ----------------
GATEWAY_SRC="${F2_GATEWAY_SRC:-$ROOT/gateway}"
if grep -q 'GATEWAY_TARGETS' "$GATEWAY_SRC/hub-proxy.py"; then
  OUT_ALL="$(rollout --all 2>&1)"
  RC=$?
  [ "$RC" -eq 0 ] && pass "DEPOIS ampliacao --all EXIT=0" || fail "DEPOIS ampliacao --all rc=$RC"
  ALL_OK=1
  for pair in "translator $TRANSLATOR_CID $VIP_TRANSLATOR 8080" \
              "nginx $NGINX_CID $VIP_NGINX 80" \
              "transmission $TRANSMISSION_CID $VIP_TRANSMISSION 9091" \
              "anime-tracker $TRACKER_CID $VIP_TRACKER 8481"; do
    set -- $pair
    route_present "$2" "$3" || ALL_OK=0
    http_in_netns "$2" "http://$3:$4/health" 5 || ALL_OK=0
  done
  [ "$ALL_OK" -eq 1 ] && pass "DEPOIS 4/4 alvos com rota e health via VIP" || fail "DEPOIS ampliacao incompleta"
else
  OUT_ALL="$(rollout --all 2>&1)"
  RC=$?
  [ "$RC" -ne 0 ] && pass "DEPOIS ampliacao bloqueada no alvo sem health" || fail "DEPOIS ampliacao sem gate passou"
  printf '%s\n' "$OUT_ALL" | grep -q 'ROLLOUT_FAIL health' &&
    pass "DEPOIS falha de health nomeada" || fail "DEPOIS falha sem causa de health"
  http_in_netns "$TRANSLATOR_CID" "http://${VIP_TRANSLATOR}:8080/health" 5 &&
    pass "DEPOIS alvo ja validado segue saudavel apos bloqueio" || fail "DEPOIS bloqueio derrubou alvo validado"
  [ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway-route-init-anime-tracker)" ] &&
    pass "DEPOIS ampliacao parou antes do ultimo alvo" || fail "DEPOIS ampliacao seguiu apos falha"
fi

# --- 4. Rollback fail-closed: backup ausente/ilegivel nao mexe em nada. -------
KEEP="$TMP/backup.keep"
cp "$BACKUP" "$KEEP"
rm -f "$BACKUP"
OUT_RB="$(rollback 2>&1)"
RC=$?
[ "$RC" -ne 0 ] && pass "DEPOIS rollback sem backup EXIT!=0" || fail "DEPOIS rollback sem backup passou"
printf '%s\n' "$OUT_RB" | grep -q 'ROLLBACK_FAIL backup' &&
  pass "DEPOIS fail-closed nomeia backup ausente" || fail "DEPOIS fail-closed sem motivo"
[ -n "$(dcr ps -q gateway 2>/dev/null | head -1)" ] && route_present "$TRANSLATOR_CID" "$VIP_TRANSLATOR" &&
  pass "DEPOIS fail-closed nao desmontou o gateway" || fail "DEPOIS fail-closed alterou estado"

cp "$KEEP" "$BACKUP"
chmod 000 "$BACKUP"
OUT_RB="$(rollback 2>&1)"
RC=$?
[ "$RC" -ne 0 ] && pass "DEPOIS rollback com backup ilegivel EXIT!=0" || fail "DEPOIS backup ilegivel foi aceito"
[ -n "$(dcr ps -q gateway 2>/dev/null | head -1)" ] && pass "DEPOIS backup ilegivel nao alterou estado" || fail "DEPOIS backup ilegivel alterou estado"
chmod 600 "$BACKUP"   # modo contratual do backup gerado pelo rollout (M9)

# Regressao do caminho "medicao falhou" (rc=2): helper sem python nao pode
# virar "sem residuo"; o rollback tem de falhar fechado e nao desmontar nada.
OUT_RB="$(RB_PROBE_IMAGE=scratch rollback 2>&1)"
RC=$?
[ "$RC" -ne 0 ] && pass "DEPOIS medicao quebrada EXIT!=0" || fail "DEPOIS medicao quebrada foi aceita"
printf '%s\n' "$OUT_RB" | grep -q 'ROLLBACK_FAIL' &&
  printf '%s\n' "$OUT_RB" | grep -q 'nao foi possivel medir a rota' &&
  pass "DEPOIS medicao quebrada falha fechado na medicao da rota" || fail "DEPOIS medicao quebrada sem ROLLBACK_FAIL na medicao"
[ -n "$(dcr ps -q gateway 2>/dev/null | head -1)" ] &&
  pass "DEPOIS medicao quebrada nao desmontou o gateway" || fail "DEPOIS medicao quebrada desmontou o gateway"

# --- 5. DEPOIS: rollback limpo. -----------------------------------------------
RESTORE_MODE_BEFORE="$(stat -c '%a' "$GW_COMPOSE" 2>/dev/null || echo ausente)"
OUT_RB="$(rollback 2>&1)"
RC=$?
[ "$RC" -eq 0 ] && pass "DEPOIS rollback EXIT=0" || { fail "DEPOIS rollback rc=$RC"; printf '%s\n' "$OUT_RB" | tail -5; }

docker compose -p "$PROJECT" -f "$STACK/docker-compose.gateway.yml" config --services 2>/dev/null |
  grep -qE '^(gateway|route-init-)' &&
  fail "DEPOIS compose restaurado ainda tem gateway/route-init" || pass "DEPOIS compose restaurado sem sidecars"

# M9: o rollback restaura o conteudo sem mexer no modo do compose que estava la.
[ "$(stat -c '%a' "$GW_COMPOSE" 2>/dev/null || echo ausente)" = "$RESTORE_MODE_BEFORE" ] &&
  pass "DEPOIS rollback preservou o modo do compose restaurado ($RESTORE_MODE_BEFORE)" ||
  fail "DEPOIS rollback alterou o modo do compose restaurado"
dcr config -q >/dev/null 2>&1 &&
  pass "DEPOIS compose restaurado segue valido no compose config" ||
  fail "DEPOIS compose restaurado invalido no compose config"
[ "$(stat -c '%a' "$BASE_COMPOSE")" = "$BASE_MODE_BEFORE" ] &&
  [ "$(sha256sum "$BASE_COMPOSE" | cut -d' ' -f1)" = "$BASE_HASH_BEFORE" ] &&
  pass "DEPOIS compose original do stack segue intocado" ||
  fail "DEPOIS compose original do stack mudou"

[ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway)" ] &&
  [ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway-route-init)" ] &&
  pass "DEPOIS containers gateway/route-init removidos" || fail "DEPOIS container de rollout remanescente"

ROUTES_CLEAN=1
ROUTES_MEASURED=1
for pair in "$TRANSLATOR_CID $VIP_TRANSLATOR" "$NGINX_CID $VIP_NGINX" \
            "$TRANSMISSION_CID $VIP_TRANSMISSION" "$TRACKER_CID $VIP_TRACKER"; do
  set -- $pair
  route_present "$1" "$2"
  rrc=$?
  [ "$rrc" -eq 2 ] && ROUTES_MEASURED=0
  [ "$rrc" -eq 0 ] && ROUTES_CLEAN=0
done
[ "$ROUTES_MEASURED" -eq 1 ] && [ "$ROUTES_CLEAN" -eq 1 ] &&
  pass "DEPOIS nenhuma rota /32 nos 4 netns" || fail "DEPOIS rota /32 residual ou nao medida"

HUB_MEASURED=1
HUB_STATE="$(hub_state)" || HUB_MEASURED=0
HUB_CLEAN=1
for vip in "$VIP_TRANSLATOR" "$VIP_NGINX" "$VIP_TRANSMISSION" "$VIP_TRACKER"; do
  printf '%s\n' "$HUB_STATE" | grep -q "$vip" && HUB_CLEAN=0
done
printf '%s\n' "$HUB_STATE" | grep -q '^table ip hub_gateway' && HUB_CLEAN=0
[ "$HUB_MEASURED" -eq 1 ] && [ "$HUB_CLEAN" -eq 1 ] &&
  pass "DEPOIS netns do hub sem ip rule/table 100/nft residual" || fail "DEPOIS residuo de gateway no hub (medido=$HUB_MEASURED)"

HEALTH_OK=1
for svc_port in "translator 8080" "nginx 80" "transmission 9091" "anime-tracker 8481"; do
  set -- $svc_port
  direct_http "$1" "$2" /health || HEALTH_OK=0
done
[ "$HEALTH_OK" -eq 1 ] && pass "DEPOIS 4 alvos saudaveis direto, sem gateway" || fail "DEPOIS alvo direto quebrou"

[ "$(net_admin_count)" -eq 0 ] &&
  pass "DEPOIS nenhum NET_ADMIN no projeto" || fail "DEPOIS NET_ADMIN residual"
[ ! -f "$MARKER" ] && pass "DEPOIS marker removido" || fail "DEPOIS marker remanescente"
[ "$(cid_of translator)" = "$TRANSLATOR_CID" ] && [ "$(cid_of anime-tracker)" = "$TRACKER_CID" ] &&
  [ "$(cid_of nginx)" = "$NGINX_CID" ] && [ "$(cid_of hub)" = "$HUB_CID" ] &&
  pass "DEPOIS alvos e hub preservados (sem recreate)" || fail "DEPOIS rollback recriou alvo/hub"
docker network inspect "$NETWORK" >/dev/null 2>&1 &&
  pass "DEPOIS rede do stack preservada" || fail "DEPOIS rede do stack sumiu"

# --- 5b. Readiness do rollout com log grande (SIGPIPE sob pipefail). ----------
# O rollout espera 'READY hub proxy' em `compose logs`. Com `logs | grep -q` e
# `set -o pipefail`, o grep que casa cedo fecha o pipe, o compose logs morre com
# SIGPIPE (141) e o pipeline inteiro falha: o gateway esta READY mas o rollout
# espera 90s e aborta. A regressao enche o log e reaplica o mesmo alvo (caminho
# valido do operador) para exercitar o readiness com log grande.
OUT_READY1="$(rollout --only translator 2>&1)"; RC=$?
[ "$RC" -eq 0 ] && pass "READY grande ANTES apply translator EXIT=0" ||
  { fail "READY grande ANTES apply translator rc=$RC"; printf '%s\n' "$OUT_READY1" | tail -5; }
flood_gateway_logs "$TRANSLATOR_CID" "http://${VIP_TRANSLATOR}:8080/health" 1200
GW_LOG_LINES="$(dcr logs --no-color gateway 2>&1 | wc -l)"
[ "$GW_LOG_LINES" -gt 500 ] &&
  pass "READY grande log do gateway com $GW_LOG_LINES linhas" ||
  fail "READY grande log do gateway pequeno ($GW_LOG_LINES linhas)"
OUT_READY2="$(rollout --only translator 2>&1)"; RC=$?
[ "$RC" -eq 0 ] && pass "READY grande reapply do alvo EXIT=0" ||
  { fail "READY grande reapply do alvo rc=$RC (regressao SIGPIPE)"; printf '%s\n' "$OUT_READY2" | tail -6
    dcr logs --no-color gateway 2>&1 | tail -12; }
OUT_RB_READY="$(rollback 2>&1)"; RC=$?
[ "$RC" -eq 0 ] && pass "READY grande rollback de limpeza EXIT=0" ||
  { fail "READY grande rollback de limpeza rc=$RC"; printf '%s\n' "$OUT_RB_READY" | tail -5; }

# --- 6. Residuos e nenhum container de producao tocado. -----------------------
# --- 5b. F9: rollback POR ALVO (`--only`) na mesma lane isolada. --------------
if [ "$RUN_TARGET_ROLLBACK" -eq 1 ]; then
  if ! grep -q 'GATEWAY_TARGETS' "${F2_GATEWAY_SRC:-$ROOT/gateway}/hub-proxy.py"; then
    fail "F9 exige o proxy generalizado (GATEWAY_TARGETS) na fonte do rollout"
  else
    OUT="$(rollout --only translator 2>&1)"; RC=$?
    [ "$RC" -eq 0 ] && pass "F9 ANTES apply translator EXIT=0" ||
      { fail "F9 ANTES apply translator rc=$RC"; printf '%s\n' "$OUT" | tail -5; }
    OUT="$(rollout --only nginx 2>&1)"; RC=$?
    [ "$RC" -eq 0 ] && pass "F9 ANTES apply nginx EXIT=0" ||
      { fail "F9 ANTES apply nginx rc=$RC"; printf '%s\n' "$OUT" | tail -5; }

    F9_OK=1
    route_present "$TRANSLATOR_CID" "$VIP_TRANSLATOR" || F9_OK=0
    route_present "$NGINX_CID" "$VIP_NGINX" || F9_OK=0
    http_in_netns "$TRANSLATOR_CID" "http://${VIP_TRANSLATOR}:8080/health" 5 || F9_OK=0
    http_in_netns "$NGINX_CID" "http://${VIP_NGINX}:80/health" 5 || F9_OK=0
    [ "$F9_OK" -eq 1 ] && pass "F9 ANTES 2 alvos com rota e health via VIP" ||
      fail "F9 ANTES 2 alvos incompletos (medicao)"
    [ "$(marker_targets)" = "translator nginx transmission anime-tracker" ] &&
      pass "F9 ANTES marker lista os 4 alvos declarados" ||
      fail "F9 ANTES marker inesperado ($(marker_targets))"

    # Regressao SIGPIPE (F9-8): `logs | grep -q` sob pipefail morre com 141 quando
    # o log do gateway passa de ~64KB; o restart do `--only` entao nunca ve READY.
    # (1) flood real, sem traceparent: prova que o log de producao cresce assim.
    flood_gateway_logs "$TRANSLATOR_CID" "http://${VIP_TRANSLATOR}:8080/health" 1200
    GW_LOG_BYTES=0
    for _i in $(seq 1 20); do
      GW_LOG_BYTES="$(dcr logs --no-color gateway 2>&1 | wc -c)"
      [ "${GW_LOG_BYTES:-0}" -gt 65536 ] && break
      sleep 0.5
    done
    [ "${GW_LOG_BYTES:-0}" -gt 65536 ] &&
      pass "F9 flood deixa o log do gateway acima de 64KB (${GW_LOG_BYTES} bytes)" ||
      fail "F9 log do gateway pequeno demais para pinar SIGPIPE (${GW_LOG_BYTES:-0} bytes)"
    # (2) O restart do `--only` recria o gateway, cujo log novo começa pequeno; por
    # isso o flood acima nao alcanca a primeira leitura do restart. O shim de
    # `docker` injeta o log ja grande (READY no inicio + >64KB depois), que e' o
    # estado medido em producao quando o restart falhava mesmo com o gateway de pe.
    SHIM_DIR="$(log_shim_dir)"
    SHIM_LOG_BYTES="$("$SHIM_DIR/docker" compose logs gateway | wc -c)"
    [ "${SHIM_LOG_BYTES:-0}" -gt 65536 ] &&
      pass "F9 shim reproduz log >64KB com READY no inicio (${SHIM_LOG_BYTES} bytes)" ||
      fail "F9 shim de log grande curto demais (${SHIM_LOG_BYTES:-0} bytes)"

    GW_CID_BEFORE="$(dcr ps -q gateway 2>/dev/null | head -1)"
    F9_COMPOSE_HASH="$(sha256sum "$GW_COMPOSE" | cut -d' ' -f1)"

    # DURANTE: remove SO o translator, com o log grande no restart (shim no PATH).
    OUT_RB="$(PATH="$SHIM_DIR:$PATH" rollback_only translator 2>&1)"; RC=$?
    [ "$RC" -eq 0 ] && pass "F9 DURANTE --only translator EXIT=0 (log >64KB)" ||
      { fail "F9 DURANTE --only translator rc=$RC com log >64KB (SIGPIPE)"; printf '%s\n' "$OUT_RB" | tail -6; }
    printf '%s\n' "$OUT_RB" | grep -q 'only_removed=translator' &&
      pass "F9 DURANTE nomeia o alvo removido" || fail "F9 DURANTE sem only_removed"

    route_present "$TRANSLATOR_CID" "$VIP_TRANSLATOR"; rrc=$?
    [ "$rrc" -eq 1 ] && pass "F9 DURANTE rota do translator ausente (medida)" ||
      fail "F9 DURANTE rota do translator nao ausente (rc=$rrc)"
    route_present "$NGINX_CID" "$VIP_NGINX" &&
      pass "F9 DURANTE rota do nginx preservada" || fail "F9 DURANTE nginx perdeu rota"
    http_in_netns "$NGINX_CID" "http://${VIP_NGINX}:80/health" 5 &&
      pass "F9 DURANTE nginx health via VIP 200" || fail "F9 DURANTE nginx health quebrou"
    [ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway-route-init-translator)" ] &&
      pass "F9 DURANTE route-init do translator removido" ||
      fail "F9 DURANTE route-init do translator residual"
    [ -n "$(docker ps -aq --filter name=${LANE_PREFIX}gateway-route-init-nginx)" ] &&
      pass "F9 DURANTE route-init do nginx preservado" ||
      fail "F9 DURANTE route-init do nginx sumiu"

    gw_has_vip "$VIP_TRANSLATOR"; rrc=$?
    [ "$rrc" -eq 1 ] && pass "F9 DURANTE GATEWAY_TARGETS sem o VIP removido" ||
      fail "F9 DURANTE GATEWAY_TARGETS ainda tem o VIP removido (rc=$rrc)"
    gw_has_vip "$VIP_NGINX" &&
      pass "F9 DURANTE GATEWAY_TARGETS mantem o nginx" || fail "F9 DURANTE GATEWAY_TARGETS perdeu o nginx"

    GW_CID_AFTER="$(dcr ps -q gateway 2>/dev/null | head -1)"
    [ -n "$GW_CID_AFTER" ] && [ "$GW_CID_AFTER" != "$GW_CID_BEFORE" ] &&
      pass "F9 DURANTE gateway recriado para o conjunto restante" ||
      fail "F9 DURANTE gateway nao foi recriado"
    dcr config -q >/dev/null 2>&1 &&
      pass "F9 DURANTE compose reduzido valido" || fail "F9 DURANTE compose reduzido invalido"
    [ "$(sha256sum "$GW_COMPOSE" | cut -d' ' -f1)" != "$F9_COMPOSE_HASH" ] &&
      pass "F9 DURANTE compose reduzido mudou" || fail "F9 DURANTE compose nao mudou"
    [ "$(marker_targets)" = "nginx transmission anime-tracker" ] &&
      pass "F9 DURANTE marker reduzido (sem translator)" ||
      fail "F9 DURANTE marker nao reduzido ($(marker_targets))"

    HUB_MEASURED=1
    HUB_STATE="$(hub_state)" || HUB_MEASURED=0
    if [ "$HUB_MEASURED" -eq 1 ] && ! printf '%s\n' "$HUB_STATE" | grep -q "$VIP_TRANSLATOR"; then
      pass "F9 DURANTE hub sem ip rule/rota do VIP removido"
    else
      fail "F9 DURANTE residuo do VIP removido no hub (medido=$HUB_MEASURED)"
    fi
    printf '%s\n' "$HUB_STATE" | grep -q "$VIP_NGINX" &&
      pass "F9 DURANTE hub mantem o VIP do nginx" || fail "F9 DURANTE hub perdeu o nginx"
    [ "$(cid_of nginx)" = "$NGINX_CID" ] && [ "$(cid_of hub)" = "$HUB_CID" ] &&
      pass "F9 DURANTE alvos restantes e hub nao recriados" ||
      fail "F9 DURANTE alvo/hub recriado"

    # Idempotencia: segundo --only no mesmo alvo nao toca em nada.
    OUT_RB="$(rollback_only translator 2>&1)"; RC=$?
    [ "$RC" -eq 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'skip=not-applied' &&
      pass "F9 idempotente: segundo --only sai skip=not-applied" ||
      fail "F9 idempotente falhou (rc=$RC)"
    [ "$(dcr ps -q gateway 2>/dev/null | head -1)" = "$GW_CID_AFTER" ] &&
      pass "F9 idempotente nao recria o gateway" || fail "F9 idempotente recriou o gateway"
    route_present "$NGINX_CID" "$VIP_NGINX" &&
      pass "F9 idempotente preserva o nginx" || fail "F9 idempotente afetou o nginx"

    # Negativo: alvo desconhecido falha antes de tocar em qualquer coisa.
    OUT_RB="$(rollback_only ghost 2>&1)"; RC=$?
    [ "$RC" -ne 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'alvo desconhecido' &&
      pass "F9 negativo: alvo desconhecido EXIT!=0 e nomeado" ||
      fail "F9 negativo: alvo desconhecido foi aceito"
    [ "$(dcr ps -q gateway 2>/dev/null | head -1)" = "$GW_CID_AFTER" ] &&
      pass "F9 negativo: alvo desconhecido nao recriou o gateway" ||
      fail "F9 negativo: alvo desconhecido alterou o gateway"

    # Negativo: marker ausente nao toca em nada.
    mv "$MARKER" "$MARKER.keep"
    OUT_RB="$(rollback_only nginx 2>&1)"; RC=$?
    [ "$RC" -eq 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'skip=no-marker' &&
      pass "F9 negativo: marker ausente sai skip=no-marker" ||
      fail "F9 negativo: marker ausente nao foi tratado (rc=$RC)"
    route_present "$NGINX_CID" "$VIP_NGINX" &&
      [ -n "$(dcr ps -q gateway 2>/dev/null | head -1)" ] &&
      pass "F9 negativo: marker ausente preservou o estado" ||
      fail "F9 negativo: marker ausente alterou o estado"
    mv "$MARKER.keep" "$MARKER"

    # Negativo: medicao quebrada aborta ANTES de mutar (rc=2 nao e "limpo").
    OUT_RB="$(RB_PROBE_IMAGE=scratch rollback_only nginx 2>&1)"; RC=$?
    [ "$RC" -ne 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'nao foi possivel medir a rota' &&
      pass "F9 negativo: medicao falhando falha fechado" ||
      fail "F9 negativo: medicao falhando foi aceita (rc=$RC)"
    route_present "$NGINX_CID" "$VIP_NGINX" &&
      [ "$(dcr ps -q gateway 2>/dev/null | head -1)" = "$GW_CID_AFTER" ] &&
      pass "F9 negativo: medicao falhando nao mutou nada" ||
      fail "F9 negativo: medicao falhando alterou o estado"

    # Menor 1: alvo declarado e nunca aplicado (sem rota) nao muta nada.
    HASH_NOW="$(sha256sum "$GW_COMPOSE" | cut -d' ' -f1)"
    MARKER_NOW="$(marker_targets)"
    OUT_RB="$(rollback_only transmission 2>&1)"; RC=$?
    [ "$RC" -eq 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'skip=not-applied' &&
      pass "F9 menor: alvo declarado sem rota sai skip=not-applied" ||
      fail "F9 menor: alvo declarado sem rota nao foi skip (rc=$RC)"
    [ "$(dcr ps -q gateway 2>/dev/null | head -1)" = "$GW_CID_AFTER" ] &&
      [ "$(sha256sum "$GW_COMPOSE" | cut -d' ' -f1)" = "$HASH_NOW" ] &&
      [ "$(marker_targets)" = "$MARKER_NOW" ] &&
      pass "F9 menor: alvo sem rota nao recria gateway nem reescreve compose/marker" ||
      fail "F9 menor: alvo sem rota mutou gateway/compose/marker"

    # Menor 2: repetir --only sem ROLLBACK_TARGETS_FILE nao vira alvo desconhecido.
    OUT_RB="$(rollback_only_nofile translator 2>&1)"; RC=$?
    [ "$RC" -eq 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'skip=not-applied' &&
      pass "F9 menor: rerun sem arquivo de alvos sai skip=not-applied" ||
      fail "F9 menor: rerun sem arquivo virou erro (rc=$RC)"

    # BLOCKER do reviewer: marker real lista os alvos declarados e so o nginx
    # esta roteado. --only no unico alvo com rota tem de recusar (caminho global).
    [ "$(marker_targets)" = "nginx transmission anime-tracker" ] &&
      pass "F9 BLOCKER: pre-condicao marker 3 declarados/1 roteado" ||
      fail "F9 BLOCKER: pre-condicao do marker nao bate ($(marker_targets))"
    HASH_NOW="$(sha256sum "$GW_COMPOSE" | cut -d' ' -f1)"
    MARKER_NOW="$(marker_targets)"
    BW_CID="$(dcr ps -q gateway 2>/dev/null | head -1)"
    OUT_RB="$(rollback_only nginx 2>&1)"; RC=$?
    [ "$RC" -ne 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'unico alvo com rota' &&
      pass "F9 BLOCKER: marker com 4 alvos e 1 rota recusa --only" ||
      fail "F9 BLOCKER: unico alvo roteado foi removido (rc=$RC)"
    route_present "$NGINX_CID" "$VIP_NGINX" &&
      [ "$(dcr ps -q gateway 2>/dev/null | head -1)" = "$BW_CID" ] &&
      [ "$(sha256sum "$GW_COMPOSE" | cut -d' ' -f1)" = "$HASH_NOW" ] &&
      [ "$(marker_targets)" = "$MARKER_NOW" ] &&
      pass "F9 BLOCKER: recusa nao muta rota, gateway, compose nem marker" ||
      fail "F9 BLOCKER: recusa do unico alvo roteado mutou o estado"

    # DEPOIS: o rollback global (sem --only) continua fechando tudo.
    OUT_RB="$(rollback 2>&1)"; RC=$?
    [ "$RC" -eq 0 ] && pass "F9 DEPOIS rollback global EXIT=0" ||
      { fail "F9 DEPOIS rollback global rc=$RC"; printf '%s\n' "$OUT_RB" | tail -5; }
    [ ! -f "$MARKER" ] && [ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway)" ] &&
      pass "F9 DEPOIS marker e containers do gateway removidos" ||
      fail "F9 DEPOIS residuo de marker/gateway"
    ROUTES_CLEAN=1
    for pair in "$TRANSLATOR_CID $VIP_TRANSLATOR" "$NGINX_CID $VIP_NGINX"; do
      set -- $pair
      route_present "$1" "$2"; rrc=$?
      [ "$rrc" -eq 1 ] || ROUTES_CLEAN=0
    done
    [ "$ROUTES_CLEAN" -eq 1 ] && pass "F9 DEPOIS nenhuma rota /32 nos alvos" ||
      fail "F9 DEPOIS rota /32 residual"
    HUB_MEASURED=1
    HUB_STATE="$(hub_state)" || HUB_MEASURED=0
    F9_HUB_CLEAN=1
    for vip in "$VIP_TRANSLATOR" "$VIP_NGINX"; do
      printf '%s\n' "$HUB_STATE" | grep -q "$vip" && F9_HUB_CLEAN=0
    done
    [ "$HUB_MEASURED" -eq 1 ] && [ "$F9_HUB_CLEAN" -eq 1 ] &&
      pass "F9 DEPOIS netns do hub limpo" || fail "F9 DEPOIS residuo no hub (medido=$HUB_MEASURED)"
  fi
fi


# --- 5b2. Editor do GATEWAY_TARGETS: formas do compose e corte por ENTRADA. ---
COMPOSE_TOOL="$ROOT/gateway/compose_targets.py"
COMPOSE_FORM_DIR="$TMP/compose-forms"
mkdir -p "$COMPOSE_FORM_DIR"
TARGETS_TWO='[{"vip":"10.99.0.100","dport":80,"backend_host":"172.30.0.3","backend_port":80},{"vip":"10.99.0.101","dport":8080,"backend_host":"172.30.0.6","backend_port":8080}]'
[ -r "$COMPOSE_TOOL" ] && pass "compose tool presente" || fail "compose tool ausente: $COMPOSE_TOOL"
while read -r _ forma veredito motivo; do
  [ "$veredito" = "OK" ] && pass "compose forma $forma remove por entrada" ||
    fail "compose forma $forma falhou: $motivo"
done < <(python3 - "$COMPOSE_TOOL" "$TARGETS_TWO" "$COMPOSE_FORM_DIR" <<'PY'
import json
import subprocess
import sys

tool, targets_json, work = sys.argv[1:4]
full = targets_json
removed, sibling = json.loads(full)


def run(name, text, dport):
    path = "%s/%s.yml" % (work, name)
    out = "%s/%s.json" % (work, name)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)
    proc = subprocess.run(
        [sys.executable, tool, "remove", "--file", path, "--vip", "10.99.0.100",
         "--dport", dport, "--json-out", out],
        capture_output=True, text=True)
    kept = None
    if proc.returncode == 0:
        try:
            kept = json.load(open(out, encoding="utf-8"))
        except Exception:
            kept = None
    ok = (proc.returncode == 0 and kept == [sibling]
          and "10.99.0.100" not in proc.stdout and "10.99.0.101" in proc.stdout)
    return ok, "rc=%d %s" % (proc.returncode, proc.stderr.strip()[:60])


forms = {
    "env": "services:\n  hub:\n    environment:\n      GATEWAY_TARGETS: '%s'\n" % full,
    "env-aspas-duplas": 'services:\n  hub:\n    environment:\n      GATEWAY_TARGETS: "%s"\n' % full,
    "flag-aspas": "services:\n  hub:\n    command: sh -c \"exec nervature --gateway-targets '%s' --gateway-listen-port 18081\"\n" % full,
    "flag-igual": "services:\n  hub:\n    command: --gateway-targets=%s\n" % full,
    "flag-sem-aspas": "services:\n  hub:\n    command: --gateway-targets %s\n" % full,
    "lista-yaml": "services:\n  hub:\n    command:\n      - sh\n      - -c\n      - 'GATEWAY_TARGETS=\"$1\" exec python3 -u /gateway/hub-proxy.py'\n      - sh\n      - \"--gateway-targets\"\n      - '%s'\n" % full,
    "env-lista": "services:\n  hub:\n    environment:\n      - GATEWAY_TARGETS=%s\n" % full,
    "json-escapado": 'services:\n  hub:\n    command: sh -c "exec nervature --gateway-targets %s"\n' % full.replace('"', '\\"'),
}
for name, text in forms.items():
    ok, detail = run(name, text, "80")
    print("FORM %s %s %s" % (name, "OK" if ok else "FAIL", detail))

# Irmaos no mesmo VIP: remove so a entrada 8481 e mantem 9091.
shared = [
    {"vip": "10.99.0.100", "dport": 8481, "backend_host": "172.23.0.9", "backend_port": 8481},
    {"vip": "10.99.0.100", "dport": 9091, "backend_host": "172.23.0.7", "backend_port": 9091},
]
path = "%s/shared.yml" % work
out = "%s/shared.json" % work
with open(path, "w", encoding="utf-8") as fh:
    fh.write("services:\n  hub:\n    environment:\n      GATEWAY_TARGETS: '%s'\n"
             % json.dumps(shared, separators=(",", ":")))
proc = subprocess.run([sys.executable, tool, "remove", "--file", path, "--vip", "10.99.0.100",
                       "--dport", "8481", "--json-out", out], capture_output=True, text=True)
try:
    kept = json.load(open(out, encoding="utf-8"))
except Exception:
    kept = []
sibling_ok = proc.returncode == 0 and kept == [shared[1]]
print("FORM irmaos-mesmo-vip %s rc=%d" % ("OK" if sibling_ok else "FAIL", proc.returncode))

# Ultima entrada: exit 3 (rollback global e' o caminho), sem tocar no arquivo.
single = [{"vip": "10.99.0.100", "dport": 80, "backend_host": "172.30.0.3", "backend_port": 80}]
path = "%s/ultima.yml" % work
with open(path, "w", encoding="utf-8") as fh:
    fh.write("services:\n  hub:\n    environment:\n      GATEWAY_TARGETS: '%s'\n"
             % json.dumps(single, separators=(",", ":")))
proc = subprocess.run([sys.executable, tool, "remove", "--file", path, "--vip", "10.99.0.100",
                       "--dport", "80"], capture_output=True, text=True)
print("FORM ultima-entrada %s rc=%d" % ("OK" if proc.returncode == 3 else "FAIL", proc.returncode))
PY
)

# --- 5c. Task 5: rollback em MODO HUB (gateway TPROXY dentro da netns do hub). --
# Fase sintetica da lane: o hub e' recriado com cap_add NET_ADMIN e
# GATEWAY_TARGETS/--gateway-targets, mais route-init sidecars. O papel de rede do
# hub e' feito pelo proxy TPROXY do proprio repo (gateway/hub-proxy.py) dentro da
# netns do hub — a forma de deploy e' a mesma do hub Rust (o binario real e'
# exercitado em tests/gateway_tproxy.sh). O rollback tem de detectar mode=hub no
# marker, restaurar o compose do backup, recriar so o hub, zerar rotas/sidecars e
# provar health direto + ausencia de residuo. --only regenera targets sem o alvo
# e recria o hub so quando o conjunto muda. Fail-closed vale em modo hub.
if [ "$RUN_HUB_MODE_ROLLBACK" -eq 1 ]; then
  HUB_MARKER="$STACK/.gateway-rollout-hub.json"
  HUB_COMPOSE="$STACK/docker-compose.hub.yml"
  HUBMODE_BACKUP="$TMP/hubmode-backup.yml"
  # Imagem da lane com nftables/iproute2 ja' dentro: o hub e' recriado varias
  # vezes e um `apk add` por start oscilava (setup sem nft = falso negativo).
  HUBMODE_IMAGE="${HUBMODE_IMAGE:-gw-f2-hubmode:local}"
  if docker image inspect "$HUBMODE_IMAGE" >/dev/null 2>&1; then
    pass "HUBMODE imagem base com nft presente (${HUBMODE_IMAGE})"
  elif printf 'FROM python:3.12-alpine\nRUN apk add --no-cache nftables iproute2\n' |
    docker build -q -t "$HUBMODE_IMAGE" - >/dev/null 2>&1; then
    pass "HUBMODE imagem base com nft construida (${HUBMODE_IMAGE})"
  else
    fail "HUBMODE build da imagem base com nft falhou"
  fi

  rollback_hub() {
    /usr/bin/env ROLLBACK_STACK_DIR="$STACK" \
      ROLLBACK_MARKER="$HUB_MARKER" \
      ROLLBACK_PROJECT="$PROJECT" \
      ROLLBACK_NETWORK="$NETWORK" \
      ROLLBACK_HEALTH_SERVICE=translator \
      ROLLBACK_HEALTH_PORT=8080 \
      ROLLBACK_HEALTH_PATH=/health \
      ROLLBACK_DIRECT_URL="http://${TRACKER_IP}:8481/health" \
      ROLLBACK_HUB_IP="$HUB_IP" \
      ROLLBACK_TARGETS_FILE="$TARGETS_JSON" \
      ROLLBACK_PROBE_IMAGE="${RB_PROBE_IMAGE:-$PROBE_IMAGE}" \
      ROLLBACK_HUB_READY_PATTERN="${ROLLBACK_HUB_READY_PATTERN:-READY hub proxy}" \
      bash "${F9_ROLLBACK_SH:-$ROOT/gateway/rollback.sh}" "$@"
  }

  hc() { # compose do modo hub
    docker compose -p "$PROJECT" -f "$HUB_COMPOSE" "$@"
  }

  hubmode_targets_json() {
    printf '[{"vip":"%s","dport":8080,"backend_host":"%s","backend_port":8080},{"vip":"%s","dport":80,"backend_host":"%s","backend_port":80}]' \
      "$VIP_TRANSLATOR" "$TRANSLATOR_IP" "$VIP_NGINX" "$NGINX_IP"
  }

  hub_has_vip() { # <vip> no comando/env do hub em modo live: 0 sim, 1 nao, 2 falhou
    local cid payload
    cid="$(hc ps -q hub 2>/dev/null | head -1)"
    [ -n "$cid" ] || return 2
    payload="$(docker inspect -f '{{json .Config.Env}} {{json .Config.Cmd}}' "$cid" 2>/dev/null)" || return 2
    printf '%s' "$payload" | grep -q -- "$1"
  }

  write_hub_marker() { # marker mode=hub com translator+nginx
    python3 - "$HUB_MARKER" "$HUBMODE_BACKUP" "$PROJECT" "$NETWORK" "$HUB_IP" \
      "$VIP_TRANSLATOR" "$VIP_NGINX" <<'PY' || return 1
import json, sys, time
marker, backup, project, network, hub_ip, vip_t, vip_n = sys.argv[1:8]
doc = {
    "mode": "hub",
    "applied_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "compose": "docker-compose.hub.yml",
    "backup": backup,
    "code_dir": "",
    "code_backup": None,
    "project": project,
    "network": network,
    "hub_service": "hub",
    "hub_ip": hub_ip,
    "targets": ["translator", "nginx"],
    "vips": {"translator": vip_t, "nginx": vip_n},
}
with open(marker, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY
  }

  enter_hub_mode() { # deixa a lane no estado hub-mode com translator+nginx
    local overlay="$TMP/hubmode-overlay.yml"
    cat > "$overlay" <<YAML
services:
  hub:
    image: ${HUBMODE_IMAGE}
    cap_add:
      - NET_ADMIN
    environment:
      GATEWAY_TARGETS: '$(hubmode_targets_json)'
      HUB_IP: "${HUB_IP}"
      LISTEN_PORT: "18081"
      INGEST_PORT: "18082"
      MESH_TOKEN: "gw-f2-hubmode-token"
    volumes:
      - "${ROOT}/gateway:/gateway:ro"
    command:
      - sh
      - -c
      - "exec python3 -u /gateway/hub-proxy.py"
  route-init-translator:
    image: ${HUBMODE_IMAGE}
    container_name: ${LANE_PREFIX}route-init-translator
    network_mode: "service:translator"
    cap_add:
      - NET_ADMIN
    command: ["sh", "-c", "ip route add ${VIP_TRANSLATOR}/32 via ${HUB_IP} && exec python3 -c 'import time; time.sleep(100000)'"]
    restart: "no"
  route-init-nginx:
    image: ${HUBMODE_IMAGE}
    container_name: ${LANE_PREFIX}route-init-nginx
    network_mode: "service:nginx"
    cap_add:
      - NET_ADMIN
    command: ["sh", "-c", "ip route add ${VIP_NGINX}/32 via ${HUB_IP} && exec python3 -c 'import time; time.sleep(100000)'"]
    restart: "no"
YAML
    dcb -f "$overlay" config > "$HUB_COMPOSE" 2>/dev/null || return 1
    cp "$STACK/docker-compose.yml" "$HUBMODE_BACKUP" || return 1
    write_hub_marker || return 1
    hc up -d --no-deps --force-recreate hub route-init-translator route-init-nginx >/dev/null 2>&1 || return 1
    return 0
  }

  enter_hub_mode_flag() { # mesma lane, GATEWAY_TARGETS como flag em lista YAML
    local overlay="$TMP/hubmode-flag-overlay.yml"
    cat > "$overlay" <<YAML
services:
  hub:
    image: ${HUBMODE_IMAGE}
    cap_add:
      - NET_ADMIN
    environment:
      HUB_IP: "${HUB_IP}"
      LISTEN_PORT: "18081"
      INGEST_PORT: "18082"
      MESH_TOKEN: "gw-f2-hubmode-token"
    volumes:
      - "${ROOT}/gateway:/gateway:ro"
    command:
      - sh
      - -c
      - 'GATEWAY_TARGETS="\$2" exec python3 -u /gateway/hub-proxy.py'
      - sh
      - "--gateway-targets"
      - '$(hubmode_targets_json)'
  route-init-translator:
    image: ${HUBMODE_IMAGE}
    container_name: ${LANE_PREFIX}route-init-translator
    network_mode: "service:translator"
    cap_add:
      - NET_ADMIN
    command: ["sh", "-c", "ip route add ${VIP_TRANSLATOR}/32 via ${HUB_IP} && exec python3 -c 'import time; time.sleep(100000)'"]
    restart: "no"
  route-init-nginx:
    image: ${HUBMODE_IMAGE}
    container_name: ${LANE_PREFIX}route-init-nginx
    network_mode: "service:nginx"
    cap_add:
      - NET_ADMIN
    command: ["sh", "-c", "ip route add ${VIP_NGINX}/32 via ${HUB_IP} && exec python3 -c 'import time; time.sleep(100000)'"]
    restart: "no"
YAML
    dcb -f "$overlay" config > "$HUB_COMPOSE" 2>/dev/null || return 1
    cp "$STACK/docker-compose.yml" "$HUBMODE_BACKUP" || return 1
    write_hub_marker || return 1
    hc up -d --no-deps --force-recreate hub route-init-translator route-init-nginx >/dev/null 2>&1 || return 1
    return 0
  }

  wait_hubmode_ready() { # hub live + rotas nos dois alvos
    local i tcid ncid
    for i in $(seq 1 120); do
      hc logs --no-color hub 2>/dev/null | grep -qE 'gateway TPROXY ouvindo|READY hub proxy' || { sleep 1; continue; }
      tcid="$(cid_of translator)"; ncid="$(cid_of nginx)"
      [ -n "$tcid" ] && [ -n "$ncid" ] || { sleep 1; continue; }
      route_present "$tcid" "$VIP_TRANSLATOR" && route_present "$ncid" "$VIP_NGINX" && return 0
      sleep 1
    done
    return 1
  }

  wait_direct_health() { # <tentativas>
    local i
    for i in $(seq 1 "${1:-90}"); do
      direct_http translator 8080 /health && direct_http nginx 80 /health &&
        return 0
      sleep 1
    done
    return 1
  }

  # --- H1. ANTES do modo hub: stack limpo, sem gateway. -----------------------
  H1_OK=1
  [ -z "$(docker ps -aq --filter name=${LANE_PREFIX}gateway)" ] || H1_OK=0
  [ "$(net_admin_count)" -eq 0 ] || H1_OK=0
  [ "$H1_OK" -eq 1 ] && pass "HUBMODE ANTES stack limpo (sem gateway/NET_ADMIN)" ||
    fail "HUBMODE ANTES stack com residuo de gateway"

  if ! enter_hub_mode; then
    fail "HUBMODE nao foi possivel montar a lane em modo hub"
  else
    pass "HUBMODE lane montada (hub NET_ADMIN + 2 route-init + marker mode=hub)"
    if wait_hubmode_ready; then
      pass "HUBMODE DURANTE hub live e 2 rotas /32 presentes"
    else
      fail "HUBMODE DURANTE hub/rotas nao subiram"
      hc logs --no-color hub 2>&1 | tail -8
    fi
  fi

  HUB_CID_HUBMODE="$(hc ps -q hub 2>/dev/null | head -1)"
  [ -n "$HUB_CID_HUBMODE" ] && pass "HUBMODE hub em modo live tem cid" || fail "HUBMODE hub em modo live ausente"
  cap_live="$(docker inspect -f '{{json .HostConfig.CapAdd}}' "$HUB_CID_HUBMODE" 2>/dev/null)"
  case "$cap_live" in *NET_ADMIN*) pass "HUBMODE DURANTE hub com NET_ADMIN" ;; *) fail "HUBMODE DURANTE hub sem NET_ADMIN ($cap_live)" ;; esac
  hub_has_vip "$VIP_TRANSLATOR" && pass "HUBMODE DURANTE hub carrega o VIP no comando/env" || fail "HUBMODE DURANTE hub sem o VIP"
  hc exec -T hub nft list table ip hub_gateway 2>/dev/null | grep -q 'table ip hub_gateway' &&
    pass "HUBMODE DURANTE tabela nft presente no hub" || fail "HUBMODE DURANTE tabela nft ausente"

  # --- H2. Fail-closed em modo hub: backup ausente nao toca em nada. ----------
  mv "$HUBMODE_BACKUP" "$HUBMODE_BACKUP.keep"
  OUT_RB="$(rollback_hub 2>&1)"; RC=$?
  [ "$RC" -ne 0 ] && pass "HUBMODE rollback sem backup EXIT!=0" || fail "HUBMODE rollback sem backup passou"
  printf '%s\n' "$OUT_RB" | grep -q 'ROLLBACK_OK' && fail "HUBMODE fail-closed emitiu ROLLBACK_OK" || pass "HUBMODE fail-closed sem ROLLBACK_OK"
  printf '%s\n' "$OUT_RB" | grep -q 'ROLLBACK_FAIL backup' && pass "HUBMODE fail-closed nomeia backup ausente" || fail "HUBMODE fail-closed sem motivo"
  [ "$(hc ps -q hub 2>/dev/null | head -1)" = "$HUB_CID_HUBMODE" ] &&
    pass "HUBMODE fail-closed nao recriou o hub" || fail "HUBMODE fail-closed recriou o hub"
  mv "$HUBMODE_BACKUP.keep" "$HUBMODE_BACKUP"

  # --- H2b. Marker ausente com hub em modo gateway: fail-closed, sem skip. ----
  HUB_COMPOSE_HASH_NOMARK="$(sha256sum "$HUB_COMPOSE" | cut -d' ' -f1)"
  mv "$HUB_MARKER" "$HUB_MARKER.keep"
  OUT_RB="$(rollback_hub 2>&1)"; RC=$?
  mv "$HUB_MARKER.keep" "$HUB_MARKER"
  [ "$RC" -ne 0 ] && pass "HUBMODE marker ausente EXIT!=0" ||
    fail "HUBMODE marker ausente foi aceito (rc=$RC)"
  printf '%s\n' "$OUT_RB" | grep -q 'ROLLBACK_WARN marker ausente' &&
    pass "HUBMODE marker ausente emite ROLLBACK_WARN" || fail "HUBMODE marker ausente sem WARN"
  printf '%s\n' "$OUT_RB" | grep -q 'ROLLBACK_FAIL marker ausente com hub em modo gateway' &&
    pass "HUBMODE marker ausente nomeia o modo gateway" || fail "HUBMODE marker ausente sem FAIL nomeado"
  printf '%s\n' "$OUT_RB" | grep -q 'ROLLBACK_OK' &&
    fail "HUBMODE marker ausente emitiu ROLLBACK_OK" || pass "HUBMODE marker ausente sem ROLLBACK_OK"
  [ "$(hc ps -q hub 2>/dev/null | head -1)" = "$HUB_CID_HUBMODE" ] &&
    [ "$(sha256sum "$HUB_COMPOSE" | cut -d' ' -f1)" = "$HUB_COMPOSE_HASH_NOMARK" ] &&
    pass "HUBMODE marker ausente nao mutou hub nem compose" ||
    fail "HUBMODE marker ausente alterou hub/compose"

  # --- H3. Rollback global em modo hub. ---------------------------------------
  OUT_RB="$(rollback_hub 2>&1)"; RC=$?
  [ "$RC" -eq 0 ] && pass "HUBMODE rollback global EXIT=0" || { fail "HUBMODE rollback global rc=$RC"; printf '%s\n' "$OUT_RB" | tail -6; }
  printf '%s\n' "$OUT_RB" | grep -q 'mode=hub' && pass "HUBMODE rollback reporta mode=hub" || fail "HUBMODE rollback sem mode=hub"
  HUB_CID_AFTER="$(dcb ps -q hub 2>/dev/null | head -1)"
  [ -n "$HUB_CID_AFTER" ] && [ "$HUB_CID_AFTER" != "$HUB_CID_HUBMODE" ] &&
    pass "HUBMODE rollback recriou apenas o hub" || fail "HUBMODE rollback nao recriou o hub"
  cap_after="$(docker inspect -f '{{json .HostConfig.CapAdd}}' "$HUB_CID_AFTER" 2>/dev/null)"
  case "$cap_after" in *NET_ADMIN*) fail "HUBMODE hub manteve NET_ADMIN apos rollback" ;; *) pass "HUBMODE hub sem NET_ADMIN apos rollback" ;; esac
  docker inspect -f '{{json .Config.Cmd}}' "$HUB_CID_AFTER" 2>/dev/null | grep -q 'gateway-targets' &&
    fail "HUBMODE hub manteve --gateway-targets apos rollback" || pass "HUBMODE hub sem --gateway-targets apos rollback"
  [ "$(sha256sum "$HUB_COMPOSE" | cut -d' ' -f1)" = "$(sha256sum "$HUBMODE_BACKUP" | cut -d' ' -f1)" ] &&
    pass "HUBMODE compose restaurado identico ao backup" || fail "HUBMODE compose restaurado difere do backup"
  [ -z "$(docker ps -aq --filter name=${LANE_PREFIX}route-init- 2>/dev/null)" ] &&
    pass "HUBMODE route-init sidecars removidos" || fail "HUBMODE route-init residual"
  [ "$(net_admin_count)" -eq 0 ] && pass "HUBMODE nenhum NET_ADMIN apos rollback" || fail "HUBMODE NET_ADMIN residual"
  HUBMODE_ROUTES=1
  TR_CID_AFTER="$(dcb ps -q translator 2>/dev/null | head -1)"
  NG_CID_AFTER="$(dcb ps -q nginx 2>/dev/null | head -1)"
  [ -n "$TR_CID_AFTER" ] && [ -n "$NG_CID_AFTER" ] || HUBMODE_ROUTES=0
  route_present "$TR_CID_AFTER" "$VIP_TRANSLATOR"; rrc=$?
  [ "$rrc" -eq 1 ] || HUBMODE_ROUTES=0
  route_present "$NG_CID_AFTER" "$VIP_NGINX"; rrc=$?
  [ "$rrc" -eq 1 ] || HUBMODE_ROUTES=0
  [ "$HUBMODE_ROUTES" -eq 1 ] && pass "HUBMODE rotas /32 sumiram (alvos recriados)" || fail "HUBMODE rota /32 residual"
  wait_direct_health 120 && pass "HUBMODE health direto 200 apos rollback" || fail "HUBMODE health direto quebrou"
  HUB_CID="$HUB_CID_AFTER"
  HUB_MEASURED=0
  for _try in $(seq 1 20); do
    HUB_STATE="$(hub_state 2>/dev/null)" && { HUB_MEASURED=1; break; }
    sleep 1
  done
  HUBMODE_HUB_CLEAN=1
  printf '%s\n' "$HUB_STATE" | grep -q "$VIP_TRANSLATOR" && HUBMODE_HUB_CLEAN=0
  printf '%s\n' "$HUB_STATE" | grep -q "$VIP_NGINX" && HUBMODE_HUB_CLEAN=0
  printf '%s\n' "$HUB_STATE" | grep -q '^table ip hub_gateway' && HUBMODE_HUB_CLEAN=0
  [ "$HUB_MEASURED" -eq 1 ] && [ "$HUBMODE_HUB_CLEAN" -eq 1 ] &&
    pass "HUBMODE netns do hub sem residuo" || fail "HUBMODE residuo no netns do hub (medido=$HUB_MEASURED)"
  [ ! -f "$HUB_MARKER" ] && pass "HUBMODE marker removido" || fail "HUBMODE marker remanescente"

  # --- H4. --only em modo hub: regenera targets e recria o hub uma vez. ------
  if enter_hub_mode && wait_hubmode_ready; then
    pass "HUBMODE --only ANTES lane remontada em modo hub"
  else
    fail "HUBMODE --only ANTES lane nao remontou"
  fi
  HUB_CID_ONLY="$(hc ps -q hub 2>/dev/null | head -1)"
  HUB_COMPOSE_HASH_ONLY="$(sha256sum "$HUB_COMPOSE" | cut -d' ' -f1)"
  OUT_RB="$(rollback_hub --only translator 2>&1)"; RC=$?
  [ "$RC" -eq 0 ] && pass "HUBMODE --only translator EXIT=0" || { fail "HUBMODE --only translator rc=$RC"; printf '%s\n' "$OUT_RB" | tail -6; }
  printf '%s\n' "$OUT_RB" | grep -q 'only_removed=translator' &&
    pass "HUBMODE --only nomeia o alvo removido" || fail "HUBMODE --only sem only_removed=translator"
  [ "$(hc ps -q hub 2>/dev/null | head -1)" != "$HUB_CID_ONLY" ] &&
    pass "HUBMODE --only recriou o hub (conjunto mudou)" || fail "HUBMODE --only nao recriou o hub"
  [ "$(sha256sum "$HUB_COMPOSE" | cut -d' ' -f1)" != "$HUB_COMPOSE_HASH_ONLY" ] &&
    pass "HUBMODE --only reescreveu GATEWAY_TARGETS no compose" || fail "HUBMODE --only nao mudou o compose"
  hc config -q >/dev/null 2>&1 && pass "HUBMODE --only compose continua valido" || fail "HUBMODE --only compose invalido"
  hub_has_vip "$VIP_TRANSLATOR" && fail "HUBMODE --only hub ainda tem o VIP removido" || pass "HUBMODE --only hub sem o VIP removido"
  hub_has_vip "$VIP_NGINX" && pass "HUBMODE --only hub mantem o VIP restante" || fail "HUBMODE --only hub perdeu o VIP restante"
  python3 - "$HUB_MARKER" <<'PY' >/dev/null 2>&1 &&
import json, sys
doc = json.load(open(sys.argv[1], encoding="utf-8"))
raise SystemExit(0 if doc.get("targets") == ["nginx"] else 1)
PY
    pass "HUBMODE --only marker reduzido para [nginx]" || fail "HUBMODE --only marker nao reduzido"
  TR_CID_ONLY="$(cid_of translator)"; NG_CID_ONLY="$(cid_of nginx)"
  route_present "$TR_CID_ONLY" "$VIP_TRANSLATOR"; rrc=$?
  [ "$rrc" -eq 1 ] && pass "HUBMODE --only rota do translator removida" || fail "HUBMODE --only rota do translator presente (rc=$rrc)"
  route_present "$NG_CID_ONLY" "$VIP_NGINX" &&
    pass "HUBMODE --only rota do nginx preservada" || fail "HUBMODE --only nginx perdeu rota"
  http_in_netns "$NG_CID_ONLY" "http://${VIP_NGINX}:80/health" 5 &&
    pass "HUBMODE --only nginx health via VIP 200" || fail "HUBMODE --only nginx health quebrou"
  [ -z "$(docker ps -aq --filter name=${LANE_PREFIX}route-init-translator 2>/dev/null)" ] &&
    pass "HUBMODE --only route-init do translator removido" || fail "HUBMODE --only route-init do translator residual"
  [ -n "$(docker ps -aq --filter name=${LANE_PREFIX}route-init-nginx 2>/dev/null)" ] &&
    pass "HUBMODE --only route-init do nginx preservado" || fail "HUBMODE --only route-init do nginx sumiu"

  # Idempotencia: segundo --only no mesmo alvo nao recria o hub.
  HUB_CID_ONLY2="$(hc ps -q hub 2>/dev/null | head -1)"
  OUT_RB="$(rollback_hub --only translator 2>&1)"; RC=$?
  [ "$RC" -eq 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'skip=not-applied' &&
    pass "HUBMODE --only idempotente sai skip=not-applied" || fail "HUBMODE --only idempotente falhou (rc=$RC)"
  [ "$(hc ps -q hub 2>/dev/null | head -1)" = "$HUB_CID_ONLY2" ] &&
    pass "HUBMODE --only idempotente nao recria o hub" || fail "HUBMODE --only idempotente recriou o hub"

  # Negativo: alvo fora do marker em modo hub falha sem tocar em nada.
  OUT_RB="$(rollback_hub --only ghost 2>&1)"; RC=$?
  [ "$RC" -ne 0 ] && printf '%s\n' "$OUT_RB" | grep -q 'alvo desconhecido' &&
    pass "HUBMODE --only alvo desconhecido EXIT!=0 e nomeado" || fail "HUBMODE --only alvo desconhecido foi aceito"
  [ "$(hc ps -q hub 2>/dev/null | head -1)" = "$HUB_CID_ONLY2" ] &&
    pass "HUBMODE --only alvo desconhecido nao recriou o hub" || fail "HUBMODE --only alvo desconhecido alterou o hub"

  # --- H5. --only com GATEWAY_TARGETS como flag em lista YAML (producao). -----
  if enter_hub_mode_flag && wait_hubmode_ready; then
    pass "HUBMODE FLAG ANTES lane remontada (lista YAML)"
  else
    fail "HUBMODE FLAG ANTES lane nao remontou"
  fi
  HUB_CID_FLAG="$(hc ps -q hub 2>/dev/null | head -1)"
  OUT_RB="$(rollback_hub --only translator 2>&1)"; RC=$?
  [ "$RC" -eq 0 ] && pass "HUBMODE FLAG --only translator EXIT=0" ||
    { fail "HUBMODE FLAG --only translator rc=$RC"; printf '%s\n' "$OUT_RB" | tail -6; }
  [ "$(hc ps -q hub 2>/dev/null | head -1)" != "$HUB_CID_FLAG" ] &&
    pass "HUBMODE FLAG --only recriou o hub" || fail "HUBMODE FLAG --only nao recriou o hub"
  hub_has_vip "$VIP_TRANSLATOR"; rrc=$?
  [ "$rrc" -eq 1 ] && pass "HUBMODE FLAG hub sem o VIP removido" ||
    fail "HUBMODE FLAG hub ainda tem o VIP removido (rc=$rrc)"
  hub_has_vip "$VIP_NGINX"; rrc=$?
  [ "$rrc" -eq 0 ] && pass "HUBMODE FLAG hub mantem o VIP restante" ||
    fail "HUBMODE FLAG hub perdeu o VIP restante (rc=$rrc)"
  TR_CID_FLAG="$(cid_of translator)"; NG_CID_FLAG="$(cid_of nginx)"
  route_present "$TR_CID_FLAG" "$VIP_TRANSLATOR"; rrc=$?
  [ "$rrc" -eq 1 ] && pass "HUBMODE FLAG rota do translator removida" ||
    fail "HUBMODE FLAG rota do translator presente (rc=$rrc)"
  route_present "$NG_CID_FLAG" "$VIP_NGINX" &&
    pass "HUBMODE FLAG rota do nginx preservada" || fail "HUBMODE FLAG nginx perdeu rota"
  http_in_netns "$NG_CID_FLAG" "http://${VIP_NGINX}:80/health" 5 &&
    pass "HUBMODE FLAG nginx health via VIP 200" || fail "HUBMODE FLAG nginx health quebrou"
  grep -q -- "--gateway-targets" "$HUB_COMPOSE" &&
    ! grep -q "$VIP_TRANSLATOR" "$HUB_COMPOSE" &&
    pass "HUBMODE FLAG compose reescrito sem o VIP removido" ||
    fail "HUBMODE FLAG compose ainda carrega o VIP removido"

  # Fecha a lane: rollback global em modo hub limpa o restante.
  OUT_RB="$(rollback_hub 2>&1)"; RC=$?
  [ "$RC" -eq 0 ] && pass "HUBMODE DEPOIS rollback global EXIT=0" || { fail "HUBMODE DEPOIS rollback global rc=$RC"; printf '%s\n' "$OUT_RB" | tail -5; }
  [ -z "$(docker ps -aq --filter name=${LANE_PREFIX}route-init- 2>/dev/null)" ] &&
    [ ! -f "$HUB_MARKER" ] &&
    pass "HUBMODE DEPOIS lane limpa (sem sidecars/marker)" || fail "HUBMODE DEPOIS residuo na lane"
  wait_direct_health 120 && pass "HUBMODE DEPOIS health direto 200 (lane final)" || fail "HUBMODE DEPOIS health direto quebrou"
fi

dcb down -v --remove-orphans >/dev/null 2>&1 || true
docker network rm "$NETWORK" >/dev/null 2>&1 || true
[ -z "$(docker ps -aq --filter name=${LANE_PREFIX})" ] &&
  pass "DEPOIS cleanup removeu containers de teste" || fail "DEPOIS container ${LANE_PREFIX} residual"
docker network inspect "$NETWORK" >/dev/null 2>&1 &&
  fail "DEPOIS rede de teste residual" || pass "DEPOIS rede de teste removida"

PROD_AFTER="$(prod_snapshot)"
if [ "$PROD_BEFORE" = "$PROD_AFTER" ]; then
  pass "nenhum container anime2-* tocado ou recriado"
else
  fail "conjunto de containers anime2-* mudou durante o teste (evento externo)"
  diff <(printf '%s\n' "$PROD_BEFORE") <(printf '%s\n' "$PROD_AFTER") || true
fi

finish
