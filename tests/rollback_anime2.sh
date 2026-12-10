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
PROJECT="gw-f2-rollout"
NETWORK="gw-f2-net"
PROBE_IMAGE="python:3.12-alpine"
PASS=0
FAIL=0

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
finish() { printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"; [ "$FAIL" -eq 0 ]; }

TMP="$(mktemp -d "${TMPDIR:-/tmp}/gw-f2-test.XXXXXX")"
STACK="$TMP/stack"
TARGETS_JSON="$TMP/targets.json"

purge() {
  docker ps -aq --filter "label=com.docker.compose.project=$PROJECT" 2>/dev/null |
    xargs -r docker rm -f >/dev/null 2>&1 || true
  docker ps -aq --filter "name=gw-f2-" 2>/dev/null |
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

rollout() {
  env NAME_PREFIX=gw-f2- GATEWAY_SRC="${F2_GATEWAY_SRC:-$ROOT/gateway}" \
    bash "$ROOT/gateway/rollout/rollout.sh" --stack "$STACK" --targets "$TARGETS_JSON" "$@"
}

rollback() {
  env ROLLBACK_STACK_DIR="$STACK" \
    ROLLBACK_HEALTH_SERVICE=translator \
    ROLLBACK_HEALTH_PORT=8080 \
    ROLLBACK_HEALTH_PATH=/health \
    ROLLBACK_DIRECT_URL="http://${TRACKER_IP}:8481/health" \
    ROLLBACK_PROBE_IMAGE="${RB_PROBE_IMAGE:-$PROBE_IMAGE}" \
    bash "$ROOT/gateway/rollback.sh"
}

prod_snapshot() {
  docker ps -a --format '{{.ID}} {{.Names}}' |
    awk '$2 ~ /^anime2-/ {print}' | sort
}

# --- 0. Subnet livre, sem tocar em anime2_media_net. ---------------------------
for prefix in 172.31 172.32; do
  probe="gw-f2-probe-$$"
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

python3 - "$TARGETS_JSON" "$HUB_IP" "$NGINX_IP" "$TRANSLATOR_IP" "$TRANSMISSION_IP" "$TRACKER_IP" <<'PY'
import json
import sys

out, hub, nginx, translator, transmission, tracker = sys.argv[1:7]
doc = {
    "project": "gw-f2-rollout",
    "network": "gw-f2-net",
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
dcb up -d hub nginx translator transmission anime-tracker >/dev/null 2>&1 ||
  { fail "stack fixture nao subiu"; finish; exit 1; }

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

[ -z "$(docker ps -aq --filter name=gw-f2-gateway)" ] &&
  pass "ANTES sem container gateway" || fail "ANTES gateway ja existia"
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

[ -n "$(dcr ps -q gateway 2>/dev/null | head -1)" ] && pass "DURANTE gateway rodando" || fail "DURANTE gateway nao subiu"
dcr logs --no-color gateway 2>&1 | grep -q 'READY hub proxy' &&
  pass "DURANTE gateway READY" || fail "DURANTE gateway sem READY"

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
[ -z "$(docker ps -aq --filter name=gw-f2-gateway-route-init-nginx)" ] &&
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
  [ -z "$(docker ps -aq --filter name=gw-f2-gateway-route-init-anime-tracker)" ] &&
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
chmod 644 "$BACKUP"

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
OUT_RB="$(rollback 2>&1)"
RC=$?
[ "$RC" -eq 0 ] && pass "DEPOIS rollback EXIT=0" || { fail "DEPOIS rollback rc=$RC"; printf '%s\n' "$OUT_RB" | tail -5; }

docker compose -p "$PROJECT" -f "$STACK/docker-compose.gateway.yml" config --services 2>/dev/null |
  grep -qE '^(gateway|route-init-)' &&
  fail "DEPOIS compose restaurado ainda tem gateway/route-init" || pass "DEPOIS compose restaurado sem sidecars"

[ -z "$(docker ps -aq --filter name=gw-f2-gateway)" ] &&
  [ -z "$(docker ps -aq --filter name=gw-f2-gateway-route-init)" ] &&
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

# --- 6. Residuos e nenhum container de producao tocado. -----------------------
dcb down -v --remove-orphans >/dev/null 2>&1 || true
docker network rm "$NETWORK" >/dev/null 2>&1 || true
[ -z "$(docker ps -aq --filter name=gw-f2-)" ] &&
  pass "DEPOIS cleanup removeu containers de teste" || fail "DEPOIS container gw-f2 residual"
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
