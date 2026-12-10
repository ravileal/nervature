#!/usr/bin/env bash
# Validacao do rollback na topologia de teste. Sem rollout e sem producao tocada.
# ANTES: trafego passa pelo hub e gera span. DEPOIS do rollback: caminho direto,
# sem nft, sem rota /32 e sem NET_ADMIN, com health e payload intactos.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT/gateway/docker-compose.yml"
PROJECT="gateway-hub-test"
NETWORK="gateway-net"
GATEWAY_SUBNET="${GATEWAY_SUBNET:-172.28.0.0/16}"
GATEWAY_GATEWAY="${GATEWAY_GATEWAY:-172.28.0.1}"
HUB_IP="${HUB_IP:-172.28.0.2}"
VIP="${VIP:-10.99.0.100}"
ALVO_IP="${ALVO_IP:-172.28.0.4}"
TRACE_ID="c0ffee00badc0ffee00badc0ffee0001"
TOKEN="gateway-local-token"
PAYLOAD="rollback-payload-intact"
WORK="/tmp/opencode/gateway-rollback"
STACK="$WORK/stack"
PASS=0
FAIL=0

: > "$WORK/rollback.log"

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
count() { printf '%s' "$1" | grep -c "$2" || true; }

dc() { docker compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"; }
logs() { dc logs "$1" 2>&1; }

cleanup() {
  dc down -v --remove-orphans >/dev/null 2>&1 || true
  docker network rm "$NETWORK" >/dev/null 2>&1 || true
  rm -rf "$STACK"
}
trap cleanup EXIT

prod_names() {
  # -a: restart de container de producao nao e mudanca de conjunto.
  # ID junto: recreate com o mesmo nome tambem e mudanca de conjunto.
  docker ps -a --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^(anime2-|anime-sandbox-|hub$|player$|transmission$|translator$|plex$|jellyfin$|nginx$|warp$|maskbot$|couple-finance-|dt-ab-|torrent-play-|internal-mirror$|mdns$)/ {print $1, $2}' | sort
}

[ -f "$COMPOSE_FILE" ] || { fail "compose ausente: $COMPOSE_FILE"; printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"; exit 1; }
[ -f "$ROOT/gateway/rollback.sh" ] || { fail "rollback.sh ausente"; printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"; exit 1; }

cleanup
probe="gateway-rollback-probe-$$"
if docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe" >/dev/null 2>&1; then
  docker network rm "$probe" >/dev/null 2>&1 || true
else
  GATEWAY_SUBNET="172.29.0.0/16"
  GATEWAY_GATEWAY="172.29.0.1"
  HUB_IP="172.29.0.2"
  ALVO_IP="172.29.0.4"
  printf 'INFO subnet do spec ocupada; fallback %s\n' "$GATEWAY_SUBNET"
  probe2="gateway-rollback-probe2-$$"
  if ! docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe2" >/dev/null 2>&1; then
    fail "fallback ${GATEWAY_SUBNET} ocupado"
    printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
    exit 1
  fi
  docker network rm "$probe2" >/dev/null 2>&1 || true
fi
mkdir -p "$STACK"
export GATEWAY_SUBNET GATEWAY_GATEWAY HUB_IP ALVO_IP VIP

PROD_BEFORE="$(prod_names)"

wait_ready() {
  local i
  for i in $(seq 1 90); do
    if logs hub | grep -q 'READY hub proxy' && logs alvo | grep -q 'READY target'; then
      return 0
    fi
    sleep 1
  done
  return 1
}

wait_running() {
  local i
  for i in $(seq 1 60); do
    if [ -n "$(dc ps -q hub | head -1)" ] && [ -n "$(dc ps -q alvo | head -1)" ] &&
       dc exec -T alvo python3 -c 'import urllib.request,sys; sys.exit(0 if urllib.request.urlopen("http://127.0.0.1:8080/echo",data=b"x",timeout=2).status==200 else 1)' >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

route_present() {
  local svc="$1" vip="$2" cid
  cid="$(dc ps -q "$svc" | head -1)"
  [ -n "$cid" ] || { printf '0'; return; }
  docker exec -i "$cid" python3 - "$vip" <<'PY' 2>/dev/null | grep -c 'ROUTE_PRESENT' || true
import sys
a = [int(x) for x in sys.argv[1].split(".")]
target = (a[0] & 0xff) | ((a[1] & 0xff) << 8) | ((a[2] & 0xff) << 16) | ((a[3] & 0xff) << 24)
for line in open("/proc/net/route").read().splitlines()[1:]:
    fields = line.split()
    if len(fields) > 1 and fields[1].upper() == "%08X" % target:
        print("ROUTE_PRESENT")
PY
}

span_count() {
  local n
  n="$(dc exec -T hub sh -c 'wc -l < /tmp/hub-gateway-spans.jsonl 2>/dev/null || echo 0' 2>/dev/null | tail -1)"
  printf '%s' "${n:-0}"
}

request() {
  dc exec -T cliente python3 - "$1" "$TRACE_ID" "$PAYLOAD" <<'PY'
import hashlib, sys, urllib.request
url, trace, payload = sys.argv[1], sys.argv[2], sys.argv[3].encode("utf-8")
req = urllib.request.Request(url, data=payload, method="POST",
                             headers={"Content-Type": "text/plain",
                                      "traceparent": "00-%s-1111111111111111-01" % trace})
try:
    with urllib.request.urlopen(req, timeout=5) as resp:
        print("STATUS=" + str(resp.status))
        print("BODY=" + resp.read().decode("utf-8", "replace"))
        print("EXPECT_SHA=" + hashlib.sha256(payload).hexdigest())
except Exception as exc:
    print("STATUS=ERR")
    print("ERR=" + type(exc).__name__ + ":" + str(exc)[:100])
PY
}

field() { printf '%s\n' "$1" | sed -n "s/^$2=//p" | head -1; }

assert_derived() {
  local logfile="$1" label="$2" derived svc ok
  derived="$(sed -n 's/^ROLLBACK_STEP derived services=//p' "$logfile" | head -1)"
  ok=1
  for svc in hub alvo cliente; do
    case " $derived " in *" $svc "*) ;; *) ok=0;; esac
  done
  case " $derived " in *" route-init "*) ok=0;; esac
  [ "$ok" -eq 1 ] && pass "$label" || fail "$label (derived=${derived:-vazio})"
}

# ANTES: gateway ligado, rota /32 no netns do alvo, trafego pelo hub com span.
ROUTE_ENABLE=1 dc up -d >/dev/null 2>&1 || true
if wait_ready; then
  pass "ANTES gateway pronto"
else
  fail "ANTES gateway nao ficou pronto"
fi
[ "$(route_present alvo "$VIP")" -ge 1 ] && pass "ANTES rota /32 presente no alvo" || fail "ANTES rota /32 ausente no alvo"
[ "$(count "$(logs hub)" 'READY hub proxy')" -ge 1 ] && pass "ANTES proxy do hub ativo" || fail "ANTES proxy do hub inativo"
case "$(docker inspect -f '{{json .HostConfig.CapAdd}}' gateway-hub 2>/dev/null)" in
  *NET_ADMIN*) pass "ANTES hub com NET_ADMIN";;
  *) fail "ANTES hub sem NET_ADMIN";;
esac
[ "$(count "$(dc exec -T hub nft list chain ip hub_gateway prerouting 2>/dev/null || true)" 'tproxy')" -ge 1 ] && pass "ANTES regra nft tproxy presente" || fail "ANTES regra nft tproxy ausente"

BEFORE_OUT="$(request "http://${VIP}:8080/echo")"
printf '%s\n' "$BEFORE_OUT"
[ "$(field "$BEFORE_OUT" STATUS)" = "200" ] && pass "ANTES request via gateway respondeu 200" || fail "ANTES request via gateway falhou"
[ "$(count "$(logs hub)" "original_dst=${VIP}:8080")" -ge 1 ] && pass "ANTES hub registrou original_dst" || fail "ANTES hub sem original_dst"
[ "$(span_count)" -ge 1 ] && pass "ANTES span local gerado" || fail "ANTES nenhum span local"

# Preparar backup timestampado e estado "pos-rollout" no stack de teste.
TS="$(date +%Y%m%d%H%M%S)"
cp "$COMPOSE_FILE" "$STACK/docker-compose.hub.yml"
printf 'ROLLOUT_STATE=after\n' > "$STACK/.env"
cat > "$STACK/pre-gateway.yml" <<EOF
# PRE-GATEWAY BACKUP — estado restaurado pelo rollback de teste.
services:
  hub:
    image: python:3.12-alpine
    container_name: gateway-hub
    cap_add:
      - NET_ADMIN
    command:
      - sh
      - -c
      - "apk add --no-cache nftables iproute2 >/dev/null 2>&1 && exec python3 -c 'import time; time.sleep(100000)'"
    volumes:
      - $ROOT/gateway:/gateway:ro
    networks:
      gateway-net:
        ipv4_address: ${HUB_IP}
    restart: "no"
  alvo:
    image: python:3.12-alpine
    container_name: gateway-alvo
    command: ["python3", "-u", "/gateway/target.py"]
    environment:
      TARGET_PORT: "8080"
      TARGET_MARKER: "gateway-alvo-v1"
    volumes:
      - $ROOT/gateway:/gateway:ro
    networks:
      gateway-net:
        ipv4_address: ${ALVO_IP}
    restart: "no"
  cliente:
    image: python:3.12-alpine
    container_name: gateway-cliente
    cap_add: [NET_ADMIN]
    network_mode: service:alvo
    command: ["python3", "-c", "import time; time.sleep(100000)"]
    restart: "no"
  route-init:
    image: python:3.12-alpine
    container_name: gateway-route-init
    network_mode: service:alvo
    cap_add:
      - NET_ADMIN
    command: ["sh", "-c", "sleep 100000"]
    restart: "no"
networks:
  gateway-net:
    name: gateway-net
    driver: bridge
    ipam:
      config:
        - subnet: ${GATEWAY_SUBNET}
          gateway: ${GATEWAY_GATEWAY}
EOF
printf 'ROLLOUT_STATE=before\n' > "$STACK/pre-gateway.env"
cp "$STACK/pre-gateway.yml" "$STACK/docker-compose.hub.yml.rollback-${TS}.bak"
cp "$STACK/pre-gateway.env" "$STACK/.env.rollback-${TS}.bak"
[ -f "$STACK/docker-compose.hub.yml.rollback-${TS}.bak" ] && pass "backup compose com timestamp criado" || fail "backup compose ausente"
[ -f "$STACK/.env.rollback-${TS}.bak" ] && pass "backup .env com timestamp criado" || fail "backup .env ausente"

# DURANTE: rollback restaurando backups, removendo gateway e recriando alvos.
ROLLBACK_STACK_DIR="$STACK" ROLLBACK_PROJECT="$PROJECT" \
ROLLBACK_NETWORK="$NETWORK" \
ROLLBACK_VIP="$VIP" ROLLBACK_HUB_IP="$HUB_IP" \
ROLLBACK_HEALTH_SERVICE="alvo" ROLLBACK_HEALTH_PATH="/echo" ROLLBACK_HEALTH_PORT="8080" \
ROLLBACK_DIRECT_URL="http://${ALVO_IP}:8080/echo" ROLLBACK_SIDECARS="route-init" \
  bash "$ROOT/gateway/rollback.sh" > "$WORK/rollback.log" 2>&1
RB_RC=$?
printf '%s\n' "$(cat "$WORK/rollback.log")"
[ "$RB_RC" -eq 0 ] && pass "rollback EXIT=0" || fail "rollback EXIT=${RB_RC}"
[ "$(count "$(cat "$WORK/rollback.log")" 'ROLLBACK_OK')" -ge 1 ] && pass "rollback emitiu ROLLBACK_OK" || fail "rollback sem ROLLBACK_OK"
assert_derived "$WORK/rollback.log" "servicos derivados do compose"
[ "$(count "$(cat "$STACK/docker-compose.hub.yml")" 'NET_ADMIN')" -eq 0 ] && pass "flow-style NET_ADMIN removido" || fail "flow-style NET_ADMIN sobreviveu"
[ "$(count "$(cat "$WORK/rollback.log")" 'ROLLBACK_FAIL')" -eq 0 ] && pass "rollback sem ROLLBACK_FAIL" || fail "rollback com ROLLBACK_FAIL"
[ "$(count "$(cat "$WORK/rollback.log")" "restored docker-compose.hub.yml.rollback-${TS}.bak")" -eq 1 ] && pass "compose restaurado do backup" || fail "compose nao restaurado"
[ "$(count "$(cat "$STACK/.env")" 'ROLLOUT_STATE=before')" -eq 1 ] && pass ".env restaurado do backup" || fail ".env nao restaurado"
[ "$(count "$(cat "$STACK/docker-compose.hub.yml")" '# PRE-GATEWAY BACKUP')" -eq 1 ] && pass "conteudo do backup aplicado" || fail "backup nao aplicado"
[ "$(count "$(cat "$STACK/docker-compose.hub.yml")" 'NET_ADMIN')" -eq 0 ] && pass "NET_ADMIN removido do compose" || fail "NET_ADMIN restante no compose"
[ "$(count "$(docker compose -p "$PROJECT" -f "$STACK/docker-compose.hub.yml" config --services 2>/dev/null)" 'route-init')" -eq 0 ] && pass "sidecar removido do compose" || fail "sidecar restante no compose"

# DEPOIS: recreate removeu netns/rotas; trafego direto sem gateway.
if wait_running; then
  pass "DEPOIS hub e alvo rodando com health ok"
else
  fail "DEPOIS hub/alvo nao ficou pronto apos rollback"
fi
case "$(docker inspect -f '{{json .HostConfig.CapAdd}}' gateway-hub 2>/dev/null)" in
  *NET_ADMIN*) fail "DEPOIS hub ainda com NET_ADMIN";;
  *) pass "DEPOIS hub sem NET_ADMIN";;
esac
[ "$(count "$(dc exec -T hub nft list table ip hub_gateway 2>/dev/null || true)" 'hub_gateway')" -eq 0 ] && pass "DEPOIS tabela nft ausente" || fail "DEPOIS tabela nft presente"
[ "$(route_present alvo "$VIP")" -eq 0 ] && pass "DEPOIS rota /32 removida do alvo" || fail "DEPOIS rota /32 restante"
[ "$(docker ps -a --filter 'label=com.docker.compose.project=gateway-hub-test' --filter 'label=com.docker.compose.service=route-init' --format '{{.Names}}' | wc -l)" -eq 0 ] && pass "DEPOIS sidecar orfao removido" || fail "DEPOIS sidecar orfao presente"

HUB_LOG_BEFORE="$(logs hub)"
SPANS_BEFORE="$(span_count)"
AFTER_OUT="$(request "http://${ALVO_IP}:8080/echo")"
printf '%s\n' "$AFTER_OUT"
[ "$(field "$AFTER_OUT" STATUS)" = "200" ] && pass "DEPOIS caminho direto respondeu 200" || fail "DEPOIS caminho direto falhou"
[ "$(count "$(field "$AFTER_OUT" BODY)" "\"body_sha256\":\"$(field "$AFTER_OUT" EXPECT_SHA)\"")" -eq 1 ] && pass "DEPOIS payload intacto" || fail "DEPOIS payload alterado"
HUB_LOG_AFTER="$(logs hub)"
[ "$(count "$HUB_LOG_AFTER" 'original_dst=')" -eq "$(count "$HUB_LOG_BEFORE" 'original_dst=')" ] && pass "DEPOIS hub nao viu o request direto" || fail "DEPOIS hub interceptou request direto"
[ "$(span_count)" -eq "$SPANS_BEFORE" ] && pass "DEPOIS nenhum span novo apos rollback" || fail "DEPOIS span novo gerado apos rollback"
ALL_LOGS_AFTER="$(docker compose -p "$PROJECT" -f "$COMPOSE_FILE" logs --no-color 2>&1)"
[ "$(count "$ALL_LOGS_AFTER" "$TOKEN")" -eq 0 ] && pass "DEPOIS token ausente em log (todos os servicos)" || fail "DEPOIS token em log"
[ "$(count "$ALL_LOGS_AFTER" "$PAYLOAD")" -eq 0 ] && pass "DEPOIS payload ausente em log (todos os servicos)" || fail "DEPOIS payload em log"

PROD_AFTER="$(prod_names)"
if [ "$PROD_BEFORE" = "$PROD_AFTER" ]; then
  pass "nenhum container de producao tocado"
else
  fail "conjunto de containers de producao mudou"
  printf 'DIFF before=[%s] after=[%s]\n' "$PROD_BEFORE" "$PROD_AFTER"
fi
if docker network ls --format '{{.Name}}' | grep -q 'gateway-rollback-probe'; then
  fail "probe de subnet deixou residuo"
else
  pass "nenhum probe de subnet deixou residuo"
fi

# FAIL_CLOSED A: backup de compose ausente — aborta sem tocar no stack.
BACKUP_C="$(ls -1 "$STACK"/docker-compose.hub.yml.rollback-*.bak 2>/dev/null | tail -1)"
[ -n "$BACKUP_C" ] || fail "backup de teste nao localizado"
mv "$BACKUP_C" "${BACKUP_C}.hidden"
printf '# LIVE_UNCHANGED\n' > "$STACK/docker-compose.hub.yml"
ROLLBACK_STACK_DIR="$STACK" ROLLBACK_PROJECT="$PROJECT" ROLLBACK_NETWORK="$NETWORK" \
ROLLBACK_VIP="$VIP" ROLLBACK_HUB_IP="$HUB_IP" ROLLBACK_HEALTH_SERVICE="alvo" \
ROLLBACK_HEALTH_PATH="/echo" ROLLBACK_HEALTH_PORT="8080" \
ROLLBACK_DIRECT_URL="http://${ALVO_IP}:8080/echo" ROLLBACK_SIDECARS="route-init" \
  bash "$ROOT/gateway/rollback.sh" > "$WORK/neg-missing.log" 2>&1
NEG_RC=$?
[ "$NEG_RC" -ne 0 ] && pass "FAIL_CLOSED backup ausente EXIT=${NEG_RC}" || fail "backup ausente nao abortou"
[ "$(count "$(cat "$WORK/neg-missing.log")" 'ROLLBACK_FAIL backup ausente')" -ge 1 ] && pass "FAIL_CLOSED backup ausente com ROLLBACK_FAIL" || fail "sem ROLLBACK_FAIL no backup ausente"
[ "$(count "$(cat "$WORK/neg-missing.log")" 'ROLLBACK_OK')" -eq 0 ] && pass "FAIL_CLOSED backup ausente sem ROLLBACK_OK" || fail "ROLLBACK_OK com backup ausente"
[ "$(count "$(cat "$STACK/docker-compose.hub.yml")" 'LIVE_UNCHANGED')" -eq 1 ] && pass "FAIL_CLOSED backup ausente nao alterou compose" || fail "compose alterado sem backup"
mv "${BACKUP_C}.hidden" "$BACKUP_C"

# FAIL_CLOSED B: backup ilegivel — cp falha e aborta antes do recreate.
cp "$STACK/pre-gateway.yml" "$BACKUP_C"
chmod 000 "$BACKUP_C"
printf '# LIVE_UNCHANGED\n' > "$STACK/docker-compose.hub.yml"
ROLLBACK_STACK_DIR="$STACK" ROLLBACK_PROJECT="$PROJECT" ROLLBACK_NETWORK="$NETWORK" \
ROLLBACK_VIP="$VIP" ROLLBACK_HUB_IP="$HUB_IP" ROLLBACK_HEALTH_SERVICE="alvo" \
ROLLBACK_HEALTH_PATH="/echo" ROLLBACK_HEALTH_PORT="8080" \
ROLLBACK_DIRECT_URL="http://${ALVO_IP}:8080/echo" ROLLBACK_SIDECARS="route-init" \
  bash "$ROOT/gateway/rollback.sh" > "$WORK/neg-unreadable.log" 2>&1
NEG_RC=$?
chmod 600 "$BACKUP_C"
[ "$NEG_RC" -ne 0 ] && pass "FAIL_CLOSED backup ilegivel EXIT=${NEG_RC}" || fail "backup ilegivel nao abortou"
[ "$(count "$(cat "$WORK/neg-unreadable.log")" 'ROLLBACK_FAIL restore falhou')" -ge 1 ] && pass "FAIL_CLOSED backup ilegivel com ROLLBACK_FAIL" || fail "sem ROLLBACK_FAIL no backup ilegivel"
[ "$(count "$(cat "$WORK/neg-unreadable.log")" 'ROLLBACK_OK')" -eq 0 ] && pass "FAIL_CLOSED backup ilegivel sem ROLLBACK_OK" || fail "ROLLBACK_OK com backup ilegivel"
[ "$(count "$(cat "$STACK/docker-compose.hub.yml")" 'LIVE_UNCHANGED')" -eq 1 ] && pass "FAIL_CLOSED backup ilegivel nao alterou compose" || fail "compose alterado com backup ilegivel"

# FAIL_CLOSED C: lista externa omitindo o alvo nao pode burlar o rollback.
ROUTE_ENABLE=1 dc up -d --force-recreate >/dev/null 2>&1 || true
wait_ready || fail "reinsercao do gateway para teste de omissao falhou"
[ "$(route_present alvo "$VIP")" -ge 1 ] && pass "rota /32 reinserida no alvo" || fail "rota /32 nao reinserida"
cp "$STACK/pre-gateway.yml" "$BACKUP_C"
cp "$COMPOSE_FILE" "$STACK/docker-compose.hub.yml"
printf 'ROLLOUT_STATE=after\n' > "$STACK/.env"
ROLLBACK_STACK_DIR="$STACK" ROLLBACK_PROJECT="$PROJECT" ROLLBACK_NETWORK="$NETWORK" \
ROLLBACK_VIP="$VIP" ROLLBACK_HUB_IP="$HUB_IP" ROLLBACK_HEALTH_SERVICE="alvo" \
ROLLBACK_HEALTH_PATH="/echo" ROLLBACK_HEALTH_PORT="8080" \
ROLLBACK_DIRECT_URL="http://${ALVO_IP}:8080/echo" ROLLBACK_SIDECARS="route-init" \
ROLLBACK_SERVICES="hub" \
  bash "$ROOT/gateway/rollback.sh" > "$WORK/neg-omitted.log" 2>&1
NEG_RC=$?
[ "$NEG_RC" -eq 0 ] && pass "rollback com alvo omitido na lista externa EXIT=0" || fail "rollback com omissao falhou EXIT=${NEG_RC}"
assert_derived "$WORK/neg-omitted.log" "lista externa ignorada; servicos derivados"
[ "$(route_present alvo "$VIP")" -eq 0 ] && pass "alvo omitido nao manteve rota /32" || fail "alvo omitido manteve rota /32"

printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
