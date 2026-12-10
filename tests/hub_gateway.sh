#!/usr/bin/env bash
# RED/GREEN da topologia de teste do hub gateway. Nada de producao e tocado.
# ANTES: sem rota /32, o cliente fala direto com o alvo e o hub nao ve o request.
# DEPOIS: com rota /32 via hub, o hub intercepta, registra original_dst, o payload
# chega intacto e o span local tem o mesmo trace_id do cliente.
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
TRACE_ID="a1b2c3d4e5f60718293a4b5c6d7e8f90"
TOKEN="gateway-local-token"
PAYLOAD="gateway-payload-intact"
PASS=0
FAIL=0

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
count() { printf '%s' "$1" | grep -c "$2" || true; }

dc() { docker compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"; }
logs() { dc logs "$1" 2>&1; }
all_logs() { dc logs --no-color 2>&1; }

cleanup() {
  dc down -v --remove-orphans >/dev/null 2>&1 || true
  docker network rm "$NETWORK" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Apenas nomes de producao conhecidos: containers efemeros de teste nao entram.
prod_names() {
  # -a: restart de container de producao nao e mudanca de conjunto.
  # ID junto: recreate com o mesmo nome tambem e mudanca de conjunto.
  docker ps -a --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^(anime2-|anime-sandbox-|hub$|player$|transmission$|translator$|plex$|jellyfin$|nginx$|warp$|maskbot$|couple-finance-|dt-ab-|torrent-play-|internal-mirror$|mdns$)/ {print $1, $2}' | sort
}

if [ ! -f "$COMPOSE_FILE" ]; then
  fail "RED compose ausente: $COMPOSE_FILE"
  printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
  exit 1
fi

cleanup

# O subnet do spec e o padrao. Se uma rede ativa ja o ocupa, usar outro /16
# livre sem tocar na rede alheia: apenas os nomes/valores mudam no nosso Compose.
probe="gateway-subnet-probe-$$"
if docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe" >/dev/null 2>&1; then
  docker network rm "$probe" >/dev/null 2>&1 || true
  pass "subnet ${GATEWAY_SUBNET} disponivel"
else
  GATEWAY_SUBNET="172.29.0.0/16"
  GATEWAY_GATEWAY="172.29.0.1"
  HUB_IP="172.29.0.2"
  ALVO_IP="172.29.0.4"
  VIP="10.99.0.100"
  printf 'INFO subnet do spec ocupada por rede ativa; fallback %s\n' "$GATEWAY_SUBNET"
  probe2="gateway-subnet-probe2-$$"
  if ! docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe2" >/dev/null 2>&1; then
    fail "fallback ${GATEWAY_SUBNET} tambem ocupado"
    printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
    exit 1
  fi
  docker network rm "$probe2" >/dev/null 2>&1 || true
fi
export GATEWAY_SUBNET GATEWAY_GATEWAY HUB_IP ALVO_IP VIP

PROD_BEFORE="$(prod_names)"

wait_ready() {
  local i
  for i in $(seq 1 90); do
    if logs hub | grep -q 'READY hub proxy' &&
       logs hub | grep -q 'READY span ingest' &&
       logs alvo | grep -q 'READY target'; then
      return 0
    fi
    sleep 1
  done
  return 1
}

request() {
  dc exec -T cliente python3 - "$1" "$TRACE_ID" "$PAYLOAD" <<'PY'
import hashlib, sys, urllib.request
url, trace, payload = sys.argv[1], sys.argv[2], sys.argv[3].encode("utf-8")
req = urllib.request.Request(
    url, data=payload, method="POST",
    headers={"Content-Type": "text/plain",
             "traceparent": "00-%s-1111111111111111-01" % trace},
)
try:
    with urllib.request.urlopen(req, timeout=5) as resp:
        print("STATUS=" + str(resp.status))
        print("BODY=" + resp.read().decode("utf-8", "replace"))
        print("EXPECT_SHA=" + hashlib.sha256(payload).hexdigest())
        print("TRACE_ID=" + trace)
except Exception as exc:
    print("STATUS=ERR")
    print("ERR=" + type(exc).__name__ + ":" + str(exc)[:120])
PY
}

field() { printf '%s\n' "$1" | sed -n "s/^$2=//p" | head -1; }

# ANTES: rota ausente — entrega direta ao alvo, hub fora do caminho.
ROUTE_ENABLE=0 dc up -d >/dev/null 2>&1 || true
if wait_ready; then
  pass "ANTES ambiente pronto (sem rota /32)"
else
  fail "ANTES ambiente nao ficou pronto (sem rota /32)"
fi

RED_OUT="$(request "http://${ALVO_IP}:8080/echo")"
printf '%s\n' "$RED_OUT"
RED_STATUS="$(field "$RED_OUT" STATUS)"
[ "$RED_STATUS" = "200" ] && pass "ANTES cliente entregou direto ao alvo (${RED_STATUS})" || fail "ANTES entrega direta inesperada (${RED_STATUS})"

RED_HUB="$(logs hub)"
[ "$(count "$RED_HUB" 'original_dst=')" -eq 0 ] && pass "ANTES hub sem original_dst" || fail "ANTES hub registrou original_dst sem rota"
[ "$(count "$RED_HUB" 'span ingest trace_id=')" -eq 0 ] && pass "ANTES nenhum span gerado sem rota" || fail "ANTES span gerado sem rota"
[ "$(count "$(logs alvo)" 'request method=POST')" -ge 1 ] && pass "ANTES alvo recebeu POST direto do cliente" || fail "ANTES alvo nao recebeu POST direto"

# DEPOIS: rota /32 via hub — interceptacao transparente com destino original preservado.
dc down -v --remove-orphans >/dev/null 2>&1 || true
ROUTE_ENABLE=1 dc up -d >/dev/null 2>&1 || true
if wait_ready; then
  pass "DEPOIS ambiente pronto (com rota /32)"
else
  fail "DEPOIS ambiente nao ficou pronto (com rota /32)"
fi

[ "$(count "$(logs route-init)" "ROUTE add ${VIP}/32 via ${HUB_IP}")" -ge 1 ] && pass "DEPOIS rota /32 via hub injetada" || fail "DEPOIS sidecar nao injetou rota /32"

GREEN_OUT="$(request "http://${VIP}:8080/echo")"
printf '%s\n' "$GREEN_OUT"
GREEN_STATUS="$(field "$GREEN_OUT" STATUS)"
GREEN_BODY="$(field "$GREEN_OUT" BODY)"
EXPECT_SHA="$(field "$GREEN_OUT" EXPECT_SHA)"
[ "$GREEN_STATUS" = "200" ] && pass "DEPOIS alvo respondeu 200" || fail "DEPOIS status inesperado (${GREEN_STATUS})"
[ "$(count "$GREEN_BODY" '"marker":"gateway-alvo-v1"')" -eq 1 ] && pass "DEPOIS marker do alvo intacto" || fail "DEPOIS marker do alvo ausente"
[ "$(count "$GREEN_BODY" "\"body_sha256\":\"${EXPECT_SHA}\"")" -eq 1 ] && pass "DEPOIS payload intacto no alvo" || fail "DEPOIS payload alterado no alvo"

GREEN_HUB="$(logs hub)"
[ "$(count "$GREEN_HUB" "original_dst=${VIP}:8080")" -ge 1 ] && pass "DEPOIS hub registrou destino original" || fail "DEPOIS hub nao registrou original_dst"
[ "$(count "$GREEN_HUB" 'via=original_dst')" -ge 1 ] && pass "DEPOIS relay usou destino descoberto" || fail "DEPOIS relay ignorou o destino descoberto"
[ "$(count "$GREEN_HUB" 'via=fallback')" -eq 0 ] && pass "DEPOIS fallback nao foi acionado" || fail "DEPOIS fallback acionado sem necessidade"
[ "$(count "$(logs alvo)" 'request method=POST')" -ge 1 ] && pass "DEPOIS alvo recebeu POST via hub" || fail "DEPOIS alvo nao recebeu POST via hub"

NFT_CHAIN="$(dc exec -T hub nft list chain ip hub_gateway prerouting 2>/dev/null || true)"
NFT_PACKETS="$(printf '%s\n' "$NFT_CHAIN" | grep 'tproxy' | sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
NFT_DROPS="$(printf '%s\n' "$NFT_CHAIN" | grep 'drop' | sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
[ "${NFT_PACKETS:-0}" -ge 1 ] && pass "DEPOIS contador tproxy registrou ${NFT_PACKETS:-0} pacote(s)" || fail "DEPOIS contador tproxy sem trafego"
[ "${NFT_DROPS:-0}" -eq 0 ] && pass "DEPOIS nenhum pacote dropado por loop" || fail "DEPOIS regra de drop acionada (${NFT_DROPS})"

[ "$(count "$GREEN_HUB" "span ingest trace_id=${TRACE_ID}")" -ge 1 ] && pass "DEPOIS span local com trace_id do cliente" || fail "DEPOIS span sem trace_id do cliente"
ALL_LOGS="$(all_logs)"
[ "$(count "$ALL_LOGS" "$PAYLOAD")" -eq 0 ] && pass "DEPOIS nenhum payload em log (todos os servicos)" || fail "DEPOIS payload vazou em log"
[ "$(count "$ALL_LOGS" "$TOKEN")" -eq 0 ] && pass "DEPOIS nenhum token em log (todos os servicos)" || fail "DEPOIS token vazou em log"

dc down -v --remove-orphans >/dev/null 2>&1 || true
docker network rm "$NETWORK" >/dev/null 2>&1 || true
PROD_AFTER="$(prod_names)"
if [ "$PROD_BEFORE" = "$PROD_AFTER" ]; then
  pass "nenhum container de producao tocado"
else
  fail "conjunto de containers de producao mudou"
  printf 'DIFF before=[%s] after=[%s]\n' "$PROD_BEFORE" "$PROD_AFTER"
fi
if docker network inspect "$NETWORK" >/dev/null 2>&1; then
  fail "cleanup nao removeu a rede ${NETWORK}"
else
  pass "cleanup removeu a rede ${NETWORK}"
fi

printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
