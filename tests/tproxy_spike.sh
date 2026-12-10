#!/usr/bin/env bash
# RED/GREEN funcional do spike TPROXY isolado.
# Sem regra nft: o cliente nao chega ao alvo pelo IP virtual e o proxy nao registra original_dst.
# Com regra nft: o alvo responde com o payload intacto e o proxy registra o destino original.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT/spike/docker-compose.yml"
PROJECT="spike-tproxy"
NETWORK="spike-tproxy-net"
VIP="172.30.7.100"
PASS=0
FAIL=0

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
count() { printf '%s' "$1" | grep -c "$2" || true; }

dc() { docker compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"; }

cleanup() {
  dc down -v --remove-orphans >/dev/null 2>&1 || true
  docker network rm "$NETWORK" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cleanup

wait_ready() {
  local i
  for i in $(seq 1 90); do
    if dc logs spike-proxy 2>/dev/null | grep -q 'READY proxy' &&
       dc logs spike-target 2>/dev/null | grep -q 'READY target'; then
      return 0
    fi
    sleep 1
  done
  return 1
}

request() {
  dc exec -T spike-client python3 -c '
import hashlib, sys, urllib.request
payload = b"spike-payload-intact"
req = urllib.request.Request(sys.argv[1], data=payload, method="POST",
                             headers={"Content-Type": "text/plain"})
try:
    with urllib.request.urlopen(req, timeout=4) as r:
        print("STATUS=" + str(r.status))
        print("BODY=" + r.read().decode("utf-8", "replace"))
        print("EXPECT_SHA=" + hashlib.sha256(payload).hexdigest())
except Exception as exc:
    print("STATUS=ERR")
    print("ERR=" + type(exc).__name__ + ":" + str(exc)[:120])
' "http://${VIP}:8080/echo" 2>&1
}

# ANTES: regra ausente — a interceptacao nao acontece.
TPROXY_ENABLE=0 dc up -d >/dev/null 2>&1 || true
if wait_ready; then
  pass "ANTES ambiente pronto (sem regra)"
else
  fail "ANTES ambiente nao ficou pronto (sem regra)"
fi

RED_OUT="$(request)"
printf '%s\n' "$RED_OUT"
RED_STATUS="$(printf '%s\n' "$RED_OUT" | sed -n 's/^STATUS=//p' | head -1)"
[ "$RED_STATUS" = "ERR" ] && pass "RED cliente bloqueado sem regra (${RED_STATUS})" || fail "RED cliente inesperadamente conectou (${RED_STATUS})"

PROXY_LOG_RED="$(dc logs spike-proxy 2>&1)"
TARGET_LOG_RED="$(dc logs spike-target 2>&1)"
[ "$(count "$PROXY_LOG_RED" 'original_dst=')" -eq 0 ] && pass "RED proxy sem original_dst" || fail "RED proxy registrou original_dst sem regra"
[ "$(count "$TARGET_LOG_RED" 'request method=')" -eq 0 ] && pass "RED alvo sem payload" || fail "RED alvo recebeu payload sem regra"

# DEPOIS: regra aplicada — interceptacao transparente com destino original preservado.
dc down -v --remove-orphans >/dev/null 2>&1 || true
TPROXY_ENABLE=1 dc up -d >/dev/null 2>&1 || true
if wait_ready; then
  pass "DEPOIS ambiente pronto (com regra)"
else
  fail "DEPOIS ambiente nao ficou pronto (com regra)"
fi

GREEN_OUT="$(request)"
printf '%s\n' "$GREEN_OUT"
GREEN_STATUS="$(printf '%s\n' "$GREEN_OUT" | sed -n 's/^STATUS=//p' | head -1)"
GREEN_BODY="$(printf '%s\n' "$GREEN_OUT" | sed -n 's/^BODY=//p' | head -1)"
EXPECT_SHA="$(printf '%s\n' "$GREEN_OUT" | sed -n 's/^EXPECT_SHA=//p' | head -1)"
[ "$GREEN_STATUS" = "200" ] && pass "GREEN alvo respondeu 200" || fail "GREEN status inesperado (${GREEN_STATUS})"
[ "$(printf '%s' "$GREEN_BODY" | grep -c '"marker":"spike-target-v1"')" -eq 1 ] && pass "GREEN marker do alvo intacto" || fail "GREEN marker do alvo ausente"
[ "$(printf '%s' "$GREEN_BODY" | grep -c "\"body_sha256\":\"${EXPECT_SHA}\"")" -eq 1 ] && pass "GREEN payload intacto no alvo" || fail "GREEN payload alterado no alvo"

PROXY_LOG_GREEN="$(dc logs spike-proxy 2>&1)"
TARGET_LOG_GREEN="$(dc logs spike-target 2>&1)"
[ "$(count "$PROXY_LOG_GREEN" "original_dst=${VIP}:8080")" -ge 1 ] && pass "GREEN proxy registrou destino original" || fail "GREEN proxy nao registrou original_dst"
[ "$(count "$PROXY_LOG_GREEN" "backend=${VIP}:8080")" -ge 1 ] && pass "GREEN relay usou o destino descoberto" || fail "GREEN relay ignorou o destino descoberto"
[ "$(count "$PROXY_LOG_GREEN" 'deliberately-wrong-host')" -eq 0 ] && pass "GREEN backend fixo errado nao foi usado" || fail "GREEN relay usou o backend fixo errado"
[ "$(count "$PROXY_LOG_GREEN" 'via=fallback')" -eq 0 ] && pass "GREEN fallback nao foi acionado" || fail "GREEN fallback foi acionado sem necessidade"
[ "$(count "$PROXY_LOG_GREEN" 'spike-payload-intact')" -eq 0 ] && pass "GREEN proxy nao loga payload" || fail "GREEN proxy logou payload"
[ "$(count "$TARGET_LOG_GREEN" 'request method=POST')" -ge 1 ] && pass "GREEN alvo recebeu POST" || fail "GREEN alvo nao recebeu POST"

dc down -v --remove-orphans >/dev/null 2>&1 || true
docker network rm "$NETWORK" >/dev/null 2>&1 || true
if docker network inspect "$NETWORK" >/dev/null 2>&1; then
  fail "cleanup removeu a rede isolada"
else
  pass "cleanup removeu a rede isolada"
fi

printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
