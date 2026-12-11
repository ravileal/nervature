#!/usr/bin/env bash
# Task 2/4 do plano complete-tracing: PEER_ROUTES no route-init e proof multi-salto.
#
# Nesta fase (Task 2) o arquivo cobre so os asserts de rota, com um stub de `ip`
# no PATH: duas rotas /32 via hub, rota propria (legado) preservada e entrada
# malformada recusada ANTES de qualquer chamada de `ip`.
# A Task 4 adiciona o cenario multi-salto (lane Docker gw-c-*).
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROUTE_INIT="$ROOT/gateway/route-init.sh"
PASS=0
FAIL=0
TMP="$(mktemp -d "${TMPDIR:-/tmp}/gw-capture-route.XXXXXX")"
cleanup() { rm -rf "$TMP"; }
trap cleanup EXIT

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
finish() { printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"; [ "$FAIL" -eq 0 ]; }

[ -f "$ROUTE_INIT" ] || { fail "route-init.sh ausente"; finish; exit 1; }

# Stub de `ip`: registra cada argv e responde conforme STUB_IP_RC.
mkdir -p "$TMP/bin"
cat > "$TMP/bin/ip" <<'SH'
#!/bin/sh
printf '%s\n' "$*" >> "$STUB_IP_LOG"
exit "${STUB_IP_RC:-0}"
SH
chmod +x "$TMP/bin/ip"
export STUB_IP_LOG="$TMP/ip.log"

run_route_init() { # <routes> <peer_routes>
  : > "$TMP/ip.log"
  PATH="$TMP/bin:/usr/bin:/bin" ROUTE_ENABLE=1 \
    ROUTES="$1" PEER_ROUTES="$2" HUB_IP=172.23.0.2 \
    sh "$ROUTE_INIT" >"$TMP/out" 2>"$TMP/err"
}

# --- 1. Rotas de peer + rota propria. ---------------------------------------
if run_route_init "10.99.0.103=172.23.0.2" "172.23.0.9=172.23.0.2 172.23.0.6=172.23.0.2"; then
  pass "route-init PEER_ROUTES EXIT=0"
else
  fail "route-init PEER_ROUTES EXIT!=0 (out=$(tr '\n' ' ' <"$TMP/out"))"
fi
[ "$(grep -c '^route replace' "$TMP/ip.log")" -eq 3 ] &&
  pass "3 rotas aplicadas (2 peers + propria)" ||
  fail "rotas aplicadas=$(grep -c '^route replace' "$TMP/ip.log") (esperado 3)"
grep -q '^route replace 172.23.0.9/32 via 172.23.0.2 dev eth0$' "$TMP/ip.log" &&
  pass "peer 172.23.0.9 roteado via hub" || fail "peer 172.23.0.9 ausente"
grep -q '^route replace 172.23.0.6/32 via 172.23.0.2 dev eth0$' "$TMP/ip.log" &&
  pass "peer 172.23.0.6 roteado via hub" || fail "peer 172.23.0.6 ausente"
grep -q '^route replace 10.99.0.103/32 via 172.23.0.2 dev eth0$' "$TMP/ip.log" &&
  pass "rota propria (ROUTES) preservada" || fail "rota propria ausente"
grep -q 'ROUTE add 172.23.0.9/32 via 172.23.0.2' "$TMP/out" &&
  pass "log de peer emitido" || fail "log de peer ausente"
grep -q 'ROUTE add 10.99.0.103/32 via 172.23.0.2' "$TMP/out" &&
  pass "log da rota propria emitido" || fail "log da rota propria ausente"

# --- 2. Entrada de peer malformada: recusa antes de qualquer ip. ------------
if run_route_init "10.99.0.103=172.23.0.2" "999.0.0.1=172.23.0.2"; then
  fail "peer com IPv4 invalido foi aceito"
else
  pass "peer com IPv4 invalido EXIT!=0"
fi
grep -q 'ROUTE reject' "$TMP/out" &&
  pass "peer invalido emite ROUTE reject" || fail "peer invalido sem ROUTE reject"
[ ! -s "$TMP/ip.log" ] &&
  pass "peer invalido nao chamou ip" || fail "peer invalido chamou ip ($(tr '\n' ';' <"$TMP/ip.log"))"

# --- 3. Peer sem '=' tambem recusa antes do ip. -----------------------------
if run_route_init "10.99.0.103=172.23.0.2" "172.23.0.9"; then
  fail "peer sem '=' foi aceito"
else
  pass "peer sem '=' EXIT!=0"
fi
grep -q 'ROUTE reject' "$TMP/out" &&
  pass "peer sem '=' emite ROUTE reject" || fail "peer sem '=' sem ROUTE reject"
[ ! -s "$TMP/ip.log" ] &&
  pass "peer sem '=' nao chamou ip" || fail "peer sem '=' chamou ip"

# --- 4. Re-run idempotente (replace, sem falhar em rota existente). ---------
if run_route_init "10.99.0.103=172.23.0.2" "172.23.0.9=172.23.0.2"; then
  pass "segundo run EXIT=0 (idempotente)"
else
  fail "segundo run EXIT!=0"
fi
[ "$(grep -c '^route replace' "$TMP/ip.log")" -eq 2 ] &&
  pass "segundo run reaplica as mesmas rotas" || fail "segundo run nao reaplicou"

finish
