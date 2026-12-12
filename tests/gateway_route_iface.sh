#!/usr/bin/env bash
# R5: route-init deriva o dev do next-hop (alvo com duas redes, media em eth1).
# Espelha o nginx vivo: ingress primeiro (eth0), media depois (eth1). O script
# antigo hardcodava eth0 e falhava com "Nexthop invalid gateway".
#
# Uso: bash tests/gateway_route_iface.sh
# RED: ROUTE_INIT=<copia do script antigo> bash tests/gateway_route_iface.sh
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROUTE_INIT="${ROUTE_INIT:-$ROOT/gateway/route-init.sh}"
PROBE_IMAGE="python:3.12-alpine"
PASS=0
FAIL=0
TMP="$(mktemp -d /tmp/opencode/route-iface.XXXXXX)"
TARGET="${LANE_PREFIX:-gw-iface-}target"
NET_A="${LANE_PREFIX:-gw-iface-}ingress"
NET_B="${LANE_PREFIX:-gw-iface-}media"

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }

cleanup() {
  docker rm -f "$TARGET" >/dev/null 2>&1 || true
  docker network rm "$NET_A" "$NET_B" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

[ -f "$ROUTE_INIT" ] || { fail "route-init ausente: $ROUTE_INIT"; echo "RESULT PASS=0 FAIL=1"; exit 1; }

# Subnets livres (evita 172.23/27/31.. etc. das outras lanes).
A=""; B=""
for pair in "172.44 172.45" "172.46 172.47" "172.48 172.49"; do
  set -- $pair
  p1="${LANE_PREFIX:-gw-iface-}probe-a-$$"; p2="${LANE_PREFIX:-gw-iface-}probe-b-$$"
  if docker network create --driver bridge --subnet "$1.0.0/16" --gateway "$1.0.1" "$p1" >/dev/null 2>&1; then
    docker network rm "$p1" >/dev/null 2>&1 || true
    if docker network create --driver bridge --subnet "$2.0.0/16" --gateway "$2.0.1" "$p2" >/dev/null 2>&1; then
      docker network rm "$p2" >/dev/null 2>&1 || true
      A="$1"; B="$2"; break
    fi
  fi
done
[ -n "$A" ] && [ -n "$B" ] || { fail "sem subnets livres"; echo "RESULT PASS=0 FAIL=1"; exit 1; }

docker network create --driver bridge --subnet "$A.0.0/16" --gateway "$A.0.1" "$NET_A" >/dev/null 2>&1 || { fail "net ingress"; echo "RESULT PASS=0 FAIL=1"; exit 1; }
docker network create --driver bridge --subnet "$B.0.0/16" --gateway "$B.0.1" "$NET_B" >/dev/null 2>&1 || { fail "net media"; echo "RESULT PASS=0 FAIL=1"; exit 1; }
docker run -d --name "$TARGET" --network "$NET_A" --entrypoint python3 "$PROBE_IMAGE" -c 'import time; time.sleep(100000)' >/dev/null 2>&1 || { fail "target"; echo "RESULT PASS=0 FAIL=1"; exit 1; }
docker network connect "$NET_B" "$TARGET" >/dev/null 2>&1 || { fail "connect media"; echo "RESULT PASS=0 FAIL=1"; exit 1; }

# Confirma a forma do alvo: media precisa estar em eth1.
ip_br="$(docker exec "$TARGET" sh -c 'cat /proc/net/dev' 2>/dev/null | awk -F: '/eth[01]/{gsub(/ /,"",$1); print $1}' | tr '\n' ' ')"
case "$ip_br" in
  *eth0*eth1*) pass "alvo com eth0 (ingress) e eth1 (media)" ;;
  *) fail "alvo sem duas interfaces: [$ip_br]" ;;
esac

run_route_init() { # <hub> <routes> <peer_routes>
  docker run --rm --network "container:$TARGET" --cap-add NET_ADMIN \
    -v "$(dirname "$ROUTE_INIT"):/gw:ro" --entrypoint sh "$PROBE_IMAGE" -c \
    "apk add --no-cache iproute2 >/dev/null 2>&1; ROUTE_ENABLE=1 HUB_IP=\"$1\" ROUTES=\"$2\" PEER_ROUTES=\"$3\" sh /gw/$(basename "$ROUTE_INIT")" 2>&1
}

out="$(run_route_init "$B.0.1" "10.99.0.190=$B.0.1" "10.99.0.191=$B.0.1")"; rc=$?
printf '%s\n' "$out" | tail -6
[ "$rc" -eq 0 ] && pass "route-init exit=0 com media em eth1" || fail "route-init rc=$rc"
printf '%s' "$out" | grep -q "ROUTE add 10.99.0.190/32 via $B.0.1 dev eth1" &&
  pass "ROUTES aplicada por eth1" || fail "ROUTES nao usou eth1"
printf '%s' "$out" | grep -q "ROUTE add 10.99.0.191/32 via $B.0.1 dev eth1" &&
  pass "PEER_ROUTES aplicada por eth1" || fail "PEER_ROUTES nao usou eth1"
route_show() { # <cidr...>
  docker run --rm --network "container:$TARGET" --entrypoint sh "$PROBE_IMAGE" -c \
    "apk add --no-cache iproute2 >/dev/null 2>&1; ip route show $*" 2>/dev/null
}
route_show "10.99.0.190/32" | grep -q "via $B.0.1 dev eth1" &&
  pass "rota 10.99.0.190 via eth1 presente no netns" || fail "rota .190 ausente/errada"
route_show "10.99.0.191/32" | grep -q "via $B.0.1 dev eth1" &&
  pass "rota 10.99.0.191 via eth1 presente no netns" || fail "rota .191 ausente/errada"

# Negativo: hub sem rota on-link -> iface-unresolved e nenhuma rota aplicada.
out2="$(run_route_init "198.51.100.1" "10.99.0.192=198.51.100.1" "10.99.0.193=198.51.100.1")"; rc2=$?
printf '%s\n' "$out2" | tail -4
[ "$rc2" -ne 0 ] && pass "hub off-link falha fechado" || fail "hub off-link aceito"
printf '%s' "$out2" | grep -q 'ROUTE reject reason=iface-unresolved' &&
  pass "hub off-link emite iface-unresolved" || fail "sem iface-unresolved"
if route_show "10.99.0.192/32 10.99.0.193/32" | grep -q '10.99.0.19[23]'; then
  fail "rota parcial instalada no negativo"
else
  pass "negativo sem rota parcial"
fi

echo "RESULT PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ]
