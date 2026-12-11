#!/usr/bin/env bash
# Prova E2E do gateway TPROXY dentro do hub Rust (opcao B, Task 4).
#
# Lane isolada gw-b-*: hub Rust construido do Dockerfile da raiz, 2 alvos
# Python atras de um VIP com dois dports, cliente + route-init na mesma netns.
# ANTES/DURANTE/DEPOIS com assercao positiva e negativa:
#   - dport nao listado nao e interceptado;
#   - sem rota /32 o cliente nao alcanca o VIP;
#   - sem NET_ADMIN o hub nao aplica nft (e continua de pe);
#   - burst de 200 requests com threads de volta ao baseline +-2.
# Nada de producao: nenhum nome anime2, /opt/stacks, plex ou 8097.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT="gw-b-test"
NETWORK="gw-b-net"
HUB_IMAGE="${HUB_IMAGE:-nervature:gw-b-e2e}"
HUB_CONTEXT="${HUB_CONTEXT:-$ROOT}"
GATEWAY_SUBNET="${GATEWAY_SUBNET:-172.35.0.0/16}"
GATEWAY_GATEWAY="${GATEWAY_GATEWAY:-172.35.0.1}"
HUB_IP="${HUB_IP:-172.35.0.2}"
ALVO_A_IP="${ALVO_A_IP:-172.35.0.4}"
ALVO_B_IP="${ALVO_B_IP:-172.35.0.5}"
VIP="${VIP:-10.99.0.100}"
DPORT_A=8481
DPORT_B=9091
DPORT_FORA=7000
TOKEN="gw-b-e2e-token"
PAYLOAD_A="gw-b-e2e-payload-a-20261211"
PAYLOAD_B="gw-b-e2e-payload-b-20261211"
N_BURST=200
WORK="/tmp/opencode/gw-b-tproxy"
PASS=0
FAIL=0

mkdir -p "$WORK"
rm -rf "$WORK/data"
mkdir -p "$WORK/data"

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
count() { printf '%s' "$1" | grep -c -- "$2" || true; }
field() { printf '%s\n' "$1" | sed -n "s/^$2=//p" | head -1; }

dc() { docker compose -p "$PROJECT" -f "$WORK/docker-compose.yml" "$@"; }
dc_nocap() { docker compose -p "$PROJECT" -f "$WORK/docker-compose.nocap.yml" "$@"; }
strip_ansi() { sed -e 's/\x1b\[[0-9;]*m//g'; }
hub_logs() { dc logs --no-color hub 2>&1 | strip_ansi; }
wait_route_init_log() { # <padrao>: route-init termina depois do hub (apk add proprio)
  local i
  for i in $(seq 1 90); do
    dc logs --no-color route-init 2>&1 | strip_ansi | grep -q -- "$1" && return 0
    sleep 1
  done
  return 1
}

cleanup() {
  dc down -v --remove-orphans >/dev/null 2>&1 || true
  dc_nocap down -v --remove-orphans >/dev/null 2>&1 || true
  docker rm -f gw-b-hub gw-b-alvo-a gw-b-alvo-b gw-b-cliente gw-b-route-init >/dev/null 2>&1 || true
  docker network rm "$NETWORK" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# So nomes de producao conhecidos; containers efemeros de teste nao entram.
prod_names() {
  docker ps -a --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^(anime2-|anime-sandbox-|hub$|player$|transmission$|translator$|plex$|jellyfin$|nginx$|warp$|maskbot$|couple-finance-|dt-ab-|torrent-play-|internal-mirror$|mdns$)/ {print $1, $2}' | sort
}

# ---------------------------------------------------------------------------
# Fixtures: compose da lane gerado em $WORK, sem tocar no repo.
# ---------------------------------------------------------------------------
write_compose() { # <destino> <com_net_admin:0|1>
  local dst="$1" cap="$2"
  {
    printf 'name: %s\n\nservices:\n' "$PROJECT"
    cat <<'YAML'
  hub:
    image: "${HUB_IMAGE:-nervature:gw-b-e2e}"
    container_name: gw-b-hub
YAML
    [ "$cap" = "1" ] && printf '    cap_add:\n      - NET_ADMIN\n'
    cat <<'YAML'
    environment:
      GATEWAY_TARGETS: "${GATEWAY_TARGETS}"
      MESH_TOKEN: "${MESH_TOKEN}"
      RUST_LOG: "info"
    command:
      - 'exec nervature --port 8095 --db /data/hub.db --otel-enabled --mesh-token "$$MESH_TOKEN" --gateway-targets "$$GATEWAY_TARGETS" --gateway-listen-port 18081'
    entrypoint:
      - /bin/sh
      - -c
    volumes:
      - "${WORK}/data:/data"
    networks:
      gw-b-net:
        ipv4_address: "${HUB_IP}"
    restart: "no"

  alvo-a:
    image: python:3.12-alpine
    container_name: gw-b-alvo-a
    command: ["python3", "-u", "/gateway/target.py"]
    environment:
      TARGET_PORT: "8481"
      TARGET_MARKER: "gw-b-alvo-a"
      TARGET_DELAY_MS: "20"
    volumes:
      - "${GATEWAY_DIR}:/gateway:ro"
    networks:
      gw-b-net:
        ipv4_address: "${ALVO_A_IP}"
    restart: "no"

  alvo-b:
    image: python:3.12-alpine
    container_name: gw-b-alvo-b
    command: ["python3", "-u", "/gateway/target.py"]
    environment:
      TARGET_PORT: "9091"
      TARGET_MARKER: "gw-b-alvo-b"
      TARGET_DELAY_MS: "20"
    volumes:
      - "${GATEWAY_DIR}:/gateway:ro"
    networks:
      gw-b-net:
        ipv4_address: "${ALVO_B_IP}"
    restart: "no"

  # Cliente compartilha a netns do alvo-a: e o trafego que queremos desviar.
  cliente:
    image: python:3.12-alpine
    container_name: gw-b-cliente
    network_mode: service:alvo-a
    volumes:
      - "${WORK}/data:/hubdata"
    command: ["python3", "-c", "import time; time.sleep(100000)"]
    restart: "no"

  # Sidecar de rota: NET_ADMIN so aqui e no hub, na netns do cliente.
  route-init:
    image: python:3.12-alpine
    container_name: gw-b-route-init
    network_mode: service:alvo-a
    cap_add:
      - NET_ADMIN
    command:
      - sh
      - -c
      - "apk add --no-cache iproute2 >/dev/null 2>&1 && exec sh /gateway/route-init.sh"
    environment:
      VIP: "${VIP}"
      HUB_IP: "${HUB_IP}"
      ROUTE_ENABLE: "${ROUTE_ENABLE:-1}"
    volumes:
      - "${GATEWAY_DIR}:/gateway:ro"
    restart: "no"

networks:
  gw-b-net:
    name: "${NETWORK}"
    driver: bridge
    ipam:
      config:
        - subnet: "${GATEWAY_SUBNET}"
          gateway: "${GATEWAY_GATEWAY}"
YAML
  } > "$dst"
}

request() { # <url> <trace_id> <payload>
  dc exec -T cliente python3 - "$1" "$2" "$3" <<'PY'
import hashlib, sys, urllib.request
url, trace, payload = sys.argv[1], sys.argv[2], sys.argv[3].encode("utf-8")
req = urllib.request.Request(
    url, data=payload, method="POST",
    headers={"Content-Type": "text/plain",
             "traceparent": "00-%s-1111111111111111-01" % trace},
)
try:
    with urllib.request.urlopen(req, timeout=8) as resp:
        print("STATUS=" + str(resp.status))
        print("BODY=" + resp.read().decode("utf-8", "replace"))
        print("EXPECT_SHA=" + hashlib.sha256(payload).hexdigest())
except Exception as exc:
    print("STATUS=ERR")
    print("ERR=" + type(exc).__name__ + ":" + str(exc)[:120])
PY
}

request_no_trace() { # <url> <payload>: request valida SEM traceparent (negativo do Review Focus)
  dc exec -T cliente python3 - "$1" "$2" <<'PY'
import hashlib, sys, urllib.request
url, payload = sys.argv[1], sys.argv[2].encode("utf-8")
req = urllib.request.Request(
    url, data=payload, method="POST",
    headers={"Content-Type": "text/plain"},
)
try:
    with urllib.request.urlopen(req, timeout=8) as resp:
        print("STATUS=" + str(resp.status))
        print("BODY=" + resp.read().decode("utf-8", "replace"))
        print("EXPECT_SHA=" + hashlib.sha256(payload).hexdigest())
except Exception as exc:
    print("STATUS=ERR")
    print("ERR=" + type(exc).__name__ + ":" + str(exc)[:120])
PY
}

span_total() { # total de linhas de span no banco do hub, lido pelo cliente (sqlite)
  dc exec -T cliente python3 - <<'PY' 2>/dev/null || printf '0'
import sqlite3
try:
    con = sqlite3.connect("/hubdata/hub.db", timeout=5)
    print(con.execute("select count(*) from spans").fetchone()[0])
    con.close()
except Exception:
    print(0)
PY
}

spans_of() { # <trace_id> -> JSON do hub (x-mesh-token)
  dc exec -T cliente python3 - "$1" "$HUB_IP" "$TOKEN" <<'PY'
import json, sys, urllib.request
trace, hub, token = sys.argv[1], sys.argv[2], sys.argv[3]
req = urllib.request.Request(
    "http://%s:8095/trace/%s/spans" % (hub, trace),
    headers={"x-mesh-token": token},
)
try:
    with urllib.request.urlopen(req, timeout=6) as resp:
        print(resp.read().decode("utf-8"))
except Exception as exc:
    print("ERROR=%s" % exc)
PY
}

wait_spans() { # <trace_id> <n> -> 0 quando o trace tem >= n spans
  local i body
  for i in $(seq 1 100); do
    body="$(spans_of "$1")"
    if printf '%s' "$body" | python3 -c '
import json, sys
want = int(sys.argv[1])
try:
    doc = json.load(sys.stdin)
except Exception:
    raise SystemExit(1)
raise SystemExit(0 if len(doc.get("spans", [])) >= want else 1)
' "$2" 2>/dev/null; then
      printf '%s' "$body"
      return 0
    fi
    sleep 0.2
  done
  printf '%s' "$body"
  return 1
}

hub_threads() { dc exec -T hub sh -c "grep '^Threads:' /proc/1/status | awk '{print \$2}'" 2>/dev/null | tr -d '\r' | tail -1; }

nft_prerouting() { dc exec -T hub nft list chain ip hub_gateway prerouting 2>/dev/null || true; }
nft_relay() { dc exec -T hub nft list chain ip hub_gateway relay_output 2>/dev/null || true; }
nft_pkts() {
  local n
  n="$(nft_prerouting | grep "tcp dport $1 " |
    sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
  printf '%s' "${n:-0}"
}
nft_total_pkts() {
  nft_prerouting | grep 'tproxy' |
    sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' |
    awk '{s += $1} END {print s + 0}'
}
nft_drops() {
  local n
  n="$(nft_prerouting | grep 'ct state invalid' |
    sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
  printf '%s' "${n:-0}"
}

wait_ready() { # <variante: cap|nocap>
  local i state
  for i in $(seq 1 240); do
    if [ "$1" = "nocap" ]; then
      if docker logs gw-b-hub 2>&1 | grep -q 'gateway TPROXY ouvindo'; then return 0; fi
    else
      if hub_logs | grep -q 'gateway TPROXY ouvindo'; then return 0; fi
    fi
    state="$(docker inspect -f '{{.State.Running}}' gw-b-hub 2>/dev/null || printf missing)"
    [ "$state" = "false" ] && return 1
    sleep 1
  done
  return 1
}

# ---------------------------------------------------------------------------
# Preflight: subnet livre e imagem do hub.
# ---------------------------------------------------------------------------
if [ ! -f "$HUB_CONTEXT/Dockerfile" ]; then
  fail "Dockerfile do hub ausente: $HUB_CONTEXT/Dockerfile"
  printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
  exit 1
fi

cleanup

probe="gw-b-subnet-probe-$$"
if docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe" >/dev/null 2>&1; then
  docker network rm "$probe" >/dev/null 2>&1 || true
  pass "subnet ${GATEWAY_SUBNET} disponivel"
else
  GATEWAY_SUBNET="172.36.0.0/16"
  GATEWAY_GATEWAY="172.36.0.1"
  HUB_IP="172.36.0.2"
  ALVO_A_IP="172.36.0.4"
  ALVO_B_IP="172.36.0.5"
  printf 'INFO subnet do spec ocupada; fallback %s\n' "$GATEWAY_SUBNET"
  probe2="gw-b-subnet-probe2-$$"
  if ! docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe2" >/dev/null 2>&1; then
    fail "fallback ${GATEWAY_SUBNET} tambem ocupado"
    printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
    exit 1
  fi
  docker network rm "$probe2" >/dev/null 2>&1 || true
fi

if [ "${FORCE_HUB_BUILD:-0}" = "1" ] || ! docker image inspect "$HUB_IMAGE" >/dev/null 2>&1; then
  printf 'INFO construindo imagem %s a partir de %s\n' "$HUB_IMAGE" "$HUB_CONTEXT"
  if docker build -q -t "$HUB_IMAGE" "$HUB_CONTEXT" >"$WORK/build.log" 2>&1; then
    pass "imagem do hub construida (${HUB_IMAGE})"
  else
    tail -20 "$WORK/build.log"
    fail "build da imagem do hub falhou"
    printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
    exit 1
  fi
else
  pass "imagem do hub ja presente (${HUB_IMAGE})"
fi

# Pre-condicao: o hub TPROXY precisa de nft/ip NA IMAGEM (sem install em runtime).
if docker run --rm --entrypoint sh "$HUB_IMAGE" -c 'command -v nft >/dev/null 2>&1 && command -v ip >/dev/null 2>&1'; then
  pass "imagem do hub tem nft e ip embarcados"
else
  fail "imagem do hub SEM nft/ip embarcados (TPROXY nao aplicaria)"
fi

GATEWAY_TARGETS="$(printf '[{"vip":"%s","dport":%d,"backend_host":"%s","backend_port":%d},{"vip":"%s","dport":%d,"backend_host":"%s","backend_port":%d}]' \
  "$VIP" "$DPORT_A" "$ALVO_A_IP" "$DPORT_A" "$VIP" "$DPORT_B" "$ALVO_B_IP" "$DPORT_B")"
export GATEWAY_SUBNET GATEWAY_GATEWAY HUB_IP ALVO_A_IP ALVO_B_IP VIP GATEWAY_TARGETS
export HUB_IMAGE NETWORK MESH_TOKEN="$TOKEN" GATEWAY_DIR="$ROOT/gateway" WORK

write_compose "$WORK/docker-compose.yml" 1
write_compose "$WORK/docker-compose.nocap.yml" 0

PROD_BEFORE="$(prod_names)"

# ---------------------------------------------------------------------------
# ANTES: sem rota /32. Cliente fala direto com os alvos; hub fora do caminho.
# ---------------------------------------------------------------------------
ROUTE_ENABLE=0 dc up -d >/dev/null 2>&1 || true
if wait_ready cap; then
  pass "ANTES hub gateway pronto (sem rota /32)"
else
  fail "ANTES hub gateway nao ficou pronto (sem rota /32)"
  hub_logs | tail -15
fi
for _i in $(seq 1 60); do
  dc exec -T alvo-a python3 -c 'import urllib.request;urllib.request.urlopen("http://127.0.0.1:8481/",timeout=2)' >/dev/null 2>&1 &&
    dc exec -T alvo-b python3 -c 'import urllib.request;urllib.request.urlopen("http://127.0.0.1:9091/",timeout=2)' >/dev/null 2>&1 && break
  sleep 1
done

A_OUT="$(request "http://${ALVO_A_IP}:${DPORT_A}/echo" "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf" "$PAYLOAD_A")"
B_OUT="$(request "http://${ALVO_B_IP}:${DPORT_B}/echo" "b0b1b2b3b4b5b6b7b8b9babbbcbdbebf" "$PAYLOAD_B")"
printf '%s\n%s\n' "$A_OUT" "$B_OUT"
[ "$(field "$A_OUT" STATUS)" = "200" ] && pass "ANTES alvo-a entregou direto (200)" || fail "ANTES alvo-a inesperado ($(field "$A_OUT" STATUS))"
[ "$(field "$B_OUT" STATUS)" = "200" ] && pass "ANTES alvo-b entregou direto (200)" || fail "ANTES alvo-b inesperado ($(field "$B_OUT" STATUS))"
[ "$(count "$(field "$A_OUT" BODY)" '"marker":"gw-b-alvo-a"')" -eq 1 ] && pass "ANTES marker alvo-a intacto" || fail "ANTES marker alvo-a ausente"
[ "$(count "$(field "$B_OUT" BODY)" '"marker":"gw-b-alvo-b"')" -eq 1 ] && pass "ANTES marker alvo-b intacto" || fail "ANTES marker alvo-b ausente"

BEFORE_HUB="$(hub_logs)"
[ "$(count "$BEFORE_HUB" 'original_dst=')" -eq 0 ] && pass "ANTES hub sem original_dst" || fail "ANTES hub interceptou sem rota"
[ "$(count "$BEFORE_HUB" 'relay original_dst=')" -eq 0 ] && pass "ANTES nenhum relay/sem span" || fail "ANTES relay ocorreu sem rota"
[ "$(nft_total_pkts)" -eq 0 ] && pass "ANTES contadores tproxy zerados" || fail "ANTES tproxy contou $(nft_total_pkts)"
wait_route_init_log "ROUTE skipped" && pass "ANTES route-init nao injetou /32" || fail "ANTES route-init injetou rota"

# Regra declarativa independe de trafego: existe para 8481/9091, nunca para 7000.
[ "$(count "$(nft_prerouting)" "tcp dport ${DPORT_A}")" -ge 1 ] && pass "nft tem regra para dport ${DPORT_A}" || fail "nft sem regra para dport ${DPORT_A}"
[ "$(count "$(nft_prerouting)" "tcp dport ${DPORT_B}")" -ge 1 ] && pass "nft tem regra para dport ${DPORT_B}" || fail "nft sem regra para dport ${DPORT_B}"
[ "$(count "$(nft_prerouting)" "tcp dport ${DPORT_FORA}")" -eq 0 ] && pass "nft sem regra para dport ${DPORT_FORA}" || fail "nft criou regra para dport nao listado"
[ "$(count "$(nft_relay)" "dnat to ${ALVO_A_IP}:${DPORT_A}")" -ge 1 ] && pass "DNAT alvo-a mapeado" || fail "DNAT alvo-a ausente"
[ "$(count "$(nft_relay)" "dnat to ${ALVO_B_IP}:${DPORT_B}")" -ge 1 ] && pass "DNAT alvo-b mapeado" || fail "DNAT alvo-b ausente"
[ "$(count "$(nft_prerouting)" 'ct state invalid')" -ge 1 ] && pass "prerouting com drop de conntrack invalido" || fail "prerouting sem drop de conntrack invalido"

# ---------------------------------------------------------------------------
# DURANTE: rota /32 via hub. Dois dports do mesmo VIP caem em alvos distintos.
# ---------------------------------------------------------------------------
dc down -v --remove-orphans >/dev/null 2>&1 || true
ROUTE_ENABLE=1 dc up -d >/dev/null 2>&1 || true
if wait_ready cap; then
  pass "DURANTE hub gateway pronto (com rota /32)"
else
  fail "DURANTE hub gateway nao ficou pronto (com rota /32)"
  hub_logs | tail -15
fi
wait_route_init_log "ROUTE add ${VIP}/32 via ${HUB_IP}" && pass "DURANTE rota /32 via hub injetada" || fail "DURANTE rota /32 ausente"

TRACE_A="c0c1c2c3c4c5c6c7c8c9cacbcccdcecf"
TRACE_B="d0d1d2d3d4d5d6d7d8d9dadbdcdddedf"
GA_OUT="$(request "http://${VIP}:${DPORT_A}/echo" "$TRACE_A" "$PAYLOAD_A")"
GB_OUT="$(request "http://${VIP}:${DPORT_B}/echo" "$TRACE_B" "$PAYLOAD_B")"
printf '%s\n%s\n' "$GA_OUT" "$GB_OUT"
GA_STATUS="$(field "$GA_OUT" STATUS)"
GB_STATUS="$(field "$GB_OUT" STATUS)"
[ "$GA_STATUS" = "200" ] && pass "DURANTE VIP:${DPORT_A} respondeu 200" || fail "DURANTE VIP:${DPORT_A} status ${GA_STATUS}"
[ "$GB_STATUS" = "200" ] && pass "DURANTE VIP:${DPORT_B} respondeu 200" || fail "DURANTE VIP:${DPORT_B} status ${GB_STATUS}"
[ "$(count "$(field "$GA_OUT" BODY)" '"marker":"gw-b-alvo-a"')" -eq 1 ] && pass "DURANTE VIP:${DPORT_A} caiu no alvo-a" || fail "DURANTE VIP:${DPORT_A} nao chegou no alvo-a"
[ "$(count "$(field "$GB_OUT" BODY)" '"marker":"gw-b-alvo-b"')" -eq 1 ] && pass "DURANTE VIP:${DPORT_B} caiu no alvo-b" || fail "DURANTE VIP:${DPORT_B} nao chegou no alvo-b"
[ "$(count "$(field "$GA_OUT" BODY)" "\"body_sha256\":\"$(field "$GA_OUT" EXPECT_SHA)\"")" -eq 1 ] && pass "DURANTE payload A intacto no alvo-a" || fail "DURANTE payload A alterado"
[ "$(count "$(field "$GB_OUT" BODY)" "\"body_sha256\":\"$(field "$GB_OUT" EXPECT_SHA)\"")" -eq 1 ] && pass "DURANTE payload B intacto no alvo-b" || fail "DURANTE payload B alterado"

PKT_A="$(nft_pkts "$DPORT_A")"
PKT_B="$(nft_pkts "$DPORT_B")"
[ "${PKT_A:-0}" -ge 1 ] && pass "DURANTE contador tproxy dport ${DPORT_A}=${PKT_A:-0}" || fail "DURANTE contador dport ${DPORT_A} zerado"
[ "${PKT_B:-0}" -ge 1 ] && pass "DURANTE contador tproxy dport ${DPORT_B}=${PKT_B:-0}" || fail "DURANTE contador dport ${DPORT_B} zerado"
[ "$(nft_drops)" -eq 0 ] && pass "DURANTE zero drops de loop" || fail "DURANTE $(nft_drops) drops"

AFTER_HUB="$(hub_logs)"
[ "$(count "$AFTER_HUB" "original_dst=${VIP}:${DPORT_A}")" -ge 1 ] && pass "DURANTE original_dst VIP:${DPORT_A} registrado" || fail "DURANTE original_dst VIP:${DPORT_A} ausente"
[ "$(count "$AFTER_HUB" "original_dst=${VIP}:${DPORT_B}")" -ge 1 ] && pass "DURANTE original_dst VIP:${DPORT_B} registrado" || fail "DURANTE original_dst VIP:${DPORT_B} ausente"
[ "$(count "$AFTER_HUB" "original_dst=${VIP}:${DPORT_A} via=\"*original_dst\"* vip=${VIP} backend=${ALVO_A_IP}:${DPORT_A}")" -ge 1 ] && pass "relay mapeou VIP:${DPORT_A} para alvo-a" || fail "relay nao mapeou VIP:${DPORT_A}"
[ "$(count "$AFTER_HUB" "original_dst=${VIP}:${DPORT_B} via=\"*original_dst\"* vip=${VIP} backend=${ALVO_B_IP}:${DPORT_B}")" -ge 1 ] && pass "relay mapeou VIP:${DPORT_B} para alvo-b" || fail "relay nao mapeou VIP:${DPORT_B}"
[ "$(count "$AFTER_HUB" 'via="*fallback"*')" -eq 0 ] && pass "fallback nao foi acionado" || fail "fallback acionado com original_dst disponivel"
[ "$(count "$AFTER_HUB" 'error=unmapped_target')" -eq 0 ] && pass "nenhum destino fora do mapa" || fail "destino fora do mapa alcancou o relay"

SPANS_A="$(wait_spans "$TRACE_A" 1)" && SPANS_A_OK=1 || SPANS_A_OK=0
[ "$SPANS_A_OK" -eq 1 ] && pass "DURANTE trace A tem span gateway.hop" || fail "DURANTE sem span no trace A ($SPANS_A)"
SPANS_B="$(wait_spans "$TRACE_B" 1)" && SPANS_B_OK=1 || SPANS_B_OK=0
[ "$SPANS_B_OK" -eq 1 ] && pass "DURANTE trace B tem span gateway.hop" || fail "DURANTE sem span no trace B ($SPANS_B)"

span_assert() { # <json> <vip:dport> <backend> <rotulo>
  python3 - "$1" "$2" "$3" "$4" <<'PY'
import json, sys
body, orig, backend, label = sys.argv[1:5]
try:
    doc = json.loads(body)
except Exception:
    print("FAIL %s span json invalido" % label)
    raise SystemExit(0)
spans = doc.get("spans") or []
hit = [s for s in spans if s.get("name") == "gateway.hop"]
if not hit:
    print("FAIL %s sem span gateway.hop" % label)
    raise SystemExit(0)
if len(hit) != 1:
    print("FAIL %s spans gateway.hop=%d (esperado 1)" % (label, len(hit)))
    raise SystemExit(0)
span = hit[0]
attrs = span.get("attributes") or {}
problems = []
if span.get("service") != "nervature-hub-gateway":
    problems.append("service=%r" % span.get("service"))
if attrs.get("original_dst") != orig:
    problems.append("original_dst=%r" % attrs.get("original_dst"))
if attrs.get("gateway.backend") != backend:
    problems.append("gateway.backend=%r" % attrs.get("gateway.backend"))
if attrs.get("gateway.vip") != orig.split(":")[0]:
    problems.append("gateway.vip=%r" % attrs.get("gateway.vip"))
if attrs.get("gateway.hub") in (None, ""):
    problems.append("gateway.hub ausente")
if problems:
    print("FAIL %s %s" % (label, " ".join(problems)))
else:
    print("PASS %s span gateway.hop com original_dst/backend" % label)
PY
}
SPAN_A_LINE="$(span_assert "$SPANS_A" "${VIP}:${DPORT_A}" "${ALVO_A_IP}:${DPORT_A}" "trace A")"
SPAN_B_LINE="$(span_assert "$SPANS_B" "${VIP}:${DPORT_B}" "${ALVO_B_IP}:${DPORT_B}" "trace B")"
printf '%s\n%s\n' "$SPAN_A_LINE" "$SPAN_B_LINE"
case "$SPAN_A_LINE" in PASS*) pass "trace A ${SPAN_A_LINE#PASS }" ;; *) fail "trace A ${SPAN_A_LINE#FAIL }" ;; esac
case "$SPAN_B_LINE" in PASS*) pass "trace B ${SPAN_B_LINE#PASS }" ;; *) fail "trace B ${SPAN_B_LINE#FAIL }" ;; esac

ALL="$(dc logs --no-color 2>&1 | strip_ansi)"
[ "$(count "$ALL" "$PAYLOAD_A")" -eq 0 ] && pass "payload A ausente em log" || fail "payload A vazou em log"
[ "$(count "$ALL" "$PAYLOAD_B")" -eq 0 ] && pass "payload B ausente em log" || fail "payload B vazou em log"
[ "$(count "$ALL" "$TOKEN")" -eq 0 ] && pass "token ausente em log" || fail "token vazou em log"

# ---------------------------------------------------------------------------
# Negativo do Review Focus: request HTTP valida SEM traceparent relaya 200,
# nao gera span e nao vira erro; o skip e contado no log.
# ---------------------------------------------------------------------------
SKIPS_BEFORE="$(count "$(hub_logs)" 'span skip reason=no-traceparent original_dst='"${VIP}:${DPORT_A}")"
SPANS_BEFORE_NOTRACE="$(span_total)"
NOTRACE_OUT="$(request_no_trace "http://${VIP}:${DPORT_A}/echo" "$PAYLOAD_A")"
printf '%s\n' "$NOTRACE_OUT"
[ "$(field "$NOTRACE_OUT" STATUS)" = "200" ] && pass "sem traceparent: request relayou 200" || fail "sem traceparent: status $(field "$NOTRACE_OUT" STATUS)"
[ "$(count "$(field "$NOTRACE_OUT" BODY)" '"marker":"gw-b-alvo-a"')" -eq 1 ] && pass "sem traceparent: alvo-a respondeu pelo relay" || fail "sem traceparent: alvo-a nao respondeu"
[ "$(count "$(field "$NOTRACE_OUT" BODY)" "\"body_sha256\":\"$(field "$NOTRACE_OUT" EXPECT_SHA)\"")" -eq 1 ] && pass "sem traceparent: payload intacto" || fail "sem traceparent: payload alterado"
SKIP_NOW=0
for _i in $(seq 1 40); do
  SKIP_NOW="$(count "$(hub_logs)" 'span skip reason=no-traceparent original_dst='"${VIP}:${DPORT_A}")"
  [ "$SKIP_NOW" -gt "$SKIPS_BEFORE" ] && break
  sleep 0.25
done
[ "$SKIP_NOW" -gt "$SKIPS_BEFORE" ] && pass "sem traceparent: skip contado no log" || fail "sem traceparent: skip nao registrado"
sleep 0.5
SPANS_AFTER_NOTRACE="$(span_total)"
[ "${SPANS_AFTER_NOTRACE:-0}" = "${SPANS_BEFORE_NOTRACE:-0}" ] && pass "sem traceparent: nenhum span novo no banco (${SPANS_AFTER_NOTRACE})" || fail "sem traceparent: span inesperado ${SPANS_BEFORE_NOTRACE}->${SPANS_AFTER_NOTRACE}"
[ "$(count "$(hub_logs)" 'span skip reason=no-traceparent.*error')" -eq 0 ] && pass "sem traceparent: nenhum erro associado" || fail "sem traceparent: skip virou erro"

# ---------------------------------------------------------------------------
# Negativo A: dport nao listado nao e interceptado.
# ---------------------------------------------------------------------------
TOTAL_BEFORE="$(nft_total_pkts)"
FORA_OUT="$(request "http://${VIP}:${DPORT_FORA}/echo" "e0e1e2e3e4e5e6e7e8e9eaebecedeeef" "gw-b-payload-fora")"
printf '%s\n' "$FORA_OUT"
[ "$(field "$FORA_OUT" STATUS)" = "ERR" ] && pass "dport fora: cliente nao obteve resposta (nao interceptado)" || fail "dport fora: cliente recebeu $(field "$FORA_OUT" STATUS)"
[ "$(count "$(hub_logs)" "original_dst=${VIP}:${DPORT_FORA}")" -eq 0 ] && pass "dport fora: hub sem original_dst" || fail "dport fora: hub interceptou ${VIP}:${DPORT_FORA}"
TOTAL_AFTER="$(nft_total_pkts)"
[ "$TOTAL_BEFORE" = "$TOTAL_AFTER" ] && pass "dport fora: contador tproxy inalterado (${TOTAL_AFTER})" || fail "dport fora: tproxy moveu ${TOTAL_BEFORE}->${TOTAL_AFTER}"
[ "$(count "$(hub_logs)" 'error=unmapped_target')" -eq 0 ] && pass "dport fora: relay nao viu destino nao mapeado" || fail "dport fora: relay recebeu destino nao mapeado"

# ---------------------------------------------------------------------------
# DURANTE/DEPOIS da regressao de threads: N concorrentes, volta ao baseline.
# ---------------------------------------------------------------------------
BASE_THREADS="$(hub_threads)"
case "$BASE_THREADS" in
  ''|*[!0-9]*)
    fail "threads: baseline do hub nao medido (${BASE_THREADS:-vazio})"
    BASE_THREADS=0
    ;;
  *)
    [ "$BASE_THREADS" -gt 0 ] && pass "threads: baseline do hub medido (${BASE_THREADS})" ||
      fail "threads: baseline do hub zerado"
    ;;
esac
SAMPLES="$WORK/threads-samples.txt"
STOP="$WORK/threads-stop"
: > "$SAMPLES"
rm -f "$STOP"
( for _ in $(seq 1 400); do printf '%s\n' "$(hub_threads)" >> "$SAMPLES"; [ -f "$STOP" ] && break; sleep 0.01; done ) &
SAMPLER=$!
dc exec -T cliente python3 - "$N_BURST" "http://${VIP}:${DPORT_A}/echo" "$N_BURST" > "$WORK/threads-load.json" <<'PY'
import concurrent.futures, json, sys, urllib.request, uuid
n, url, workers = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])
def one(_):
    trace = uuid.uuid4().hex
    req = urllib.request.Request(
        url, data=b"gw-b-threads-load", method="POST",
        headers={"Content-Type": "text/plain",
                 "traceparent": "00-%s-%s-01" % (trace, uuid.uuid4().hex[:16])},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()
            return resp.status
    except Exception:
        return 0
with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
    statuses = list(ex.map(one, range(n)))
print(json.dumps({"count": len(statuses), "ok": statuses.count(200)}))
PY
LOAD_RC=$?
touch "$STOP"
wait "$SAMPLER" 2>/dev/null || true
PEAK="$(sort -n "$SAMPLES" 2>/dev/null | tail -1)"
printf 'INFO threads peak=%s baseline=%s load_rc=%s load=%s\n' "${PEAK:-0}" "${BASE_THREADS:-0}" "$LOAD_RC" "$(cat "$WORK/threads-load.json" 2>/dev/null)"
[ "$LOAD_RC" -eq 0 ] && pass "threads: carga concorrente concluiu" || fail "threads: carga saiu com ${LOAD_RC}"
[ "$(count "$(cat "$WORK/threads-load.json" 2>/dev/null)" "\"ok\": ${N_BURST}")" -ge 1 ] && pass "threads: ${N_BURST} respostas 200" || fail "threads: respostas ok=$(cat "$WORK/threads-load.json" 2>/dev/null)"
SETTLED=0
for _ in $(seq 1 60); do
  NOW="$(hub_threads)"
  case "$NOW" in
    ''|*[!0-9]*) sleep 0.5; continue ;;
  esac
  if [ "$NOW" -le $(( ${BASE_THREADS:-0} + 2 )) ]; then SETTLED="$NOW"; break; fi
  sleep 0.5
done
[ "$SETTLED" != "0" ] && pass "threads: voltou ao baseline (${SETTLED})" || fail "threads: nao voltou ao baseline (atual $(hub_threads))"
[ "$(count "$(hub_logs)" 'span drop reason=queue_full')" -eq 0 ] && pass "fila de spans nao transbordou" || fail "fila de spans transbordou"

# DEPOIS do burst: relay continua saudavel (request com span novo).
TRACE_D="e0e1e2e3e4e5e6e7e8e9eaebecedeeef"
POSTBURST_OUT="$(request "http://${VIP}:${DPORT_A}/echo" "$TRACE_D" "$PAYLOAD_A")"
printf '%s\n' "$POSTBURST_OUT"
[ "$(field "$POSTBURST_OUT" STATUS)" = "200" ] && pass "pos-burst: relay ainda responde 200" || fail "pos-burst: relay quebrou ($(field "$POSTBURST_OUT" STATUS))"
SPANS_D="$(wait_spans "$TRACE_D" 1)" && SPANS_D_OK=1 || SPANS_D_OK=0
[ "$SPANS_D_OK" -eq 1 ] && pass "pos-burst: span do request novo assentou" || fail "pos-burst: span nao assentou ($SPANS_D)"
SPAN_D_LINE="$(span_assert "$SPANS_D" "${VIP}:${DPORT_A}" "${ALVO_A_IP}:${DPORT_A}" "pos-burst")"
case "$SPAN_D_LINE" in PASS*) pass "pos-burst: ${SPAN_D_LINE#PASS }" ;; *) fail "pos-burst: ${SPAN_D_LINE#FAIL }" ;; esac

# ---------------------------------------------------------------------------
# Negativo B: sem rota /32 o cliente nao alcanca o VIP.
# ---------------------------------------------------------------------------
dc down -v --remove-orphans >/dev/null 2>&1 || true
ROUTE_ENABLE=0 dc up -d >/dev/null 2>&1 || true
if wait_ready cap; then
  pass "sem rota: hub pronto"
else
  fail "sem rota: hub nao ficou pronto"
fi
wait_route_init_log "ROUTE skipped" && pass "sem rota: sidecar nao injetou /32" || fail "sem rota: sidecar injetou rota"
NOROUTE_OUT="$(request "http://${VIP}:${DPORT_A}/echo" "f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff" "$PAYLOAD_A")"
printf '%s\n' "$NOROUTE_OUT"
[ "$(field "$NOROUTE_OUT" STATUS)" = "ERR" ] && pass "sem rota: cliente nao alcancou o VIP" || fail "sem rota: cliente recebeu $(field "$NOROUTE_OUT" STATUS)"
[ "$(count "$(hub_logs)" 'original_dst=')" -eq 0 ] && pass "sem rota: hub sem original_dst" || fail "sem rota: hub interceptou"
[ "$(nft_total_pkts)" -eq 0 ] && pass "sem rota: contadores tproxy zerados" || fail "sem rota: tproxy contou $(nft_total_pkts)"
ROUTE_PHASE_LOGS="$(dc logs --no-color 2>&1 | strip_ansi)"
[ "$(count "$ROUTE_PHASE_LOGS" "$TOKEN")" -eq 0 ] && pass "sem rota: token ausente em log" || fail "sem rota: token vazou em log"
[ "$(count "$ROUTE_PHASE_LOGS" "$PAYLOAD_A")" -eq 0 ] && [ "$(count "$ROUTE_PHASE_LOGS" "$PAYLOAD_B")" -eq 0 ] &&
  pass "sem rota: payloads ausentes em log" || fail "sem rota: payload vazou em log"

# ---------------------------------------------------------------------------
# Negativo C: sem NET_ADMIN o hub nao aplica nft (e segue de pe, warn-not-die).
# ---------------------------------------------------------------------------
dc down -v --remove-orphans >/dev/null 2>&1 || true
ROUTE_ENABLE=0 dc_nocap up -d >/dev/null 2>&1 || true
if wait_ready nocap; then
  pass "sem NET_ADMIN: hub gateway segue de pe (listener)"
else
  fail "sem NET_ADMIN: hub nao ficou pronto"
  docker logs gw-b-hub 2>&1 | tail -12
fi
NOCAP_LOG="$(docker logs gw-b-hub 2>&1 | strip_ansi)"
[ "$(count "$NOCAP_LOG" 'setup warn cmd="*')" -ge 1 ] && pass "sem NET_ADMIN: setup falhou com warn-not-die" || fail "sem NET_ADMIN: setup nao avisou"
if docker exec gw-b-hub nft list table ip hub_gateway >/dev/null 2>&1; then
  fail "sem NET_ADMIN: tabela hub_gateway existe"
else
  pass "sem NET_ADMIN: tabela hub_gateway ausente"
fi
[ "$(count "$(docker inspect -f '{{json .HostConfig.CapAdd}}' gw-b-hub 2>/dev/null)" 'NET_ADMIN')" -eq 0 ] && pass "sem NET_ADMIN: container sem a capability" || fail "sem NET_ADMIN: capability presente"
NOCAP_ALL="$(dc_nocap logs --no-color 2>&1 | strip_ansi)"
[ "$(count "$NOCAP_ALL" "$TOKEN")" -eq 0 ] && pass "sem NET_ADMIN: token ausente em log" || fail "sem NET_ADMIN: token vazou em log"
[ "$(count "$NOCAP_ALL" "$PAYLOAD_A")" -eq 0 ] && [ "$(count "$NOCAP_ALL" "$PAYLOAD_B")" -eq 0 ] &&
  pass "sem NET_ADMIN: payloads ausentes em log" || fail "sem NET_ADMIN: payload vazou em log"

cleanup
PROD_AFTER="$(prod_names)"
if [ "$PROD_BEFORE" = "$PROD_AFTER" ]; then
  pass "nenhum container de producao tocado"
else
  fail "conjunto de containers de producao mudou"
  printf 'DIFF before=[%s] after=[%s]\n' "$PROD_BEFORE" "$PROD_AFTER"
fi
if docker network inspect "$NETWORK" >/dev/null 2>&1; then
  fail "rede ${NETWORK} nao removida"
else
  pass "rede ${NETWORK} removida"
fi

printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
