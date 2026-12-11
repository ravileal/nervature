#!/usr/bin/env bash
# Prova multi-alvo do hub gateway (F1): dois backends em portas distintas atras
# de um VIP com dois dports, declarados so por GATEWAY_TARGETS (JSON).
# ANTES/DURANTE/DEPOIS com assercao positiva e negativa. Topologia isolada
# gw-f1-*: nada de producao, anime2, /opt/stacks, plex ou 8097.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT/gateway/docker-compose.multi.yml"
PROJECT="gw-f1-test"
NETWORK="gw-f1-net"
GATEWAY_SUBNET="${GATEWAY_SUBNET:-172.30.0.0/16}"
GATEWAY_GATEWAY="${GATEWAY_GATEWAY:-172.30.0.1}"
HUB_IP="${HUB_IP:-172.30.0.2}"
ALVO_A_IP="${ALVO_A_IP:-172.30.0.4}"
ALVO_B_IP="${ALVO_B_IP:-172.30.0.5}"
VIP="${VIP:-10.99.0.100}"
DPORT_A=8481
DPORT_B=9091
DPORT_FORA=7000
TOKEN="gw-f1-token"
PAYLOAD_A="gw-f1-payload-a-20261210"
PAYLOAD_B="gw-f1-payload-b-20261210"
N_CONC=60
WORK="/tmp/opencode/gw-f1-multi"
PASS=0
FAIL=0

mkdir -p "$WORK"

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
count() { printf '%s' "$1" | grep -c -- "$2" || true; }

dc() { docker compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"; }
logs() { dc logs "$1" 2>&1; }
all_logs() { dc logs --no-color 2>&1; }

cleanup() {
  dc down -v --remove-orphans >/dev/null 2>&1 || true
  docker network rm "$NETWORK" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# So nomes de producao conhecidos; containers efemeros de teste nao entram.
prod_names() {
  docker ps -a --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^(anime2-|anime-sandbox-|hub$|player$|transmission$|translator$|plex$|jellyfin$|nginx$|warp$|maskbot$|couple-finance-|dt-ab-|torrent-play-|internal-mirror$|mdns$)/ {print $1, $2}' | sort
}

if [ ! -f "$COMPOSE_FILE" ]; then
  fail "fixture compose ausente: $COMPOSE_FILE"
  printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
  exit 1
fi

cleanup

probe="gw-f1-subnet-probe-$$"
if docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe" >/dev/null 2>&1; then
  docker network rm "$probe" >/dev/null 2>&1 || true
  pass "subnet ${GATEWAY_SUBNET} disponivel"
else
  GATEWAY_SUBNET="172.31.0.0/16"
  GATEWAY_GATEWAY="172.31.0.1"
  HUB_IP="172.31.0.2"
  ALVO_A_IP="172.31.0.4"
  ALVO_B_IP="172.31.0.5"
  printf 'INFO subnet do spec ocupada; fallback %s\n' "$GATEWAY_SUBNET"
  probe2="gw-f1-subnet-probe2-$$"
  if ! docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe2" >/dev/null 2>&1; then
    fail "fallback ${GATEWAY_SUBNET} tambem ocupado"
    printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
    exit 1
  fi
  docker network rm "$probe2" >/dev/null 2>&1 || true
fi

GATEWAY_TARGETS="$(printf '[{"vip":"%s","dport":%d,"backend_host":"%s","backend_port":%d},{"vip":"%s","dport":%d,"backend_host":"%s","backend_port":%d}]' \
  "$VIP" "$DPORT_A" "$ALVO_A_IP" "$DPORT_A" "$VIP" "$DPORT_B" "$ALVO_B_IP" "$DPORT_B")"
export GATEWAY_SUBNET GATEWAY_GATEWAY HUB_IP ALVO_A_IP ALVO_B_IP VIP GATEWAY_TARGETS

PROD_BEFORE="$(prod_names)"

wait_ready() {
  local i
  for i in $(seq 1 90); do
    if logs hub | grep -q 'READY hub proxy' &&
       logs hub | grep -q 'READY span ingest' &&
       logs alvo-a | grep -q 'READY target port' &&
       logs alvo-b | grep -q 'READY target port'; then
      return 0
    fi
    sleep 1
  done
  return 1
}

request() {
  dc exec -T cliente python3 - "$1" "$2" "$3" <<'PY'
import hashlib, sys, urllib.request
url, trace, payload = sys.argv[1], sys.argv[2], sys.argv[3].encode("utf-8")
req = urllib.request.Request(
    url, data=payload, method="POST",
    headers={"Content-Type": "text/plain",
             "traceparent": "00-%s-1111111111111111-01" % trace},
)
try:
    with urllib.request.urlopen(req, timeout=6) as resp:
        print("STATUS=" + str(resp.status))
        print("BODY=" + resp.read().decode("utf-8", "replace"))
        print("EXPECT_SHA=" + hashlib.sha256(payload).hexdigest())
except Exception as exc:
    print("STATUS=ERR")
    print("ERR=" + type(exc).__name__ + ":" + str(exc)[:120])
PY
}

field() { printf '%s\n' "$1" | sed -n "s/^$2=//p" | head -1; }

nft_prerouting() { dc exec -T hub nft list chain ip hub_gateway prerouting 2>/dev/null || true; }
nft_relay() { dc exec -T hub nft list chain ip hub_gateway relay_output 2>/dev/null || true; }

# Pacotes do contador tproxy daquele dport; ausencia de linha vira 0.
nft_pkts() {
  local n
  n="$(nft_prerouting | grep "tcp dport $1 " |
    sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
  printf '%s' "${n:-0}"
}
nft_drops() {
  local n
  n="$(nft_prerouting | grep 'ct state invalid' |
    sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
  printf '%s' "${n:-0}"
}
nft_total_pkts() {
  nft_prerouting | grep 'tproxy' |
    sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' |
    awk '{s += $1} END {print s + 0}'
}

span_count() {
  dc exec -T hub sh -c 'wc -l < /tmp/hub-gateway-spans.jsonl 2>/dev/null || echo 0' 2>/dev/null | tail -1
}

wait_spans() {
  local expected="$1" i
  for i in $(seq 1 100); do
    [ "$(span_count)" -ge "$expected" ] && return 0
    sleep 0.2
  done
  return 1
}

hub_threads() {
  dc exec -T hub python3 -c '
import glob
pid = None
for path in glob.glob("/proc/[0-9]*/cmdline"):
    try:
        cmd = open(path, "rb").read().replace(b"\0", b" ").decode("utf-8", "replace")
    except OSError:
        continue
    if "hub-proxy.py" in cmd:
        pid = path.split("/")[2]
        break
if pid is None:
    print(0)
else:
    for line in open("/proc/%s/status" % pid):
        if line.startswith("Threads:"):
            print(int(line.split()[1]))
            break
    else:
        print(0)
' 2>/dev/null | tail -1
}

# ---------------------------------------------------------------------------
# ANTES: rota /32 ausente. Cliente fala direto com cada backend, hub fora.
# ---------------------------------------------------------------------------
ROUTE_ENABLE=0 dc up -d >/dev/null 2>&1 || true
if wait_ready; then
  pass "ANTES ambiente pronto (sem rota /32)"
else
  fail "ANTES ambiente nao ficou pronto (sem rota /32)"
fi

A_OUT="$(request "http://${ALVO_A_IP}:${DPORT_A}/echo" "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf" "$PAYLOAD_A")"
B_OUT="$(request "http://${ALVO_B_IP}:${DPORT_B}/echo" "b0b1b2b3b4b5b6b7b8b9babbbcbdbebf" "$PAYLOAD_B")"
printf '%s\n%s\n' "$A_OUT" "$B_OUT"
[ "$(field "$A_OUT" STATUS)" = "200" ] && pass "ANTES alvo-a entregou direto (200)" || fail "ANTES alvo-a inesperado ($(field "$A_OUT" STATUS))"
[ "$(field "$B_OUT" STATUS)" = "200" ] && pass "ANTES alvo-b entregou direto (200)" || fail "ANTES alvo-b inesperado ($(field "$B_OUT" STATUS))"
[ "$(count "$(field "$A_OUT" BODY)" '"marker":"gw-f1-alvo-a"')" -eq 1 ] && pass "ANTES marker alvo-a intacto" || fail "ANTES marker alvo-a ausente"
[ "$(count "$(field "$B_OUT" BODY)" '"marker":"gw-f1-alvo-b"')" -eq 1 ] && pass "ANTES marker alvo-b intacto" || fail "ANTES marker alvo-b ausente"

BEFORE_HUB="$(logs hub)"
[ "$(count "$BEFORE_HUB" 'original_dst=')" -eq 0 ] && pass "ANTES hub sem original_dst" || fail "ANTES hub interceptou sem rota"
[ "$(count "$BEFORE_HUB" 'span ingest trace_id=')" -eq 0 ] && pass "ANTES nenhum span" || fail "ANTES span gerado sem rota"
[ "$(span_count)" -eq 0 ] && pass "ANTES arquivo de spans vazio" || fail "ANTES spans inesperados"
[ "$(nft_total_pkts)" -eq 0 ] && pass "ANTES contadores tproxy zerados" || fail "ANTES tproxy contou $(nft_total_pkts)"

# Regra declarativa independe de trafego: existe para 8481/9091, nunca para 7000.
[ "$(count "$(nft_prerouting)" "tcp dport ${DPORT_A}")" -ge 1 ] && pass "nft tem regra para dport ${DPORT_A}" || fail "nft sem regra para dport ${DPORT_A}"
[ "$(count "$(nft_prerouting)" "tcp dport ${DPORT_B}")" -ge 1 ] && pass "nft tem regra para dport ${DPORT_B}" || fail "nft sem regra para dport ${DPORT_B}"
[ "$(count "$(nft_prerouting)" "tcp dport ${DPORT_FORA}")" -eq 0 ] && pass "nft sem regra para dport ${DPORT_FORA}" || fail "nft criou regra para dport nao listado"
[ "$(count "$(nft_relay)" "dnat to ${ALVO_A_IP}:${DPORT_A}")" -ge 1 ] && pass "DNAT alvo-a mapeado" || fail "DNAT alvo-a ausente"
[ "$(count "$(nft_relay)" "dnat to ${ALVO_B_IP}:${DPORT_B}")" -ge 1 ] && pass "DNAT alvo-b mapeado" || fail "DNAT alvo-b ausente"

# ---------------------------------------------------------------------------
# DEPOIS: rota /32 via hub. Dois dports do mesmo VIP caem em backends distintos.
# ---------------------------------------------------------------------------
dc down -v --remove-orphans >/dev/null 2>&1 || true
ROUTE_ENABLE=1 dc up -d >/dev/null 2>&1 || true
if wait_ready; then
  pass "DEPOIS ambiente pronto (com rota /32)"
else
  fail "DEPOIS ambiente nao ficou pronto (com rota /32)"
fi
[ "$(count "$(logs route-init)" "ROUTE add ${VIP}/32 via ${HUB_IP}")" -ge 1 ] && pass "DEPOIS rota /32 via hub injetada" || fail "DEPOIS rota /32 ausente"

GA_OUT="$(request "http://${VIP}:${DPORT_A}/echo" "c0c1c2c3c4c5c6c7c8c9cacbcccdcecf" "$PAYLOAD_A")"
GB_OUT="$(request "http://${VIP}:${DPORT_B}/echo" "d0d1d2d3d4d5d6d7d8d9dadbdcdddedf" "$PAYLOAD_B")"
printf '%s\n%s\n' "$GA_OUT" "$GB_OUT"
GA_STATUS="$(field "$GA_OUT" STATUS)"
GB_STATUS="$(field "$GB_OUT" STATUS)"
[ "$GA_STATUS" = "200" ] && pass "DEPOIS VIP:${DPORT_A} respondeu 200" || fail "DEPOIS VIP:${DPORT_A} status ${GA_STATUS}"
[ "$GB_STATUS" = "200" ] && pass "DEPOIS VIP:${DPORT_B} respondeu 200" || fail "DEPOIS VIP:${DPORT_B} status ${GB_STATUS}"
[ "$(count "$(field "$GA_OUT" BODY)" '"marker":"gw-f1-alvo-a"')" -eq 1 ] && pass "DEPOIS VIP:${DPORT_A} caiu no alvo-a" || fail "DEPOIS VIP:${DPORT_A} nao chegou no alvo-a"
[ "$(count "$(field "$GB_OUT" BODY)" '"marker":"gw-f1-alvo-b"')" -eq 1 ] && pass "DEPOIS VIP:${DPORT_B} caiu no alvo-b" || fail "DEPOIS VIP:${DPORT_B} nao chegou no alvo-b"
[ "$(count "$(field "$GA_OUT" BODY)" "\"body_sha256\":\"$(field "$GA_OUT" EXPECT_SHA)\"")" -eq 1 ] && pass "DEPOIS payload A intacto no alvo-a" || fail "DEPOIS payload A alterado"
[ "$(count "$(field "$GB_OUT" BODY)" "\"body_sha256\":\"$(field "$GB_OUT" EXPECT_SHA)\"")" -eq 1 ] && pass "DEPOIS payload B intacto no alvo-b" || fail "DEPOIS payload B alterado"

# DURANTE: contadores ja moveram por dport, sem drop de loop nem fallback.
PKT_A="$(nft_pkts "$DPORT_A")"
PKT_B="$(nft_pkts "$DPORT_B")"
[ "${PKT_A:-0}" -ge 1 ] && pass "DURANTE contador tproxy dport ${DPORT_A}=${PKT_A:-0}" || fail "DURANTE contador dport ${DPORT_A} zerado"
[ "${PKT_B:-0}" -ge 1 ] && pass "DURANTE contador tproxy dport ${DPORT_B}=${PKT_B:-0}" || fail "DURANTE contador dport ${DPORT_B} zerado"
[ "$(nft_drops)" -eq 0 ] && pass "DURANTE zero drops de loop" || fail "DURANTE $(nft_drops) drops"

AFTER_HUB="$(logs hub)"
[ "$(count "$AFTER_HUB" "original_dst=${VIP}:${DPORT_A}")" -ge 1 ] && pass "DEPOIS original_dst VIP:${DPORT_A} registrado" || fail "DEPOIS original_dst VIP:${DPORT_A} ausente"
[ "$(count "$AFTER_HUB" "original_dst=${VIP}:${DPORT_B}")" -ge 1 ] && pass "DEPOIS original_dst VIP:${DPORT_B} registrado" || fail "DEPOIS original_dst VIP:${DPORT_B} ausente"
[ "$(count "$AFTER_HUB" "original_dst=${VIP}:${DPORT_A} via=original_dst vip=${VIP} backend=${ALVO_A_IP}:${DPORT_A}")" -ge 1 ] && pass "relay mapeou VIP:${DPORT_A} para alvo-a" || fail "relay nao mapeou VIP:${DPORT_A}"
[ "$(count "$AFTER_HUB" "original_dst=${VIP}:${DPORT_B} via=original_dst vip=${VIP} backend=${ALVO_B_IP}:${DPORT_B}")" -ge 1 ] && pass "relay mapeou VIP:${DPORT_B} para alvo-b" || fail "relay nao mapeou VIP:${DPORT_B}"
[ "$(count "$AFTER_HUB" 'via=fallback')" -eq 0 ] && pass "fallback nao foi acionado" || fail "fallback acionado com original_dst disponivel"
[ "$(count "$AFTER_HUB" 'error=unmapped_target')" -eq 0 ] && pass "nenhum destino fora do mapa" || fail "destino fora do mapa alcancou o relay"

if wait_spans 2; then
  pass "DEPOIS 2 spans assentados"
else
  fail "DEPOIS spans nao assentaram ($(span_count))"
fi
SPANS="$(dc exec -T hub sh -c 'cat /tmp/hub-gateway-spans.jsonl 2>/dev/null' 2>/dev/null || true)"
[ "$(count "$SPANS" "\"original_dst\":\"${VIP}:${DPORT_A}\"")" -ge 1 ] && pass "span A com original_dst" || fail "span A sem original_dst"
[ "$(count "$SPANS" "\"original_dst\":\"${VIP}:${DPORT_B}\"")" -ge 1 ] && pass "span B com original_dst" || fail "span B sem original_dst"
[ "$(count "$SPANS" "\"backend\":\"${ALVO_A_IP}:${DPORT_A}\"")" -ge 1 ] && pass "span A com backend mapeado" || fail "span A sem backend"
[ "$(count "$SPANS" "\"backend\":\"${ALVO_B_IP}:${DPORT_B}\"")" -ge 1 ] && pass "span B com backend mapeado" || fail "span B sem backend"

ALL="$(all_logs)"
[ "$(count "$ALL" "$PAYLOAD_A")" -eq 0 ] && pass "payload A ausente em log" || fail "payload A vazou em log"
[ "$(count "$ALL" "$PAYLOAD_B")" -eq 0 ] && pass "payload B ausente em log" || fail "payload B vazou em log"
[ "$(count "$ALL" "$TOKEN")" -eq 0 ] && pass "token ausente em log" || fail "token vazou em log"

# ---------------------------------------------------------------------------
# Negativo A: dport nao listado nao e interceptado.
# ---------------------------------------------------------------------------
TOTAL_BEFORE="$(nft_total_pkts)"
FORA_OUT="$(request "http://${VIP}:${DPORT_FORA}/echo" "e0e1e2e3e4e5e6e7e8e9eaebecedeeef" "gw-f1-payload-fora")"
printf '%s\n' "$FORA_OUT"
[ "$(field "$FORA_OUT" STATUS)" = "ERR" ] && pass "dport fora: cliente nao obteve resposta (nao interceptado)" || fail "dport fora: cliente recebeu $(field "$FORA_OUT" STATUS)"
[ "$(count "$(logs hub)" "original_dst=${VIP}:${DPORT_FORA}")" -eq 0 ] && pass "dport fora: hub sem original_dst" || fail "dport fora: hub interceptou ${VIP}:${DPORT_FORA}"
TOTAL_AFTER="$(nft_total_pkts)"
[ "$TOTAL_BEFORE" = "$TOTAL_AFTER" ] && pass "dport fora: contador tproxy inalterado (${TOTAL_AFTER})" || fail "dport fora: tproxy moveu ${TOTAL_BEFORE}->${TOTAL_AFTER}"
[ "$(span_count)" -eq 2 ] && pass "dport fora: nenhum span novo" || fail "dport fora: span inesperado ($(span_count))"

# ---------------------------------------------------------------------------
# DURANTE/DEPOIS da regressao de threads: N concorrentes, volta ao baseline.
# ---------------------------------------------------------------------------
BASE_THREADS="$(hub_threads)"
printf 'INFO threads baseline=%s\n' "${BASE_THREADS:-0}"
SAMPLES="$WORK/threads-samples.txt"
STOP="$WORK/threads-stop"
: > "$SAMPLES"
rm -f "$STOP"
( for _ in $(seq 1 400); do printf '%s\n' "$(hub_threads)" >> "$SAMPLES"; [ -f "$STOP" ] && break; sleep 0.01; done ) &
SAMPLER=$!
dc exec -T cliente python3 - "$N_CONC" "http://${VIP}:${DPORT_A}/echo" "$N_CONC" > "$WORK/threads-load.json" <<'PY'
import concurrent.futures, json, sys, urllib.request, uuid
n, url, workers = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])
def one(_):
    trace = uuid.uuid4().hex
    req = urllib.request.Request(
        url, data=b"gw-f1-threads-load", method="POST",
        headers={"Content-Type": "text/plain",
                 "traceparent": "00-%s-%s-01" % (trace, uuid.uuid4().hex[:16])},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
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
[ "$(count "$(cat "$WORK/threads-load.json" 2>/dev/null)" "\"ok\": ${N_CONC}")" -ge 1 ] && pass "threads: ${N_CONC} respostas 200" || fail "threads: respostas ok=$(cat "$WORK/threads-load.json" 2>/dev/null)"
[ "${PEAK:-0}" -gt "${BASE_THREADS:-0}" ] && pass "DURANTE threads subiu ${BASE_THREADS:-0}->${PEAK:-0}" || fail "DURANTE threads nao subiu (${PEAK:-0})"
SETTLED=0
for _ in $(seq 1 60); do
  NOW="$(hub_threads)"
  if [ "${NOW:-0}" -le $(( ${BASE_THREADS:-0} + 2 )) ]; then SETTLED="$NOW"; break; fi
  sleep 0.5
done
[ "$SETTLED" != "0" ] && pass "DEPOIS threads voltou ao baseline (${SETTLED})" || fail "DEPOIS threads nao voltou (atual $(hub_threads))"
[ "$(count "$(logs hub)" 'span drop reason=queue_full')" -eq 0 ] && pass "fila de spans nao transbordou" || fail "fila de spans transbordou"
if wait_spans 62; then
  pass "threads: spans assentaram ($(span_count))"
else
  fail "threads: spans nao assentaram ($(span_count))"
fi

# ---------------------------------------------------------------------------
# Negativo B: sem rota /32 o cliente nao alcanca o VIP.
# ---------------------------------------------------------------------------
dc down -v --remove-orphans >/dev/null 2>&1 || true
ROUTE_ENABLE=0 dc up -d >/dev/null 2>&1 || true
if wait_ready; then
  pass "sem rota: ambiente pronto"
else
  fail "sem rota: ambiente nao ficou pronto"
fi
[ "$(count "$(logs route-init)" 'ROUTE skipped')" -ge 1 ] && pass "sem rota: sidecar nao injetou /32" || fail "sem rota: sidecar injetou rota"
NOROUTE_OUT="$(request "http://${VIP}:${DPORT_A}/echo" "f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff" "$PAYLOAD_A")"
printf '%s\n' "$NOROUTE_OUT"
[ "$(field "$NOROUTE_OUT" STATUS)" = "ERR" ] && pass "sem rota: cliente nao alcancou o VIP" || fail "sem rota: cliente recebeu $(field "$NOROUTE_OUT" STATUS)"
[ "$(count "$(logs hub)" 'original_dst=')" -eq 0 ] && pass "sem rota: hub sem original_dst" || fail "sem rota: hub interceptou"
[ "$(span_count)" -eq 0 ] && pass "sem rota: nenhum span" || fail "sem rota: spans inesperados"
[ "$(nft_total_pkts)" -eq 0 ] && pass "sem rota: contadores tproxy zerados" || fail "sem rota: tproxy contou $(nft_total_pkts)"

# ---------------------------------------------------------------------------
# Negativo C: sem NET_ADMIN o hub nao aplica nft (mesmo com a lista valida).
# ---------------------------------------------------------------------------
dc down -v --remove-orphans >/dev/null 2>&1 || true
NOCAP="$WORK/compose-no-cap.yml"
python3 - "$COMPOSE_FILE" "$NOCAP" "$ROOT/gateway" <<'PY'
import sys
src, dst, gateway_dir = sys.argv[1], sys.argv[2], sys.argv[3]
text = open(src, encoding="utf-8").read()
needle = "    container_name: gw-f1-hub\n    cap_add:\n      - NET_ADMIN\n"
if needle not in text:
    raise SystemExit("trecho cap_add do hub nao encontrado")
text = text.replace(needle, "    container_name: gw-f1-hub\n")
text = text.replace("- ./:/gateway:ro", "- %s:/gateway:ro" % gateway_dir)
open(dst, "w", encoding="utf-8").write(text)
PY
docker compose -p "$PROJECT" -f "$NOCAP" --env-file /dev/null up -d hub >/dev/null 2>&1 || true
for _ in $(seq 1 60); do
  docker logs gw-f1-hub 2>/dev/null | grep -q 'setup warn cmd=/usr/sbin/nft' && break
  sleep 1
done
NOCAP_LOG="$(docker logs gw-f1-hub 2>&1)"
[ "$(count "$NOCAP_LOG" 'setup warn cmd=/usr/sbin/nft')" -ge 1 ] && pass "sem NET_ADMIN: nft falhou" || fail "sem NET_ADMIN: nft aplicou"
if docker exec gw-f1-hub nft list table ip hub_gateway >/dev/null 2>&1; then
  fail "sem NET_ADMIN: tabela hub_gateway existe"
else
  pass "sem NET_ADMIN: tabela hub_gateway ausente"
fi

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
