#!/usr/bin/env bash
# Medicao isolada do hub gateway: direto vs via gateway, sem producao tocada.
# Nada de dado sensivel, nenhum envio externo, spans sinteticos locais.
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
N="${N:-240}"
TOKEN="gateway-local-token"
PAYLOAD="gateway-measure-payload-20261210"
WORK="/tmp/opencode/gateway-measure"
RESULTS="$WORK/results.jsonl"
PASS=0
FAIL=0

mkdir -p "$WORK"
: > "$RESULTS"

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

prod_names() {
  # -a: restart de container de producao nao e mudanca de conjunto.
  # ID junto: recreate com o mesmo nome tambem e mudanca de conjunto.
  docker ps -a --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^(anime2-|anime-sandbox-|hub$|player$|transmission$|translator$|plex$|jellyfin$|nginx$|warp$|maskbot$|couple-finance-|dt-ab-|torrent-play-|internal-mirror$|mdns$)/ {print $1, $2}' | sort
}

if [ ! -f "$COMPOSE_FILE" ]; then
  fail "compose ausente: $COMPOSE_FILE"
  printf 'RESULT PASS=%d FAIL=%d RESULTS=%s\n' "$PASS" "$FAIL" "$RESULTS"
  exit 1
fi

cleanup

# Subnet do spec e o padrao; anime-sandbox-net pode ja ocupar 172.28.0.0/16.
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
  printf 'INFO subnet do spec ocupada; fallback %s\n' "$GATEWAY_SUBNET"
  probe2="gateway-subnet-probe2-$$"
  if ! docker network create --driver bridge --subnet "$GATEWAY_SUBNET" --gateway "$GATEWAY_GATEWAY" "$probe2" >/dev/null 2>&1; then
    fail "fallback ${GATEWAY_SUBNET} tambem ocupado"
    printf 'RESULT PASS=%d FAIL=%d RESULTS=%s\n' "$PASS" "$FAIL" "$RESULTS"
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

# CPU/RSS do processo do proxy dentro do netns do hub: antes/durante/depois.
hub_snapshot() {
  dc exec -T hub python3 -c "$(cat <<'PY'
import glob, json, os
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
    print(json.dumps({"pid": 0, "cpu_ticks": 0, "rss_kb": 0, "threads": 0,
                      "hz": os.sysconf("SC_CLK_TCK")}))
else:
    fields = open("/proc/%s/stat" % pid).read().rsplit(")", 1)[1].split()
    ticks = int(fields[11]) + int(fields[12])
    rss = threads = 0
    for line in open("/proc/%s/status" % pid):
        if line.startswith("VmRSS:"):
            rss = int(line.split()[1])
        elif line.startswith("Threads:"):
            threads = int(line.split()[1])
    print(json.dumps({"pid": int(pid), "cpu_ticks": ticks, "rss_kb": rss,
                      "threads": threads, "hz": os.sysconf("SC_CLK_TCK")}))
PY
)" 2>/dev/null | tail -1
}

conntrack_count() {
  local n
  n="$(dc exec -T hub sh -c 'cat /proc/net/nf_conntrack 2>/dev/null | wc -l' 2>/dev/null | tail -1)"
  printf '%s' "${n:-0}"
}

nft_counters() {
  local chain tproxy drops
  chain="$(dc exec -T hub nft list chain ip hub_gateway prerouting 2>/dev/null || true)"
  tproxy="$(printf '%s\n' "$chain" | grep 'tproxy' | sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
  drops="$(printf '%s\n' "$chain" | grep 'drop' | sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
  printf '%s %s' "${tproxy:-0}" "${drops:-0}"
}

# Arquivo escrito pelo sink com lock: logs de docker perdem linhas sob carga.
span_count() {
  local n
  n="$(dc exec -T hub sh -c 'wc -l < /tmp/hub-gateway-spans.jsonl 2>/dev/null || echo 0' 2>/dev/null | tail -1)"
  printf '%s' "${n:-0}"
}

# O POST de span acontece na thread do relay, depois da resposta ao cliente:
# esperar o contador assentar antes de medir para nao subcontar por corrida.
wait_spans() {
  local expected="$1" i
  for i in $(seq 1 50); do
    [ "$(span_count)" -ge "$expected" ] && return 0
    sleep 0.2
  done
  return 1
}

run_load() {
  dc exec -T cliente python3 - "$1" "$N" "$PAYLOAD" > "$2" <<'PY'
import json, sys, time, urllib.request, uuid
url, n = sys.argv[1], int(sys.argv[2])
payload = sys.argv[3].encode("utf-8")
lat, errors = [], 0
for _ in range(n):
    trace = uuid.uuid4().hex
    req = urllib.request.Request(
        url, data=payload, method="POST",
        headers={"Content-Type": "text/plain",
                 "traceparent": "00-%s-%s-01" % (trace, uuid.uuid4().hex[:16])},
    )
    status = 0
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            status = resp.status
            resp.read()
        if status != 200:
            errors += 1
    except Exception:
        errors += 1
    lat.append(time.perf_counter() - t0)
ordered = sorted(lat)
def pct(p):
    if not ordered:
        return 0.0
    idx = max(0, (p * len(ordered) + 99) // 100 - 1)
    return round(ordered[idx] * 1000, 6)
print(json.dumps({"count": len(lat), "errors": errors,
                  "p50_ms": pct(50), "p99_ms": pct(99),
                  "sum_ms": round(sum(lat) * 1000, 3)}))
PY
}

scenario() {
  local mode="$1" url before during after ct counters load_out wall_start wall_end nft_packets nft_drops spans rc
  cleanup
  if [ "$mode" = "gateway" ]; then
    url="http://${VIP}:8080/echo"
    ROUTE_ENABLE=1 dc up -d >/dev/null 2>&1 || true
  else
    url="http://${ALVO_IP}:8080/echo"
    ROUTE_ENABLE=0 dc up -d >/dev/null 2>&1 || true
  fi
  if ! wait_ready; then
    fail "cenario ${mode}: ambiente nao ficou pronto"
    return
  fi

  before="$(hub_snapshot)"
  ( sleep 0.3; hub_snapshot > "$WORK/during-${mode}.json" ) &
  local sampler=$!
  wall_start="$(date +%s.%N)"
  load_out="$WORK/load-${mode}.json"
  run_load "$url" "$load_out"
  rc=$?
  wall_end="$(date +%s.%N)"
  wait "$sampler" || true
  during="$(cat "$WORK/during-${mode}.json")"
  after="$(hub_snapshot)"
  ct="$(conntrack_count)"
  counters="$(nft_counters)"
  nft_packets="$(printf '%s' "$counters" | awk '{print $1}')"
  nft_drops="$(printf '%s' "$counters" | awk '{print $2}')"
  if [ "$mode" = "gateway" ]; then
    wait_spans "$N" || fail "gateway: spans nao assentaram em 10 s"
  fi
  spans="$(span_count)"

  python3 - "$mode" "$before" "$during" "$after" "$ct" "$nft_packets" "$nft_drops" \
    "$wall_start" "$wall_end" "$load_out" "$RESULTS" "$rc" "$spans" <<'PY' >> "$RESULTS"
import json, sys
mode, before, during, after, ct, nft, drops, t0, t1, load_out, results, rc, spans = sys.argv[1:]
load = json.load(open(load_out))
row = {
    "mode": mode, "requests": load["count"], "errors": load["errors"],
    "p50_ms": load["p50_ms"], "p99_ms": load["p99_ms"], "sum_ms": load["sum_ms"],
    "wall_s": round(float(t1) - float(t0), 3), "load_rc": int(rc),
    "hub_before": json.loads(before), "hub_during": json.loads(during),
    "hub_after": json.loads(after), "conntrack": int(ct),
    "nft_packets": int(nft), "nft_drops": int(drops), "spans": int(spans),
}
print(json.dumps(row, sort_keys=True))
PY

  if [ "$rc" -ne 0 ]; then
    fail "cenario ${mode}: carga saiu com ${rc}"
  else
    pass "cenario ${mode}: carga concluida (${N} requests)"
  fi
  local errs
  errs="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["errors"])' "$load_out")"
  [ "$errs" -eq 0 ] && pass "cenario ${mode}: zero erros" || fail "cenario ${mode}: ${errs} erros"

  local proxy_log
  proxy_log="$(logs hub)"
  local all_log
  all_log="$(all_logs)"
  [ "$(count "$all_log" "$PAYLOAD")" -eq 0 ] && pass "${mode}: payload ausente em log (todos os servicos)" || fail "${mode}: payload vazou em log"
  [ "$(count "$all_log" "$TOKEN")" -eq 0 ] && pass "${mode}: token ausente em log (todos os servicos)" || fail "${mode}: token vazou em log"
  if [ "$mode" = "gateway" ]; then
    [ "$(count "$(logs route-init)" "ROUTE add ${VIP}/32 via ${HUB_IP}")" -ge 1 ] && pass "gateway: rota /32 injetada" || fail "gateway: rota /32 ausente"
    [ "$(count "$proxy_log" "original_dst=${VIP}:8080")" -ge 1 ] && pass "gateway: original_dst registrado" || fail "gateway: original_dst ausente"
    [ "$(count "$proxy_log" 'via=original_dst')" -ge 1 ] && pass "gateway: relay usou destino original" || fail "gateway: relay ignorou destino"
    [ "$spans" -eq "$N" ] && pass "gateway: ${spans} spans ingeridos" || fail "gateway: ${spans} spans (esperado ${N})"
    [ "${nft_packets:-0}" -ge 1 ] && pass "gateway: contador tproxy ${nft_packets}" || fail "gateway: contador tproxy zerado"
    [ "${nft_drops:-0}" -eq 0 ] && pass "gateway: zero drops na regra de loop" || fail "gateway: ${nft_drops} drops"
  else
    [ "$(count "$(logs route-init)" 'ROUTE skipped')" -ge 1 ] && pass "direto: rota /32 nao injetada" || fail "direto: rota injetada"
    [ "$(count "$proxy_log" 'original_dst=')" -eq 0 ] && pass "direto: hub nao interceptou" || fail "direto: hub interceptou"
    [ "$spans" -eq 0 ] && pass "direto: nenhum span" || fail "direto: ${spans} spans inesperados"
    [ "${nft_packets:-0}" -eq 0 ] && pass "direto: contador tproxy zerado" || fail "direto: contador tproxy ${nft_packets}"
  fi
}

request_probe() {
  dc exec -T cliente python3 - "$1" <<'PY'
import sys, urllib.request
try:
    with urllib.request.urlopen("http://%s:8080/echo" % sys.argv[1],
                                data=b"probe", timeout=4) as r:
        print("STATUS", r.status)
except Exception as exc:
    print("STATUS ERR", type(exc).__name__)
PY
}

# Negativo A: sem rota /32, o VIP nao e interceptado.
cleanup
ROUTE_ENABLE=0 dc up -d >/dev/null 2>&1 || true
wait_ready || fail "sem rota: ambiente nao ficou pronto"
NEG_OUT="$(request_probe "$VIP")"
printf '%s\n' "$NEG_OUT"
[ "$(count "$NEG_OUT" 'STATUS ERR URLError')" -eq 1 ] && pass "sem rota: cliente bloqueado por URLError" || fail "sem rota: excecao inesperada ou conexao estabelecida"
[ "$(count "$(logs hub)" 'original_dst=')" -eq 0 ] && pass "sem rota: hub sem original_dst" || fail "sem rota: hub registrou original_dst"
[ "$(span_count)" -eq 0 ] && pass "sem rota: nenhum span" || fail "sem rota: span gerado"
cleanup

# Negativo B: sem NET_ADMIN o hub nao aplica a regra nft.
NOCAP="$WORK/compose-no-cap.yml"
sed -e 's/- NET_ADMIN/- CHOWN/' \
    -e "s|- ./:/gateway:ro|- $ROOT/gateway:/gateway:ro|g" \
    "$COMPOSE_FILE" > "$NOCAP"
docker compose -p "$PROJECT" -f "$NOCAP" up -d hub >/dev/null 2>&1 || true
for i in $(seq 1 60); do
  docker logs gateway-hub 2>/dev/null | grep -q 'setup warn cmd=/usr/sbin/nft' && break
  sleep 1
done
NOCAP_LOG="$(docker logs gateway-hub 2>&1)"
[ "$(count "$NOCAP_LOG" 'setup warn cmd=/usr/sbin/nft')" -ge 1 ] && pass "sem NET_ADMIN: nft falhou" || fail "sem NET_ADMIN: nft aplicou regra"
if docker exec gateway-hub nft list table ip hub_gateway >/dev/null 2>&1; then
  fail "sem NET_ADMIN: tabela hub_gateway existe"
else
  pass "sem NET_ADMIN: tabela hub_gateway ausente"
fi
cleanup

# Negativo C: sem regra nft nao ha interceptacao nem span, mesmo com a rota.
EMPTY_NFT="$WORK/empty-nftables.conf"
: > "$EMPTY_NFT"
OVERRIDE="$WORK/compose-no-nft.yml"
cat > "$OVERRIDE" <<EOF
services:
  hub:
    volumes:
      - ${EMPTY_NFT}:/gateway/nftables.conf:ro
EOF
ROUTE_ENABLE=1 docker compose -p "$PROJECT" -f "$COMPOSE_FILE" -f "$OVERRIDE" up -d >/dev/null 2>&1 || true
wait_ready || fail "sem regra nft: ambiente nao ficou pronto"
NO_NFT_OUT="$(request_probe "$VIP")"
printf '%s\n' "$NO_NFT_OUT"
[ "$(count "$NO_NFT_OUT" 'STATUS ERR URLError')" -eq 1 ] && pass "sem regra nft: cliente bloqueado por URLError" || fail "sem regra nft: excecao inesperada ou conexao estabelecida"
[ "$(count "$(logs hub)" 'original_dst=')" -eq 0 ] && pass "sem regra nft: hub sem original_dst" || fail "sem regra nft: hub registrou original_dst"
[ "$(span_count)" -eq 0 ] && pass "sem regra nft: nenhum span" || fail "sem regra nft: span gerado"
cleanup

# Celulas principais: direto e via gateway.
scenario direct
scenario gateway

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

printf 'RESULT PASS=%d FAIL=%d RESULTS=%s\n' "$PASS" "$FAIL" "$RESULTS"
[ "$FAIL" -eq 0 ]
