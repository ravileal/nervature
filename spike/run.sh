#!/usr/bin/env bash
# Medição isolada do spike TPROXY: direto vs tproxy, com e sem span sintético local.
# Nenhum dado sensivel, nenhum envio externo, nenhuma producao tocada.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT/spike/docker-compose.yml"
PROJECT="spike-tproxy"
NETWORK="spike-tproxy-net"
VIP="172.30.7.100"
TARGET_IP="172.30.7.3"
N="${N:-200}"
WORK="/tmp/opencode/tproxy-measure"
RESULTS="$WORK/results.jsonl"
PASS=0
FAIL=0

mkdir -p "$WORK"
: > "$RESULTS"

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
count() { printf '%s' "$1" | grep -c "$2" || true; }

dc() { docker compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"; }

cleanup() {
  dc down -v --remove-orphans >/dev/null 2>&1 || true
  docker network rm "$NETWORK" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Apenas nomes de producao conhecidos: containers efemeros de debug nao entram.
prod_names() {
  docker ps --format '{{.Names}}' | grep -E '^(anime2-|anime-sandbox-|hub$|player$|transmission$|translator$|plex$|jellyfin$|nginx$|warp$|maskbot$|couple-finance-|dt-ab-|torrent-play-|internal-mirror$|mdns$)' | sort
}

cleanup
PROD_BEFORE="$(prod_names)"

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

proxy_sample() {
  dc exec -T spike-proxy python3 -c "$(cat <<'PY'
import glob, json, os
pid = None
for path in glob.glob("/proc/[0-9]*/cmdline"):
    try:
        cmd = open(path, "rb").read().replace(b"\0", b" ").decode("utf-8", "replace")
    except OSError:
        continue
    if "proxy.py" in cmd:
        pid = path.split("/")[2]
        break
if pid is None:
    print(json.dumps({"pid": 0, "cpu_ticks": 0, "rss_kb": 0, "hz": os.sysconf("SC_CLK_TCK")}))
else:
    fields = open("/proc/%s/stat" % pid).read().rsplit(")", 1)[1].split()
    utime, stime = int(fields[11]), int(fields[12])
    rss = 0
    for line in open("/proc/%s/status" % pid):
        if line.startswith("VmRSS:"):
            rss = int(line.split()[1])
            break
    print(json.dumps({"pid": int(pid), "cpu_ticks": utime + stime,
                      "rss_kb": rss, "hz": os.sysconf("SC_CLK_TCK")}))
PY
)" 2>/dev/null | tail -1
}

conntrack_count() {
  local n
  n="$(dc exec -T spike-proxy conntrack -L 2>/dev/null | wc -l)"
  if [ "$n" -eq 0 ]; then
    n="$(dc exec -T spike-proxy sh -c 'cat /proc/net/nf_conntrack 2>/dev/null | wc -l' 2>/dev/null | tail -1)"
    printf '%s' "${n:-0} fallback=/proc/net/nf_conntrack"
  else
    printf '%s' "$n"
  fi
}

nft_counter_packets() {
  local n
  n="$(dc exec -T spike-proxy sh -c 'nft list chain ip spike_tproxy prerouting 2>/dev/null' | sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
  printf '%s' "${n:-0}"
}

# Contador da regra `counter drop`: trafego nao interceptado que chegou ao VIP.
nft_drop_packets() {
  local n
  n="$(dc exec -T spike-proxy sh -c 'nft list chain ip spike_tproxy prerouting 2>/dev/null' | grep 'drop' | sed -n 's/.*counter packets \([0-9][0-9]*\) bytes.*/\1/p' | head -1)"
  printf '%s' "${n:-0}"
}

run_load() {
  local url="$1" span="$2" out="$3"
  docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T spike-client \
    python3 - "$url" "$N" "$span" > "$out" <<'PY'
import json, sys, time, urllib.request, uuid
url, n, span = sys.argv[1], int(sys.argv[2]), sys.argv[3] == "1"
payload = b"spike-load-payload-20261209"
lat, errors, spans = [], 0, []
for _ in range(n):
    status = 0
    t0 = time.perf_counter()
    try:
        req = urllib.request.Request(url, data=payload, method="POST",
                                     headers={"Content-Type": "text/plain"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            status = resp.status
            resp.read()
        if status != 200:
            errors += 1
    except Exception:
        errors += 1
    dt = time.perf_counter() - t0
    lat.append(dt)
    if span:
        spans.append(json.dumps({
            "trace_id": uuid.uuid4().hex,
            "span_id": uuid.uuid4().hex[:16],
            "name": "spike.client.request",
            "duration_ns": int(dt * 1000000000),
            "status": "ok" if status == 200 else "error",
        }, separators=(",", ":")))
if span:
    with open("/tmp/spike_spans.jsonl", "w") as fh:
        fh.write("\n".join(spans) + "\n")
ordered = sorted(lat)
def pct(p):
    if not ordered:
        return 0.0
    idx = max(0, (p * len(ordered) + 99) // 100 - 1)
    return round(ordered[idx] * 1000, 6)
print(json.dumps({"count": len(lat), "errors": errors,
                  "p50_ms": pct(50), "p99_ms": pct(99),
                  "sum_ms": round(sum(lat) * 1000, 3),
                  "spans_written": len(spans)}))
PY
}

scenario() {
  local mode="$1" span="$2" url before during after ct nft drops load_out wall_start wall_end
  cleanup
  if [ "$mode" = "tproxy" ]; then
    url="http://${VIP}:8080/echo"
    TPROXY_ENABLE=1 dc up -d >/dev/null 2>&1
  else
    url="http://${TARGET_IP}:8080/echo"
    TPROXY_ENABLE=0 dc up -d >/dev/null 2>&1
  fi
  if ! wait_ready; then
    fail "cenário ${mode}/span=${span}: ambiente não ficou pronto"
    return
  fi

  before="$(proxy_sample)"
  ( sleep 0.3; proxy_sample > "$WORK/during-${mode}-${span}.json" ) &
  local sampler=$!
  wall_start="$(date +%s.%N)"
  load_out="$WORK/load-${mode}-${span}.json"
  run_load "$url" "$span" "$load_out"
  local load_rc=$?
  wall_end="$(date +%s.%N)"
  wait "$sampler" || true
  during="$(cat "$WORK/during-${mode}-${span}.json")"
  after="$(proxy_sample)"
  ct="$(conntrack_count)"
  nft="$(nft_counter_packets)"
  drops="$(nft_drop_packets)"

  python3 - "$mode" "$span" "$before" "$during" "$after" "$ct" "$nft" "$drops" \
    "$wall_start" "$wall_end" "$load_out" "$RESULTS" "$load_rc" <<'PY' >> "$RESULTS"
import json, sys
mode, span, before, during, after, ct, nft, drops, t0, t1, load_out, results, rc = sys.argv[1:]
load = json.load(open(load_out))
row = {
    "mode": mode, "span": span == "1", "requests": load["count"],
    "errors": load["errors"], "p50_ms": load["p50_ms"], "p99_ms": load["p99_ms"],
    "sum_ms": load["sum_ms"], "wall_s": round(float(t1) - float(t0), 3),
    "spans_written": load["spans_written"], "load_rc": int(rc),
    "proxy_before": json.loads(before), "proxy_during": json.loads(during),
    "proxy_after": json.loads(after),
    "conntrack": ct, "nft_counter_packets": int(nft or 0),
    "nft_drop_packets": int(drops or 0),
}
print(json.dumps(row, sort_keys=True))
PY

  if [ "$load_rc" -ne 0 ]; then
    fail "cenário ${mode}/span=${span}: carga saiu com ${load_rc}"
  else
    pass "cenário ${mode}/span=${span}: carga concluída (${N} requests)"
  fi
  local written
  written="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["spans_written"])' "$load_out")"
  if [ "$span" = "1" ]; then
    [ "$written" -eq "$N" ] && pass "span sintético local ${mode}: ${written} JSON" || fail "span sintético local ${mode}: ${written} JSON"
  else
    [ "$written" -eq 0 ] && pass "sem span ${mode}: nenhum JSON local" || fail "sem span ${mode}: ${written} JSON inesperados"
  fi
}

# Negativo A: sem NET_ADMIN o proxy não aplica a regra nft.
NOCAP="$WORK/compose-no-cap.yml"
sed -e 's/- NET_ADMIN/- CHOWN/' \
    -e "s|- ./:/spike:ro|- $ROOT/spike:/spike:ro|g" \
    "$COMPOSE_FILE" > "$NOCAP"
docker compose -p "$PROJECT" -f "$NOCAP" up -d spike-proxy >/dev/null 2>&1 || true
for i in $(seq 1 60); do docker logs spike-proxy 2>/dev/null | grep -q 'setup warn cmd=/usr/sbin/nft' && break; sleep 1; done
NOCAP_LOG="$(docker logs spike-proxy 2>&1)"
[ "$(count "$NOCAP_LOG" 'setup warn cmd=/usr/sbin/nft')" -ge 1 ] && pass "sem NET_ADMIN: nft falhou ao aplicar regra" || fail "sem NET_ADMIN: nft aplicou regra"
if docker exec spike-proxy nft list table ip spike_tproxy >/dev/null 2>&1; then
  fail "sem NET_ADMIN: tabela spike_tproxy existe"
else
  pass "sem NET_ADMIN: tabela spike_tproxy ausente"
fi
cleanup

# Negativo B: sem regra, o cliente não passa pelo proxy e o alvo não recebe.
TPROXY_ENABLE=0 dc up -d >/dev/null 2>&1
wait_ready || fail "sem regra: ambiente não ficou pronto"
NEG_OUT="$(docker compose -p "$PROJECT" -f "$COMPOSE_FILE" exec -T spike-client python3 -c '
import sys, urllib.request
try:
    with urllib.request.urlopen("http://'${VIP}':8080/echo", data=b"probe", timeout=3) as r:
        print("STATUS", r.status)
except Exception as e:
    print("STATUS", "ERR", type(e).__name__)
' 2>&1)"
printf '%s\n' "$NEG_OUT"
[ "$(count "$NEG_OUT" 'STATUS ERR')" -eq 1 ] && pass "sem regra: cliente bloqueado" || fail "sem regra: cliente conectou"
[ "$(count "$(dc logs spike-proxy 2>&1)" 'original_dst=')" -eq 0 ] && pass "sem regra: proxy não recebeu tráfego" || fail "sem regra: proxy recebeu tráfego"
[ "$(count "$(dc logs spike-target 2>&1)" 'request method=')" -eq 0 ] && pass "sem regra: alvo não recebeu payload" || fail "sem regra: alvo recebeu payload"
cleanup

# Quatro células: direto/tproxy × sem/com span local.
scenario direct 0
scenario direct 1
scenario tproxy 0
scenario tproxy 1

cleanup
PROD_AFTER="$(prod_names)"
[ "$PROD_BEFORE" = "$PROD_AFTER" ] && pass "nenhum container de produção tocado" || fail "conjunto de containers de produção mudou"
if docker network inspect "$NETWORK" >/dev/null 2>&1; then
  fail "rede spike-tproxy-net não removida"
else
  pass "rede spike-tproxy-net removida no cleanup"
fi

printf 'RESULT PASS=%d FAIL=%d RESULTS=%s\n' "$PASS" "$FAIL" "$RESULTS"
[ "$FAIL" -eq 0 ]
