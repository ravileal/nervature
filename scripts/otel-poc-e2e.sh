#!/usr/bin/env bash
# E2E da POC OTel: POC=off (baseline), A (proxy injeta, mock /echo) e C (/child com span filho).
set -euo pipefail
cd "$(dirname "$0")/.."

MODE="${POC:-off}"
case "$MODE" in
  off|A|C) ;;
  *) echo "FALHA: POC deve ser off, A ou C (recebido: $MODE)" >&2; exit 1 ;;
esac

CARGO="${CARGO:-cargo}"
BIN="target/debug/nervature"
MOCK_BIN="target/debug/otel-poc-mock"
HUB_PORT="${HUB_PORT:-18097}"
PROXY_PORT="${PROXY_PORT:-18102}"
MOCK_PORT="${MOCK_PORT:-18103}"
COMPOSE="docker-compose.otel-poc.yml"
PROJECT="nervature-otel-poc"
TMPDIR="$(mktemp -d)"
HUB_PID=""
MOCK_PID=""
CLK_TCK="$(getconf CLK_TCK)"

cpu_ticks() {
  awk '{print $14 + $15}' "/proc/$1/stat"
}

cleanup() {
  set +e
  for pid in "$HUB_PID" "$MOCK_PID"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null
      wait "$pid" 2>/dev/null
    fi
  done
  docker compose -f "$COMPOSE" -p "$PROJECT" down -v >/dev/null 2>&1
  rm -rf "$TMPDIR"
}
trap cleanup EXIT

"$CARGO" build --quiet --bin nervature --bin otel-poc-mock

docker compose -f "$COMPOSE" -p "$PROJECT" up -d jaeger >/dev/null
jaeger_ready=0
for _ in $(seq 1 100); do
  if curl -fsS http://127.0.0.1:16686/api/services >/dev/null 2>&1; then
    jaeger_ready=1
    break
  fi
  sleep 0.1
done
if [ "$jaeger_ready" -ne 1 ]; then
  echo "FALHA: API do Jaeger não ficou pronta" >&2
  exit 1
fi

# O mock roda nos três modos; só A e C ligam o POC nele (é quem cria o span filho).
if [ "$MODE" = "off" ]; then
  env -u NERVATURE_OTEL_POC -u NERVATURE_OTEL_SAMPLE -u OTEL_EXPORTER_OTLP_ENDPOINT \
    OTEL_POC_MOCK_PORT="$MOCK_PORT" "$MOCK_BIN" >"$TMPDIR/mock.log" 2>&1 &
else
  NERVATURE_OTEL_POC=1 \
  NERVATURE_OTEL_SAMPLE=1.0 \
  OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
  OTEL_POC_MOCK_PORT="$MOCK_PORT" \
    "$MOCK_BIN" >"$TMPDIR/mock.log" 2>&1 &
fi
MOCK_PID=$!

cat >"$TMPDIR/proxy.json" <<JSON
{"listen_port":$PROXY_PORT,"destinations":{"mock":"127.0.0.1:$MOCK_PORT"},"ports":{"$PROXY_PORT":"mock"}}
JSON

if [ "$MODE" = "off" ]; then
  env -u NERVATURE_OTEL_POC -u NERVATURE_OTEL_SAMPLE -u OTEL_EXPORTER_OTLP_ENDPOINT \
    "$BIN" --port "$HUB_PORT" --db "$TMPDIR/hub.db" --proxy-config "$TMPDIR/proxy.json" \
    >"$TMPDIR/hub.log" 2>&1 &
else
  NERVATURE_OTEL_POC=1 \
  NERVATURE_OTEL_SAMPLE=1.0 \
  OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
    "$BIN" --port "$HUB_PORT" --db "$TMPDIR/hub.db" --proxy-config "$TMPDIR/proxy.json" \
    >"$TMPDIR/hub.log" 2>&1 &
fi
HUB_PID=$!

for label_and_pid in "mock:$MOCK_PID" "hub:$HUB_PID"; do
  label="${label_and_pid%%:*}"
  pid="${label_and_pid#*:}"
  ready=0
  for _ in $(seq 1 100); do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "FALHA: $label saiu antes de ficar pronto" >&2
      cat "$TMPDIR/$label.log" >&2
      exit 1
    fi
    if [ "$label" = "mock" ]; then
      curl -fsS "http://127.0.0.1:$MOCK_PORT/echo" >/dev/null 2>&1 && ready=1 && break
    else
      curl -fsS "http://127.0.0.1:$HUB_PORT/health" >/dev/null 2>&1 && ready=1 && break
    fi
    sleep 0.1
  done
  if [ "$ready" -ne 1 ]; then
    echo "FALHA: $label não ficou pronto" >&2
    cat "$TMPDIR/$label.log" >&2
    exit 1
  fi
done
# Prontidão por TCP: um request HTTP aqui criaria um client span extra e quebraria a contagem.
proxy_ready=0
for _ in $(seq 1 100); do
  if (echo >"/dev/tcp/127.0.0.1/$PROXY_PORT") >/dev/null 2>&1; then
    proxy_ready=1
    break
  fi
  sleep 0.1
done
if [ "$proxy_ready" -ne 1 ]; then
  echo "FALHA: proxy não encaminhou para o mock" >&2
  cat "$TMPDIR/hub.log" >&2
  exit 1
fi

assert_http() {
  local code="${1%% *}"
  case "$code" in
    2??) ;;
    *) echo "FALHA: HTTP $code inesperado" >&2; exit 1 ;;
  esac
}

SUB_PATH="/echo"
[ "$MODE" = "C" ] && SUB_PATH="/child"

rss_before="$(ps -o rss= -p "$HUB_PID" | tr -d ' ')"
cpu_before="$(cpu_ticks "$HUB_PID")"
: >"$TMPDIR/latency.txt"
: >"$TMPDIR/rss.txt"
: >"$TMPDIR/cpu.txt"
: >"$TMPDIR/bodies.txt"
REQUESTS=0

proxy_request() {
  local out
  out="$(curl -fsS -o "$TMPDIR/body.txt" -w '%{http_code} %{time_total}' \
    "http://127.0.0.1:$PROXY_PORT$SUB_PATH")"
  assert_http "$out"
  cat "$TMPDIR/body.txt" >>"$TMPDIR/bodies.txt"
  printf '\n' >>"$TMPDIR/bodies.txt"
  printf '%s\n' "${out##* }"
}

# Par de warmup antes do burst (amostra pré-burst).
warm_ms="$(python3 -c 'import sys; a=[float(x) for x in sys.argv[1:]]; print(sum(a)/len(a))' \
  "$(proxy_request)" "$(proxy_request)")"
REQUESTS=$((REQUESTS + 2))
rss_before_warm="$(ps -o rss= -p "$HUB_PID" | tr -d ' ')"

for _ in $(seq 1 5); do
  ms="$(proxy_request)"
  printf '%s\n' "$ms" >>"$TMPDIR/latency.txt"
  ps -o rss= -p "$HUB_PID" | tr -d ' ' >>"$TMPDIR/rss.txt"
  cpu_ticks "$HUB_PID" >>"$TMPDIR/cpu.txt"
  REQUESTS=$((REQUESTS + 1))
done

cpu_during="$(cpu_ticks "$HUB_PID")"
# Par "depois", também request real e contabilizado antes da consulta final.
after_ms="$(python3 -c 'import sys; a=[float(x) for x in sys.argv[1:]]; print(sum(a)/len(a))' \
  "$(proxy_request)" "$(proxy_request)")"
REQUESTS=$((REQUESTS + 2))
cpu_after="$(cpu_ticks "$HUB_PID")"
rss_after="$(ps -o rss= -p "$HUB_PID" | tr -d ' ')"

# Export é assíncrono: espera até o número de spans canônicos bater os requests emitidos.
if [ "$MODE" != "off" ]; then
  exported=0
  for _ in $(seq 1 150); do
    found="$(curl -sS 'http://127.0.0.1:16686/api/traces?service=nervature' | python3 -c '
import json, sys
data = json.load(sys.stdin)
spans = [s for t in (data.get("data") or []) for s in t.get("spans", [])]
names = [s.get("operationName") for s in spans]
expected = int(sys.argv[1])
mode = sys.argv[2]
client_ok = names.count("nervature.proxy.client") == expected
child_ok = (names.count("nervature.mock.server") == 0 if mode == "A"
            else names.count("nervature.mock.server") == expected)
print("1" if client_ok and child_ok else "0")
' "$REQUESTS" "$MODE")"
    if [ "$found" = "1" ]; then
      exported=1
      break
    fi
    sleep 0.1
  done
  if [ "$exported" -ne 1 ]; then
    echo "FALHA: spans canônicos não chegaram ao Jaeger em 15s" >&2
    cat "$TMPDIR/hub.log" "$TMPDIR/mock.log" >&2
    exit 1
  fi
else
  sleep 2
fi

python3 - "$MODE" "$TMPDIR/latency.txt" "$TMPDIR/rss.txt" "$TMPDIR/cpu.txt" \
  "$TMPDIR/bodies.txt" "$rss_before" "$rss_before_warm" "$rss_after" \
  "$cpu_before" "$cpu_during" "$cpu_after" "$CLK_TCK" "$warm_ms" "$after_ms" "$REQUESTS" <<'PY'
import json, math, re, statistics, sys, urllib.request

(mode, lat_path, rss_path, cpu_path, bodies_path, rss_before, rss_warm,
 rss_after, cpu_before, cpu_during, cpu_after, clk_tck, warm_ms, after_ms,
 requests) = sys.argv[1:]
requests = int(requests)
clk_tck = float(clk_tck)
samples = [float(line) for line in open(lat_path)]
# nearest-rank: com n=5 o índice é 4 (o máximo). O estimador anterior usava 3 e descartava a cauda.
p99_index = math.ceil(0.99 * len(samples)) - 1
assert p99_index >= int(0.99 * (len(samples) - 1)), "p99 não pode subestimar a cauda"
bodies = [json.loads(line) for line in open(bodies_path) if line.strip()]
rss_during = statistics.median(int(line) for line in open(rss_path))
cpu_ticks = [int(line) for line in open(cpu_path)]
cpu_during_sample = statistics.median(cpu_ticks) if cpu_ticks else int(cpu_during)
cpu = lambda t: round((int(t) - int(cpu_before)) / clk_tck, 6)
payload = json.load(
    urllib.request.urlopen("http://127.0.0.1:16686/api/traces?service=nervature", timeout=5)
)
spans = [s for t in (payload.get("data") or []) for s in t.get("spans", [])]
client = [s for s in spans if s.get("operationName") == "nervature.proxy.client"]
child = [s for s in spans if s.get("operationName") == "nervature.mock.server"]
handlers = [s for s in spans if s.get("operationName") in
            ("nervature.get_trace", "nervature.ingest_event")]
client_by_trace = {s.get("traceID"): s.get("spanID") for s in client}
durations = [s.get("duration", 0) for s in client]
result = {
    "mode": mode,
    "requests": requests,
    "p50_ms": round(statistics.median(samples) * 1000, 3),
    "p99_ms": round(sorted(samples)[p99_index] * 1000, 3),
    "rss_kb": {"antes": int(rss_before), "durante": int(rss_during), "depois": int(rss_after)},
    "cpu_s": {
        "antes": 0.0,
        "durante": round((cpu_during_sample - int(cpu_before)) / clk_tck, 6),
        "depois": cpu(cpu_after),
    },
    "clk_tck": int(clk_tck),
    "client_spans": len(client),
    "child_spans": len(child),
    "client_span_duration_us": round(statistics.median(durations), 1) if durations else None,
    "warmup_ms": round(float(warm_ms) * 1000, 3),
    "after_ms": round(float(after_ms) * 1000, 3),
}

valid_tp = re.compile(r"00-[0-9a-f]{32}-[0-9a-f]{16}-0[1f]\Z")
if mode == "off":
    assert len(bodies) == requests, (len(bodies), requests)
    assert all(not body.get("traceparent") for body in bodies), bodies[:2]
    assert not client and not child and not handlers, (len(client), len(child), len(handlers))
    result["RED"] = True
elif mode == "A":
    assert len(bodies) == requests, (len(bodies), requests)
    assert all(valid_tp.fullmatch(body.get("traceparent", "")) for body in bodies), bodies[:2]
    assert len(client) == requests and len(client_by_trace) == requests, len(client)
    assert not child and not handlers, (len(child), len(handlers))
    result["GREEN"] = True
    result["traceparent_present"] = True
else:
    assert len(bodies) == requests, (len(bodies), requests)
    assert len(client) == requests and len(client_by_trace) == requests, len(client)
    assert len(child) == requests, len(child)
    for body in bodies:
        trace_id, span_id, parent_id = body["trace_id"], body["span_id"], body["parent_id"]
        assert re.fullmatch(r"[0-9a-f]{32}", trace_id), trace_id
        assert re.fullmatch(r"[0-9a-f]{16}", span_id), span_id
        assert client_by_trace.get(trace_id) == parent_id, (body, client_by_trace.get(trace_id))
        assert (trace_id, span_id) in {(s.get("traceID"), s.get("spanID")) for s in child}, body
        references = [r for s in child if s.get("traceID") == trace_id
                      for r in s.get("references", []) if r.get("refType") == "CHILD_OF"]
        assert any(r.get("spanID") == parent_id for r in references), (body, references)
    assert not handlers, len(handlers)
    result["GREEN"] = True
    result["parent_id_matches_client_span"] = True
print(json.dumps(result))
PY
