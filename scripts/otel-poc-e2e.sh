#!/usr/bin/env bash
# E2E da POC OTel: POC=off (RED, nenhum trace) e POC=on (GREEN, spans OTLP no Jaeger).
set -euo pipefail
cd "$(dirname "$0")/.."

MODE="${POC:-off}"
CARGO="${CARGO:-cargo}"
BIN="target/debug/nervature"
PORT="${PORT:-18097}"
COMPOSE="docker-compose.otel-poc.yml"
PROJECT="nervature-otel-poc"
TMPDIR="$(mktemp -d)"
HUB_PID=""

cleanup() {
  set +e
  if [ -n "$HUB_PID" ] && kill -0 "$HUB_PID" 2>/dev/null; then
    kill -TERM "$HUB_PID" 2>/dev/null
    wait "$HUB_PID" 2>/dev/null
  fi
  docker compose -f "$COMPOSE" -p "$PROJECT" down -v >/dev/null 2>&1
  rm -rf "$TMPDIR"
}
trap cleanup EXIT

"$CARGO" build --bin nervature --quiet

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

if [ "$MODE" = "on" ]; then
  NERVATURE_OTEL_POC=1 \
  NERVATURE_OTEL_SAMPLE=1.0 \
  OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317 \
    "$BIN" --port "$PORT" --db "$TMPDIR/hub.db" >"$TMPDIR/hub.log" 2>&1 &
else
  env -u NERVATURE_OTEL_POC -u NERVATURE_OTEL_SAMPLE -u OTEL_EXPORTER_OTLP_ENDPOINT \
    "$BIN" --port "$PORT" --db "$TMPDIR/hub.db" >"$TMPDIR/hub.log" 2>&1 &
fi
HUB_PID=$!

hub_ready=0
for _ in $(seq 1 100); do
  if ! kill -0 "$HUB_PID" 2>/dev/null; then
    echo "FALHA: hub saiu antes do /health" >&2
    cat "$TMPDIR/hub.log" >&2
    exit 1
  fi
  if curl -fsS "http://127.0.0.1:$PORT/health" >/dev/null 2>&1; then
    hub_ready=1
    break
  fi
  sleep 0.1
done
if [ "$hub_ready" -ne 1 ]; then
  echo "FALHA: /health não respondeu" >&2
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

# Setup: tópico real para que POST /events retorne 202 (sem "-f" um 404 passaria batido).
topic_status="$(curl -fsS -o /dev/null -w '%{http_code}' -X POST \
  -H 'content-type: application/json' -d '{"name":"otel-poc"}' \
  "http://127.0.0.1:$PORT/topics")"
assert_http "$topic_status"

rss_before="$(ps -o rss= -p "$HUB_PID" | tr -d ' ')"
: >"$TMPDIR/latency.txt"
: >"$TMPDIR/rss.txt"
REQUESTS=0

# Par de warmup: amostra de latência pré-burst e request real (entra na contagem).
warm_trace="$(curl -fsS -o /dev/null -w '%{http_code} %{time_total}' "http://127.0.0.1:$PORT/trace?tvdb=371310")"
warm_event="$(curl -fsS -o /dev/null -w '%{http_code} %{time_total}' -X POST \
  -H 'content-type: application/json' -d '{"text":"otel poc warmup"}' \
  "http://127.0.0.1:$PORT/events/otel-poc")"
assert_http "$warm_trace"
assert_http "$warm_event"
warm_ms="$(python3 -c 'import sys; print((float(sys.argv[1].split()[1]) + float(sys.argv[2].split()[1])) / 2)' "$warm_trace" "$warm_event")"
REQUESTS=$((REQUESTS + 2))

for _ in $(seq 1 5); do
  trace="$(curl -fsS -o /dev/null -w '%{http_code} %{time_total}' "http://127.0.0.1:$PORT/trace?tvdb=371310")"
  event="$(curl -fsS -o /dev/null -w '%{http_code} %{time_total}' -X POST \
    -H 'content-type: application/json' -d '{"text":"otel poc"}' \
    "http://127.0.0.1:$PORT/events/otel-poc")"
  assert_http "$trace"
  assert_http "$event"
  printf '%s %s\n' "${trace##* }" "${event##* }" >>"$TMPDIR/latency.txt"
  ps -o rss= -p "$HUB_PID" | tr -d ' ' >>"$TMPDIR/rss.txt"
  REQUESTS=$((REQUESTS + 2))
done

# O par "depois" também é request real e entra na contagem antes da consulta final.
after_trace="$(curl -fsS -o /dev/null -w '%{http_code} %{time_total}' "http://127.0.0.1:$PORT/trace?tvdb=371310")"
after_event="$(curl -fsS -o /dev/null -w '%{http_code} %{time_total}' -X POST \
  -H 'content-type: application/json' -d '{"text":"otel poc after"}' \
  "http://127.0.0.1:$PORT/events/otel-poc")"
assert_http "$after_trace"
assert_http "$after_event"
after_ms="$(python3 -c 'import sys; print((float(sys.argv[1].split()[1]) + float(sys.argv[2].split()[1])) / 2)' "$after_trace" "$after_event")"
REQUESTS=$((REQUESTS + 2))
if [ "$MODE" = "on" ]; then
  exported=0
  for _ in $(seq 1 150); do
    found="$(curl -sS 'http://127.0.0.1:16686/api/traces?service=nervature' | python3 -c '
import json, sys
data = json.load(sys.stdin)
spans = [s for t in (data.get("data") or []) for s in t.get("spans", [])]
names = [s.get("operationName") for s in spans]
ids = {s.get("traceID", "") for s in spans}
expected = int(sys.argv[1])
canonical = ("nervature.get_trace", "nervature.ingest_event")
ready = all(names.count(n) == expected // 2 for n in canonical) and len(ids) == expected
print("1" if ready else "0")
' "$REQUESTS")"
    if [ "$found" = "1" ]; then
      exported=1
      break
    fi
    sleep 0.1
  done
  if [ "$exported" -ne 1 ]; then
    echo "FALHA: spans não chegaram ao Jaeger em 15s" >&2
    cat "$TMPDIR/hub.log" >&2
    exit 1
  fi
else
  sleep 2
fi
rss_after="$(ps -o rss= -p "$HUB_PID" | tr -d ' ')"

python3 - "$MODE" "$TMPDIR/latency.txt" "$TMPDIR/rss.txt" "$rss_before" "$rss_after" "$warm_ms" "$after_ms" "$REQUESTS" <<'PY'
import json, re, statistics, sys, urllib.request

mode, path, rss_path, rss_before, rss_after, before_ms, after_ms, requests = sys.argv[1:]
requests = int(requests)
before_ms, after_ms = float(before_ms), float(after_ms)
samples = [float(value) for line in open(path) for value in line.split()]
rss_during = statistics.median(int(line) for line in open(rss_path))
payload = json.load(
    urllib.request.urlopen(
        "http://127.0.0.1:16686/api/traces?service=nervature", timeout=5
    )
)
traces = payload.get("data") or []
spans = [span for trace in traces for span in trace.get("spans", [])]
names = [span.get("operationName") for span in spans]
trace_ids = {span.get("traceID", "") for span in spans}
span_ids = [span.get("spanID", "") for span in spans]
valid_trace = all(re.fullmatch(r"[0-9a-f]{16,32}", tid or "") for tid in trace_ids)

if mode == "off":
    assert not any(name in names for name in ("nervature.get_trace", "nervature.ingest_event")), names
    print(json.dumps({
        "RED": True,
        "rss_kb": {"antes": int(rss_before), "durante": int(rss_during), "depois": int(rss_after)},
        "latencia_s_antes": round(before_ms, 6),
        "latencia_s_mediana": round(statistics.median(samples), 6),
        "latencia_s_depois": round(after_ms, 6),
        "amostras": len(samples),
    }))
else:
    expected_each = requests // 2
    for name in ("nervature.get_trace", "nervature.ingest_event"):
        assert names.count(name) == expected_each, (name, names.count(name), expected_each)
    assert valid_trace and len(trace_ids) == requests, (trace_ids, requests)
    canonical = [name for name in names if name in ("nervature.get_trace", "nervature.ingest_event")]
    assert len(canonical) == requests, (canonical, requests)
    assert len(set(span_ids)) == len(span_ids), "span_ids repetidos"
    print(
        json.dumps(
            {
                "GREEN": True,
                "requests": requests,
                "spans": len(spans),
                "trace_ids": len(trace_ids),
                "span_ids_distintos": len(set(span_ids)),
                "rss_kb": {"antes": int(rss_before), "durante": int(rss_during), "depois": int(rss_after)},
                "latencia_s_antes": round(before_ms, 6),
                "latencia_s_mediana": round(statistics.median(samples), 6),
                "latencia_s_depois": round(after_ms, 6),
                "amostras": len(samples),
            }
        )
    )
PY
