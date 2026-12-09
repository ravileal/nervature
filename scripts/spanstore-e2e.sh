#!/usr/bin/env bash
# E2E local do hub span store: hub com --otel-enabled, spans ingeridos,
# leituras autenticadas de /spans e /wide, depois inércia com a flag desligada.
# Nada é deployado: processo local, DB e diretório temporários, cleanup por trap.
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v cargo >/dev/null 2>&1; then
  export PATH="/home/ravi/.cargo/bin:$PATH"
fi

for tool in jq sqlite3; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "FALHA: ferramenta obrigatória '$tool' não encontrada no PATH" >&2
    exit 1
  fi
done

CARGO="${CARGO:-cargo}"
BIN="target/debug/nervature"
HUB_PORT="${HUB_PORT:-18096}"
OFF_PORT="${OFF_PORT:-18097}"
TOKEN="e2e-spanstore-token"
TRACE="4bf92f3577b34da6a3ce929d0e0e4736"
SPAN_A="00f067aa0ba902b7"
SPAN_B="b7ad6b7169203331"
SPAN_C="aabbccddeeff0011"
TMP="$(mktemp -d)"
HUB_PID=""
OFF_PID=""

fail() {
  echo "FALHA: $*" >&2
  exit 1
}

rss_kb() {
  awk '/VmRSS:/ {print $2}' "/proc/$1/status" 2>/dev/null || echo 0
}

wait_ready() {
  local port="$1"
  for _ in $(seq 1 200); do
    if curl -fsS "http://127.0.0.1:$port/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  fail "hub na porta $port não ficou pronto"
}

cleanup() {
  set +e
  for pid in "$HUB_PID" "$OFF_PID"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null
      wait "$pid" 2>/dev/null
    fi
  done
  rm -rf "$TMP"
}
trap cleanup EXIT

"$CARGO" build --quiet --bin nervature

ON_DB="$TMP/enabled.db"
OFF_DB="$TMP/disabled.db"
BASE="http://127.0.0.1:$HUB_PORT"

# ANTES: hub ligado, sem tráfego de spans.
env -u NERVATURE_OTEL_POC -u NERVATURE_OTEL_SAMPLE -u NERVATURE_OTEL_ENDPOINT \
  -u OTEL_EXPORTER_OTLP_ENDPOINT \
  NERVATURE_SPAN_DB="$ON_DB" \
  "$BIN" --port "$HUB_PORT" --db "$ON_DB" --mesh-token "$TOKEN" \
  --otel-enabled --otel-sample 1.0 >"$TMP/on.log" 2>&1 &
HUB_PID=$!
wait_ready "$HUB_PORT"

get_json() { # porta, caminho, arquivo -> "codigo tempo_total"
  curl -sS -o "$3" -w '%{http_code} %{time_total}' \
    -H "x-mesh-token: $TOKEN" "http://127.0.0.1:$1$2"
}

RSS_BEFORE="$(rss_kb "$HUB_PID")"
read -r CODE LAT_BEFORE <<<"$(get_json "$HUB_PORT" "/trace/$TRACE/spans" "$TMP/before.json")"
[ "$CODE" = "200" ] || fail "GET /spans antes do tráfego: $CODE"

# DURANTE: tráfego canônico via ingest (três spans de um mesmo trace).
PAYLOAD=$(cat <<JSON
{"spans":[
 {"trace_id":"$TRACE","span_id":"$SPAN_A","parent_id":null,"name":"nervature.get_trace","start_ns":1000,"duration_ns":500000000,"status":"ok","attributes":{"topic":"pai"},"service":"nervature"},
 {"trace_id":"$TRACE","span_id":"$SPAN_B","parent_id":"$SPAN_A","name":"nervature.proxy.client","start_ns":2000,"duration_ns":200000000,"status":"ok","attributes":{"topic":"filho"},"service":"nervature"},
 {"trace_id":"$TRACE","span_id":"$SPAN_C","parent_id":"$SPAN_A","name":"nervature.executor.task","start_ns":3000,"duration_ns":100000000,"status":"ok","attributes":{"task.id":"42"},"service":"nervature"}
]}
JSON
)
CODE="$(curl -sS -o "$TMP/ingest.json" -w '%{http_code}' -X POST \
  -H "x-mesh-token: $TOKEN" -H 'content-type: application/json' \
  --data "$PAYLOAD" "$BASE/trace/spans/ingest")"
[ "$CODE" = "202" ] || fail "POST ingest: $CODE ($(cat "$TMP/ingest.json"))"
[ "$(jq -r '.accepted' "$TMP/ingest.json")" = "3" ] || fail "accepted != 3"

RSS_DURING="$(rss_kb "$HUB_PID")"
read -r CODE LAT_SPANS <<<"$(get_json "$HUB_PORT" "/trace/$TRACE/spans" "$TMP/spans.json")"
[ "$CODE" = "200" ] || fail "GET /spans: $CODE"
jq -e --arg trace "$TRACE" '
  .trace_id == $trace and .label == "Spans da request" and .otel_enabled == true
  and (.spans | length) >= 3
  and ([.spans[].start_ns] == ([.spans[].start_ns] | sort))
  and .truncated == false
' "$TMP/spans.json" >/dev/null || fail "contrato de /spans: $(cat "$TMP/spans.json")"

read -r CODE LAT_WIDE <<<"$(get_json "$HUB_PORT" "/trace/$TRACE/wide" "$TMP/wide.json")"
[ "$CODE" = "200" ] || fail "GET /wide: $CODE"
jq -e --arg trace "$TRACE" '
  type == "object" and .trace_id == $trace and .span_count >= 3
  and .status == "ok" and .error == null
  and (.phases_ms.hub | type == "number")
  and (.phases_ms.proxy | type == "number")
  and (.phases_ms.executor | type == "number")
  and .spans == ("/trace/" + $trace + "/spans")
' "$TMP/wide.json" >/dev/null || fail "wide não é um objeto: $(cat "$TMP/wide.json")"

for file in "$TMP/spans.json" "$TMP/wide.json"; do
  if grep -q "$TOKEN" "$file"; then
    fail "token vazou no body: $file"
  fi
done
ROWS="$(sqlite3 "$ON_DB" "SELECT COUNT(*) FROM spans;")"
[ "$ROWS" = "3" ] || fail "SQLite deveria ter 3 spans, tem $ROWS"

# DEPOIS no MESMO PID ligado: nova amostra de RSS e latência após o tráfego,
# antes de encerrar o processo. A amostra do hub desligado é só prova de inércia.
kill -0 "$HUB_PID" 2>/dev/null || fail "hub ligado morreu antes da amostra DEPOIS"
RSS_AFTER_ENABLED="$(rss_kb "$HUB_PID")"
read -r CODE LAT_AFTER_ENABLED <<<"$(get_json "$HUB_PORT" "/trace/$TRACE/spans" "$TMP/after-spans.json")"
[ "$CODE" = "200" ] || fail "GET /spans depois (ligado): $CODE"
jq -e --arg trace "$TRACE" '
  .trace_id == $trace and .otel_enabled == true and (.spans | length) >= 3
' "$TMP/after-spans.json" >/dev/null || fail "amostra DEPOIS do hub ligado"

# Hub desligado em DB nova: inércia, com rótulo explícito (não é a amostra "depois").

kill -TERM "$HUB_PID"
wait "$HUB_PID" 2>/dev/null || true
HUB_PID=""
env -u NERVATURE_OTEL_POC -u NERVATURE_OTEL_SAMPLE -u NERVATURE_OTEL_ENDPOINT \
  -u OTEL_EXPORTER_OTLP_ENDPOINT \
  NERVATURE_SPAN_DB="$OFF_DB" \
  "$BIN" --port "$OFF_PORT" --db "$OFF_DB" --mesh-token "$TOKEN" \
  >"$TMP/off.log" 2>&1 &
OFF_PID=$!
wait_ready "$OFF_PORT"

read -r CODE LAT_DISABLED <<<"$(get_json "$OFF_PORT" "/trace/$TRACE/spans" "$TMP/off-spans.json")"
[ "$CODE" = "200" ] || fail "GET /spans desligado: $CODE"
jq -e --arg trace "$TRACE" '
  .trace_id == $trace and .otel_enabled == false and .label == "Spans da request"
  and (.spans | length) == 0 and .truncated == false
' "$TMP/off-spans.json" >/dev/null || fail "estado desligado de /spans"

read -r CODE _ <<<"$(get_json "$OFF_PORT" "/trace/$TRACE/wide" "$TMP/off-wide.json")"
[ "$CODE" = "200" ] || fail "GET /wide desligado: $CODE"
jq -e --arg trace "$TRACE" '
  .trace_id == $trace and .span_count == 0 and .status == "ok" and .error == null
  and .phases_ms == {} and .attributes == {}
' "$TMP/off-wide.json" >/dev/null || fail "estado desligado de /wide"

CODE="$(curl -sS -o "$TMP/off-ingest.json" -w '%{http_code}' -X POST \
  -H "x-mesh-token: $TOKEN" -H 'content-type: application/json' \
  --data "$PAYLOAD" "http://127.0.0.1:$OFF_PORT/trace/spans/ingest")"
[ "$CODE" = "200" ] || fail "POST ingest desligado: $CODE"
jq -e '.enabled == false and .accepted == 0' "$TMP/off-ingest.json" >/dev/null \
  || fail "ingest desligado: $(cat "$TMP/off-ingest.json")"

[ "$(sqlite3 "$OFF_DB" "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='spans';")" = "0" ] \
  || fail "desligado criou a tabela spans"
RSS_DISABLED="$(rss_kb "$OFF_PID")"

cat >"$TMP/metrics.json" <<JSON
{
  "enabled_pid_same": {
    "rss_kb": {"before": $RSS_BEFORE, "during": $RSS_DURING, "after": $RSS_AFTER_ENABLED},
    "latency_s": {
      "spans_before": $LAT_BEFORE,
      "spans_during": $LAT_SPANS,
      "wide_during": $LAT_WIDE,
      "spans_after": $LAT_AFTER_ENABLED
    }
  },
  "disabled_inertia": {
    "rss_kb": $RSS_DISABLED,
    "spans_latency_s": $LAT_DISABLED
  }
}
JSON
jq -e '
  .enabled_pid_same.rss_kb.after > 0 and .disabled_inertia.rss_kb > 0
  and (.enabled_pid_same.latency_s.spans_after | type == "number")
' "$TMP/metrics.json" >/dev/null || fail "JSON de métricas inválido"

echo "RSS_KB_ENABLED antes=$RSS_BEFORE durante=$RSS_DURING depois=$RSS_AFTER_ENABLED (mesmo PID)"
echo "LAT_S_ENABLED antes=${LAT_BEFORE}s durante=${LAT_SPANS}s depois=${LAT_AFTER_ENABLED}s (mesmo PID)"
echo "LAT_WIDE_ENABLED durante=${LAT_WIDE}s (mesmo PID)"
echo "RSS_KB_DISABLED inertia=$RSS_DISABLED"
echo "LAT_S_DISABLED inertia=${LAT_DISABLED}s"
echo "METRICS_JSON_BEGIN"
cat "$TMP/metrics.json"
echo "METRICS_JSON_END"
echo "E2E_OK"
