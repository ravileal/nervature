#!/usr/bin/env bash
# Task 3 — E2E local do hub como backend de traces.
# O entrypoint da imagem posta o span em /trace/spans/ingest com x-mesh-token;
# flags=01 gera linha consultável em /spans e /wide, flags=00 não gera linha.
# Nada é deployado: hub local, DB/porta temporários e cleanup por trap.
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v cargo >/dev/null 2>&1; then
  export PATH="/home/ravi/.cargo/bin:$PATH"
fi

for tool in jq sqlite3 curl docker; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "FALHA: ferramenta obrigatória '$tool' não encontrada no PATH" >&2
    exit 1
  fi
done

CARGO="${CARGO:-cargo}"
BIN="target/debug/nervature"
IMAGE="${IMAGE:-hub-executor:local-otel}"
TOKEN="e2e-hub-backend-token-SENTINEL-7b3d"
TRACE="cafebabe0123456789abcdef01234567"
PARENT="0123456789abcdef"
TRACE_OFF="feedface0123456789abcdef01234567"
TMP="$(mktemp -d /tmp/opencode/hub-backend-e2e.XXXXXX)"
PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
DB="$TMP/spans.db"
BASE="http://127.0.0.1:$PORT"
HUB_PID=""
RUN_HUB_PID=""

fail() { echo "FALHA: $*" >&2; exit 1; }

wait_ready() { # base, porta
  for _ in $(seq 1 200); do
    if curl -fsS "$1/health" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  fail "hub local na porta $2 não ficou pronto"
}

get_json() { # base, caminho, arquivo -> código HTTP
  curl -sS -o "$3" -w '%{http_code}' -H "x-mesh-token: $TOKEN" "$1$2"
}

db_count() { sqlite3 "${2:-$DB}" "SELECT COUNT(*) FROM spans WHERE trace_id='$1'"; }

run_executor() { # traceparent, prefixo do log
  local tp="$1" prefix="$2"
  docker run --rm --network host \
    -v "$TMP/scripts:/scripts:ro" \
    -e "TRACEPARENT=$tp" \
    -e "NERVATURE_TOKEN=$TOKEN" \
    -e "NERVATURE_HUB_URL=$BASE" \
    -e "EVENT_HUB_SCRIPTS_DIR=/scripts" \
    "$IMAGE" ok >"$TMP/$prefix.out" 2>"$TMP/$prefix.err"
}

no_leak() { # prefixo
  local prefix="$1"
  if grep -Fq -- "$TOKEN" "$TMP/$prefix.out" "$TMP/$prefix.err"; then
    fail "token vazou em stdout/stderr de $prefix"
  fi
}

cleanup() {
  set +e
  if [ -n "$HUB_PID" ] && kill -0 "$HUB_PID" 2>/dev/null; then
    kill -TERM "$HUB_PID" 2>/dev/null
    wait "$HUB_PID" 2>/dev/null
  fi
  if [ -n "$RUN_HUB_PID" ] && kill -0 "$RUN_HUB_PID" 2>/dev/null; then
    kill -TERM "$RUN_HUB_PID" 2>/dev/null
    wait "$RUN_HUB_PID" 2>/dev/null
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT

"$CARGO" build --quiet --bin nervature || fail "cargo build --bin nervature"

mkdir -p "$TMP/scripts"
cat > "$TMP/scripts/ok.sh" <<'SH'
#!/usr/bin/env bash
echo E2E_RUNNER_OK
exit 0
SH
chmod +x "$TMP/scripts/ok.sh"

env -u NERVATURE_OTEL_POC -u NERVATURE_OTEL_SAMPLE -u NERVATURE_OTEL_ENDPOINT \
  -u OTEL_EXPORTER_OTLP_ENDPOINT \
  NERVATURE_SPAN_DB="$DB" \
  "$BIN" --port "$PORT" --db "$DB" --mesh-token "$TOKEN" \
  --otel-enabled --otel-sample 1.0 >"$TMP/hub.log" 2>&1 &
HUB_PID=$!
wait_ready "$BASE" "$PORT"

# ANTES: sem tráfego, nenhuma linha para os dois traces.
CODE="$(get_json "$BASE" "/trace/$TRACE/spans" "$TMP/before.json")"
[ "$CODE" = "200" ] || fail "GET /spans ANTES: $CODE"
[ "$(jq '.spans | length' "$TMP/before.json")" = "0" ] || fail "ANTES já havia spans"
[ "$(db_count "$TRACE")" = "0" ] || fail "ANTES já havia linha no DB"

# DURANTE: flags=01 deve gerar span filho com o mesmo trace e o parent recebido.
run_executor "00-$TRACE-$PARENT-01" sampled
grep -Fq 'E2E_RUNNER_OK' "$TMP/sampled.out" || fail "runner não executou"
no_leak sampled

CODE="$(get_json "$BASE" "/trace/$TRACE/spans" "$TMP/spans.json")"
[ "$CODE" = "200" ] || fail "GET /spans DEPOIS: $CODE"
jq -e --arg trace "$TRACE" --arg parent "$PARENT" '
  .trace_id == $trace
  and ([.spans[] | select(.name == "nervature.executor.task")] | length) == 1
  and ([.spans[] | select(.parent_span_id == $parent)] | length) == 1
  and ([.spans[] | select(.span_id == $parent)] | length) == 0
  and ([.spans[] | select(.status == "ok")] | length) >= 1
  and ([.spans[] | select(.duration_ns >= 0)] | length) >= 1
' "$TMP/spans.json" >/dev/null || fail "contrato de /spans: $(cat "$TMP/spans.json")"

CODE="$(get_json "$BASE" "/trace/$TRACE/wide" "$TMP/wide.json")"
[ "$CODE" = "200" ] || fail "GET /wide: $CODE"
jq -e --arg trace "$TRACE" '
  .trace_id == $trace and .span_count >= 1 and .status == "ok" and .error == null
  and (.phases_ms.hub | type == "number") and (.phases_ms.executor | type == "number")
' "$TMP/wide.json" >/dev/null || fail "contrato de /wide: $(cat "$TMP/wide.json")"

SAMPLED_ROWS="$(db_count "$TRACE")"
[ "$SAMPLED_ROWS" = "1" ] || fail "flags=01 gravou $SAMPLED_ROWS linhas no DB (esperado 1)"

# DEPOIS: flags=00 não gera linha nem span consultável.
run_executor "00-$TRACE_OFF-$PARENT-00" unsampled
grep -Fq 'E2E_RUNNER_OK' "$TMP/unsampled.out" || fail "runner (flags=00) não executou"
no_leak unsampled

CODE="$(get_json "$BASE" "/trace/$TRACE_OFF/spans" "$TMP/after-off.json")"
[ "$CODE" = "200" ] || fail "GET /spans flags=00: $CODE"
OFF_SPANS="$(jq '.spans | length' "$TMP/after-off.json")"
OFF_ROWS="$(db_count "$TRACE_OFF")"
[ "$OFF_SPANS" = "0" ] || fail "flags=00 gerou $OFF_SPANS spans"
[ "$OFF_ROWS" = "0" ] || fail "flags=00 gerou $OFF_ROWS linhas no DB"

# Caminho real `/run`: o hub gera o TRACEPARENT e o entrypoint do executor é o DONO ÚNICO
# de `nervature.executor.task`. DB novo isola a medição; um run = exatamente um span.
RUN_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
RUN_BASE="http://127.0.0.1:$RUN_PORT"
RUN_DB="$TMP/run.db"
env -u NERVATURE_OTEL_POC -u NERVATURE_OTEL_SAMPLE -u NERVATURE_OTEL_ENDPOINT \
  -u OTEL_EXPORTER_OTLP_ENDPOINT \
  NERVATURE_SPAN_DB="$RUN_DB" \
  NERVATURE_TOKEN="$TOKEN" \
  NERVATURE_HUB_URL="$RUN_BASE" \
  EVENT_HUB_SCRIPTS_DIR=/scripts \
  "$BIN" --port "$RUN_PORT" --db "$RUN_DB" --mesh-token "$TOKEN" \
  --otel-enabled --otel-sample 1.0 \
  --executor-image "$IMAGE" --executor-network host \
  --executor-scripts "$TMP/scripts" \
  --executor-env NERVATURE_TOKEN --executor-env NERVATURE_HUB_URL \
  --executor-env EVENT_HUB_SCRIPTS_DIR >"$TMP/run-hub.log" 2>&1 &
RUN_HUB_PID=$!
wait_ready "$RUN_BASE" "$RUN_PORT"

[ "$(sqlite3 "$RUN_DB" "SELECT COUNT(*) FROM spans WHERE name='nervature.executor.task'" 2>/dev/null || echo 0)" = "0" ] \
  || fail "ANTES do /run já havia span do executor"

CODE="$(curl -sS -o "$TMP/run-response.json" -w '%{http_code}' -X POST \
  -H "x-mesh-token: $TOKEN" -H 'content-type: application/json' \
  -d '{"command":"ok","event":{"e2e":true}}' "$RUN_BASE/run")"
[ "$CODE" = "200" ] || fail "POST /run: $CODE :: $(cat "$TMP/run-response.json")"
jq -e '.ok == true and .exit_code == 0' "$TMP/run-response.json" >/dev/null \
  || fail "resposta do /run: $(cat "$TMP/run-response.json")"

RUN_TASK_TOTAL="$(sqlite3 "$RUN_DB" "SELECT COUNT(*) FROM spans WHERE name='nervature.executor.task'")"
[ "$RUN_TASK_TOTAL" = "1" ] || fail "/run gravou $RUN_TASK_TOTAL spans do executor (esperado 1)"
RUN_TRACE="$(sqlite3 "$RUN_DB" "SELECT trace_id FROM spans WHERE name='nervature.executor.task' LIMIT 1")"
[ -n "$RUN_TRACE" ] || fail "/run não gravou trace_id"

CODE="$(get_json "$RUN_BASE" "/trace/$RUN_TRACE/spans" "$TMP/run-spans.json")"
[ "$CODE" = "200" ] || fail "GET /spans do /run: $CODE"
RUN_TASK_SPANS="$(jq '[.spans[] | select(.name == "nervature.executor.task")] | length' "$TMP/run-spans.json")"
[ "$RUN_TASK_SPANS" = "1" ] || fail "/spans do /run tem $RUN_TASK_SPANS spans do executor (esperado 1)"
jq -e --arg trace "$RUN_TRACE" '
  .trace_id == $trace
  and ([.spans[] | select(.name == "nervature.executor.task") | select(.status == "ok")] | length) == 1
  and ([.spans[] | select(.name == "nervature.executor.task") | .parent_span_id] | .[0] | test("^[0-9a-f]{16}$"))
' "$TMP/run-spans.json" >/dev/null || fail "contrato do span do /run: $(cat "$TMP/run-spans.json")"

CODE="$(get_json "$RUN_BASE" "/trace/$RUN_TRACE/wide" "$TMP/run-wide.json")"
[ "$CODE" = "200" ] || fail "GET /wide do /run: $CODE"
EXPECTED_EXEC_MS="$(jq '[.spans[] | select(.name | startswith("nervature.executor.")) | .duration_ns] | add / 1000000' "$TMP/run-spans.json")"
jq -e --argjson expected "$EXPECTED_EXEC_MS" '
  (.phases_ms.executor - $expected) | fabs < 0.01
' "$TMP/run-wide.json" >/dev/null \
  || fail "phases_ms.executor do /run não bate com um span por fase: $(cat "$TMP/run-wide.json")"

echo "E2E_OK flags01_db_rows=$SAMPLED_ROWS flags00_spans=$OFF_SPANS flags00_db_rows=$OFF_ROWS run_task_spans=$RUN_TASK_TOTAL run_trace_spans=$RUN_TASK_SPANS run_port=$RUN_PORT token_leak=no"
