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

fail() { echo "FALHA: $*" >&2; exit 1; }

wait_ready() {
  for _ in $(seq 1 200); do
    if curl -fsS "$BASE/health" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  fail "hub local na porta $PORT não ficou pronto"
}

get_json() { # caminho, arquivo -> código HTTP
  curl -sS -o "$2" -w '%{http_code}' -H "x-mesh-token: $TOKEN" "$BASE$1"
}

db_count() { sqlite3 "$DB" "SELECT COUNT(*) FROM spans WHERE trace_id='$1'"; }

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
wait_ready

# ANTES: sem tráfego, nenhuma linha para os dois traces.
CODE="$(get_json "/trace/$TRACE/spans" "$TMP/before.json")"
[ "$CODE" = "200" ] || fail "GET /spans ANTES: $CODE"
[ "$(jq '.spans | length' "$TMP/before.json")" = "0" ] || fail "ANTES já havia spans"
[ "$(db_count "$TRACE")" = "0" ] || fail "ANTES já havia linha no DB"

# DURANTE: flags=01 deve gerar span filho com o mesmo trace e o parent recebido.
run_executor "00-$TRACE-$PARENT-01" sampled
grep -Fq 'E2E_RUNNER_OK' "$TMP/sampled.out" || fail "runner não executou"
no_leak sampled

CODE="$(get_json "/trace/$TRACE/spans" "$TMP/spans.json")"
[ "$CODE" = "200" ] || fail "GET /spans DEPOIS: $CODE"
jq -e --arg trace "$TRACE" --arg parent "$PARENT" '
  .trace_id == $trace and (.spans | length) >= 1
  and ([.spans[] | select(.name == "nervature.executor.task")] | length) >= 1
  and ([.spans[] | select(.parent_span_id == $parent)] | length) >= 1
  and ([.spans[] | select(.span_id == $parent)] | length) == 0
  and ([.spans[] | select(.status == "ok")] | length) >= 1
  and ([.spans[] | select(.duration_ns >= 0)] | length) >= 1
' "$TMP/spans.json" >/dev/null || fail "contrato de /spans: $(cat "$TMP/spans.json")"

CODE="$(get_json "/trace/$TRACE/wide" "$TMP/wide.json")"
[ "$CODE" = "200" ] || fail "GET /wide: $CODE"
jq -e --arg trace "$TRACE" '
  .trace_id == $trace and .span_count >= 1 and .status == "ok" and .error == null
  and (.phases_ms.hub | type == "number") and (.phases_ms.executor | type == "number")
' "$TMP/wide.json" >/dev/null || fail "contrato de /wide: $(cat "$TMP/wide.json")"

SAMPLED_ROWS="$(db_count "$TRACE")"
[ "$SAMPLED_ROWS" -ge 1 ] || fail "flags=01 não gravou linha no DB"

# DEPOIS: flags=00 não gera linha nem span consultável.
run_executor "00-$TRACE_OFF-$PARENT-00" unsampled
grep -Fq 'E2E_RUNNER_OK' "$TMP/unsampled.out" || fail "runner (flags=00) não executou"
no_leak unsampled

CODE="$(get_json "/trace/$TRACE_OFF/spans" "$TMP/after-off.json")"
[ "$CODE" = "200" ] || fail "GET /spans flags=00: $CODE"
OFF_SPANS="$(jq '.spans | length' "$TMP/after-off.json")"
OFF_ROWS="$(db_count "$TRACE_OFF")"
[ "$OFF_SPANS" = "0" ] || fail "flags=00 gerou $OFF_SPANS spans"
[ "$OFF_ROWS" = "0" ] || fail "flags=00 gerou $OFF_ROWS linhas no DB"

echo "E2E_OK flags01_db_rows=$SAMPLED_ROWS flags00_spans=$OFF_SPANS flags00_db_rows=$OFF_ROWS port=$PORT token_leak=no"
