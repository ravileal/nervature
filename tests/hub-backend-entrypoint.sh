#!/usr/bin/env bash
# Task 1 — entrypoint do executor sem SDK OTel: ingest no hub com token em header.
# ANTES: modulo/Dockerfile ainda sem implementação; DURANTE: hub falso recebe os POSTs;
# DEPOIS: asserções positivas (span correto) e negativas (sem POST, sem vazamento).
set -uo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
PY="$ROOT/docker/hub-executor-ingest.py"
DOCKERFILE="$ROOT/docker/Dockerfile.hub-executor-otel"
REAL_PY=$(command -v python3)
TMP=$(mktemp -d /tmp/opencode/hub-backend-entrypoint.XXXXXX)
TOKEN="nrv-test-token-SENTINEL-4f21c9"
TRACE=$(printf 'a%.0s' {1..32})
PARENT=$(printf 'b%.0s' {1..16})
LOG="$TMP/requests.log"
PORTFILE="$TMP/port"
CTL="$TMP/ctl.json"
FAILED=0
PASSED=0
HUB_PID=""

cleanup() {
  if [ -n "$HUB_PID" ]; then kill "$HUB_PID" 2>/dev/null || true; fi
  rm -rf "$TMP"
}
trap cleanup EXIT

pass() { PASSED=$((PASSED + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAILED=$((FAILED + 1)); printf 'FAIL %s\n' "$1"; }
assert_eq() {
  if [ "$2" = "$3" ]; then pass "$1"; else fail "$1 (esperado '$3', obtido '$2')"; fi
}
assert_grep() {
  if grep -Fq -- "$2" "$3"; then pass "$1"; else fail "$1"; fi
}
assert_not_grep() {
  if grep -Fq -- "$2" "$3"; then fail "$1"; else pass "$1"; fi
}
no_leak() {
  local name="$1" sentinel="${2:-$TOKEN}"
  if grep -Fq -- "$sentinel" "$TMP/$name.out" "$TMP/$name.err"; then
    fail "$name: token vazou para stdout/stderr"
  else
    pass "$name: token ausente em stdout/stderr"
  fi
}

# ---------------------------------------------------------------- ANTES (RED) ---
if [ -f "$PY" ]; then pass "modulo docker/hub-executor-ingest.py existe"; else fail "modulo docker/hub-executor-ingest.py existe"; fi
if [ -f "$PY" ]; then
  if "$REAL_PY" -m py_compile "$PY" >/dev/null 2>&1; then pass "py_compile do entrypoint"; else fail "py_compile do entrypoint"; fi
else
  fail "py_compile do entrypoint (modulo ausente)"
fi
if grep -Eq 'pip install|opentelemetry|provider\.shutdown' "$DOCKERFILE" 2>/dev/null; then
  fail "Dockerfile sem SDK/pippackages OTel e sem provider.shutdown"
else
  pass "Dockerfile sem SDK/pippackages OTel e sem provider.shutdown"
fi
if [ -f "$PY" ]; then
  if "$REAL_PY" - "$DOCKERFILE" "$PY" <<'PY'
import sys
df = open(sys.argv[1]).read()
src = open(sys.argv[2]).read()
start = df.index("<<'PY'\n") + len("<<'PY'\n")
end = df.index("\nPY\n", start)
sys.exit(0 if df[start:end] == src.rstrip("\n") else 1)
PY
  then pass "fonte embutida identica a docker/hub-executor-ingest.py"; else fail "fonte embutida identica ao modulo"; fi
else
  fail "fonte embutida identica ao modulo (modulo ausente)"
fi

# ------------------------------- DURANTE (fake runner + fake hub) ---------------
mkdir -p "$TMP/bin"
cat > "$TMP/bin/python3" <<'SH'
#!/usr/bin/env bash
if [ "${1:-}" = "/runner.py" ]; then
  printf 'RUNNER_ARGS=%s\n' "$*"
  exit "${FAKE_RUNNER_CODE:-0}"
fi
exec "$REAL_PY_BIN" "$@"
SH
chmod +x "$TMP/bin/python3"
export REAL_PY_BIN="$REAL_PY"

cat > "$TMP/fake_hub.py" <<'PY'
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOG = os.environ["FAKE_HUB_LOG"]
CTL = os.environ["FAKE_HUB_CTL"]

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0"))).decode("utf-8")
        with open(LOG, "a") as out:
            out.write(json.dumps({
                "path": self.path,
                "token": self.headers.get("x-mesh-token"),
                "body": body,
            }) + "\n")
        try:
            ctl = json.load(open(CTL))
        except Exception:
            ctl = {}
        n = sum(1 for _ in open(LOG))
        code = 500 if n <= int(ctl.get("fail_first", 0)) else int(ctl.get("status", 202))
        payload = str(ctl.get("body", "ok")).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass

server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
with open(os.environ["FAKE_HUB_PORT_FILE"], "w") as out:
    out.write(str(server.server_address[1]))
server.serve_forever()
PY

printf '{"fail_first":0,"status":202}' > "$CTL"
: > "$LOG"
FAKE_HUB_LOG="$LOG" FAKE_HUB_CTL="$CTL" FAKE_HUB_PORT_FILE="$PORTFILE" \
  "$REAL_PY" "$TMP/fake_hub.py" > "$TMP/hub.log" 2>&1 &
HUB_PID=$!
for _ in $(seq 1 200); do
  [ -s "$PORTFILE" ] && break
  sleep 0.02
done
if [ ! -s "$PORTFILE" ]; then fail "hub falso subiu"; printf 'RESULT FAIL %d\n' "$FAILED"; exit 1; fi
PORT=$(cat "$PORTFILE")
pass "hub falso subiu em porta dinamica"

run_case() {
  local name="$1" tp="$2" token="$3" code="$4"
  local url="${HUB_URL_OVERRIDE:-http://127.0.0.1:$PORT}"
  shift 4
  : > "$LOG"
  TRACEPARENT="$tp" NERVATURE_TOKEN="$token" \
    NERVATURE_HUB_URL="$url" \
    FAKE_RUNNER_CODE="$code" PATH="$TMP/bin:$PATH" \
    "$REAL_PY" "$PY" "$@" > "$TMP/$name.out" 2> "$TMP/$name.err"
  printf '%d' "$?" > "$TMP/$name.rc"
}

assert_span() {
  local name="$1" status="$2" expect_error="$3" out rc
  out=$("$REAL_PY" - "$LOG" "$TRACE" "$PARENT" "$status" "$expect_error" "$TOKEN" <<'PY'
import json
import sys

log, trace, parent, status, expect_error, token = sys.argv[1:7]
lines = [json.loads(line) for line in open(log) if line.strip()]
assert len(lines) == 1, f"esperado 1 POST, obtido {len(lines)}"
request = lines[0]
assert request["path"] == "/trace/spans/ingest", request["path"]
assert token not in request["path"], "token na URL"
assert request["token"] == token, "header x-mesh-token incorreto"
assert token not in request["body"], "token no corpo"
span = json.loads(request["body"])["spans"][0]
assert span["trace_id"] == trace, "trace_id"
assert span["parent_id"] == parent, "parent_id"
assert len(span["span_id"]) == 16 and span["span_id"] != parent, "span_id"
assert span["name"] == "nervature.executor.task", "name"
assert span["service"] == "nervature", "service"
assert span["status"] == status, "status"
assert span["start_ns"] > 0, "start_ns"
assert span["duration_ns"] > 0, "duration_ns"
if expect_error == "1":
    assert "error.message" in span["attributes"], "error.message ausente"
else:
    assert "error.message" not in span["attributes"], "error.message indevido"
PY
  )
  rc=$?
  if [ "$rc" -eq 0 ]; then pass "$name: span com trace/pai/ids/status reais"; else fail "$name: span invalido :: $(printf '%s' "$out" | tail -1)"; fi
}

assert_no_post() {
  local name="$1" needle="$2"
  if [ -s "$LOG" ]; then fail "$name: POST indevido ao hub"; else pass "$name: nenhum POST ao hub"; fi
  assert_grep "$name: aviso no stderr" "$needle" "$TMP/$name.err"
  assert_grep "$name: runner executado" "RUNNER_ARGS=/runner.py" "$TMP/$name.out"
}

# flags=01 — caminho feliz, argv preservado, header correto.
run_case sampled "00-$TRACE-$PARENT-01" "$TOKEN" 0 "alvo-42"
assert_eq "sampled: exit do runner" "$(cat "$TMP/sampled.rc")" "0"
assert_grep "sampled: argv do runner preservado" "RUNNER_ARGS=/runner.py alvo-42" "$TMP/sampled.out"
assert_span sampled ok 0
no_leak sampled
assert_not_grep "sampled: sem aviso de drop" "drop" "$TMP/sampled.err"

# flags=00 — nao amostrado: nenhum POST, runner roda, drop contado.
run_case unsampled "00-$TRACE-$PARENT-00" "$TOKEN" 0
assert_eq "unsampled: exit do runner" "$(cat "$TMP/unsampled.rc")" "0"
assert_no_post unsampled "nao_amostrado"
no_leak unsampled

# traceparent malformado — aviso, nenhum POST.
run_case malformed "traceparent-invalido" "$TOKEN" 0
assert_eq "malformed: exit do runner" "$(cat "$TMP/malformed.rc")" "0"
assert_no_post malformed "malformado"
no_leak malformed

# runner falha — status=error com error.message, exit propagado.
run_case failed "00-$TRACE-$PARENT-01" "$TOKEN" 7
assert_eq "failed: exit do runner" "$(cat "$TMP/failed.rc")" "7"
assert_span failed error 1
no_leak failed

# token ausente — drop sem valor sensivel e sem POST.
run_case notoken "00-$TRACE-$PARENT-01" "" 0
assert_eq "notoken: exit do runner" "$(cat "$TMP/notoken.rc")" "0"
assert_no_post notoken "token_ausente"
no_leak notoken "nrv-test-token-SENTINEL"

# retry — 500, 500, 202: tres tentativas drenadas antes de sair.
printf '{"fail_first":2,"status":202}' > "$CTL"
run_case retry "00-$TRACE-$PARENT-01" "$TOKEN" 0
assert_eq "retry: exit do runner" "$(cat "$TMP/retry.rc")" "0"
out=$("$REAL_PY" - "$LOG" "$TRACE" "$PARENT" "$TOKEN" <<'PY'
import json
import sys
log, trace, parent, token = sys.argv[1:5]
lines = [json.loads(line) for line in open(log) if line.strip()]
assert len(lines) == 3, f"esperado 3 POSTs, obtido {len(lines)}"
assert all(r["path"] == "/trace/spans/ingest" for r in lines), "path"
assert all(r["token"] == token for r in lines), "header"
assert all(token not in r["path"] for r in lines), "token na URL"
spans = [json.loads(r["body"])["spans"][0] for r in lines]
assert all(s["trace_id"] == trace and s["parent_id"] == parent for s in spans), "linkage"
PY
)
if [ $? -eq 0 ]; then pass "retry: tres tentativas com o mesmo span"; else fail "retry: tentativas :: $(printf '%s' "$out" | tail -1)"; fi
no_leak retry
assert_not_grep "retry: sem drop apos sucesso" "drop" "$TMP/retry.err"

# 401 — drop permanente, sem retry e sem vazar o corpo da resposta.
printf '{"fail_first":0,"status":401}' > "$CTL"
run_case unauthorized "00-$TRACE-$PARENT-01" "$TOKEN" 0
assert_eq "unauthorized: exit do runner" "$(cat "$TMP/unauthorized.rc")" "0"
out=$("$REAL_PY" - "$LOG" "$TOKEN" <<'PY'
import json
import sys
lines = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
assert len(lines) == 1, f"401 nao pode gerar retry, obtido {len(lines)}"
assert sys.argv[2] not in lines[0]["path"], "token na URL"
PY
)
if [ $? -eq 0 ]; then pass "unauthorized: uma tentativa, sem retry"; else fail "unauthorized: $(printf '%s' "$out" | tail -1)"; fi
assert_grep "unauthorized: drop contado" "http_401" "$TMP/unauthorized.err"
no_leak unauthorized

# TRACEPARENT vazio (tracing off) — no-op silencioso: runner roda, nenhum POST, nenhum aviso.
run_case empty_tp "" "$TOKEN" 0
assert_eq "empty_tp: exit do runner" "$(cat "$TMP/empty_tp.rc")" "0"
if [ -s "$LOG" ]; then fail "empty_tp: POST indevido ao hub"; else pass "empty_tp: nenhum POST ao hub"; fi
assert_not_grep "empty_tp: sem aviso de malformado" "malformado" "$TMP/empty_tp.err"
assert_not_grep "empty_tp: nenhum aviso" "aviso" "$TMP/empty_tp.err"
assert_grep "empty_tp: runner executado" "RUNNER_ARGS=/runner.py" "$TMP/empty_tp.out"

# URL sem scheme — ValueError não pode matar o entrypoint; exit do runner é preservado.
HUB_URL_OVERRIDE="sem-scheme"
run_case bad_url "00-$TRACE-$PARENT-01" "$TOKEN" 7
HUB_URL_OVERRIDE=""
assert_eq "bad_url: exit do runner" "$(cat "$TMP/bad_url.rc")" "7"
if [ -s "$LOG" ]; then fail "bad_url: POST indevido ao hub"; else pass "bad_url: nenhum POST ao hub"; fi
assert_grep "bad_url: drop contado" "drop reason=ingest_excecao" "$TMP/bad_url.err"
no_leak bad_url

# Header inválido (token com newline) — mesma regra, sem imprimir o valor.
BAD_TOKEN="token-invalido
com-newline"
run_case bad_header "00-$TRACE-$PARENT-01" "$BAD_TOKEN" 7
assert_eq "bad_header: exit do runner" "$(cat "$TMP/bad_header.rc")" "7"
if [ -s "$LOG" ]; then fail "bad_header: POST indevido ao hub"; else pass "bad_header: nenhum POST ao hub"; fi
assert_grep "bad_header: drop contado" "drop reason=ingest_excecao" "$TMP/bad_header.err"
assert_not_grep "bad_header: valor sensivel ausente" "token-invalido" "$TMP/bad_header.err"
assert_not_grep "bad_header: valor sensivel ausente no stdout" "token-invalido" "$TMP/bad_header.out"

# 2xx {"enabled":false,"accepted":0} — hub desligado é drop, não entrega.
printf '{"fail_first":0,"status":200,"body":"{\\"enabled\\":false,\\"accepted\\":0}"}' > "$CTL"
run_case ingest_disabled "00-$TRACE-$PARENT-01" "$TOKEN" 0
assert_eq "ingest_disabled: exit do runner" "$(cat "$TMP/ingest_disabled.rc")" "0"
assert_grep "ingest_disabled: drop contado" "drop reason=ingest_desabilitado" "$TMP/ingest_disabled.err"
no_leak ingest_disabled

# ----------------------------- PEER ROUTES / IFACE (Task 2 hardening) ----------
IPLOG="$TMP/ip-argv.log"
mkdir -p "$TMP/bin-ip"
cat > "$TMP/bin-ip/ip" <<'SH'
#!/bin/sh
printf '%s\n' "$*" >> "$STUB_IP_LOG"
if [ "$1 $2" = "route get" ]; then
  echo "$3 dev ${STUB_IFACE:-eth0}"
fi
exit 0
SH
chmod +x "$TMP/bin-ip/ip"

run_peer_case() { # <name> <iface> [stub-iface]
  local name="$1" iface="$2" stub_iface="${3:-eth0}"
  : > "$IPLOG"
  TRACEPARENT="00-$TRACE-$PARENT-01" NERVATURE_TOKEN="$TOKEN" \
    NERVATURE_HUB_URL="http://127.0.0.1:$PORT" \
    GATEWAY_PEER_ROUTES="172.23.0.9=172.23.0.2" \
    GATEWAY_PEER_IFACE="$iface" \
    FAKE_RUNNER_CODE=0 PATH="$TMP/bin-ip:$TMP/bin:$PATH" STUB_IP_LOG="$IPLOG" \
    STUB_IFACE="$stub_iface" \
    "$REAL_PY" "$PY" > "$TMP/$name.out" 2> "$TMP/$name.err"
  printf '%d' "$?" > "$TMP/$name.rc"
}

run_peer_case peer_default "" eth5
assert_eq "peer_default: exit" "$(cat "$TMP/peer_default.rc")" "0"
assert_grep "peer_default: dev derivado do next-hop (eth5)" \
  "route replace 172.23.0.9/32 via 172.23.0.2 dev eth5" "$IPLOG"
assert_grep "peer_default: consultou ip route get" \
  "route get 172.23.0.2" "$IPLOG"

run_peer_case peer_iface eth9 eth0
assert_eq "peer_iface: exit" "$(cat "$TMP/peer_iface.rc")" "0"
assert_grep "peer_iface: override GATEWAY_PEER_IFACE=eth9 vence" \
  "route replace 172.23.0.9/32 via 172.23.0.2 dev eth9" "$IPLOG"

# -------------------------------------------------------------- DEPOIS ---------
if [ "$FAILED" -ne 0 ]; then
  printf 'RESULT FAIL %d\n' "$FAILED"
  exit 1
fi
printf 'RESULT PASS checks=%d\n' "$PASSED"
