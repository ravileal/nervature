#!/usr/bin/env bash
# Task 2/4 do plano complete-tracing: PEER_ROUTES no route-init e proof multi-salto.
#
# Nesta fase (Task 2) o arquivo cobre so os asserts de rota, com um stub de `ip`
# no PATH: duas rotas /32 via hub, rota propria (legado) preservada e entrada
# malformada recusada ANTES de qualquer chamada de `ip`.
# A Task 4 adiciona o cenario multi-salto (lane Docker gw-c-*).
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROUTE_INIT="$ROOT/gateway/route-init.sh"
PASS=0
FAIL=0
TMP="$(mktemp -d "${TMPDIR:-/tmp}/gw-capture-route.XXXXXX")"
cleanup() { rm -rf "$TMP"; }
trap cleanup EXIT

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
finish() { printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"; [ "$FAIL" -eq 0 ]; }

[ -f "$ROUTE_INIT" ] || { fail "route-init.sh ausente"; finish; exit 1; }

# Stub de `ip`: registra cada argv e responde conforme STUB_IP_RC.
mkdir -p "$TMP/bin"
cat > "$TMP/bin/ip" <<'SH'
#!/bin/sh
printf '%s\n' "$*" >> "$STUB_IP_LOG"
if [ "$1 $2" = "route get" ]; then
  echo "$3 dev ${STUB_GET_DEV:-eth0}"
fi
exit "${STUB_IP_RC:-0}"
SH
chmod +x "$TMP/bin/ip"
export STUB_IP_LOG="$TMP/ip.log"

run_route_init() { # <routes> <peer_routes>
  : > "$TMP/ip.log"
  PATH="$TMP/bin:/usr/bin:/bin" ROUTE_ENABLE=1 \
    ROUTES="$1" PEER_ROUTES="$2" HUB_IP=172.23.0.2 \
    sh "$ROUTE_INIT" >"$TMP/out" 2>"$TMP/err"
}

# --- 1. Rotas de peer + rota propria. ---------------------------------------
if run_route_init "10.99.0.103=172.23.0.2" "172.23.0.9=172.23.0.2 172.23.0.6=172.23.0.2"; then
  pass "route-init PEER_ROUTES EXIT=0"
else
  fail "route-init PEER_ROUTES EXIT!=0 (out=$(tr '\n' ' ' <"$TMP/out"))"
fi
[ "$(grep -c '^route replace' "$TMP/ip.log")" -eq 3 ] &&
  pass "3 rotas aplicadas (2 peers + propria)" ||
  fail "rotas aplicadas=$(grep -c '^route replace' "$TMP/ip.log") (esperado 3)"
grep -q '^route replace 172.23.0.9/32 via 172.23.0.2 dev eth0$' "$TMP/ip.log" &&
  pass "peer 172.23.0.9 roteado via hub" || fail "peer 172.23.0.9 ausente"
grep -q '^route replace 172.23.0.6/32 via 172.23.0.2 dev eth0$' "$TMP/ip.log" &&
  pass "peer 172.23.0.6 roteado via hub" || fail "peer 172.23.0.6 ausente"
grep -q '^route replace 10.99.0.103/32 via 172.23.0.2 dev eth0$' "$TMP/ip.log" &&
  pass "rota propria (ROUTES) preservada" || fail "rota propria ausente"
grep -q 'ROUTE add 172.23.0.9/32 via 172.23.0.2' "$TMP/out" &&
  pass "log de peer emitido" || fail "log de peer ausente"
grep -q 'ROUTE add 10.99.0.103/32 via 172.23.0.2' "$TMP/out" &&
  pass "log da rota propria emitido" || fail "log da rota propria ausente"

# --- 2. Entrada de peer malformada: recusa antes de qualquer ip. ------------
if run_route_init "10.99.0.103=172.23.0.2" "999.0.0.1=172.23.0.2"; then
  fail "peer com IPv4 invalido foi aceito"
else
  pass "peer com IPv4 invalido EXIT!=0"
fi
grep -q 'ROUTE reject' "$TMP/out" &&
  pass "peer invalido emite ROUTE reject" || fail "peer invalido sem ROUTE reject"
[ ! -s "$TMP/ip.log" ] &&
  pass "peer invalido nao chamou ip" || fail "peer invalido chamou ip ($(tr '\n' ';' <"$TMP/ip.log"))"

# --- 3. Peer sem '=' tambem recusa antes do ip. -----------------------------
if run_route_init "10.99.0.103=172.23.0.2" "172.23.0.9"; then
  fail "peer sem '=' foi aceito"
else
  pass "peer sem '=' EXIT!=0"
fi
grep -q 'ROUTE reject' "$TMP/out" &&
  pass "peer sem '=' emite ROUTE reject" || fail "peer sem '=' sem ROUTE reject"
[ ! -s "$TMP/ip.log" ] &&
  pass "peer sem '=' nao chamou ip" || fail "peer sem '=' chamou ip"

# --- 4. Re-run idempotente (replace, sem falhar em rota existente). ---------
if run_route_init "10.99.0.103=172.23.0.2" "172.23.0.9=172.23.0.2"; then
  pass "segundo run EXIT=0 (idempotente)"
else
  fail "segundo run EXIT!=0"
fi
[ "$(grep -c '^route replace' "$TMP/ip.log")" -eq 2 ] &&
  pass "segundo run reaplica as mesmas rotas" || fail "segundo run nao reaplicou"

finish

# ===========================================================================
# Task 4 — E2E multi-salto (lane gw-c-*): ingress -> app A -> app B -> executor
# analogue, um traceparent na entrada, captura east-west por IP real.
# RED esperado contra binario sem --gateway-capture: 0 gateway.hop.
# ===========================================================================
if [ "${RUN_CAPTURE_E2E:-1}" != "1" ]; then
  finish
  exit $([ "$FAIL" -eq 0 ] && echo 0 || echo 1)
fi

LANE_PROJECT="${CAPTURE_PROJECT:-gw-c-capture}"
LANE_PREFIX="${CAPTURE_PREFIX:-gw-c-}"
NET_NAME="${LANE_PREFIX}net"
TOKEN="gw-c-token"
N_NEG="172.38"
for prefix in 172.38 172.39 172.40; do
  probe="${LANE_PREFIX}probe-$$"
  if docker network create --driver bridge --subnet "${prefix}.0.0/16" --gateway "${prefix}.0.1" "$probe" >/dev/null 2>&1; then
    docker network rm "$probe" >/dev/null 2>&1 || true
    N_NEG="$prefix"; break
  fi
done
HUB_IP="${N_NEG}.0.2"; INGRESS_IP="${N_NEG}.0.3"; APP_A_IP="${N_NEG}.0.4"
APP_B_IP="${N_NEG}.0.5"; EXEC_IP="${N_NEG}.0.6"; MEDIA_IP="${N_NEG}.0.7"

CAP_WORK="${CAPTURE_WORK:-/tmp/opencode/gw-c-capture}"
rm -rf "$CAP_WORK"; mkdir -p "$CAP_WORK/apps" "$CAP_WORK/data"
COMPOSE="$CAP_WORK/docker-compose.yml"
HUB_IMAGE="${HUB_IMAGE:-nervature:gw-c-capture}"
HUB_CONTEXT="${HUB_CONTEXT:-$ROOT}"

capture_cleanup() {
  [ "${CAPTURE_KEEP:-0}" = "1" ] && return 0
  docker compose -p "$LANE_PROJECT" -f "$COMPOSE" down -v --remove-orphans >/dev/null 2>&1 || true
  docker network rm "$NET_NAME" >/dev/null 2>&1 || true
}
cleanup_all() { capture_cleanup; cleanup; }
trap cleanup_all EXIT

dcap() { docker compose -p "$LANE_PROJECT" -f "$COMPOSE" "$@"; }
prod_snapshot() { docker ps -a --format '{{.ID}} {{.Names}}' | awk '$2 ~ /^anime2-/ {print}' | sort; }

if [ ! -f "$HUB_CONTEXT/Dockerfile" ]; then
  fail "E2E: Dockerfile do hub ausente em $HUB_CONTEXT"
else
  if [ "${FORCE_HUB_BUILD:-0}" = "1" ] || ! docker image inspect "$HUB_IMAGE" >/dev/null 2>&1; then
    if docker build -q -t "$HUB_IMAGE" "$HUB_CONTEXT" >"$CAP_WORK/build.log" 2>&1; then
      pass "E2E imagem do hub construida (${HUB_IMAGE})"
    else
      tail -10 "$CAP_WORK/build.log"; fail "E2E build do hub falhou"
    fi
  else
    pass "E2E imagem do hub ja presente (${HUB_IMAGE})"
  fi

  HELP="$(docker run --rm --entrypoint nervature "$HUB_IMAGE" --help 2>&1 || true)"
  CAPTURE_FLAG=""
  CAPTURE_MODE=0
  CAPTURE_JSON="[{\"ip\":\"${APP_A_IP}\",\"port\":8080},{\"ip\":\"${APP_B_IP}\",\"port\":8080},{\"ip\":\"${EXEC_IP}\",\"port\":8080}]"
  if printf '%s' "$HELP" | grep -q -- '--gateway-capture'; then
    CAPTURE_MODE=1
    CAPTURE_FLAG='--gateway-capture "$$GATEWAY_CAPTURE"'
    CAPTURE_ENV="      GATEWAY_CAPTURE: '${CAPTURE_JSON}'"
    # Task 1 exige --gateway-targets nao-vazio para subir o serve (gap registrado):
    # um alvo sintetico nao usado mantem o gateway de pe para a captura.
    TARGETS_JSON="[{\"vip\":\"10.99.0.200\",\"dport\":8080,\"backend_host\":\"${APP_A_IP}\",\"backend_port\":8080}]"
    TARGETS_FLAG='--gateway-targets "$$GATEWAY_TARGETS_LANE"'
    TARGETS_ENV="      GATEWAY_TARGETS_LANE: '${TARGETS_JSON}'"
    pass "E2E binario tem --gateway-capture (GREEN possivel)"
  else
    CAPTURE_FLAG=""; CAPTURE_ENV=""; TARGETS_FLAG=""; TARGETS_ENV=""
    pass "E2E binario sem --gateway-capture (RED esperado: 0 hop)"
  fi

  cat > "$CAP_WORK/apps/chain.py" <<'PY'
import hashlib, json, os, secrets, sys, threading, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NAME = os.environ["APP_NAME"]
SERVICE = os.environ.get("APP_SERVICE", NAME)
SPAN = os.environ.get("APP_SPAN", NAME)
NEXT = os.environ.get("NEXT_URL", "")
TOKEN = os.environ.get("MESH_TOKEN", "")
HUB = os.environ.get("HUB_URL", "http://172.38.0.2:8095")


def post(headers, span_id):
    tp = headers.get("traceparent", "")
    parts = tp.split("-")
    if len(parts) != 4 or len(parts[1]) != 32 or len(parts[2]) != 16:
        return None
    trace, parent = parts[1], parts[2]
    body = json.dumps({"spans": [{
        "trace_id": trace, "span_id": span_id, "parent_id": parent,
        "name": SPAN, "start_ns": 1700000000000000000, "duration_ns": 1,
        "status": "ok", "attributes": {"app": NAME}, "service": SERVICE,
    }]}).encode()
    req = urllib.request.Request(HUB + "/trace/spans/ingest", data=body, method="POST",
        headers={"content-type": "application/json", "x-mesh-token": TOKEN})
    try:
        with urllib.request.urlopen(req, timeout=3) as resp:
            resp.read()
    except Exception:
        pass
    return trace


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        if self.path == "/health":
            self._reply({"ok": True}); return
        span_id = secrets.token_hex(8)
        trace = post(self.headers, span_id)
        status = 200
        if NEXT and trace:
            req = urllib.request.Request(NEXT, headers={
                "traceparent": "00-%s-%s-01" % (trace, span_id)})
            try:
                with urllib.request.urlopen(req, timeout=5) as resp:
                    status = resp.status; resp.read()
            except Exception:
                status = 0
        self._reply({"ok": True, "span_id": span_id, "downstream": status})

    def _reply(self, payload):
        body = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


print("READY chain app=%s" % NAME, flush=True)
ThreadingHTTPServer(("0.0.0.0", int(os.environ.get("APP_PORT", "8080"))), Handler).serve_forever()
PY

  cat > "$CAP_WORK/apps/media.py" <<'PY'
import os, socket
srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("0.0.0.0", 51413)); srv.listen(8)
print("READY media 51413", flush=True)
while True:
    conn, _ = srv.accept(); conn.sendall(b"MEDIA_OK\n"); conn.close()
PY

  if [ "$CAPTURE_MODE" = "1" ]; then
    PEER_ROUTES_A="${APP_A_IP}=${HUB_IP}"
    PEER_ROUTES_B="${APP_B_IP}=${HUB_IP}"
    PEER_ROUTES_E="${EXEC_IP}=${HUB_IP}"
  else
    # RED: sem captura no binario, as rotas via hub levariam a blackhole.
    # Apps falam direto para provar o fragmento (spans de app, 0 gateway.hop).
    PEER_ROUTES_A=""; PEER_ROUTES_B=""; PEER_ROUTES_E=""
  fi

  cat > "$COMPOSE" <<YAML
name: ${LANE_PROJECT}
services:
  hub:
    image: ${HUB_IMAGE}
    container_name: ${LANE_PREFIX}hub
    cap_add: [NET_ADMIN]
    environment:
      MESH_TOKEN: "${TOKEN}"
      RUST_LOG: "info"
${CAPTURE_ENV}
${TARGETS_ENV}
    entrypoint: ["/bin/sh", "-c"]
    command:
      - 'exec nervature --port 8095 --db /data/hub.db --otel-enabled --mesh-token "\$\$MESH_TOKEN" ${TARGETS_FLAG} ${CAPTURE_FLAG}'
    networks:
      media_net:
        ipv4_address: "${HUB_IP}"
    restart: "no"

  ingress:
    image: python:3.12-alpine
    container_name: ${LANE_PREFIX}ingress
    command: ["python3", "-c", "import time; time.sleep(100000)"]
    networks:
      media_net:
        ipv4_address: "${INGRESS_IP}"
    restart: "no"

  app-a:
    image: python:3.12-alpine
    container_name: ${LANE_PREFIX}app-a
    environment:
      APP_NAME: app-a
      APP_SERVICE: app-a
      APP_SPAN: app.a
      NEXT_URL: "http://${APP_B_IP}:8080/chain"
      MESH_TOKEN: "${TOKEN}"
      HUB_URL: "http://${HUB_IP}:8095"
    command: ["python3", "-u", "/apps/chain.py"]
    volumes: ["${CAP_WORK}/apps:/apps:ro"]
    networks:
      media_net:
        ipv4_address: "${APP_A_IP}"
    restart: "no"

  app-b:
    image: python:3.12-alpine
    container_name: ${LANE_PREFIX}app-b
    environment:
      APP_NAME: app-b
      APP_SERVICE: app-b
      APP_SPAN: app.b
      NEXT_URL: "http://${EXEC_IP}:8080/chain"
      MESH_TOKEN: "${TOKEN}"
      HUB_URL: "http://${HUB_IP}:8095"
    command: ["python3", "-u", "/apps/chain.py"]
    volumes: ["${CAP_WORK}/apps:/apps:ro"]
    networks:
      media_net:
        ipv4_address: "${APP_B_IP}"
    restart: "no"

  executor-analogue:
    image: python:3.12-alpine
    container_name: ${LANE_PREFIX}executor
    environment:
      APP_NAME: executor
      APP_SERVICE: nervature
      APP_SPAN: nervature.executor.task
      MESH_TOKEN: "${TOKEN}"
      HUB_URL: "http://${HUB_IP}:8095"
    command: ["python3", "-u", "/apps/chain.py"]
    volumes: ["${CAP_WORK}/apps:/apps:ro"]
    networks:
      media_net:
        ipv4_address: "${EXEC_IP}"
    restart: "no"

  media:
    image: python:3.12-alpine
    container_name: ${LANE_PREFIX}media
    command: ["python3", "-u", "/apps/media.py"]
    volumes: ["${CAP_WORK}/apps:/apps:ro"]
    networks:
      media_net:
        ipv4_address: "${MEDIA_IP}"
    restart: "no"

  route-init-ingress:
    image: python:3.12-alpine
    container_name: ${LANE_PREFIX}route-ingress
    network_mode: "service:ingress"
    cap_add: [NET_ADMIN]
    environment:
      PEER_ROUTES: "${PEER_ROUTES_A}"
      ROUTE_ENABLE: "1"
    command: ["sh", "-c", "apk add --no-cache iproute2 >/dev/null 2>&1; exec sh /gateway/route-init.sh"]
    volumes: ["${ROOT}/gateway:/gateway:ro"]
    depends_on:
      hub:
        condition: service_started
    restart: "no"

  route-init-app-a:
    image: python:3.12-alpine
    container_name: ${LANE_PREFIX}route-a
    network_mode: "service:app-a"
    cap_add: [NET_ADMIN]
    environment:
      PEER_ROUTES: "${PEER_ROUTES_B}"
      ROUTE_ENABLE: "1"
    command: ["sh", "-c", "apk add --no-cache iproute2 >/dev/null 2>&1; exec sh /gateway/route-init.sh"]
    volumes: ["${ROOT}/gateway:/gateway:ro"]
    depends_on:
      hub:
        condition: service_started
    restart: "no"

  route-init-app-b:
    image: python:3.12-alpine
    container_name: ${LANE_PREFIX}route-b
    network_mode: "service:app-b"
    cap_add: [NET_ADMIN]
    environment:
      PEER_ROUTES: "${PEER_ROUTES_E}"
      ROUTE_ENABLE: "1"
    command: ["sh", "-c", "apk add --no-cache iproute2 >/dev/null 2>&1; exec sh /gateway/route-init.sh"]
    volumes: ["${ROOT}/gateway:/gateway:ro"]
    depends_on:
      hub:
        condition: service_started
    restart: "no"

networks:
  media_net:
    name: "${NET_NAME}"
    driver: bridge
    ipam:
      config:
        - subnet: "${N_NEG}.0.0/16"
          gateway: "${N_NEG}.0.1"
YAML

  PROD_BEFORE="$(prod_snapshot)"
  capture_cleanup
  dcap up -d >"$CAP_WORK/up.log" 2>&1 || { tail -8 "$CAP_WORK/up.log"; fail "E2E lane nao subiu"; }

  ready=1
  for i in $(seq 1 120); do
    ok=1
    for c in hub app-a app-b executor media; do
      docker inspect -f '{{.State.Running}}' "${LANE_PREFIX}$c" 2>/dev/null | grep -q true || ok=0
    done
    [ "$ok" -eq 1 ] && { ready=0; break; }
    sleep 1
  done
  [ "$ready" -eq 0 ] && pass "E2E containers da lane no ar" || fail "E2E containers nao subiram"
  for i in $(seq 1 60); do
    code=$(docker exec -i "${LANE_PREFIX}ingress" python3 -c 'import urllib.request as u;print(u.urlopen("http://'"${HUB_IP}"':8095/health",timeout=2).status)' 2>/dev/null || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] && pass "E2E hub /health 200" || fail "E2E hub health ${code:-ERR}"

  apps_ok=0
  for _i in $(seq 1 90); do
    apps_ok=1
    for ip in "$APP_A_IP" "$APP_B_IP" "$EXEC_IP"; do
      hc="$(docker exec -i "${LANE_PREFIX}ingress" python3 - "$ip" <<'PY'
import sys, urllib.request
try:
    with urllib.request.urlopen("http://%s:8080/health" % sys.argv[1], timeout=2) as r:
        print(r.status)
except Exception:
    print(0)
PY
)"
      [ "$hc" = "200" ] || apps_ok=0
    done
    [ "$apps_ok" -eq 1 ] && break
    sleep 1
  done
  [ "$apps_ok" -eq 1 ] && pass "E2E apps /health 200" || { fail "E2E apps sem health"; dcap logs --no-color 2>&1 | tail -20; }

  # Rotas de peer deterministicas (o sidecar pode falhar se o hub ainda nao
  # estava com a interface pronta). Helper com NET_ADMIN na netns de cada app.
  ensure_route() { # <container> <peer_ip>
    docker run --rm --network "container:$1" --cap-add NET_ADMIN \
      --entrypoint sh python:3.12-alpine -c \
      "apk add --no-cache iproute2 >/dev/null 2>&1 && ip route replace $2/32 via $HUB_IP dev eth0 && ip route show $2/32" \
      >/dev/null 2>&1
  }
  routes_ok=1
  ensure_route "${LANE_PREFIX}ingress" "$APP_A_IP" || routes_ok=0
  ensure_route "${LANE_PREFIX}app-a" "$APP_B_IP" || routes_ok=0
  ensure_route "${LANE_PREFIX}app-b" "$EXEC_IP" || routes_ok=0
  [ "$routes_ok" -eq 1 ] && pass "E2E rotas de peer aplicadas (3)" || fail "E2E rotas de peer ausentes"

  TRACE="$(python3 -c 'import uuid;print(uuid.uuid4().hex)')"
  ROOTSPAN="$(python3 -c 'import uuid;print(uuid.uuid4().hex[:16])')"
  CHAIN_OUT="$(docker exec -i "${LANE_PREFIX}ingress" python3 - "$APP_A_IP" "$TRACE" "$ROOTSPAN" <<'PY'
import json, sys, urllib.request
ip, trace, span = sys.argv[1:4]
req = urllib.request.Request("http://%s:8080/chain" % ip, headers={"traceparent": "00-%s-%s-01" % (trace, span)})
try:
    with urllib.request.urlopen(req, timeout=8) as r:
        print("STATUS=%d" % r.status); print("BODY=" + r.read().decode())
except Exception as e:
    print("STATUS=ERR"); print("ERR=%s" % e)
PY
)"
  printf '%s\n' "$CHAIN_OUT"
  if echo "$CHAIN_OUT" | grep -q '^STATUS=200$'; then
    pass "E2E cadeia respondeu 200"
  else
    fail "E2E cadeia nao respondeu 200"
    dcap logs --no-color 2>&1 | tail -25
  fi

  WIDE=""; SPANS_JSON=""
  for i in $(seq 1 50); do
    WIDE="$(docker exec -i "${LANE_PREFIX}ingress" python3 - "$TRACE" "$TOKEN" "$HUB_IP" <<'PY'
import sys, urllib.request
trace, token, hub = sys.argv[1:4]
req = urllib.request.Request("http://%s:8095/trace/%s/wide" % (hub, trace), headers={"x-mesh-token": token})
try:
    with urllib.request.urlopen(req, timeout=3) as r:
        sys.stdout.write(r.read().decode())
except Exception:
    print("{}")
PY
)"
    SPANS_JSON="$(docker exec -i "${LANE_PREFIX}ingress" python3 - "$TRACE" "$TOKEN" "$HUB_IP" <<'PY'
import sys, urllib.request
trace, token, hub = sys.argv[1:4]
req = urllib.request.Request("http://%s:8095/trace/%s/spans" % (hub, trace), headers={"x-mesh-token": token})
try:
    with urllib.request.urlopen(req, timeout=3) as r:
        sys.stdout.write(r.read().decode())
except Exception:
    print("{}")
PY
)"
    n="$(printf '%s' "$SPANS_JSON" | python3 -c 'import json,sys
try: print(len(json.load(sys.stdin).get("spans",[])))
except Exception: print(0)')"
    [ "${n:-0}" -ge 3 ] && break
    sleep 0.3
  done
  printf '%s' "$WIDE" > "$CAP_WORK/wide.json"
  printf '%s' "$SPANS_JSON" > "$CAP_WORK/spans.json"

  python3 - "$CAP_WORK/wide.json" "$CAP_WORK/spans.json" "$TRACE" "$ROOTSPAN" "$APP_A_IP" "$APP_B_IP" "$EXEC_IP" <<'PY' > "$CAP_WORK/wide-verdict.txt"
import json, sys
wpath, spath, trace, root, ipa, ipb, ipe = sys.argv[1:8]
try:
    wide = json.load(open(wpath))
    doc = json.load(open(spath))
except Exception as exc:
    print("FAIL json ilegivel", exc); raise SystemExit(0)
spans = doc.get("spans") or []
ids = {s.get("span_id") for s in spans}
hops = [s for s in spans if s.get("name") == "gateway.hop"]
legs = {a.get("attributes", {}).get("original_dst") for a in hops}
expected = {"%s:8080" % ipa, "%s:8080" % ipb, "%s:8080" % ipe}
problems = []
if wide.get("span_count", len(spans)) < 3:
    problems.append("span_count=%s" % wide.get("span_count", len(spans)))
if wide.get("trace_id") != trace or doc.get("trace_id") != trace:
    problems.append("trace_id=%s" % doc.get("trace_id"))
if len(hops) != 3:
    problems.append("gateway.hop=%d (esperado 3)" % len(hops))
if legs != expected:
    problems.append("legs=%s" % sorted(x for x in legs if x))
for s in spans:
    p = s.get("parent_span_id")
    if p and p != root and p not in ids:
        problems.append("parent orfao %s" % p)
        break
if problems:
    print("FAIL " + " ".join(problems))
else:
    print("PASS span_count=%d hops=3 legs ok" % wide.get("span_count", len(spans)))
PY
  WIDE_LINE="$(cat "$CAP_WORK/wide-verdict.txt")"
  case "$WIDE_LINE" in
    PASS*) pass "E2E wide ${WIDE_LINE#PASS }" ;;
    *) fail "E2E wide ${WIDE_LINE#FAIL }" ;;
  esac

  # Negativo de midia: conexao direta ao 51413 nao entra na captura.
  HOPS_BEFORE="$(python3 - "$CAP_WORK/spans.json" <<'PY'
import json, sys
try:
    print(len([s for s in json.load(open(sys.argv[1])).get("spans", []) if s.get("name") == "gateway.hop"]))
except Exception:
    print(0)
PY
)"
  MEDIA_OUT="$(docker exec -i "${LANE_PREFIX}ingress" python3 - "$MEDIA_IP" <<'PY'
import socket, sys
s = socket.create_connection((sys.argv[1], 51413), timeout=5)
s.sendall(b"hi\n")
print(s.recv(32).decode().strip())
s.close()
PY
)"
  [ "$MEDIA_OUT" = "MEDIA_OK" ] && pass "E2E midia direta 51413 respondeu" || fail "E2E midia direta falhou (${MEDIA_OUT:-ERR})"
  if [ "$CAPTURE_MODE" = "1" ]; then
    nft_media="$(docker exec "${LANE_PREFIX}hub" nft list ruleset 2>/dev/null | grep -c '51413' || true)"
    [ "${nft_media:-0}" -eq 0 ] && pass "E2E nft sem regra para 51413" || fail "E2E nft criou regra para 51413"
  else
    pass "E2E sem captura: negativo de midia trivialmente ok"
  fi
  HOPS_AFTER="$(docker exec -i "${LANE_PREFIX}ingress" python3 - "$TRACE" "$TOKEN" "$HUB_IP" <<'PY'
import json, sys, urllib.request
trace, token, hub = sys.argv[1:4]
req = urllib.request.Request("http://%s:8095/trace/%s/spans" % (hub, trace), headers={"x-mesh-token": token})
try:
    with urllib.request.urlopen(req, timeout=3) as r:
        doc = json.load(r)
    print(len([s for s in doc.get("spans", []) if s.get("name") == "gateway.hop"]))
except Exception:
    print(-1)
PY
)"
  [ "$HOPS_BEFORE" = "$HOPS_AFTER" ] && pass "E2E midia nao gerou span capturado" || fail "E2E midia alterou spans (${HOPS_BEFORE}->${HOPS_AFTER})"

  capture_cleanup
  PROD_AFTER="$(prod_snapshot)"
  [ "$PROD_BEFORE" = "$PROD_AFTER" ] && pass "E2E nenhum container anime2-* tocado" || fail "E2E producao mudou"
fi

finish
exit $([ "$FAIL" -eq 0 ] && echo 0 || echo 1)
