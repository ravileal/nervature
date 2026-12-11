#!/usr/bin/env bash
# Regressao da F14: rollback em fileset REAL multi-arquivo (forma do anime2).
#
# Reproduz a forma de producao: `docker-compose.hub.yml` NAO e' auto-suficiente;
# o compose completo vem do `COMPOSE_FILE` do `.env` do stack dir (base + hub).
# Antes do fix o rollback usava um unico `-f docker-compose.hub.yml` e morria com
# "invalid compose project" (fail-closed, mas sem desfazer o swap).
#
# Nada de producao: projeto/rede gw-fileset-*, subnet 172.33/172.34, alvo falso.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROJECT="${FILESET_PROJECT:-gw-fileset-rollback}"
LANE_PREFIX="${FILESET_PREFIX:-gw-fileset-}"
PROBE_IMAGE="${FILESET_PROBE_IMAGE:-python:3.12-alpine}"
VIP="10.99.0.88"
PASS=0
FAIL=0

pass() { PASS=$((PASS + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL=$((FAIL + 1)); printf 'FAIL %s\n' "$1"; }
finish() { printf 'RESULT PASS=%d FAIL=%d\n' "$PASS" "$FAIL"; [ "$FAIL" -eq 0 ]; }

TMP="$(mktemp -d "${TMPDIR:-/tmp}/${LANE_PREFIX}test.XXXXXX")"
STACK="$TMP/stack"
MARKER="$STACK/.gateway-rollout.json"
BACKUP="$TMP/hub-preswap.yml"
ENV_FILE="$STACK/.env"

cleanup() {
  ( cd "$STACK" 2>/dev/null && docker compose -p "$PROJECT" down -v --remove-orphans >/dev/null 2>&1 ) || true
  docker ps -aq --filter "label=com.docker.compose.project=$PROJECT" 2>/dev/null |
    xargs -r docker rm -f >/dev/null 2>&1 || true
  docker network rm "${NET_NAME:-}" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

dca() { ( cd "$STACK" && docker compose -p "$PROJECT" "$@" ); }
cid_of() { dca ps -q "$1" 2>/dev/null | head -1; }

# subnet livre entre as lanes conhecidas
SUBNET=""
for prefix in 172.33 172.34; do
  probe="${LANE_PREFIX}probe-$$"
  if docker network create --driver bridge --subnet "${prefix}.0.0/16" --gateway "${prefix}.0.1" "$probe" >/dev/null 2>&1; then
    docker network rm "$probe" >/dev/null 2>&1 || true
    SUBNET="${prefix}.0.0/16"; PREFIX="$prefix"; break
  fi
done
[ -n "$SUBNET" ] || { fail "nenhuma subnet de teste livre (172.33/172.34)"; finish; exit 1; }
HUB_IP="${PREFIX}.0.2"; ALVO_IP="${PREFIX}.0.6"; GATEWAY_IP="${PREFIX}.0.1"
NET_NAME="${LANE_PREFIX}net"

mkdir -p "$STACK/health"
cp "$ROOT/tests/fixtures/rollout/target_health.py" "$STACK/health/target_health.py"

cat > "$STACK/docker-compose.yml" <<YAML
services:
  hub:
    image: ${PROBE_IMAGE}
    container_name: ${LANE_PREFIX}hub
    command: ["sh", "-c", "echo READY fileset hub; exec python3 -c 'import time; time.sleep(100000)'"]
    networks:
      fileset_net:
        ipv4_address: "${HUB_IP}"
  translator:
    image: ${PROBE_IMAGE}
    container_name: ${LANE_PREFIX}translator
    command: ["python3", "-u", "/health/target_health.py"]
    environment:
      TARGET_PORT: "8080"
      TARGET_NAME: "translator"
    volumes:
      - ./health/target_health.py:/health/target_health.py:ro
    networks:
      fileset_net:
        ipv4_address: "${ALVO_IP}"
networks:
  fileset_net:
    name: "${NET_NAME}"
    driver: bridge
    ipam:
      config:
        - subnet: "${SUBNET}"
          gateway: "${GATEWAY_IP}"
YAML

# Hub PRE-SWAP (sem cap/flags). E' o backup que o rollback restaura.
cat > "$STACK/docker-compose.hub.yml" <<YAML
services:
  hub:
    labels:
      gw.fixture: pre-swap
YAML
cp "$STACK/docker-compose.hub.yml" "$BACKUP"
BACKUP_HASH="$(sha256sum "$BACKUP" | cut -d' ' -f1)"
printf 'COMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml\n' > "$ENV_FILE"

# --- ANTES: forma de producao (multi-arquivo) e prova do defeito antigo. ------
if dca up -d hub translator >"$TMP/up.log" 2>&1; then
  pass "FILESET ANTES stack multi-arquivo de pe"
else
  tail -8 "$TMP/up.log"
  fail "FILESET stack multi-arquivo nao subiu"
  finish; exit 1
fi

if ( cd "$STACK" && docker compose -p "$PROJECT" config -q ) >/dev/null 2>&1; then
  pass "FILESET auto-discovery (COMPOSE_FILE do .env) valida"
else
  fail "FILESET auto-discovery do .env falhou"
fi

OLD_ERR="$TMP/old-form.err"
if docker compose -p "$PROJECT" -f "$STACK/docker-compose.hub.yml" config -q >/dev/null 2>"$OLD_ERR"; then
  fail "FILESET forma antiga (single -f hub.yml) deveria ser invalida"
else
  if grep -q "undefined service\|invalid compose project" "$OLD_ERR"; then
    pass "FILESET RED reproduzido: single -f hub.yml = invalid compose project"
  else
    fail "FILESET single -f falhou por motivo inesperado: $(tr '\n' ' ' < "$OLD_ERR")"
  fi
fi

ALVO_CID="$(cid_of translator)"
[ -n "$ALVO_CID" ] || { fail "FILESET alvo sem cid"; finish; exit 1; }
http_in_ns() { # <cid> <url>
  timeout 30 docker run --rm --network "container:$1" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys, urllib.request
try:
    with urllib.request.urlopen(sys.argv[1], timeout=5) as r:
        sys.exit(0 if r.status == 200 else 1)
except Exception:
    sys.exit(1)
' "$2" >/dev/null 2>&1
}
for _i in $(seq 1 60); do http_in_ns "$ALVO_CID" "http://127.0.0.1:8080/health" && break; sleep 1; done
http_in_ns "$ALVO_CID" "http://127.0.0.1:8080/health" && pass "FILESET alvo direto 200" || fail "FILESET alvo direto nao respondeu"

route_present() { # <cid> <vip>
  timeout 30 docker run --rm --network "container:$1" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys
o = [int(x) for x in sys.argv[1].split(".")]
t = o[0] | (o[1] << 8) | (o[2] << 16) | (o[3] << 24)
found = any(len(f) > 1 and f[1].upper() == "%08X" % t
            for f in [l.split() for l in open("/proc/net/route").read().splitlines()[1:]])
print("ROUTE_PRESENT" if found else "ROUTE_ABSENT")
' "$2" 2>/dev/null | grep -q ROUTE_PRESENT
}

hub_has_targets() { # 0 sim
  local cid
  cid="$(cid_of hub)"
  [ -n "$cid" ] || return 2
  docker inspect -f '{{json .Config.Env}} {{json .Config.Cmd}}' "$cid" 2>/dev/null | grep -q -- "$VIP"
}
hub_caps() { docker inspect -f '{{json .HostConfig.CapAdd}}' "$(cid_of hub)" 2>/dev/null; }

# --- DURANTE: swap para modo hub no MESMO fileset multi-arquivo. --------------
cat > "$STACK/docker-compose.hub.yml" <<YAML
services:
  hub:
    cap_add:
      - NET_ADMIN
    environment:
      GATEWAY_TARGETS: '[{"vip":"${VIP}","dport":8080,"backend_host":"${ALVO_IP}","backend_port":8080}]'
      HUB_IP: "${HUB_IP}"
  route-init-translator:
    image: ${PROBE_IMAGE}
    container_name: ${LANE_PREFIX}route-init-translator
    network_mode: "service:translator"
    cap_add:
      - NET_ADMIN
    command: ["sh", "-c", "apk add --no-cache iproute2 >/dev/null 2>&1; ip route add ${VIP}/32 via ${HUB_IP}; exec python3 -c 'import time; time.sleep(100000)'"]
    restart: "no"
    depends_on:
      translator:
        condition: service_started
YAML

if dca up -d --no-deps --force-recreate hub route-init-translator >"$TMP/swap.log" 2>&1; then
  pass "FILESET swap para modo hub aplicado no fileset multi-arquivo"
else
  tail -8 "$TMP/swap.log"
  fail "FILESET swap para modo hub falhou"
  finish; exit 1
fi

ROUTE_FOUND=0
for _i in $(seq 1 60); do route_present "$ALVO_CID" "$VIP" && { ROUTE_FOUND=1; break; }; sleep 1; done
[ "$ROUTE_FOUND" -eq 1 ] && pass "FILESET DURANTE rota ${VIP}/32 presente no alvo" || fail "FILESET DURANTE rota ${VIP}/32 ausente"

case "$(hub_caps)" in *NET_ADMIN*) CAP_OK=1 ;; *) CAP_OK=0 ;; esac
[ "$CAP_OK" -eq 1 ] && pass "FILESET DURANTE hub com NET_ADMIN" || fail "FILESET DURANTE hub sem NET_ADMIN"
hub_has_targets && pass "FILESET DURANTE hub carrega GATEWAY_TARGETS" || fail "FILESET DURANTE hub sem GATEWAY_TARGETS"

python3 - "$MARKER" "$BACKUP" "$PROJECT" "$NET_NAME" "$HUB_IP" "$VIP" <<'PY'
import json, sys, time
marker, backup, project, network, hub_ip, vip = sys.argv[1:7]
doc = {"mode": "hub", "applied_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
       "compose": "docker-compose.hub.yml", "backup": backup, "project": project,
       "network": network, "hub_service": "hub", "hub_ip": hub_ip,
       "targets": ["translator"], "vips": {"translator": vip}}
with open(marker, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2); fh.write("\n")
PY

run_rollback() {
  /usr/bin/env ROLLBACK_STACK_DIR="$STACK" \
    ROLLBACK_MARKER="$MARKER" \
    ROLLBACK_HEALTH_SERVICE=translator \
    ROLLBACK_HEALTH_PORT=8080 \
    ROLLBACK_HEALTH_PATH=/health \
    ROLLBACK_DIRECT_URL="http://${ALVO_IP}:8080/health" \
    ROLLBACK_PROBE_IMAGE="$PROBE_IMAGE" \
    ROLLBACK_HUB_READY_PATTERN="READY fileset hub" \
    bash "$ROOT/gateway/rollback.sh" "$@"
}

# --- Fail-closed: compose resolvido invalido nao muta nada. -------------------
HUB_CID_BEFORE="$(cid_of hub)"
cp "$ENV_FILE" "$TMP/env.ok"
sed -i 's|^COMPOSE_FILE=.*|COMPOSE_FILE=docker-compose.yml:docker-compose.hub.yml:docker-compose.missing.yml|' "$ENV_FILE"
BROKEN_OUT="$TMP/broken.out"; BROKEN_RC=0
run_rollback >"$BROKEN_OUT" 2>&1 || BROKEN_RC=$?
cp "$TMP/env.ok" "$ENV_FILE"
[ "$BROKEN_RC" -ne 0 ] && grep -q 'compose.*invalido' "$BROKEN_OUT" &&
  pass "FILESET fail-closed: COMPOSE_FILE invalido aborta com compose invalido" ||
  fail "FILESET fail-closed: falhou sem mensagem de compose invalido (rc=$BROKEN_RC)"
[ "$(cid_of hub)" = "$HUB_CID_BEFORE" ] &&
  pass "FILESET fail-closed: hub nao recriado antes da validacao" ||
  fail "FILESET fail-closed: hub mudou antes da validacao"
[ -f "$MARKER" ] && pass "FILESET fail-closed: marker preservado" || fail "FILESET fail-closed: marker sumiu"

# --- DEPOIS: rollback global em modo hub. -------------------------------------
OUT="$TMP/rollback.out"; RC=0
run_rollback >"$OUT" 2>&1 || RC=$?
if [ "$RC" -eq 0 ] && grep -q 'ROLLBACK_OK mode=hub' "$OUT"; then
  pass "FILESET DEPOIS rollback global modo hub OK"
else
  printf '%s\n' "$(tail -12 "$OUT")"
  fail "FILESET DEPOIS rollback global modo hub falhou (rc=$RC)"
fi

[ -z "$(cid_of route-init-translator 2>/dev/null)" ] &&
  pass "FILESET DEPOIS route-init-translator removido" ||
  fail "FILESET DEPOIS route-init-translator ainda existe"
[ -f "$MARKER" ] && fail "FILESET DEPOIS marker nao removido" || pass "FILESET DEPOIS marker removido"
[ "$(sha256sum "$STACK/docker-compose.hub.yml" | cut -d' ' -f1)" = "$BACKUP_HASH" ] &&
  pass "FILESET DEPOIS compose do hub restaurado do backup (hash igual)" ||
  fail "FILESET DEPOIS compose do hub diferente do backup"

ALVO_CID="$(cid_of translator)"
if [ -n "$ALVO_CID" ] && ! route_present "$ALVO_CID" "$VIP"; then
  pass "FILESET DEPOIS rota ${VIP}/32 ausente no alvo"
else
  fail "FILESET DEPOIS rota ${VIP}/32 ainda presente"
fi

case "$(hub_caps)" in
  *NET_ADMIN*) fail "FILESET DEPOIS hub ainda com NET_ADMIN" ;;
  *) pass "FILESET DEPOIS hub sem NET_ADMIN" ;;
esac
if hub_has_targets; then
  fail "FILESET DEPOIS hub ainda carrega GATEWAY_TARGETS"
else
  pass "FILESET DEPOIS hub sem GATEWAY_TARGETS"
fi

for _i in $(seq 1 60); do http_in_ns "$ALVO_CID" "http://127.0.0.1:8080/health" && break; sleep 1; done
http_in_ns "$ALVO_CID" "http://127.0.0.1:8080/health" &&
  pass "FILESET DEPOIS alvo direto 200" ||
  fail "FILESET DEPOIS alvo direto nao respondeu"

finish
