#!/usr/bin/env bash
# Rollback controlado do hub gateway. Nao executa rollout e nao toca em producao
# por conta propria: todos os alvos vem de ROLLBACK_* e devem ser passados pelo
# operador. Rotas /32 vivem no netns de cada alvo e so desaparecem com recreate.
set -uo pipefail

STACK_DIR="${ROLLBACK_STACK_DIR:?ROLLBACK_STACK_DIR obrigatorio}"
PROJECT="${ROLLBACK_PROJECT:?ROLLBACK_PROJECT obrigatorio}"
SERVICES="${ROLLBACK_SERVICES:?ROLLBACK_SERVICES obrigatorio}"
NETWORK="${ROLLBACK_NETWORK:?ROLLBACK_NETWORK obrigatorio}"
VIP="${ROLLBACK_VIP:?ROLLBACK_VIP obrigatorio}"
HUB_IP="${ROLLBACK_HUB_IP:?ROLLBACK_HUB_IP obrigatorio}"
HEALTH_SERVICE="${ROLLBACK_HEALTH_SERVICE:?ROLLBACK_HEALTH_SERVICE obrigatorio}"
DIRECT_URL="${ROLLBACK_DIRECT_URL:?ROLLBACK_DIRECT_URL obrigatorio}"
COMPOSE_NAME="${ROLLBACK_COMPOSE:-docker-compose.hub.yml}"
HEALTH_PATH="${ROLLBACK_HEALTH_PATH:-/health}"
HEALTH_PORT="${ROLLBACK_HEALTH_PORT:-8080}"
SIDECARS="${ROLLBACK_SIDECARS:-route-init}"
COMPOSE_FILE="$STACK_DIR/$COMPOSE_NAME"

info() { printf 'ROLLBACK_STEP %s\n' "$1"; }
ok() { printf 'ROLLBACK_OK %s\n' "$1"; }
fail() { printf 'ROLLBACK_FAIL %s\n' "$1"; exit 1; }

dc() { docker compose -p "$PROJECT" -f "$COMPOSE_FILE" "$@"; }

[ -f "$COMPOSE_FILE" ] || fail "compose ausente: $COMPOSE_FILE"

# 1. Restaurar o backup timestampado mais recente, quando existir.
restore_latest() {
  local base="$1" candidate
  candidate="$(ls -1 "${base}.rollback-"*.bak 2>/dev/null | sort | tail -1 || true)"
  if [ -n "$candidate" ]; then
    cp "$candidate" "$base"
    info "restored $(basename "$candidate")"
  else
    info "no backup for $(basename "$base")"
  fi
}
restore_latest "$COMPOSE_FILE"
restore_latest "$STACK_DIR/.env"

# 2. Sanitizar o compose restaurado: sem NET_ADMIN e sem sidecars de rota.
SIDECARS="$SIDECARS" COMPOSE_FILE="$COMPOSE_FILE" python3 - <<'PY' || fail "sanitizacao do compose falhou"
import os
path = os.environ["COMPOSE_FILE"]
sidecars = set(os.environ["SIDECARS"].split())
lines = open(path, encoding="utf-8").read().splitlines()
out, i = [], 0
while i < len(lines):
    line = lines[i]
    stripped = line.strip()
    if (line.startswith("  ") and not line.startswith("    ")
            and stripped.endswith(":") and stripped[:-1] in sidecars):
        name = stripped[:-1]
        i += 1
        while i < len(lines) and (lines[i].startswith("    ") or not lines[i].strip()):
            i += 1
        out.append("  # sidecar %s removido pelo rollback" % name)
        continue
    if stripped == "cap_add:":
        j, items = i + 1, []
        while j < len(lines) and (lines[j].startswith("      - ") or not lines[j].strip()):
            if lines[j].strip().startswith("- "):
                items.append(lines[j].strip()[2:])
            j += 1
        kept = [item for item in items if item != "NET_ADMIN"]
        if kept:
            out.append(line)
            out.extend("      - " + item for item in kept)
        i = j
        continue
    out.append(line)
    i += 1
open(path, "w", encoding="utf-8").write("\n".join(out) + "\n")
PY
dc config -q || fail "compose sanitizado invalido"

# 3. Remover nft no netns atual antes de recriar; o recreate remove as rotas.
hub_cid="$(dc ps -q hub | head -1)"
if [ -n "$hub_cid" ]; then
  docker exec "$hub_cid" nft delete table ip hub_gateway >/dev/null 2>&1 ||
    info "tabela nft ausente antes do recreate"
fi

# 4. Recriar hub e TODOS os alvos, removendo orfaos do gateway.
dc up -d --remove-orphans --force-recreate --no-deps $SERVICES ||
  fail "recreate de $SERVICES falhou"

# 5. Limpeza explicita apos o recreate (tolera binarios ausentes na imagem).
for svc in $SERVICES; do
  cid="$(dc ps -q "$svc" | head -1)"
  [ -n "$cid" ] || continue
  docker exec "$cid" sh -c "ip route del ${VIP}/32 via ${HUB_IP} dev eth0" >/dev/null 2>&1 ||
    info "rota /32 ausente em ${svc} (recreate ja removeu o netns)"
  docker exec "$cid" nft delete table ip hub_gateway >/dev/null 2>&1 || true
done

# 6. Health e conectividade direta, sem o gateway no caminho.
health_cid="$(dc ps -q "$HEALTH_SERVICE" | head -1)"
[ -n "$health_cid" ] || fail "servico de health nao esta rodando"
docker exec -i "$health_cid" python3 - "$HEALTH_PATH" "$HEALTH_PORT" <<'PY' >/dev/null 2>&1 ||
  fail "health falhou"
import sys, urllib.request
path, port = sys.argv[1], int(sys.argv[2])
with urllib.request.urlopen("http://127.0.0.1:%d%s" % (port, path), timeout=5) as resp:
    sys.exit(0 if resp.status == 200 else 1)
PY
docker exec -i "$health_cid" python3 - "$DIRECT_URL" <<'PY' >/dev/null 2>&1 ||
  fail "conectividade direta falhou"
import sys, urllib.request
with urllib.request.urlopen(sys.argv[1], timeout=5) as resp:
    sys.exit(0 if resp.status == 200 else 1)
PY

# 7. Residuos: sidecar, NET_ADMIN, tabela nft e rotas /32.
for svc in $SIDECARS; do
  if dc config --services | grep -qx "$svc"; then
    fail "sidecar ${svc} ainda presente no compose"
  fi
done
for svc in $SERVICES; do
  cid="$(dc ps -q "$svc" | head -1)"
  [ -n "$cid" ] || continue
  caps="$(docker inspect -f '{{json .HostConfig.CapAdd}}' "$cid")"
  case "$caps" in *NET_ADMIN*) fail "NET_ADMIN ainda presente em ${svc}";; esac
done
hub_now="$(dc ps -q hub | head -1)"
if [ -n "$hub_now" ] && docker exec "$hub_now" nft list table ip hub_gateway >/dev/null 2>&1; then
  fail "tabela ip hub_gateway ainda existe"
fi
for svc in $SERVICES; do
  cid="$(dc ps -q "$svc" | head -1)"
  [ -n "$cid" ] || continue
  if docker exec -i "$cid" python3 - "$VIP" <<'PY' 2>/dev/null | grep -q 'ROUTE_PRESENT'
import sys
a = [int(x) for x in sys.argv[1].split(".")]
target = (a[0] & 0xff) | ((a[1] & 0xff) << 8) | ((a[2] & 0xff) << 16) | ((a[3] & 0xff) << 24)
for line in open("/proc/net/route").read().splitlines()[1:]:
    fields = line.split()
    if len(fields) > 1 and fields[1].upper() == "%08X" % target:
        print("ROUTE_PRESENT")
PY
  then
    fail "rota /32 para ${VIP} ainda presente em ${svc}"
  fi
done
if ! docker network inspect "$NETWORK" >/dev/null 2>&1; then
  fail "rede da stack ${NETWORK} ausente apos o rollback"
fi

ok "restored_compose=$(basename "$COMPOSE_FILE") services=$SERVICES network=$NETWORK"
