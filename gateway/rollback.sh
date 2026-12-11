#!/usr/bin/env bash
# Rollback controlado do rollout A do hub gateway.
#
# O estado anterior vem do backup timestampado que o rollout gravou ANTES de
# aplicar gateway/route-init (compose do stack sem gateway). Sem marker de
# rollout nao ha o que desfazer; com marker e backup ausente/ilegivel o script
# aborta ANTES de mexer em qualquer coisa (fail-closed).
#
# Desfaz, nesta ordem:
#   1. rota /32 em cada netns de alvo (via sidecar route-init, ou helper com NET_ADMIN);
#   2. tabela nft do gateway;
#   3. containers gateway e route-init;
#   4. compose restaurado e sanitizado (sem sidecars, sem NET_ADMIN);
#   5. health service/port/path e conectividade direta, sem gateway no caminho;
#   6. residuos (rotas, NET_ADMIN, nft, containers, rede).
# Alvos nao sao recriados: o rollout nunca os tocou, o rollback tambem nao.
#
# Com `--only <alvo>` desfaz SOMENTE aquele alvo: rota /32 do netns do alvo,
# route-init, entrada no GATEWAY_TARGETS do compose gerado, marker reduzido e
# restart do gateway para o conjunto restante; os outros alvos e o hub ficam.
set -uo pipefail

ONLY=""
while [ $# -gt 0 ]; do
  case "$1" in
    --only) ONLY="${2:-}"; shift 2 ;;
    -h|--help) printf 'uso: rollback.sh [--only <alvo>]\n'; exit 0 ;;
    *) printf 'ROLLBACK_FAIL argumento desconhecido: %s\n' "$1"; exit 1 ;;
  esac
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_TOOL="${ROLLBACK_COMPOSE_TOOL:-$ROOT/gateway/compose_targets.py}"
STACK_DIR="${ROLLBACK_STACK_DIR:?ROLLBACK_STACK_DIR obrigatorio}"
MARKER="${ROLLBACK_MARKER:-$STACK_DIR/.gateway-rollout.json}"
COMPOSE_NAME="${ROLLBACK_COMPOSE:-}"
PROJECT="${ROLLBACK_PROJECT:-}"
NETWORK="${ROLLBACK_NETWORK:-}"
HEALTH_SERVICE="${ROLLBACK_HEALTH_SERVICE:?ROLLBACK_HEALTH_SERVICE obrigatorio}"
HEALTH_PATH="${ROLLBACK_HEALTH_PATH:-/health}"
HEALTH_PORT="${ROLLBACK_HEALTH_PORT:?ROLLBACK_HEALTH_PORT obrigatorio}"
DIRECT_URL="${ROLLBACK_DIRECT_URL:?ROLLBACK_DIRECT_URL obrigatorio}"
GATEWAY_SERVICE="${ROLLBACK_GATEWAY_SERVICE:-gateway}"
PROBE_IMAGE="${ROLLBACK_PROBE_IMAGE:-python:3.12-alpine}"

info() { printf 'ROLLBACK_STEP %s\n' "$1"; }
ok() { printf 'ROLLBACK_OK %s\n' "$1"; }
fail() { printf 'ROLLBACK_FAIL %s\n' "$1"; exit 1; }

[ -d "$STACK_DIR" ] || fail "stack ausente: $STACK_DIR"

dcs() { ( cd "$STACK_DIR" && docker compose -p "$PROJECT" "${COMPOSE_ARGS[@]}" "$@" ); }

# --- 0. Marker e backup: nada e tocado antes dos dois passarem. ----------------
if [ ! -f "$MARKER" ]; then
  # Sem marker nao ha backup nem project/rede conhecidos. Antes de declarar
  # "nada a desfazer", detecta stack com o hub em modo gateway: ai o skip
  # silencioso esconderia um hub com flags/NET_ADMIN que ninguem desfaz.
  HUB_GUESS_COMPOSE="${ROLLBACK_COMPOSE:-docker-compose.hub.yml}"
  if [ -f "$STACK_DIR/$HUB_GUESS_COMPOSE" ] &&
     python3 - "$STACK_DIR/$HUB_GUESS_COMPOSE" "${ROLLBACK_HUB_SERVICE:-hub}" <<'PY'
import re
import sys

path, hub = sys.argv[1:3]
inside = False
for line in open(path, encoding="utf-8").read().splitlines():
    if re.match(r"^  %s:\s*$" % re.escape(hub), line):
        inside = True
        continue
    if inside and re.match(r"^  [A-Za-z0-9_.-]+:\s*$", line):
        break
    if inside and ("--gateway-targets" in line or "NET_ADMIN" in line):
        raise SystemExit(0)
raise SystemExit(1)
PY
  then
    printf 'ROLLBACK_WARN marker ausente mas hub em modo gateway no compose %s\n' "$HUB_GUESS_COMPOSE" >&2
    fail "marker ausente com hub em modo gateway; crie o marker mode=hub antes do rollback"
  fi
  ok "skip=no-marker stack=$STACK_DIR"
  exit 0
fi

MARKER_ENV="$(python3 - "$MARKER" <<'PY' 2>/dev/null || true
import json
import shlex
import sys

try:
    doc = json.load(open(sys.argv[1], encoding="utf-8"))
except Exception:
    raise SystemExit(1)

def put(name, value):
    print("%s=%s" % (name, shlex.quote("" if value is None else str(value))))

put("M_COMPOSE", doc.get("compose", "docker-compose.gateway.yml"))
put("M_MODE", doc.get("mode", "sidecar"))
put("M_BACKUP", doc.get("backup", ""))
put("M_PROJECT", doc.get("project", ""))
put("M_NETWORK", doc.get("network", ""))
put("M_HUB_SERVICE", doc.get("hub_service", "hub"))
put("M_HUB_IP", doc.get("hub_ip", ""))
put("M_CODE_DIR", doc.get("code_dir", ""))
put("M_CODE_BACKUP", doc.get("code_backup", ""))
put("M_TARGETS", " ".join(doc.get("targets", [])))
vips = doc.get("vips", {})
for target in doc.get("targets", []):
    key = str(target).upper().replace("-", "_")
    put("M_VIP_%s" % key, vips.get(target, ""))
PY
)" || fail "marker ilegivel: $MARKER"
# shellcheck disable=SC1090
eval "$MARKER_ENV"

[ -n "$M_BACKUP" ] || fail "marker sem backup registrado"
[ -s "$M_BACKUP" ] || fail "backup ausente ou vazio: $M_BACKUP"
[ -r "$M_BACKUP" ] || fail "backup ilegivel: $M_BACKUP"
python3 -c 'import sys; open(sys.argv[1], encoding="utf-8").read(1)' "$M_BACKUP" ||
  fail "backup ilegivel: $M_BACKUP"

COMPOSE_NAME="${COMPOSE_NAME:-$M_COMPOSE}"
PROJECT="${PROJECT:-$M_PROJECT}"
NETWORK="${NETWORK:-$M_NETWORK}"
MODE="${M_MODE:-sidecar}"
HUB_IP="${ROLLBACK_HUB_IP:-$M_HUB_IP}"
COMPOSE_FILE="$STACK_DIR/$COMPOSE_NAME"

[ -n "$PROJECT" ] || fail "projeto ausente (marker sem project)"
[ -n "$NETWORK" ] || fail "rede ausente (marker sem network)"
[ -f "$COMPOSE_FILE" ] || fail "compose do rollout ausente: $COMPOSE_FILE"

# --- Resolucao do compose: fileset real (multi-arquivo) x arquivo unico. ------
# Em producao o marker aponta UM arquivo do fileset (ex.: docker-compose.hub.yml),
# mas o compose completo vem do `COMPOSE_FILE` do `.env` do stack (base + hub).
# A forma antiga, uma unica `-f <marker-compose>`, morre com "invalid compose
# project" quando o arquivo depende de servicos do base (hub-mode do anime2).
# Overrides: ROLLBACK_COMPOSE_FILES (lista separada por ':' ou espaco) e
# ROLLBACK_COMPOSE (arquivo unico, compatibilidade com o modo A).
COMPOSE_ARGS=()
compose_files_list=""
if [ -n "${ROLLBACK_COMPOSE_FILES:-}" ]; then
  compose_files_list="$ROLLBACK_COMPOSE_FILES"
elif [ -f "$STACK_DIR/.env" ]; then
  env_compose="$(sed -n 's/^[[:space:]]*COMPOSE_FILE[[:space:]]*=[[:space:]]*//p' "$STACK_DIR/.env" | tail -1)"
  env_compose="${env_compose%$'\r'}"
  case "$env_compose" in
    \"*\") env_compose="${env_compose%\"}"; env_compose="${env_compose#\"}" ;;
    \'*\') env_compose="${env_compose%\'}"; env_compose="${env_compose#\'}" ;;
  esac
  if [ -n "$env_compose" ]; then
    compose_count=0
    compose_has_marker=0
    for f in $(printf '%s' "$env_compose" | tr ':' ' '); do
      [ -n "$f" ] || continue
      compose_count=$((compose_count + 1))
      [ "$f" = "$COMPOSE_NAME" ] && compose_has_marker=1
    done
    # So troca para a lista quando o arquivo do marker FAZ PARTE dela e ela tem
    # mais de um arquivo; um marker fora do COMPOSE_FILE (modo A) segue single.
    if [ "$compose_has_marker" -eq 1 ] && [ "$compose_count" -gt 1 ]; then
      compose_files_list="$env_compose"
    fi
  fi
fi
if [ -n "$compose_files_list" ]; then
  for f in $(printf '%s' "$compose_files_list" | tr ':' ' '); do
    [ -n "$f" ] || continue
    COMPOSE_ARGS+=(-f "$f")
  done
fi
if [ "${#COMPOSE_ARGS[@]}" -eq 0 ]; then
  COMPOSE_ARGS=(-f "$COMPOSE_NAME")
fi
info "marker ok backup=$(basename "$M_BACKUP") project=$PROJECT network=$NETWORK compose=[${COMPOSE_ARGS[*]}]"

# Alvos e VIPs: marker e a fonte; ROLLBACK_VIPS permite override manual.
VIPS=""
if [ -n "${ROLLBACK_VIPS:-}" ]; then
  VIPS="$ROLLBACK_VIPS"
else
  for target in $M_TARGETS; do
    key="$(printf '%s' "$target" | tr 'a-z-' 'A-Z_')"
    eval "vip=\${M_VIP_${key}:-}"
    [ -n "$vip" ] && VIPS="$VIPS ${target}=${vip}"
  done
  VIPS="${VIPS# }"
fi
[ -n "$VIPS" ] || fail "nenhum VIP derivado do marker"

SIDECARS="${ROLLBACK_SIDECARS:-}"
if [ -z "$SIDECARS" ]; then
  for target in $M_TARGETS; do
    SIDECARS="$SIDECARS route-init-${target}"
  done
  SIDECARS="${SIDECARS# }"
fi
# Validacao fail-closed ANTES de qualquer mutacao: compose resolvido invalido
# (fileset quebrado, arquivo ausente, servico dependente fora do conjunto) aborta
# aqui, com marker/backup e containers intactos.
if ! compose_valid_out="$(dcs config --services 2>&1)"; then
  printf '%s\n' "$compose_valid_out" | tail -3 >&2
  fail "compose resolvido invalido (mode=$MODE compose=[${COMPOSE_ARGS[*]}])"
fi
SERVICES="$compose_valid_out"

HUB_SERVICE="${ROLLBACK_HUB_SERVICE:-$M_HUB_SERVICE}"
hub_cid="$(dcs ps -q "$HUB_SERVICE" 2>/dev/null | head -1)"
[ -n "$hub_cid" ] ||
  fail "hub ${HUB_SERVICE} nao esta rodando; netns nao pode ser limpo/verificado"
gateway_cid="$(dcs ps -q "$GATEWAY_SERVICE" 2>/dev/null | head -1)"

# Suite no netns do hub (gateway compartilha esse netns). Enquanto o gateway
# esta de pe usamos `docker exec`; depois dele usamos um helper efemero com
# NET_ADMIN, porque o efeito na netns do hub sobrevive ao container.
hub_netns() { # <script sh>
  if [ -n "$gateway_cid" ] &&
     [ "$(docker inspect -f '{{.State.Running}}' "$gateway_cid" 2>/dev/null)" = "true" ]; then
    docker exec "$gateway_cid" sh -c "$1"
  else
    timeout 45 docker run --rm --network "container:$hub_cid" --cap-add NET_ADMIN \
      --entrypoint sh "$PROBE_IMAGE" \
      -c "apk add --no-cache nftables iproute2 >/dev/null 2>&1; $1"
  fi
}

# Leitura do netns do hub com marcadores: helper/gateway sem `ip`/`nft` NAO
# pode ser confundido com "sem residuo". Tabela 100/nft ausentes tem erro
# esperado ("FIB table does not exist" / "No such file or directory"); qualquer
# outro erro vira marcador *_FAIL e a verificacao falha.
hub_measure() {
  hub_netns '
r="$(ip rule show 2>&1)" || { echo RULES_FAIL; }
printf "%s\n" "$r"
echo T100
t="$(ip route show table 100 2>&1)"; trc=$?
if [ "$trc" -ne 0 ] && ! printf "%s" "$t" | grep -q "FIB table does not exist"; then
  echo T100_FAIL
fi
printf "%s\n" "$t"
echo NFT
n="$(nft list table ip hub_gateway 2>&1)"; nrc=$?
if [ "$nrc" -ne 0 ] && ! printf "%s" "$n" | grep -q "No such file or directory"; then
  echo NFT_FAIL
fi
printf "%s\n" "$n"'
}

hub_verify_clean() { # 0 limpo, 1 residuo, 2 medicao invalida
  local state pair vip
  state="$(hub_measure)" || return 2
  printf '%s\n' "$state" | grep -q '^T100$' || return 2
  printf '%s\n' "$state" | grep -q '^NFT$' || return 2
  printf '%s\n' "$state" | grep -q '_FAIL' && return 2
  for pair in $VIPS; do
    vip="${pair#*=}"
    printf '%s\n' "$state" | grep -q "$vip" && return 1
  done
  printf '%s\n' "$state" | grep -q '^table ip hub_gateway' && return 1
  return 0
}

# --- 1. Rota /32 de cada alvo: some do netns do alvo, sem recriar o alvo. ------
# 0 = presente, 1 = ausente medido, 2 = nao foi possivel medir (helper falhou).
probe_route() { # <cid> <vip>
  local out
  out="$(timeout 45 docker run --rm --network "container:$1" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys
octets = [int(x) for x in sys.argv[1].split(".")]
target = octets[0] | (octets[1] << 8) | (octets[2] << 16) | (octets[3] << 24)
for line in open("/proc/net/route").read().splitlines()[1:]:
    fields = line.split()
    if len(fields) > 1 and fields[1].upper() == "%08X" % target:
        print("ROUTE_PRESENT")
        sys.exit(0)
print("ROUTE_ABSENT")
sys.exit(0)
' "$2" 2>/dev/null)" || return 2
  case "$out" in
    *ROUTE_PRESENT*) return 0 ;;
    *ROUTE_ABSENT*) return 1 ;;
    *) return 2 ;;
  esac
}

probe_http_accept() { # <cid> <url> <"accept list">
  timeout 45 docker run --rm --network "container:$1" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys, urllib.request
accept = {int(x) for x in sys.argv[2].split()}
try:
    with urllib.request.urlopen(sys.argv[1], timeout=5) as resp:
        print("HTTP_STATUS=%d" % resp.status)
        sys.exit(0 if resp.status in accept else 1)
except Exception as exc:
    print("HTTP_STATUS=ERR type=%s" % type(exc).__name__)
    sys.exit(1)
' "$2" "$3"
}

target_known_in_file() { # <alvo> -> 0 se listado no ROLLBACK_TARGETS_FILE
  [ -n "${ROLLBACK_TARGETS_FILE:-}" ] || return 1
  [ -r "$ROLLBACK_TARGETS_FILE" ] || fail "ROLLBACK_TARGETS_FILE ilegivel: $ROLLBACK_TARGETS_FILE"
  python3 - "$ROLLBACK_TARGETS_FILE" "$1" <<'PY'
import json
import sys
try:
    doc = json.load(open(sys.argv[1], encoding="utf-8"))
except Exception:
    raise SystemExit(2)
services = {str(t.get("service")) for t in doc.get("targets", []) if isinstance(t, dict)}
raise SystemExit(0 if sys.argv[2] in services else 1)
PY
  case $? in
    0) return 0 ;;
    1) return 1 ;;
    *) fail "ROLLBACK_TARGETS_FILE invalido: $ROLLBACK_TARGETS_FILE" ;;
  esac
}

remaining_health_lines() { # linhas "servico vip porta path accept ip" dos alvos restantes
  python3 - "$ROLLBACK_TARGETS_FILE" "$M_TARGETS" "$ONLY" <<'PY'
import json
import sys

doc = json.load(open(sys.argv[1], encoding="utf-8"))
applied = set(sys.argv[2].split())
removed = sys.argv[3]
for target in doc.get("targets", []):
    service = str(target.get("service"))
    if service not in applied or service == removed:
        continue
    accept = " ".join(str(a) for a in target.get("health_accept", [200]))
    print("%s %s %s %s %s %s" % (
        service, target.get("vip"), int(target.get("health_port", target.get("backend_port"))),
        target.get("health_path", "/health"), accept, target.get("ip")))
PY
}

# Rollback de UM alvo. Mede antes de mexer; qualquer medicao invalida aborta
# sem declarar limpo. O gateway so e recriado porque o conjunto de alvos muda.
target_rollback() {
  local target="$1" vip tc rc cid sidecar_cid gw_cid remaining line
  local other ovip ocid rrc routed_others ready_log
  case " $M_TARGETS " in
    *" $target "*)
      ;;
    *)
      # Fora do marker: idempotente (ja removido). Sem ROLLBACK_TARGETS_FILE nao
      # ha como distinguir nome inexistente de alvo ja removido, entao skip;
      # com o arquivo, nome fora dele e erro explicito.
      if target_known_in_file "$target"; then
        ok "skip=not-applied target=$target applied=[$M_TARGETS]"
        return 0
      fi
      if [ -n "${ROLLBACK_TARGETS_FILE:-}" ]; then
        fail "alvo desconhecido em --only: $target (declarados: [$M_TARGETS])"
      fi
      ok "skip=not-applied target=$target applied=[$M_TARGETS]"
      return 0
      ;;
  esac

  remaining="$(printf '%s\n' $M_TARGETS | grep -vx "$target" | tr '\n' ' ')"
  remaining="${remaining% }"

  vip=""
  for pair in $VIPS; do
    [ "${pair%%=*}" = "$target" ] && vip="${pair#*=}"
  done
  [ -n "$vip" ] || fail "VIP do alvo $target ausente no marker"

  tc="$(dcs ps -q "$target" 2>/dev/null | head -1)"
  [ -n "$tc" ] || fail "alvo $target nao esta rodando; rota ${vip}/32 nao pode ser medida/removida"

  sidecar_cid="$(dcs ps -q "route-init-${target}" 2>/dev/null | head -1)"

  probe_route "$tc" "$vip"
  rc=$?
  [ "$rc" -eq 2 ] && fail "nao foi possivel medir a rota ${vip}/32 em $target"
  if [ "$rc" -eq 1 ]; then
    # Declarado mas nunca aplicado: sem rota nao ha nada a desfazer. Nao recria
    # gateway nem reescreve compose/marker (decisao vem da medicao, nao do marker).
    ok "skip=not-applied target=$target (sem rota ${vip}/32; nada mutado)"
    return 0
  fi

  # "Ultimo alvo" e medido por rota, nao pelo marker: o rollout grava todos os
  # alvos declarados no marker mesmo aplicando um so. So recusa se nenhum outro
  # alvo tiver rota /32 (sem conjunto restante, o caminho e o rollback global).
  routed_others=0
  for pair in $VIPS; do
    other="${pair%%=*}"
    [ "$other" = "$target" ] && continue
    ovip="${pair#*=}"
    ocid="$(dcs ps -q "$other" 2>/dev/null | head -1)"
    [ -n "$ocid" ] || continue
    probe_route "$ocid" "$ovip"
    rrc=$?
    [ "$rrc" -eq 2 ] && fail "nao foi possivel medir a rota ${ovip}/32 em $other"
    [ "$rrc" -eq 0 ] && routed_others=$((routed_others + 1))
  done
  [ "$routed_others" -gt 0 ] ||
    fail "alvo $target e o unico alvo com rota; use o rollback global (sem --only)"

  if [ "$rc" -eq 0 ]; then
    if [ -n "$sidecar_cid" ]; then
      docker exec "$sidecar_cid" ip route del "${vip}/32" >/dev/null 2>&1 ||
        info "rota ${vip}/32 ja ausente em $target (sidecar)"
    else
      timeout 45 docker run --rm --network "container:$tc" --cap-add NET_ADMIN \
        --entrypoint sh "$PROBE_IMAGE" \
        -c "apk add --no-cache iproute2 >/dev/null 2>&1; ip route del ${vip}/32" \
        >/dev/null 2>&1 || info "rota ${vip}/32 ja ausente em $target (helper)"
    fi
    probe_route "$tc" "$vip"
    rc=$?
    [ "$rc" -eq 2 ] && fail "nao foi possivel remedir a rota ${vip}/32 em $target"
    [ "$rc" -eq 0 ] && fail "rota ${vip}/32 ainda presente em $target depois da limpeza"
  fi
  info "rota ${vip}/32 ausente em $target (pre-medicao=$rc)"

  for cid in $(dcs ps -aq "route-init-${target}" 2>/dev/null || true); do
    docker rm -f "$cid" >/dev/null 2>&1 || fail "falha ao remover route-init-${target}"
  done
  [ -z "$(dcs ps -aq "route-init-${target}" 2>/dev/null || true)" ] ||
    fail "container route-init-${target} ainda presente"
  info "route-init-${target} removido"

  python3 - "$COMPOSE_FILE" "$target" "$vip" <<'PY' || fail "remocao do alvo no compose falhou"
import json
import re
import sys

path, target, vip = sys.argv[1:4]
text = open(path, encoding="utf-8").read()
lines = text.splitlines()
out, index, removed = [], 0, 0
while index < len(lines):
    line = lines[index]
    if line.rstrip() == "  route-init-%s:" % target:
        index += 1
        while index < len(lines) and (lines[index].startswith("    ") or not lines[index].strip()):
            index += 1
        out.append("  # servico route-init-%s removido pelo rollback --only" % target)
        removed += 1
        continue
    out.append(line)
    index += 1
if removed != 1:
    raise SystemExit("route-init-%s: %d blocos no compose" % (target, removed))
text = "\n".join(out) + "\n"

edited = [0]

def strip_target(match):
    payload = json.loads(match.group(3))
    kept = [item for item in payload if str(item.get("vip")) != vip]
    if len(kept) != len(payload) - 1:
        raise SystemExit("GATEWAY_TARGETS sem item vip %s" % vip)
    edited[0] += 1
    return match.group(1) + match.group(2) + json.dumps(kept, separators=(",", ":")) + match.group(2)

text = re.sub(r"(?m)^(\s*GATEWAY_TARGETS:\s*)(['\"])(.*?)\2\s*$", strip_target, text)
if edited[0] < 2:
    raise SystemExit("GATEWAY_TARGETS editado %d vez(es)" % edited[0])
open(path, "w", encoding="utf-8").write(text)
PY
  dcs config -q || fail "compose apos --only invalido"
  info "compose reduzido: alvo $target fora do GATEWAY_TARGETS"

  python3 - "$MARKER" "$target" <<'PY' || fail "atualizacao do marker falhou"
import json
import sys
import time

path, target = sys.argv[1:3]
doc = json.load(open(path, encoding="utf-8"))
targets = list(doc.get("targets", []))
if target not in targets:
    raise SystemExit("alvo %s ausente no marker" % target)
targets.remove(target)
if not targets:
    raise SystemExit("marker ficaria sem alvos")
doc["targets"] = targets
vips = doc.get("vips") or {}
vips.pop(target, None)
doc["vips"] = vips
doc["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
with open(path, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY
  info "marker reduzido: restantes=[$remaining]"

  # A tabela nft e derivada de GATEWAY_TARGETS no boot do proxy: apagar e deixar
  # o restart reaplicar somente os alvos restantes. As ip rules/rotas locais dos
  # VIPs restantes continuam validas; as do VIP removido saem logo abaixo.
  gw_cid="$(dcs ps -q "$GATEWAY_SERVICE" 2>/dev/null | head -1)"
  if [ -n "$gw_cid" ]; then
    hub_netns "nft delete table ip hub_gateway 2>/dev/null || true" >/dev/null 2>&1 ||
      fail "remocao da tabela nft falhou antes do restart"
    dcs up -d --no-deps --force-recreate "$GATEWAY_SERVICE" >/dev/null 2>&1 ||
      fail "restart do gateway apos --only falhou"
    # `logs | grep -q` sob pipefail morre com 141 (SIGPIPE) quando o log passa de
    # ~64KB: grep casa cedo, fecha o pipe e o docker compose leva SIGPIPE. Log em
    # arquivo, grep no arquivo.
    ready=0
    ready_log="$(mktemp "${TMPDIR:-/tmp}/gw-rollback-ready.XXXXXX")" ||
      fail "mktemp do log de READY falhou"
    for _i in $(seq 1 90); do
      dcs logs --no-color "$GATEWAY_SERVICE" >"$ready_log" 2>&1 || true
      if grep -q 'READY hub proxy' "$ready_log"; then
        ready=1
        break
      fi
      sleep 1
    done
    rm -f "$ready_log"
    [ "$ready" -eq 1 ] || fail "gateway sem READY apos --only"
    gateway_cid="$(dcs ps -q "$GATEWAY_SERVICE" 2>/dev/null | head -1)"
    info "gateway recriado para o conjunto [$remaining]"
  else
    info "gateway ausente; recriacao dispensada"
  fi

  hub_netns "while ip rule del iif eth0 to ${vip}/32 lookup 100 2>/dev/null; do :; done; ip route del local ${vip}/32 dev lo table 100 2>/dev/null || true" >/dev/null 2>&1 ||
    fail "limpeza do netns do hub falhou para ${vip}"
  # O gateway recriado ainda pode estar no `apk add` do entrypoint (sem ip/nft
  # para o exec da medicao): repetir ate a medicao ser valida, fail-closed ao fim.
  hub_state=""
  for _try in $(seq 1 30); do
    hub_state="$(hub_measure 2>/dev/null || true)"
    if printf '%s\n' "$hub_state" | grep -q '^T100$' &&
       printf '%s\n' "$hub_state" | grep -q '^NFT$' &&
       ! printf '%s\n' "$hub_state" | grep -q '_FAIL'; then
      break
    fi
    sleep 1
  done
  printf '%s\n' "$hub_state" | grep -q '^T100$' ||
    fail "medicao da tabela 100 invalida apos --only"
  printf '%s\n' "$hub_state" | grep -q '^NFT$' ||
    fail "medicao do nft invalida apos --only"
  printf '%s\n' "$hub_state" | grep -q '_FAIL' &&
    fail "medicao do netns do hub invalida apos --only"
  printf '%s\n' "$hub_state" | grep -q "$vip" &&
    fail "residuo de ${vip} no netns do hub apos --only"
  printf '%s\n' "$hub_state" | grep -q '^table ip hub_gateway' ||
    fail "tabela nft ausente apos restart do gateway"
  info "netns do hub sem residuo do VIP ${vip}"

  if [ -n "$(dcs ps -q "$GATEWAY_SERVICE" 2>/dev/null | head -1)" ]; then
    gw_cid="$(dcs ps -q "$GATEWAY_SERVICE" 2>/dev/null | head -1)"
    GW_TARGETS_ENV="$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$gw_cid" |
      sed -n 's/^GATEWAY_TARGETS=//p' | head -1)"
    python3 - "$GW_TARGETS_ENV" "$vip" <<'PY' || fail "GATEWAY_TARGETS do gateway ainda tem o alvo removido"
import json
import sys

items = json.loads(sys.argv[1] or "[]")
vips = [str(item.get("vip")) for item in items if isinstance(item, dict)]
if sys.argv[2] in vips:
    raise SystemExit("VIP removido ainda no gateway")
if not vips:
    raise SystemExit("gateway sem alvos restantes")
PY
    info "gateway com alvos restantes (sem ${vip})"
  fi

  if [ -n "${ROLLBACK_TARGETS_FILE:-}" ]; then
    REMAIN_LINES="$(remaining_health_lines)" || fail "leitura dos alvos restantes falhou"
    while read -r svc2 vip2 port2 path2 accept2 ip2; do
      [ -n "$svc2" ] || continue
      cid2="$(dcs ps -q "$svc2" 2>/dev/null | head -1)"
      [ -n "$cid2" ] || fail "alvo restante $svc2 nao esta rodando"
      # Alvo declarado mas ainda nao aplicado nao tem rota /32: nao ha health a
      # preservar. So alvo com rota medida (aplicado) passa pelo gate de health.
      probe_route "$cid2" "$vip2"
      rc=$?
      [ "$rc" -eq 2 ] && fail "nao foi possivel medir a rota ${vip2}/32 em $svc2"
      if [ "$rc" -eq 0 ]; then
        probe_http_accept "$cid2" "http://${vip2}:${port2}${path2}" "$accept2" >/dev/null 2>&1 ||
          fail "health do alvo restante $svc2 falhou via ${vip2}"
        info "alvo restante $svc2 verde via ${vip2}"
      else
        info "alvo restante $svc2 declarado mas nao aplicado (sem rota ${vip2}/32)"
      fi
    done <<< "$REMAIN_LINES"
  fi

  ok "only_removed=$target vip=$vip remaining=[$remaining] compose=$(basename "$COMPOSE_FILE")"
}

probe_url() { # <cid> <url>
  timeout 45 docker run --rm --network "container:$1" --entrypoint python3 "$PROBE_IMAGE" -c '
import sys, urllib.request
try:
    with urllib.request.urlopen(sys.argv[1], timeout=5) as resp:
        print("HTTP_STATUS=%d" % resp.status)
        sys.exit(0 if resp.status == 200 else 1)
except Exception as exc:
    print("HTTP_STATUS=ERR type=%s" % type(exc).__name__)
    sys.exit(1)
' "$2"
}

# ---------------------------------------------------------------------------
# Modo hub (Task 5): o proprio hub Rust e' o gateway TPROXY. Sem sidecar
# `gateway`; os route-init dos alvos continuam existindo. O marker carrega
# `mode: hub`; markers antigos (sem campo) seguem no caminho sidecar.
# ---------------------------------------------------------------------------
hub_live_targets_json() { # GATEWAY_TARGETS do hub em modo live (env ou flag)
  local cid
  cid="${hub_cid:-$(dcs ps -q "$HUB_SERVICE" 2>/dev/null | head -1)}"
  [ -n "$cid" ] || return 1
  docker inspect "$cid" --format '{{json .Config}}' 2>/dev/null | python3 -c '
import json
import sys

cfg = json.load(sys.stdin)
env = {}
for item in cfg.get("Env") or []:
    if "=" in item:
        key, value = item.split("=", 1)
        env[key] = value
if env.get("GATEWAY_TARGETS", "").strip():
    print(env["GATEWAY_TARGETS"])
    raise SystemExit(0)
args = cfg.get("Cmd") or []
for index, arg in enumerate(args):
    if arg == "--gateway-targets" and index + 1 < len(args):
        print(args[index + 1])
        raise SystemExit(0)
    if arg.startswith("--gateway-targets="):
        print(arg.split("=", 1)[1])
        raise SystemExit(0)
raise SystemExit(1)
'
}

hub_targets_match() { # <arquivo json esperado>: 0 igual, 1 diferente, 2 falha de leitura
  local payload
  payload="$(hub_live_targets_json)" || return 2
  python3 -c '
import json
import sys
try:
    live = json.loads(sys.argv[1] or "[]")
    expected = json.load(open(sys.argv[2], encoding="utf-8"))
except Exception:
    sys.exit(2)
sys.exit(0 if live == expected else 1)
' "$payload" "$1"
}

target_entry_fields() { # <alvo> -> "dport ip" do targets file; vazio quando nao listado
  [ -n "${ROLLBACK_TARGETS_FILE:-}" ] || return 0
  [ -r "$ROLLBACK_TARGETS_FILE" ] || return 2
  python3 - "$ROLLBACK_TARGETS_FILE" "$1" <<'PY'
import json
import sys

try:
    doc = json.load(open(sys.argv[1], encoding="utf-8"))
except Exception:
    raise SystemExit(2)
for target in doc.get("targets", []):
    if not isinstance(target, dict) or str(target.get("service")) != sys.argv[2]:
        continue
    dport = target.get("dport", target.get("health_port", ""))
    print("%s %s" % (dport, target.get("ip", "")))
    raise SystemExit(0)
raise SystemExit(0)
PY
}

vip_still_targeted() { # <json restante> <vip>: 0 ainda tem entrada, 1 nao tem, 2 invalido
  python3 -c '
import json
import sys
try:
    items = json.load(open(sys.argv[1], encoding="utf-8"))
except Exception:
    sys.exit(2)
sys.exit(0 if any(isinstance(i, dict) and str(i.get("vip")) == sys.argv[2] for i in items) else 1)
' "$1" "$2"
}

hub_wait_ready() { # espera a linha de listener do hub live; log em arquivo (SIGPIPE)
  local ready_log ready=0 i
  # Em producao o modo hub so pode ser dado pelo binario Rust; a lane sintetica
  # (hub-proxy.py) declara o padrao dela via ROLLBACK_HUB_READY_PATTERN.
  local padrao="${ROLLBACK_HUB_READY_PATTERN:-gateway TPROXY ouvindo}"
  ready_log="$(mktemp "${TMPDIR:-/tmp}/gw-hub-rollback-ready.XXXXXX")" ||
    fail "mktemp do log do hub falhou"
  for i in $(seq 1 120); do
    dcs logs --no-color "$HUB_SERVICE" >"$ready_log" 2>&1 || true
    if grep -qE "$padrao" "$ready_log"; then
      ready=1
      break
    fi
    sleep 1
  done
  rm -f "$ready_log"
  [ "$ready" -eq 1 ]
}

restore_compose() { # <orig> <dest>: volta o compose aplicado quando um passo seguinte falha
  cp "$1" "$2" >/dev/null 2>&1 && info "compose revertido ao original apos falha"
}

restore_marker() { # <orig> <dest>: marker e compose nunca divergem apos falha
  cp "$1" "$2" >/dev/null 2>&1 && info "marker revertido ao original apos falha"
}

hub_wait_health() { # health service local + conectividade direta, apos recreate
  local cid
  for _i in $(seq 1 120); do
    cid="$(dcs ps -q "$HEALTH_SERVICE" 2>/dev/null | head -1)"
    if [ -n "$cid" ] && probe_url "$cid" "http://127.0.0.1:${HEALTH_PORT}${HEALTH_PATH}" >/dev/null 2>&1 &&
       probe_url "$cid" "$DIRECT_URL" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

hub_measure_retry() { # <tentativas>: imprime estado medido ou falha fechado
  local state
  for _try in $(seq 1 "${1:-30}"); do
    state="$(hub_measure 2>/dev/null || true)"
    if printf '%s\n' "$state" | grep -q '^T100$' &&
       printf '%s\n' "$state" | grep -q '^NFT$' &&
       ! printf '%s\n' "$state" | grep -q '_FAIL'; then
      printf '%s\n' "$state"
      return 0
    fi
    sleep 1
  done
  return 1
}

hub_rollback_only() { # <alvo> em modo hub
  local target="$1" vip tc rc sidecar_cid cid remaining state fields kept_json tmp_new tmp_orig
  local entry_dport entry_ip sidecar_cids tmp_marker
  case " $M_TARGETS " in
    *" $target "*)
      ;;
    *)
      if target_known_in_file "$target"; then
        ok "skip=not-applied target=$target applied=[$M_TARGETS]"
        return 0
      fi
      if [ -n "${ROLLBACK_TARGETS_FILE:-}" ]; then
        fail "alvo desconhecido em --only: $target (declarados: [$M_TARGETS])"
      fi
      ok "skip=not-applied target=$target applied=[$M_TARGETS]"
      return 0
      ;;
  esac

  vip=""
  for pair in $VIPS; do
    [ "${pair%%=*}" = "$target" ] && vip="${pair#*=}"
  done
  [ -n "$vip" ] || fail "VIP do alvo $target ausente no marker"
  [ "$M_TARGETS" != "$target" ] ||
    fail "alvo $target e o unico alvo; use o rollback global (sem --only)"

  tc="$(dcs ps -q "$target" 2>/dev/null | head -1)"
  [ -n "$tc" ] || fail "alvo $target nao esta rodando; rota ${vip}/32 nao pode ser medida/removida"
  probe_route "$tc" "$vip"
  rc=$?
  [ "$rc" -eq 2 ] && fail "nao foi possivel medir a rota ${vip}/32 em $target"
  if [ "$rc" -eq 1 ]; then
    ok "skip=not-applied target=$target (sem rota ${vip}/32; nada mutado)"
    return 0
  fi

  # A entrada e' vip + dport (ou backend_host) do targets file. Sem o arquivo,
  # so um VIP com UMA entrada pode ser removido; VIP compartilhado aborta antes
  # de qualquer mutacao em vez de levar os irmaos junto.
  entry_dport=""
  entry_ip=""
  if [ -n "${ROLLBACK_TARGETS_FILE:-}" ]; then
    fields="$(target_entry_fields "$target")" ||
      fail "ROLLBACK_TARGETS_FILE invalido: $ROLLBACK_TARGETS_FILE"
    if [ -n "$fields" ]; then
      set -- $fields
      entry_dport="${1:-}"
      entry_ip="${2:-}"
    fi
  fi

  # 1) Monta e valida o compose novo ANTES de remover rota/sidecar: se o rewrite
  #    falhar, o estado fica intacto.
  # O CID do sidecar e' lido ANTES do rewrite: depois dele o servico some do
  # compose e `dcs ps` nao o encontraria mais.
  sidecar_cids="$(dcs ps -aq "route-init-${target}" 2>/dev/null || true)"
  sidecar_cid="$(printf '%s\n' "$sidecar_cids" | head -1)"

  [ -r "$COMPOSE_TOOL" ] || fail "editor de compose ausente: $COMPOSE_TOOL"
  tmp_new="$(mktemp "${TMPDIR:-/tmp}/gw-rollback-new.XXXXXX")" || fail "mktemp do compose novo falhou"
  tmp_orig="$(mktemp "${TMPDIR:-/tmp}/gw-rollback-orig.XXXXXX")" || fail "mktemp do compose original falhou"
  kept_json="$(mktemp "${TMPDIR:-/tmp}/gw-rollback-kept.XXXXXX")" || fail "mktemp da lista restante falhou"
  cp "$COMPOSE_FILE" "$tmp_orig" || {
    rm -f "$tmp_new" "$tmp_orig" "$kept_json"
    fail "copia do compose original falhou"
  }

  local -a tool_args=(remove --file "$COMPOSE_FILE" --vip "$vip" --json-out "$kept_json")
  [ -n "$entry_dport" ] && tool_args+=(--dport "$entry_dport")
  if [ -z "$entry_dport" ] && [ -n "$entry_ip" ]; then
    tool_args+=(--ip "$entry_ip")
  fi
  if ! python3 "$COMPOSE_TOOL" "${tool_args[@]}" >"$tmp_new"; then
    rm -f "$tmp_new" "$tmp_orig" "$kept_json"
    fail "rewrite do GATEWAY_TARGETS falhou para $target; nada mutado"
  fi

  if ! python3 - "$tmp_new" "$target" <<'PY'
import sys

path, target = sys.argv[1:3]
lines = open(path, encoding="utf-8").read().splitlines()
out, index = [], 0
while index < len(lines):
    line = lines[index]
    if line.rstrip() == "  route-init-%s:" % target:
        index += 1
        while index < len(lines) and (lines[index].startswith("    ") or not lines[index].strip()):
            index += 1
        out.append("  # servico route-init-%s removido pelo rollback --only (modo hub)" % target)
        continue
    out.append(line)
    index += 1
open(path, "w", encoding="utf-8").write("\n".join(out) + "\n")
PY
  then
    rm -f "$tmp_new" "$tmp_orig" "$kept_json"
    fail "remocao do bloco route-init-$target do compose falhou"
  fi

  if ! (cd "$STACK_DIR" && docker compose -p "$PROJECT" -f "$tmp_new" config -q); then
    rm -f "$tmp_new" "$tmp_orig" "$kept_json"
    fail "compose reescrito invalido; nada mutado"
  fi
  cp "$tmp_new" "$COMPOSE_FILE" || {
    rm -f "$tmp_new" "$tmp_orig" "$kept_json"
    fail "escrita do compose falhou"
  }
  if ! dcs config -q; then
    restore_compose "$tmp_orig" "$COMPOSE_FILE"
    rm -f "$tmp_new" "$tmp_orig" "$kept_json"
    fail "compose aplicado invalido; revertido"
  fi
  info "compose reduzido: alvo $target fora do GATEWAY_TARGETS do hub"

  # 2) Daqui pra frente mexe em rede/containers; falha reverte o compose.
  if [ -n "$sidecar_cid" ]; then
    docker exec "$sidecar_cid" ip route del "${vip}/32" >/dev/null 2>&1 ||
      info "rota ${vip}/32 ja ausente em $target (sidecar)"
  else
    timeout 45 docker run --rm --network "container:$tc" --cap-add NET_ADMIN \
      --entrypoint sh "$PROBE_IMAGE" \
      -c "apk add --no-cache iproute2 >/dev/null 2>&1; ip route del ${vip}/32" \
      >/dev/null 2>&1 || info "rota ${vip}/32 ja ausente em $target (helper)"
  fi
  probe_route "$tc" "$vip"
  rc=$?
  [ "$rc" -eq 2 ] && {
    restore_compose "$tmp_orig" "$COMPOSE_FILE"
    rm -f "$tmp_new" "$tmp_orig" "$kept_json"
    fail "nao foi possivel remedir a rota ${vip}/32 em $target"
  }
  [ "$rc" -eq 0 ] && {
    restore_compose "$tmp_orig" "$COMPOSE_FILE"
    rm -f "$tmp_new" "$tmp_orig" "$kept_json"
    fail "rota ${vip}/32 ainda presente em $target depois da limpeza"
  }
  info "rota ${vip}/32 ausente em $target"

  for cid in $sidecar_cids; do
    docker rm -f "$cid" >/dev/null 2>&1 || {
      restore_compose "$tmp_orig" "$COMPOSE_FILE"
      rm -f "$tmp_new" "$tmp_orig" "$kept_json"
      fail "falha ao remover route-init-${target}"
    }
  done

  remaining="$(printf '%s\n' $M_TARGETS | grep -vx "$target" | tr '\n' ' ')"
  remaining="${remaining% }"

  tmp_marker="$(mktemp "${TMPDIR:-/tmp}/gw-rollback-marker.XXXXXX")" ||
    fail "mktemp do marker original falhou"
  cp "$MARKER" "$tmp_marker" || fail "copia do marker original falhou"

  python3 - "$MARKER" "$target" <<'PY'
import json
import sys
import time

path, target = sys.argv[1:3]
doc = json.load(open(path, encoding="utf-8"))
targets = list(doc.get("targets", []))
if target not in targets:
    raise SystemExit("alvo %s ausente no marker" % target)
targets.remove(target)
if not targets:
    raise SystemExit("marker ficaria sem alvos")
doc["targets"] = targets
vips = doc.get("vips") or {}
vips.pop(target, None)
doc["vips"] = vips
doc["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
with open(path, "w", encoding="utf-8") as fh:
    json.dump(doc, fh, indent=2)
    fh.write("\n")
PY
  if [ $? -ne 0 ]; then
    restore_compose "$tmp_orig" "$COMPOSE_FILE"
    restore_marker "$tmp_marker" "$MARKER"
    rm -f "$tmp_new" "$tmp_orig" "$kept_json" "$tmp_marker"
    fail "atualizacao do marker falhou"
  fi
  info "marker reduzido: restantes=[$remaining]"

  # Tail unico de falha: qualquer erro depois do marker reduzido devolve
  # compose E marker ao estado original, para os dois nunca divergirem.
  local falha=""
  if ! dcs up -d --no-deps --force-recreate "$HUB_SERVICE" >/dev/null 2>&1; then
    falha="restart do hub apos --only falhou (modo hub)"
  elif ! hub_cid="$(dcs ps -q "$HUB_SERVICE" 2>/dev/null | head -1)"; then
    falha="hub ausente apos --only (modo hub)"
  elif [ -z "$hub_cid" ]; then
    falha="hub ausente apos --only (modo hub)"
  elif ! hub_wait_ready; then
    falha="hub sem listener do gateway apos --only"
  else
    info "hub recriado para o conjunto [$remaining]"
  fi

  if [ -z "$falha" ]; then
    hub_targets_match "$kept_json"
    rc=$?
    if [ "$rc" -eq 2 ]; then
      falha="nao foi possivel ler GATEWAY_TARGETS do hub apos --only"
    elif [ "$rc" -ne 0 ]; then
      falha="hub live nao bate com a lista reescrita apos --only"
    else
      info "hub live carrega exatamente a lista sem $target"
    fi
  fi

  if [ -z "$falha" ]; then
    if ! state="$(hub_measure_retry 30)"; then
      falha="medicao do netns do hub invalida apos --only"
    else
      vip_still_targeted "$kept_json" "$vip"
      rc=$?
      if [ "$rc" -eq 2 ]; then
        falha="lista restante ilegivel apos --only"
      elif [ "$rc" -eq 0 ]; then
        if printf '%s\n' "$state" | grep -q "$vip"; then
          info "VIP ${vip} mantido no netns do hub (outra entrada do mesmo VIP)"
        else
          falha="VIP ${vip} ainda tem entradas mas sumiu do netns do hub"
        fi
      else
        if printf '%s\n' "$state" | grep -q "$vip"; then
          falha="residuo de ${vip} no netns do hub apos --only"
        else
          info "netns do hub sem residuo do VIP ${vip}"
        fi
      fi
    fi
  fi

  if [ -z "$falha" ]; then
    for pair in $VIPS; do
      [ "${pair%%=*}" = "$target" ] && continue
      if ! printf '%s\n' "$state" | grep -q "${pair#*=}"; then
        falha="VIP ${pair#*=} do alvo restante ausente no netns do hub"
        break
      fi
    done
  fi

  if [ -z "$falha" ] && [ -n "${ROLLBACK_TARGETS_FILE:-}" ]; then
    local line svc2 vip2 port2 path2 accept2 ip2 cid2
    while read -r svc2 vip2 port2 path2 accept2 ip2; do
      [ -n "$falha" ] && break
      [ -n "$svc2" ] || continue
      cid2="$(dcs ps -q "$svc2" 2>/dev/null | head -1)"
      if [ -z "$cid2" ]; then
        falha="alvo restante $svc2 nao esta rodando"
        break
      fi
      probe_route "$cid2" "$vip2"
      rc=$?
      if [ "$rc" -eq 2 ]; then
        falha="nao foi possivel medir a rota ${vip2}/32 em $svc2"
        break
      fi
      if [ "$rc" -eq 0 ]; then
        if ! probe_http_accept "$cid2" "http://${vip2}:${port2}${path2}" "$accept2" >/dev/null 2>&1; then
          falha="health do alvo restante $svc2 falhou via ${vip2}"
          break
        fi
        info "alvo restante $svc2 verde via ${vip2}"
      else
        info "alvo restante $svc2 declarado mas nao aplicado (sem rota ${vip2}/32)"
      fi
    done <<< "$(remaining_health_lines)"
  fi

  if [ -n "$falha" ]; then
    restore_compose "$tmp_orig" "$COMPOSE_FILE"
    restore_marker "$tmp_marker" "$MARKER"
    rm -f "$tmp_new" "$tmp_orig" "$kept_json" "$tmp_marker"
    fail "$falha"
  fi

  rm -f "$tmp_new" "$tmp_orig" "$kept_json" "$tmp_marker"
  ok "mode=hub only_removed=$target vip=$vip remaining=[$remaining] compose=$(basename "$COMPOSE_FILE")"
}

hub_rollback_global() {
  local target pair vip cid rc caps state
  for target in $M_TARGETS; do
    for cid in $(dcs ps -aq "route-init-${target}" 2>/dev/null || true); do
      docker rm -f "$cid" >/dev/null 2>&1 || fail "falha ao remover route-init-${target}"
    done
  done
  info "route-init sidecars removidos (modo hub)"

  COMPOSE_MODE_BEFORE="$(stat -c '%a' "$COMPOSE_FILE" 2>/dev/null || true)"
  cp "$M_BACKUP" "$COMPOSE_FILE" || fail "restore do compose falhou"
  if [ -n "$COMPOSE_MODE_BEFORE" ]; then
    chmod "$COMPOSE_MODE_BEFORE" "$COMPOSE_FILE" || fail "chmod do compose restaurado falhou"
  else
    chmod 0600 "$COMPOSE_FILE" || fail "chmod do compose restaurado falhou"
  fi
  dcs config -q || fail "compose restaurado invalido (modo hub)"

  # Sem flags/cap_add do gateway, o hub volta a ser um hub comum. So ele e' recriado
  # aqui; os alvos sao recriados logo abaixo para zerar a rota /32 da netns.
  dcs up -d --no-deps --force-recreate "$HUB_SERVICE" >/dev/null 2>&1 ||
    fail "restart do hub no rollback global falhou (modo hub)"
  hub_cid="$(dcs ps -q "$HUB_SERVICE" 2>/dev/null | head -1)"
  [ -n "$hub_cid" ] || fail "hub ausente apos o rollback global (modo hub)"
  info "hub recriado sem flags do gateway"

  dcs up -d --no-deps --force-recreate $M_TARGETS >/dev/null 2>&1 ||
    fail "recreate dos alvos no rollback global falhou (modo hub)"
  info "alvos recriados: rotas /32 morreram com as netns"

  hub_wait_health || fail "health direto falhou apos o rollback global (modo hub)"
  info "health direto verde"

  caps="$(docker inspect -f '{{json .HostConfig.CapAdd}}' "$hub_cid" 2>/dev/null)"
  case "$caps" in
    *NET_ADMIN*) fail "hub manteve NET_ADMIN apos o rollback global" ;;
  esac
  if hub_live_targets_json >/dev/null 2>&1; then
    fail "hub ainda carrega GATEWAY_TARGETS apos o rollback global"
  fi
  info "hub sem NET_ADMIN e sem flags do gateway"

  state="$(hub_measure_retry 30)" || fail "medicao do netns do hub invalida apos o rollback global"
  for pair in $VIPS; do
    vip="${pair#*=}"
    printf '%s\n' "$state" | grep -q "$vip" &&
      fail "residuo de ${vip} no netns do hub apos o rollback global"
  done
  printf '%s\n' "$state" | grep -q '^table ip hub_gateway' &&
    fail "tabela nft ainda presente no hub apos o rollback global"
  info "netns do hub sem residuo"

  for pair in $VIPS; do
    target="${pair%%=*}"
    vip="${pair#*=}"
    cid="$(dcs ps -q "$target" 2>/dev/null | head -1)"
    [ -n "$cid" ] || continue
    probe_route "$cid" "$vip"
    rc=$?
    [ "$rc" -eq 2 ] && fail "nao foi possivel medir a rota ${vip}/32 em ${target}"
    [ "$rc" -eq 0 ] && fail "rota ${vip}/32 ainda presente em ${target} apos o rollback global"
  done
  info "rotas /32 ausentes nos alvos"

  rm -f "$MARKER" || fail "marker nao removido"
  ok "mode=hub restored_compose=$(basename "$COMPOSE_FILE") project=$PROJECT network=$NETWORK targets=[$M_TARGETS]"
}

if [ "$MODE" = "hub" ]; then
  if [ -n "$ONLY" ]; then
    hub_rollback_only "$ONLY"
  else
    hub_rollback_global
  fi
  exit $?
fi

if [ -n "$ONLY" ]; then
  target_rollback "$ONLY"
  exit $?
fi

for pair in $VIPS; do
  target="${pair%%=*}"
  vip="${pair#*=}"
  target_cid="$(dcs ps -q "$target" 2>/dev/null | head -1)"
  [ -n "$target_cid" ] || fail "alvo $target nao esta rodando; rota ${vip}/32 nao pode ser removida"
  sidecar_cid="$(dcs ps -q "route-init-${target}" 2>/dev/null | head -1)"
  if [ -n "$sidecar_cid" ]; then
    docker exec "$sidecar_cid" ip route del "${vip}/32" >/dev/null 2>&1 ||
      info "rota ${vip}/32 ja ausente em $target (sidecar)"
  else
    timeout 45 docker run --rm --network "container:$target_cid" --cap-add NET_ADMIN \
      --entrypoint sh "$PROBE_IMAGE" \
      -c "apk add --no-cache iproute2 >/dev/null 2>&1; ip route del ${vip}/32" \
      >/dev/null 2>&1 || info "rota ${vip}/32 ja ausente em $target (helper)"
  fi
  probe_route "$target_cid" "$vip"
  rc=$?
  [ "$rc" -eq 2 ] && fail "nao foi possivel medir a rota ${vip}/32 em $target"
  [ "$rc" -eq 0 ] && fail "rota ${vip}/32 ainda presente em $target depois da limpeza"
done
info "rotas /32 removidas: $VIPS"

# --- 2. Netns do hub: ip rule + rota local da tabela 100 + tabela nft. ---------
# O hub-proxy cria `ip rule iif eth0 to <vip>/32 lookup 100`, `ip route ... local
# <vip>/32 dev lo table 100` e a tabela `ip hub_gateway`. Como o hub NAO e
# recriado (alvos e hub ficam de pe), esses efeitos precisam ser removidos e
# verificados explicitamente; senao o rollback deixa residuo permanente.
for pair in $VIPS; do
  vip="${pair#*=}"
  hub_netns "while ip rule del iif eth0 to ${vip}/32 lookup 100 2>/dev/null; do :; done; ip route del local ${vip}/32 dev lo table 100 2>/dev/null || true" >/dev/null 2>&1 ||
    fail "limpeza do netns do hub falhou para ${vip}"
done
hub_netns "nft delete table ip hub_gateway 2>/dev/null || true" >/dev/null 2>&1 ||
  fail "remocao da tabela nft do hub falhou"

hub_verify_clean
rc=$?
case "$rc" in
  0) ;;
  1) fail "residuo de gateway no netns do hub apos a limpeza" ;;
  *) fail "medicao do netns do hub invalida apos a limpeza" ;;
esac
info "netns do hub limpo: ip rule/table 100/nft sem residuo"

# --- 3. Containers gateway + sidecars fora do ar. ------------------------------
for svc in $GATEWAY_SERVICE $SIDECARS; do
  cids="$(dcs ps -aq "$svc" 2>/dev/null || true)"
  for cid in $cids; do
    docker rm -f "$cid" >/dev/null 2>&1 || fail "falha ao remover container $svc"
  done
done
info "containers gateway/route-init removidos"

# --- 4. Compose restaurado e sanitizado. ---------------------------------------
# M9: o restore nao muda o modo do compose que estava no stack; se o arquivo nao
# existir, assume 0600 (o mesmo modo do compose gerado pelo rollout).
COMPOSE_MODE_BEFORE="$(stat -c '%a' "$COMPOSE_FILE" 2>/dev/null || true)"
cp "$M_BACKUP" "$COMPOSE_FILE" || fail "restore do compose falhou"
if [ -n "$COMPOSE_MODE_BEFORE" ]; then
  chmod "$COMPOSE_MODE_BEFORE" "$COMPOSE_FILE" || fail "chmod do compose restaurado falhou"
else
  chmod 0600 "$COMPOSE_FILE" || fail "chmod do compose restaurado falhou"
fi
if ! SIDECARS="$SIDECARS $GATEWAY_SERVICE" COMPOSE_FILE="$COMPOSE_FILE" python3 - <<'PY'
import os
import re

path = os.environ["COMPOSE_FILE"]
sidecars = set(os.environ["SIDECARS"].split())
text = open(path, encoding="utf-8").read()

def flow(match):
    indent = match.group(1)
    items = [x.strip().strip("\"'") for x in match.group(2).split(",") if x.strip()]
    kept = [x for x in items if x != "NET_ADMIN"]
    return (indent + "cap_add: [" + ", ".join(kept) + "]") if kept else ""

text = re.sub(r"^([ \t]*)cap_add:[ \t]*\[([^\]]*)\][ \t]*$", flow, text, flags=re.M)

lines = text.splitlines()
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
        out.append("  # servico %s removido pelo rollback" % name)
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
then
  fail "sanitizacao do compose falhou"
fi

dcs config -q || fail "compose sanitizado invalido"

if grep -n 'NET_ADMIN' "$COMPOSE_FILE"; then
  fail "NET_ADMIN sobreviveu a sanitizacao"
fi
for svc in $SIDECARS; do
  if dcs config --services 2>/dev/null | grep -qx "$svc"; then
    fail "servico ${svc} presente antes do recreate"
  fi
done

# --- 5. Health e conectividade direta, sem gateway no caminho. -----------------
health_cid="$(dcs ps -q "$HEALTH_SERVICE" 2>/dev/null | head -1)"
[ -n "$health_cid" ] || fail "servico de health nao esta rodando"
probe_url "$health_cid" "http://127.0.0.1:${HEALTH_PORT}${HEALTH_PATH}" >/dev/null 2>&1 ||
  fail "health falhou service=$HEALTH_SERVICE"
probe_url "$health_cid" "$DIRECT_URL" >/dev/null 2>&1 ||
  fail "conectividade direta falhou url=$DIRECT_URL"

# --- 6. Residuos. ---------------------------------------------------------------
for svc in $SIDECARS; do
  [ -z "$(dcs ps -aq "$svc" 2>/dev/null || true)" ] ||
    fail "container do sidecar ${svc} ainda presente"
done
for svc in $SERVICES; do
  cid="$(dcs ps -q "$svc" 2>/dev/null | head -1)"
  [ -n "$cid" ] || continue
  caps="$(docker inspect -f '{{json .HostConfig.CapAdd}}' "$cid")"
  case "$caps" in *NET_ADMIN*) fail "NET_ADMIN ainda presente em ${svc}";; esac
done
for pair in $VIPS; do
  target="${pair%%=*}"
  vip="${pair#*=}"
  target_cid="$(dcs ps -q "$target" 2>/dev/null | head -1)"
  [ -n "$target_cid" ] || continue
  probe_route "$target_cid" "$vip"
  rc=$?
  [ "$rc" -eq 2 ] && fail "nao foi possivel medir a rota ${vip}/32 em ${target}"
  [ "$rc" -eq 0 ] && fail "rota ${vip}/32 ainda presente em ${target}"
done

# Netns do hub de novo, agora com o gateway ja removido (helper efemero):
# nenhuma ip rule, rota da tabela 100 ou tabela nft pode sobrar no hub.
hub_verify_clean
rc=$?
case "$rc" in
  0) ;;
  1) fail "residuo de gateway no netns do hub apos remover os containers" ;;
  *) fail "medicao do netns do hub invalida apos remover os containers" ;;
esac
docker network inspect "$NETWORK" >/dev/null 2>&1 || fail "rede ${NETWORK} ausente apos o rollback"

# --- 7. Codigo do gateway dentro do stack: restaura ou remove o que foi staged. -
if [ -n "$M_CODE_DIR" ]; then
  if [ -n "$M_CODE_BACKUP" ]; then
    rm -rf "$M_CODE_DIR"
    cp -a "$M_CODE_BACKUP" "$M_CODE_DIR" || fail "restore do codigo falhou"
    info "codigo do gateway restaurado de $(basename "$M_CODE_BACKUP")"
  else
    case "$M_CODE_DIR" in
      "$STACK_DIR"/gateway) rm -rf "$M_CODE_DIR" ; info "codigo staged removido" ;;
      *) info "codigo fora do padrao preservado: $M_CODE_DIR" ;;
    esac
  fi
fi

rm -f "$MARKER" || fail "marker nao removido"
ok "restored_compose=$(basename "$COMPOSE_FILE") project=$PROJECT network=$NETWORK targets=[$M_TARGETS]"
