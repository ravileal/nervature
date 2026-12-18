#!/usr/bin/env bash
# E2E black-box da jornada de instalação do usuário final no sandbox Arch
# (spec/39-sandbox-install-e2e.md).
#
# Pré-condições: daemon Docker do host acessível e imagem `nerv-sandbox:latest`
# existente (E2E_SANDBOX_BUILD=1 chama docker/build-sandbox.sh; default não
# rebuilda). Cria container sandbox próprio e home temporário em
# /home/ravi/nerv-install-e2e-<id>, com o mesmo path absoluto no host e no
# container. Nunca reutiliza o container `nerv-sandbox`, nunca escreve em
# /home/ravi/nerv-sandbox nem em /opt/stacks e não altera tags globais.
#
# Env:
#   E2E_SOURCE       fonte do manifesto (default URL develop:nerv.json)
#   E2E_IMAGE        imagem do sandbox (default nerv-sandbox:latest)
#   E2E_SANDBOX_BUILD=1  roda docker/build-sandbox.sh antes do teste
#   E2E_KEEP=1       preserva container/home/stacks para debug e imprime limpeza manual
#   E2E_PIPELINE_TIMEOUT  teto em segundos do `nrv pipeline run` (default 1800)
#   E2E_SKIP_NEGATIVES=1  roda somente o caminho positivo (default 0: positivos + negativos)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

E2E_SOURCE="${E2E_SOURCE:-https://github.com/ravileal/media-server-stack@develop:nerv.json}"
E2E_IMAGE="${E2E_IMAGE:-nerv-sandbox:latest}"
FFMPEG_TOOLS_IMAGE="${FFMPEG_TOOLS_IMAGE:-ffmpeg-tools:local}"
E2E_SANDBOX_BUILD="${E2E_SANDBOX_BUILD:-0}"
E2E_KEEP="${E2E_KEEP:-0}"
E2E_PIPELINE_TIMEOUT="${E2E_PIPELINE_TIMEOUT:-1800}"
E2E_SKIP_NEGATIVES="${E2E_SKIP_NEGATIVES:-0}"

HUB_LOCAL_TAG="ghcr.io/ravileal/nervature:local"
TAG_LOCK_FILE="${TMPDIR:-/tmp}/nerv-e2e-sandbox-hub-tag.lock"
TAG_LOCK_FD=""
TAG_LOCK_HELD=0
TAG_ORIGINAL_ID=""
TAG_TOUCHED=0
POISON_IMAGE=""
NEG_FAIL_PARENT=""
NEG_FAIL_PROJECT=""
COMPOSE_ARGS=()

CHECKS=0
FAILS=0
RUN_ID="$(date +%Y%m%d%H%M%S)-$$-$RANDOM"
TMP_HOME="/home/ravi/nerv-install-e2e-${RUN_ID}"
CONTAINER="nerv-install-e2e-${RUN_ID}"
E2E_DIR="$TMP_HOME/.e2e"
CREATED_HOME=0
CREATED_CONTAINER=0
CLEANED=0
KEEP_PRINTED=0
COLLECTED_PROJECTS=""

STACK_DIR=""
STACK_PROJECT=""
STACK_PREFIX=""
ALT_PORT=""
PLAYER_TOKEN=""

PROTECTED_SANDBOX_ID=""
PROTECTED_SANDBOX_STARTED=""
PROTECTED_STACK_SIG=""
PROTECTED_STACKS_DIRS=""
PROTECTED_STACKS_SIG=""

ok() {
  CHECKS=$((CHECKS + 1))
  printf 'ok - %s\n' "$1"
}

fail() {
  CHECKS=$((CHECKS + 1))
  FAILS=$((FAILS + 1))
  printf 'FAIL - %s\n' "$1"
}

finish() {
  printf 'CHECKS=%d FAILS=%d\n' "$CHECKS" "$FAILS"
  if [ "$FAILS" -eq 0 ]; then
    exit 0
  fi
  exit 1
}

precondition_fail() {
  fail "precondicao: $1"
  finish
}

env_val() { # key, file
  sed -n "s/^$1=//p" "$2" 2>/dev/null | head -1 | tr -d '\r'
}

container_state() { # name
  docker inspect "$1" --format '{{.State.Status}}' 2>/dev/null || true
}

container_health() { # name
  docker inspect "$1" --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' 2>/dev/null || true
}

protected_sandbox_signature() {
  {
    docker inspect nerv-sandbox --format '{{.Id}}|{{.State.Status}}|{{.State.StartedAt}}' 2>/dev/null || true
  }
}

protected_stack_signature() {
  local name
  for name in media-stack-dcf2a958-hub media-stack-dcf2a958-anideck media-stack-dcf2a958-nginx \
    media-stack-dcf2a958-player media-stack-dcf2a958-translator media-stack-dcf2a958-transmission \
    media-stack-dcf2a958-ffmpeg-tools; do
    docker inspect "$name" --format '{{.Id}}|{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}|{{.State.StartedAt}}' 2>/dev/null || true
  done | sort
}

protected_stacks_dirs() {
  find /opt/stacks -mindepth 1 -maxdepth 1 -type d -printf '%f\n' 2>/dev/null | sort
}

protected_stacks_signature() {
  find /opt/stacks -maxdepth 2 -type f \
    \( -name '.env' -o -name 'docker-compose*.yml' -o -name 'events.json' \) \
    -printf '%p|%s|%T@\n' 2>/dev/null | sort | sha256sum | awk '{print $1}'
}

compose_file_args() { # dir envf -> COMPOSE_ARGS (-f ...)
  local dir="$1" envf="$2" cf f _files=()
  COMPOSE_ARGS=()
  cf=$(env_val COMPOSE_FILE "$envf")
  if [ -n "$cf" ]; then
    IFS=':' read -r -a _files <<< "$cf"
    for f in "${_files[@]}"; do
      [ -n "$f" ] || continue
      case "$f" in
        /*) COMPOSE_ARGS+=(-f "$f") ;;
        *) COMPOSE_ARGS+=(-f "$dir/$f") ;;
      esac
    done
  fi
}

source_to_raw_url() { # fonte github@ref:path -> URL raw
  local src="$1"
  case "$src" in
    https://github.com/*@*:*)
      local rest="${src#https://github.com/}"
      local repo="${rest%%@*}"
      local after="${rest#*@}"
      local ref="${after%%:*}"
      local path="${after#*:}"
      printf 'https://raw.githubusercontent.com/%s/%s/%s\n' "$repo" "$ref" "$path"
      ;;
    *) printf '%s\n' "$src" ;;
  esac
}

acquire_tag_lock() {
  command -v flock >/dev/null 2>&1 || return 1
  exec {TAG_LOCK_FD}>"$TAG_LOCK_FILE" || return 1
  if ! flock -w 120 "$TAG_LOCK_FD"; then
    exec {TAG_LOCK_FD}>&- 2>/dev/null || true
    TAG_LOCK_FD=""
    return 1
  fi
  TAG_LOCK_HELD=1
  return 0
}

release_tag_lock() {
  if [ "$TAG_LOCK_HELD" = "1" ]; then
    if [ -n "$TAG_LOCK_FD" ]; then
      flock -u "$TAG_LOCK_FD" >/dev/null 2>&1 || true
      exec {TAG_LOCK_FD}>&- 2>/dev/null || true
    fi
    TAG_LOCK_HELD=0
    TAG_LOCK_FD=""
  fi
}

restore_original_hub_tag() {
  local cur="" rc=0
  if [ "$TAG_TOUCHED" = "1" ] && [ -n "$TAG_ORIGINAL_ID" ]; then
    cur=$(docker image inspect "$HUB_LOCAL_TAG" --format '{{.Id}}' 2>/dev/null || true)
    if [ "$cur" != "$TAG_ORIGINAL_ID" ]; then
      docker tag "$TAG_ORIGINAL_ID" "$HUB_LOCAL_TAG" >/dev/null 2>&1 || true
    fi
    cur=$(docker image inspect "$HUB_LOCAL_TAG" --format '{{.Id}}' 2>/dev/null || true)
    if [ "$cur" = "$TAG_ORIGINAL_ID" ]; then
      TAG_TOUCHED=0
      rc=0
    else
      rc=1
    fi
  fi
  release_tag_lock
  return "$rc"
}

discover_projects() {
  {
    local cid wd proj envf
    for cid in $(docker ps -aq 2>/dev/null); do
      wd=$(docker inspect "$cid" --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' 2>/dev/null || true)
      case "$wd" in
        "$TMP_HOME"|"$TMP_HOME"/*)
          proj=$(docker inspect "$cid" --format '{{index .Config.Labels "com.docker.compose.project"}}' 2>/dev/null || true)
          [ -n "$proj" ] && printf '%s\n' "$proj"
          ;;
      esac
    done
    if [ -d "$TMP_HOME" ]; then
      while IFS= read -r envf; do
        [ -n "$envf" ] || continue
        proj=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$envf" 2>/dev/null | head -1 | tr -d '\r')
        [ -n "$proj" ] && printf '%s\n' "$proj"
      done < <(find "$TMP_HOME" -type f -name .env 2>/dev/null)
    fi
  } | sort -u
}

print_keep_cleanup() {
  [ "$KEEP_PRINTED" = "1" ] && return 0
  KEEP_PRINTED=1
  printf 'KEEP - preservado para debug: container=%s home=%s\n' "$CONTAINER" "$TMP_HOME"
  printf 'KEEP - limpeza manual:\n'
  printf '  docker rm -f %s\n' "$CONTAINER"
  local envf dir proj cf f files_args=()
  if [ -d "$TMP_HOME" ]; then
    while IFS= read -r envf; do
      [ -n "$envf" ] || continue
      dir=$(dirname "$envf")
      proj=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$envf" 2>/dev/null | head -1 | tr -d '\r')
      [ -n "$proj" ] || continue
      cf=$(sed -n 's/^COMPOSE_FILE=//p' "$envf" 2>/dev/null | head -1 | tr -d '\r')
      files_args=()
      if [ -n "$cf" ]; then
        local _files=()
        IFS=':' read -r -a _files <<< "$cf"
        for f in "${_files[@]}"; do
          [ -n "$f" ] || continue
          case "$f" in
            /*) files_args+=(-f "$f") ;;
            *) files_args+=(-f "$dir/$f") ;;
          esac
        done
      fi
      if [ "${#files_args[@]}" -gt 0 ]; then
        printf '  docker compose -p %q --project-directory %q --env-file %q' "$proj" "$dir" "$envf"
        printf ' %q' "${files_args[@]}"
        printf ' down -v --remove-orphans\n'
      else
        printf '  docker compose -p %q --project-directory %q --env-file %q down -v --remove-orphans\n' "$proj" "$dir" "$envf"
      fi
    done < <(find "$TMP_HOME" -type f -name .env 2>/dev/null)
  fi
  printf '  rm -rf %q  # se restar arquivo root: docker run --rm --user 0:0 --entrypoint /bin/sh -v %s:/cleanup %s -c "find /cleanup -mindepth 1 -maxdepth 1 -exec rm -rf {} +"\n' "$TMP_HOME" "$TMP_HOME" "$E2E_IMAGE"
}

cleanup() {
  local had_e=0
  case $- in *e*) had_e=1 ;; esac
  set +e

  if [ "$TAG_TOUCHED" = "1" ] || [ "$TAG_LOCK_HELD" = "1" ]; then
    restore_original_hub_tag || true
  fi

  if [ "$E2E_KEEP" = "1" ]; then
    if [ "$CREATED_HOME" = "1" ] || [ "$CREATED_CONTAINER" = "1" ]; then
      print_keep_cleanup
    fi
    [ "$had_e" = "1" ] && set -e
    return 0
  fi

  if [ "$CLEANED" = "1" ]; then
    [ "$had_e" = "1" ] && set -e
    return 0
  fi
  CLEANED=1

  local projects_file
  projects_file=$(mktemp "${TMPDIR:-/tmp}/nerv-e2e-cleanup.XXXXXX" 2>/dev/null || mktemp) || true
  if [ -z "$projects_file" ]; then
    projects_file="/tmp/nerv-e2e-cleanup-${RUN_ID}.txt"
  fi
  discover_projects >"$projects_file" 2>/dev/null || true
  COLLECTED_PROJECTS=$(cat "$projects_file" 2>/dev/null || true)

  # Deruba o sandbox de teste primeiro para nenhum hub continuar agindo.
  if docker inspect "$CONTAINER" >/dev/null 2>&1; then
    docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  fi

  # 1) compose down pelos .env reais (destino + clone de validação do workspace).
  if [ -d "$TMP_HOME" ]; then
    local envf dir proj cf f files_args=() _files=()
    while IFS= read -r envf; do
      [ -n "$envf" ] || continue
      dir=$(dirname "$envf")
      proj=$(sed -n 's/^COMPOSE_PROJECT_NAME=//p' "$envf" 2>/dev/null | head -1 | tr -d '\r')
      [ -n "$proj" ] || continue
      cf=$(sed -n 's/^COMPOSE_FILE=//p' "$envf" 2>/dev/null | head -1 | tr -d '\r')
      files_args=()
      if [ -n "$cf" ]; then
        IFS=':' read -r -a _files <<< "$cf"
        for f in "${_files[@]}"; do
          [ -n "$f" ] || continue
          case "$f" in
            /*) files_args+=(-f "$f") ;;
            *) files_args+=(-f "$dir/$f") ;;
          esac
        done
      fi
      if [ "${#files_args[@]}" -gt 0 ]; then
        docker compose -p "$proj" --project-directory "$dir" --env-file "$envf" \
          "${files_args[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
      else
        docker compose -p "$proj" --project-directory "$dir" --env-file "$envf" \
          down -v --remove-orphans >/dev/null 2>&1 || true
      fi
    done < <(find "$TMP_HOME" -type f -name .env 2>/dev/null)
  fi

  # 2) fallback pelos labels reais (config_files + working_dir) de qualquer
  # projeto nascido do home temporário que não tenha .env legível.
  local proj cid wd cfg cwd cproj hit cproj_data
  while IFS= read -r proj; do
    [ -n "$proj" ] || continue
    cid=$(docker ps -aq --filter "label=com.docker.compose.project=$proj" 2>/dev/null | head -1)
    [ -n "$cid" ] || continue
    wd=$(docker inspect "$cid" --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' 2>/dev/null || true)
    cfg=$(docker inspect "$cid" --format '{{index .Config.Labels "com.docker.compose.project.config_files"}}' 2>/dev/null || true)
    case "$wd" in
      "$TMP_HOME"|"$TMP_HOME"/*)
        local label_files=() _cfg=()
        if [ -n "$cfg" ]; then
          IFS=',' read -r -a _cfg <<< "$cfg"
          for f in "${_cfg[@]}"; do
            [ -n "$f" ] && label_files+=(-f "$f")
          done
        fi
        if [ "${#label_files[@]}" -gt 0 ]; then
          docker compose -p "$proj" --project-directory "$wd" \
            "${label_files[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
        fi
        ;;
    esac
  done <"$projects_file"

  # 3) containers residuais (labels de projeto coletado ou working_dir/mount sob o home).
  local cid cproj cwd mounts hit
  for cid in $(docker ps -aq 2>/dev/null); do
    cproj=$(docker inspect "$cid" --format '{{index .Config.Labels "com.docker.compose.project"}}' 2>/dev/null || true)
    cwd=$(docker inspect "$cid" --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' 2>/dev/null || true)
    mounts=$(docker inspect "$cid" --format '{{range .Mounts}}{{.Source}}{{"\n"}}{{end}}' 2>/dev/null || true)
    hit=0
    case "$cwd" in
      "$TMP_HOME"|"$TMP_HOME"/*) hit=1 ;;
    esac
    if printf '%s\n' "$mounts" | grep -Fq -- "$TMP_HOME"; then
      hit=1
    fi
    if [ "$hit" = "0" ] && [ -n "$cproj" ] && grep -Fxq -- "$cproj" "$projects_file" 2>/dev/null; then
      hit=1
    fi
    if [ "$hit" = "1" ]; then
      docker rm -f "$cid" >/dev/null 2>&1 || true
    fi
  done

  # 4) volumes/redes residuais dos projetos coletados (nomes exatos por label).
  local vid nid
  while IFS= read -r proj; do
    [ -n "$proj" ] || continue
    for vid in $(docker volume ls -q --filter "label=com.docker.compose.project=$proj" 2>/dev/null); do
      docker volume rm -f "$vid" >/dev/null 2>&1 || true
    done
    for nid in $(docker network ls -q --filter "label=com.docker.compose.project=$proj" 2>/dev/null); do
      docker network rm "$nid" >/dev/null 2>&1 || true
    done
  done <"$projects_file"

  rm -f "$projects_file" >/dev/null 2>&1 || true

  # 5) home temporário (helper root se sobrou arquivo criado por container).
  if [ -d "$TMP_HOME" ]; then
    rm -rf "$TMP_HOME" >/dev/null 2>&1 || true
    if [ -d "$TMP_HOME" ]; then
      docker run --rm --user 0:0 --entrypoint /bin/sh \
        -v "$TMP_HOME:/cleanup" "$E2E_IMAGE" \
        -c 'find /cleanup -mindepth 1 -maxdepth 1 -exec rm -rf {} +' >/dev/null 2>&1 || true
    fi
    rmdir "$TMP_HOME" >/dev/null 2>&1 || rm -rf "$TMP_HOME" >/dev/null 2>&1 || true
  fi

  [ "$had_e" = "1" ] && set -e
  return 0
}

# ---------------------------------------------------------------------------
# Precondições: falha nomeada e exit 1 sem tocar em nada.
# ---------------------------------------------------------------------------
for tool in docker curl python3 timeout mktemp; do
  command -v "$tool" >/dev/null 2>&1 || precondition_fail "ferramenta obrigatoria '$tool' ausente no PATH"
done
docker info >/dev/null 2>&1 || precondition_fail "daemon Docker do host acessivel"

if [ "$E2E_SANDBOX_BUILD" = "1" ]; then
  if ! "$REPO_ROOT/docker/build-sandbox.sh"; then
    precondition_fail "docker/build-sandbox.sh falhou ao reconstruir $E2E_IMAGE"
  fi
fi
docker image inspect "$E2E_IMAGE" >/dev/null 2>&1 \
  || precondition_fail "imagem $E2E_IMAGE inexistente (use E2E_SANDBOX_BUILD=1 para construir)"

# Snapshot dos recursos protegidos (nunca tocados pelo teste).
PROTECTED_SANDBOX_ID=$(docker inspect nerv-sandbox --format '{{.Id}}' 2>/dev/null || true)
PROTECTED_SANDBOX_STARTED=$(docker inspect nerv-sandbox --format '{{.State.StartedAt}}' 2>/dev/null || true)
PROTECTED_STACK_SIG=$(protected_stack_signature)
PROTECTED_STACKS_DIRS=$(protected_stacks_dirs)
PROTECTED_STACKS_SIG=$(protected_stacks_signature)

trap 'rc=$?; cleanup || true; exit $rc' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# ---------------------------------------------------------------------------
# ANTES: sandbox próprio, hub interno, pacote instalado, home limpo.
# ---------------------------------------------------------------------------
mkdir -p "$TMP_HOME" "$E2E_DIR"
chown 1000:1000 "$TMP_HOME" 2>/dev/null || true
CREATED_HOME=1

if [ "$(stat -c %u "$TMP_HOME" 2>/dev/null || true)" = "1000" ]; then
  ok "antes: home temporario criado com uid 1000"
else
  fail "antes: home temporario criado com uid 1000"
fi

SOCKET_GID="$(stat -c %g /var/run/docker.sock 2>/dev/null || true)"
if [ -n "$SOCKET_GID" ] && docker run -d --name "$CONTAINER" \
  --group-add "$SOCKET_GID" \
  -e "HOME=$TMP_HOME" -w "$TMP_HOME" \
  -v "$TMP_HOME:$TMP_HOME" \
  -v /var/run/docker.sock:/var/run/docker.sock \
  "$E2E_IMAGE" >/dev/null 2>&1; then
  CREATED_CONTAINER=1
fi

READY_OK=0
if [ "$CREATED_CONTAINER" = "1" ]; then
  for _ in $(seq 1 150); do
    if [ "$(container_state "$CONTAINER")" != "running" ]; then
      break
    fi
    resp=$(docker exec "$CONTAINER" python3 -c '
import json, urllib.request
try:
    with urllib.request.urlopen("http://127.0.0.1:8097/ready", timeout=2) as r:
        print(r.status)
        print(r.read().decode("utf-8", "replace"))
except Exception as e:
    code = getattr(e, "code", 0)
    body = ""
    if hasattr(e, "read"):
        try:
            body = e.read().decode("utf-8", "replace")
        except Exception:
            body = ""
    print(code)
    print(body)
' 2>/dev/null || true)
    code=$(printf '%s\n' "$resp" | sed -n '1p')
    body=$(printf '%s\n' "$resp" | sed -n '2p')
    if [ "$code" = "200" ] && printf '%s' "$body" | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("ready") is True else 1)' 2>/dev/null; then
      READY_OK=1
      break
    fi
    sleep 0.2
  done
fi
if [ "$CREATED_CONTAINER" = "1" ] && [ "$(container_state "$CONTAINER")" = "running" ] && [ "$READY_OK" = "1" ]; then
  ok "antes: container sandbox sobe e GET /ready responde HTTP 200 ready:true"
else
  fail "antes: container sandbox sobe e GET /ready responde HTTP 200 ready:true"
fi

PKG_VERSION=""
if [ "$CREATED_CONTAINER" = "1" ]; then
  PKG_VERSION=$(docker exec "$CONTAINER" pacman -Qi nervature 2>/dev/null | sed -n 's/^Version *: //p' | head -1 || true)
fi
if [ -n "$PKG_VERSION" ]; then
  ok "antes: pacman -Qi nervature tem versao instalada ($PKG_VERSION)"
else
  fail "antes: pacman -Qi nervature tem versao instalada"
fi

if [ "$CREATED_CONTAINER" = "1" ] && docker exec "$CONTAINER" test -f /usr/lib/systemd/user/nervature.service >/dev/null 2>&1; then
  ok "antes: /usr/lib/systemd/user/nervature.service existe"
else
  fail "antes: /usr/lib/systemd/user/nervature.service existe"
fi

NRV_VERSION=""
if [ "$CREATED_CONTAINER" = "1" ]; then
  NRV_VERSION=$(docker exec "$CONTAINER" nrv --version 2>/dev/null | head -1 || true)
fi
if [ -n "$NRV_VERSION" ]; then
  ok "antes: nrv --version funciona ($NRV_VERSION)"
else
  fail "antes: nrv --version funciona"
fi

PRE_STACK="$(find "$TMP_HOME" -maxdepth 1 -mindepth 1 -type d -name 'media-stack-*' -print -quit 2>/dev/null || true)"
if [ -z "$PRE_STACK" ]; then
  ok "antes: home temporario sem media-stack-* previo"
else
  fail "antes: home temporario sem media-stack-* previo"
fi

# ---------------------------------------------------------------------------
# DURANTE: `nrv pipeline run` não-interativo dentro do sandbox.
# ---------------------------------------------------------------------------
RUN_OUT="$E2E_DIR/pipeline-run.out"
RUN_ERR="$E2E_DIR/pipeline-run.err"
RUN_RC=1
if [ "$CREATED_CONTAINER" = "1" ] && [ "$(container_state "$CONTAINER")" = "running" ]; then
  set +e
  timeout --foreground "$E2E_PIPELINE_TIMEOUT" docker exec \
    -e "E2E_SOURCE=$E2E_SOURCE" \
    "$CONTAINER" bash -c 'cd "$HOME" && nrv pipeline run --from "$E2E_SOURCE" --input MEDIA_DIR="$HOME" --input STACK=anideck' \
    >"$RUN_OUT" 2>"$RUN_ERR"
  RUN_RC=$?
  set -e
fi
if [ "$RUN_RC" -eq 0 ]; then
  ok "durante: nrv pipeline run nao-interativo termina exit 0"
else
  fail "durante: nrv pipeline run nao-interativo termina exit 0 (rc=$RUN_RC)"
fi
if grep -Fq '"status": "succeeded"' "$RUN_OUT" 2>/dev/null; then
  ok "durante: corpo do run contem \"status\": \"succeeded\""
else
  fail "durante: corpo do run contem \"status\": \"succeeded\""
fi

# Exatamente um <temp-home>/media-stack-<8 hex> e contrato do .env.
STACK_DIRS=()
while IFS= read -r d; do
  [ -n "$d" ] && STACK_DIRS+=("$d")
done < <(find "$TMP_HOME" -maxdepth 1 -mindepth 1 -type d -name 'media-stack-*' 2>/dev/null | sort)
if [ "${#STACK_DIRS[@]}" -eq 1 ] && [[ "$(basename "${STACK_DIRS[0]}")" =~ ^media-stack-[0-9a-f]{8}$ ]]; then
  STACK_DIR="${STACK_DIRS[0]}"
  ok "durante: existe exatamente um <temp-home>/media-stack-<8 hex>"
else
  fail "durante: existe exatamente um <temp-home>/media-stack-<8 hex> (encontrados=${#STACK_DIRS[@]})"
fi

if [ -n "$STACK_DIR" ] && [ -f "$STACK_DIR/.env" ]; then
  STACK_PROJECT=$(env_val COMPOSE_PROJECT_NAME "$STACK_DIR/.env")
  STACK_PREFIX=$(env_val NAME_PREFIX "$STACK_DIR/.env")
  ALT_PORT=$(env_val NGINX_ALT_PORT "$STACK_DIR/.env")
  PLAYER_TOKEN=$(env_val PLAYER_TOKEN "$STACK_DIR/.env")
  if [ -n "$STACK_PREFIX" ]; then :; else STACK_PREFIX="${STACK_PROJECT}-"; fi

  if [ "$STACK_PROJECT" = "$(basename "$STACK_DIR")" ]; then
    ok "durante: .env COMPOSE_PROJECT_NAME igual ao basename do diretorio"
  else
    fail "durante: .env COMPOSE_PROJECT_NAME igual ao basename do diretorio"
  fi

  if [[ "$ALT_PORT" =~ ^[0-9]+$ ]] && [ "$ALT_PORT" -gt 0 ]; then
    ok "durante: .env define NGINX_ALT_PORT ($ALT_PORT)"
  else
    fail "durante: .env define NGINX_ALT_PORT"
  fi

  COMPOSE_FILE_VAL=$(env_val COMPOSE_FILE "$STACK_DIR/.env")
  if printf '%s' "$COMPOSE_FILE_VAL" | tr ':' '\n' | grep -Fxq 'docker-compose.ffmpeg.yml' \
    && [ -f "$STACK_DIR/docker-compose.ffmpeg.yml" ]; then
    ok "durante: .env COMPOSE_FILE inclui docker-compose.ffmpeg.yml"
  else
    fail "durante: .env COMPOSE_FILE inclui docker-compose.ffmpeg.yml"
  fi
else
  fail "durante: .env do stack destino existe e e legivel"
  fail "durante: .env COMPOSE_PROJECT_NAME igual ao basename do diretorio"
  fail "durante: .env define NGINX_ALT_PORT"
  fail "durante: .env COMPOSE_FILE inclui docker-compose.ffmpeg.yml"
  STACK_PROJECT=$(basename "$STACK_DIR" 2>/dev/null || true)
  STACK_PREFIX="${STACK_PROJECT}-"
fi

# ---------------------------------------------------------------------------
# DEPOIS: containers/imagens/health, URLs e regressão player/ffmpeg.
# ---------------------------------------------------------------------------
if [ -n "$STACK_DIR" ] && [ -f "$STACK_DIR/.env" ]; then
  # O pipeline pode terminar antes do primeiro healthcheck de algum serviço
  # (player tem start_period=20s/interval=30s); espera o estado convergir.
  for _ in $(seq 1 120); do
    all_ok=1
    for svc in hub anideck nginx player translator transmission; do
      st=$(container_state "${STACK_PREFIX}${svc}")
      hl=$(container_health "${STACK_PREFIX}${svc}")
      if ! { [ "$st" = "running" ] && { [ "$hl" = "healthy" ] || [ "$hl" = "none" ]; }; }; then
        all_ok=0
        break
      fi
    done
    [ "$all_ok" = "1" ] && break
    sleep 1
  done
  for svc in hub anideck nginx player translator transmission; do
    cname="${STACK_PREFIX}${svc}"
    st=$(container_state "$cname")
    hl=$(container_health "$cname")
    if [ "$st" = "running" ] && { [ "$hl" = "healthy" ] || [ "$hl" = "none" ]; }; then
      ok "depois: container $svc em runtime/healthy"
    else
      fail "depois: container $svc em runtime/healthy (estado=$st health=$hl)"
    fi
  done
  ff_name="${STACK_PREFIX}ffmpeg-tools"
  ff_state=$(container_state "$ff_name")
  ff_exit=$(docker inspect "$ff_name" --format '{{.State.ExitCode}}' 2>/dev/null || true)
  if [ "$ff_state" = "exited" ] && [ "$ff_exit" = "0" ]; then
    ok "depois: container ffmpeg-tools exited 0"
  else
    fail "depois: container ffmpeg-tools exited 0 (estado=$ff_state exit=$ff_exit)"
  fi

  # Imagem publicada esperada do player (PLAYER_VERSION do .env ou fallback do compose).
  PLAYER_IMAGE_EXPECTED=""
  PLAYER_VERSION_EXPECTED=$(env_val PLAYER_VERSION "$STACK_DIR/.env")
  PLAYER_REPO_EXPECTED=$(env_val PLAYER_IMAGE "$STACK_DIR/.env")
  if [ -z "$PLAYER_REPO_EXPECTED" ]; then
    PLAYER_REPO_EXPECTED=$(sed -n 's/.*PLAYER_IMAGE:-\([^}]*\)}.*/\1/p' "$STACK_DIR/docker-compose.player.yml" 2>/dev/null | head -1)
  fi
  if [ -z "$PLAYER_VERSION_EXPECTED" ]; then
    PLAYER_VERSION_EXPECTED=$(sed -n 's/.*PLAYER_VERSION:-\([^}]*\)}.*/\1/p' "$STACK_DIR/docker-compose.player.yml" 2>/dev/null | head -1)
  fi
  [ -n "$PLAYER_REPO_EXPECTED" ] || PLAYER_REPO_EXPECTED="ghcr.io/ravileal/liveplay"
  if [ -n "$PLAYER_VERSION_EXPECTED" ]; then
    PLAYER_IMAGE_EXPECTED="${PLAYER_REPO_EXPECTED}:${PLAYER_VERSION_EXPECTED}"
  fi
  PLAYER_IMAGE_ACTUAL=$(docker inspect "${STACK_PREFIX}player" --format '{{.Config.Image}}' 2>/dev/null || true)
  if [ -n "$PLAYER_IMAGE_EXPECTED" ] && [ "$PLAYER_IMAGE_ACTUAL" = "$PLAYER_IMAGE_EXPECTED" ]; then
    ok "depois: imagem do player e a versao publicada esperada ($PLAYER_IMAGE_EXPECTED)"
  else
    fail "depois: imagem do player e a versao publicada esperada (atual=$PLAYER_IMAGE_ACTUAL esperado=$PLAYER_IMAGE_EXPECTED)"
  fi

  # Hub usa a imagem de hub atual (mesmo ID da tag) e está healthy.
  HUB_CONTAINER="${STACK_PREFIX}hub"
  HUB_IMG_CFG=$(docker inspect "$HUB_CONTAINER" --format '{{.Config.Image}}' 2>/dev/null || true)
  HUB_IMG_ID=$(docker inspect "$HUB_CONTAINER" --format '{{.Image}}' 2>/dev/null || true)
  HUB_TAG_ID=$(docker image inspect "$HUB_IMG_CFG" --format '{{.Id}}' 2>/dev/null || true)
  HUB_HEALTH=$(container_health "$HUB_CONTAINER")
  if [ -n "$HUB_IMG_CFG" ] && [ -n "$HUB_TAG_ID" ] && [ "$HUB_IMG_ID" = "$HUB_TAG_ID" ] && [ "$HUB_HEALTH" = "healthy" ]; then
    ok "depois: hub usa a imagem de hub atual ($HUB_IMG_CFG) e esta healthy"
  else
    fail "depois: hub usa a imagem de hub atual ($HUB_IMG_CFG) e esta healthy"
  fi
else
  fail "depois: containers do stack em runtime/healthy"
  fail "depois: container ffmpeg-tools exited 0"
  fail "depois: imagem do player e a versao publicada esperada"
  fail "depois: hub usa a imagem de hub atual e esta healthy"
fi

# URLs pelo ingress na NGINX_ALT_PORT.
check_url() { # desc, curl args...
  local desc="$1"
  shift
  if [ -z "$ALT_PORT" ]; then
    fail "$desc"
    return 0
  fi
  local code
  code=$(curl -sS --max-time 20 -o "$E2E_DIR/url.body" -w '%{http_code}' "$@" 2>/dev/null || true)
  if [ "$code" = "200" ]; then
    ok "$desc"
  else
    fail "$desc (http=$code)"
  fi
}
if [ -n "$ALT_PORT" ]; then
  check_url "depois: URL raiz http://127.0.0.1:<NGINX_ALT_PORT>/ responde 200" \
    "http://127.0.0.1:${ALT_PORT}/"
  check_url "depois: Host anime.localhost:<port> /tv responde 200" \
    -H "Host: anime.localhost:${ALT_PORT}" "http://127.0.0.1:${ALT_PORT}/tv"
  check_url "depois: Host transmission.localhost:<port> /transmission/web/ responde 200" \
    -H "Host: transmission.localhost:${ALT_PORT}" "http://127.0.0.1:${ALT_PORT}/transmission/web/"
  check_url "depois: Host player.localhost:<port> /api/health responde 200" \
    -H "Host: player.localhost:${ALT_PORT}" "http://127.0.0.1:${ALT_PORT}/api/health"
else
  fail "depois: URL raiz http://127.0.0.1:<NGINX_ALT_PORT>/ responde 200"
  fail "depois: Host anime.localhost:<port> /tv responde 200"
  fail "depois: Host transmission.localhost:<port> /transmission/web/ responde 200"
  fail "depois: Host player.localhost:<port> /api/health responde 200"
fi

# Regressão player/ffmpeg: fixture mkv -> thumb JPEG e master.m3u8 pelo ingress.
PLAYER_HDR=""
[ -n "$ALT_PORT" ] && PLAYER_HDR="player.localhost:${ALT_PORT}"
if [ -n "$STACK_DIR" ] && [ -f "$STACK_DIR/.env" ] && [ -n "$ALT_PORT" ] && [ -n "$PLAYER_TOKEN" ]; then
  mkdir -p "$STACK_DIR/media"
  fixture_host="$STACK_DIR/media/e2e-fixture.mkv"
  if docker run --rm --network none --user 1000:1000 \
    -v "$STACK_DIR/media:/media:rw" \
    --entrypoint /opt/tools/ffmpeg "$FFMPEG_TOOLS_IMAGE" \
    -hide_banner -loglevel error -y \
    -f lavfi -i "testsrc=duration=2:size=320x180:rate=24" \
    -c:v libx264 -preset ultrafast -pix_fmt yuv420p -an \
    /media/e2e-fixture.mkv >/dev/null 2>&1 \
    && [ -s "$fixture_host" ]; then
    ok "depois: fixture mkv gerado em <stack>/media/ via ffmpeg-tools"
  else
    fail "depois: fixture mkv gerado em <stack>/media/ via ffmpeg-tools"
  fi
  # A rota do player usa base64url sem padding do caminho absoluto no container.
  REF=$(python3 -c 'import base64,sys; print(base64.urlsafe_b64encode(sys.argv[1].encode()).decode().rstrip("="))' "/animes/e2e-fixture.mkv")
  thumb_status=""
  for _ in $(seq 1 30); do
    thumb_status=$(curl -sS --max-time 30 -o "$E2E_DIR/thumb.jpg" \
      -w '%{http_code}|%{content_type}' \
      -H "Host: ${PLAYER_HDR}" \
      "http://127.0.0.1:${ALT_PORT}/thumb/local/${REF}?token=${PLAYER_TOKEN}&t=30" 2>/dev/null || true)
    [ "${thumb_status%%|*}" = "200" ] && break
    sleep 1
  done
  thumb_code="${thumb_status%%|*}"
  thumb_ct="${thumb_status#*|}"
  if [ "$thumb_code" = "200" ] \
    && printf '%s' "$thumb_ct" | grep -qi '^image/jpeg' \
    && python3 -c 'import sys; b=open(sys.argv[1],"rb").read(2); sys.exit(0 if b==b"\xff\xd8" else 1)' "$E2E_DIR/thumb.jpg" 2>/dev/null; then
    ok "depois: /thumb/local/<base64url(/animes/e2e-fixture.mkv)>?token=...&t=30 responde 200 image/jpeg"
  else
    fail "depois: /thumb/local/<base64url(/animes/e2e-fixture.mkv)>?token=...&t=30 responde 200 image/jpeg (http=$thumb_code tipo=$thumb_ct)"
  fi

  hls_code=""
  for _ in $(seq 1 30); do
    hls_code=$(curl -sS --max-time 30 -o "$E2E_DIR/master.m3u8" \
      -w '%{http_code}' \
      -H "Host: ${PLAYER_HDR}" \
      "http://127.0.0.1:${ALT_PORT}/hls/local/${REF}/master.m3u8?token=${PLAYER_TOKEN}" 2>/dev/null || true)
    [ "$hls_code" = "200" ] && break
    sleep 1
  done
  if [ "$hls_code" = "200" ] && grep -q '^#EXTM3U' "$E2E_DIR/master.m3u8" 2>/dev/null; then
    ok "depois: /hls/local/<base64url(/animes/e2e-fixture.mkv)>/master.m3u8?token=... responde 200 com playlist"
  else
    fail "depois: /hls/local/<base64url(/animes/e2e-fixture.mkv)>/master.m3u8?token=... responde 200 com playlist (http=$hls_code)"
  fi
else
  fail "depois: fixture mkv gerado em <stack>/media/ via ffmpeg-tools"
  fail "depois: /thumb/local/<base64url(/animes/e2e-fixture.mkv)>?token=...&t=30 responde 200 image/jpeg"
  fail "depois: /hls/local/<base64url(/animes/e2e-fixture.mkv)>/master.m3u8?token=... responde 200 com playlist"
fi

# ---------------------------------------------------------------------------
# NEGATIVOS (default): cache velho do hub e falha de sync/primeiro install.
# ---------------------------------------------------------------------------
if [ "$E2E_SKIP_NEGATIVES" = "1" ]; then
  printf '# negativos: pulados por E2E_SKIP_NEGATIVES=1\n'
else
  # -------------------------------------------------------------------------
  # NEGATIVO 1: tag local envenenada -> compose com pull_policy always puxa
  # a imagem corrigida do registry e o hub fica healthy. Controle negativo:
  # com pull_policy missing o cache velho nao sobe. A tag global do daemon
  # fica sob lock exclusivo e e restaurada ao ID original no trap.
  # -------------------------------------------------------------------------
  NEG_CACHE_READY=1
  if [ -n "$STACK_DIR" ] && [ -f "$STACK_DIR/.env" ] \
    && [ "$(container_state "${STACK_PREFIX}hub")" = "running" ] \
    && [ "$(container_health "${STACK_PREFIX}hub")" = "healthy" ]; then
    ok "neg1 antes: hub da stack positiva healthy antes do cenario de cache velho"
  else
    fail "neg1 antes: hub da stack positiva healthy antes do cenario de cache velho"
    NEG_CACHE_READY=0
  fi
  for cand in alpine:3.20 archlinux:latest alpine:latest; do
    if docker image inspect "$cand" >/dev/null 2>&1; then
      POISON_IMAGE="$cand"
      break
    fi
  done
  if [ -z "$POISON_IMAGE" ]; then
    fail "neg1 antes: imagem local invalida disponivel para envenenar a tag do hub"
    NEG_CACHE_READY=0
  fi
  if ! command -v flock >/dev/null 2>&1; then
    fail "neg1 antes: flock disponivel para serializar a tag global do hub"
    NEG_CACHE_READY=0
  fi
  if [ "$NEG_CACHE_READY" = "1" ]; then
    if acquire_tag_lock; then
      ok "neg1 antes: lock exclusivo da tag global do hub adquirido"
    else
      fail "neg1 antes: lock exclusivo da tag global do hub adquirido"
      NEG_CACHE_READY=0
    fi
  fi
  if [ "$NEG_CACHE_READY" = "1" ]; then
    ORIG_ID=$(docker image inspect "$HUB_LOCAL_TAG" --format '{{.Id}}' 2>/dev/null || true)
    POISON_ID=$(docker image inspect "$POISON_IMAGE" --format '{{.Id}}' 2>/dev/null || true)
    if [ -n "$ORIG_ID" ] && [ -n "$POISON_ID" ] && [ "$ORIG_ID" != "$POISON_ID" ]; then
      TAG_ORIGINAL_ID="$ORIG_ID"
      ok "neg1 antes: tag $HUB_LOCAL_TAG existe com imagem valida distinta da invalida"
    else
      fail "neg1 antes: tag $HUB_LOCAL_TAG existe com imagem valida distinta da invalida"
      NEG_CACHE_READY=0
    fi
  fi
  if [ "$NEG_CACHE_READY" = "1" ]; then
    compose_file_args "$STACK_DIR" "$STACK_DIR/.env"
    HUB_CFG_JSON=""
    if [ "${#COMPOSE_ARGS[@]}" -gt 0 ]; then
      HUB_CFG_JSON=$(env -u HUB_IMAGE -u HUB_PULL_POLICY docker compose \
        -p "$STACK_PROJECT" --project-directory "$STACK_DIR" \
        --env-file "$STACK_DIR/.env" "${COMPOSE_ARGS[@]}" \
        config --format json 2>/dev/null || true)
    fi
    if printf '%s' "$HUB_CFG_JSON" | python3 -c 'import json,sys; d=json.load(sys.stdin); h=d.get("services",{}).get("hub",{}); img=str(h.get("image") or ""); sys.exit(0 if "@sha256:" in img and h.get("pull_policy")=="missing" else 1)' 2>/dev/null; then
      ok "neg1 antes: compose default do hub usa pin imutavel por digest com pull_policy missing"
    else
      fail "neg1 antes: compose default do hub usa pin imutavel por digest com pull_policy missing"
      NEG_CACHE_READY=0
    fi
    HUB_CFG_OVERRIDE_JSON=""
    if [ "${#COMPOSE_ARGS[@]}" -gt 0 ]; then
      HUB_CFG_OVERRIDE_JSON=$(HUB_IMAGE="$HUB_LOCAL_TAG" HUB_PULL_POLICY=always docker compose \
        -p "$STACK_PROJECT" --project-directory "$STACK_DIR" \
        --env-file "$STACK_DIR/.env" "${COMPOSE_ARGS[@]}" \
        config --format json 2>/dev/null || true)
    fi
    if printf '%s' "$HUB_CFG_OVERRIDE_JSON" | python3 -c 'import json,sys; d=json.load(sys.stdin); h=d.get("services",{}).get("hub",{}); sys.exit(0 if str(h.get("image") or "").endswith(":local") and h.get("pull_policy")=="always" else 1)' 2>/dev/null; then
      ok "neg1 antes: override mutavel explicito (HUB_IMAGE=:local + HUB_PULL_POLICY=always) declara pull_policy always"
    else
      fail "neg1 antes: override mutavel explicito (HUB_IMAGE=:local + HUB_PULL_POLICY=always) declara pull_policy always"
      NEG_CACHE_READY=0
    fi
  fi
  if [ "$NEG_CACHE_READY" = "1" ]; then
    if docker tag "$POISON_IMAGE" "$HUB_LOCAL_TAG" >/dev/null 2>&1; then
      TAG_TOUCHED=1
    fi
    POISONED_TAG_ID=$(docker image inspect "$HUB_LOCAL_TAG" --format '{{.Id}}' 2>/dev/null || true)
    if [ "$POISONED_TAG_ID" = "$POISON_ID" ] && [ "$POISONED_TAG_ID" != "$TAG_ORIGINAL_ID" ]; then
      ok "neg1 durante: tag local envenenada aponta para imagem invalida ($POISON_IMAGE)"
    else
      fail "neg1 durante: tag local envenenada aponta para imagem invalida"
      NEG_CACHE_READY=0
    fi
  fi
  if [ "$NEG_CACHE_READY" = "1" ]; then
    mkdir -p "$E2E_DIR/neg-nopull"
    NOPULL_PROJ="e2e-neg-nopull-${RUN_ID}"
    NOPULL_CONT="${NOPULL_PROJ}-hub"
    cat >"$E2E_DIR/neg-nopull/docker-compose.yml" <<EOF
services:
  hub:
    image: ${HUB_LOCAL_TAG}
    pull_policy: missing
    container_name: ${NOPULL_CONT}
    command: ["/bin/sh", "-c", "exit 1"]
EOF
    env -u HUB_IMAGE -u HUB_PULL_POLICY docker compose -p "$NOPULL_PROJ" \
      --project-directory "$E2E_DIR/neg-nopull" \
      -f "$E2E_DIR/neg-nopull/docker-compose.yml" up -d >/dev/null 2>&1 || true
    for _ in $(seq 1 50); do
      [ "$(container_state "$NOPULL_CONT")" = "exited" ] && break
      sleep 0.1
    done
    NOPULL_IMG=$(docker inspect "$NOPULL_CONT" --format '{{.Image}}' 2>/dev/null || true)
    NOPULL_TAG_ID=$(docker image inspect "$HUB_LOCAL_TAG" --format '{{.Id}}' 2>/dev/null || true)
    NOPULL_STATE=$(container_state "$NOPULL_CONT")
    if [ "$NOPULL_IMG" = "$POISON_ID" ] && [ "$NOPULL_IMG" != "$TAG_ORIGINAL_ID" ] \
      && [ "$NOPULL_TAG_ID" = "$POISON_ID" ] && [ "$NOPULL_STATE" = "exited" ]; then
      ok "neg1 controle negativo: compose com pull_policy missing usa cache velho invalido e nao sobe"
    else
      fail "neg1 controle negativo: compose com pull_policy missing usa cache velho invalido e nao sobe (imagem=${NOPULL_IMG:0:12} tag=${NOPULL_TAG_ID:0:12} estado=${NOPULL_STATE:-?})"
    fi
    env -u HUB_IMAGE -u HUB_PULL_POLICY docker compose -p "$NOPULL_PROJ" \
      --project-directory "$E2E_DIR/neg-nopull" \
      -f "$E2E_DIR/neg-nopull/docker-compose.yml" down -v --remove-orphans >/dev/null 2>&1 || true
    docker rm -f "$NOPULL_CONT" >/dev/null 2>&1 || true
  fi
  if [ "$NEG_CACHE_READY" = "1" ]; then
    compose_file_args "$STACK_DIR" "$STACK_DIR/.env"
    N1_UP_RC=0
    if timeout --foreground 180 env HUB_IMAGE="$HUB_LOCAL_TAG" HUB_PULL_POLICY=always docker compose \
      -p "$STACK_PROJECT" --project-directory "$STACK_DIR" \
      --env-file "$STACK_DIR/.env" "${COMPOSE_ARGS[@]}" \
      up -d --force-recreate --no-deps hub >"$E2E_DIR/neg1-compose-up.log" 2>&1; then
      N1_UP_RC=0
    else
      N1_UP_RC=$?
    fi
    N1_TAG_ID=$(docker image inspect "$HUB_LOCAL_TAG" --format '{{.Id}}' 2>/dev/null || true)
    N1_HUB_IMG=$(docker inspect "${STACK_PREFIX}hub" --format '{{.Image}}' 2>/dev/null || true)
    if [ "$N1_UP_RC" -eq 0 ] && [ -n "$N1_TAG_ID" ] && [ "$N1_TAG_ID" != "$POISON_ID" ] \
      && [ "$N1_TAG_ID" != "$POISON_IMAGE" ] && [ "$N1_HUB_IMG" = "$N1_TAG_ID" ]; then
      ok "neg1 durante: compose com pull_policy always puxou imagem corrigida do registry e recriou hub"
    else
      fail "neg1 durante: compose com pull_policy always puxou imagem corrigida do registry e recriou hub (rc=$N1_UP_RC tag=${N1_TAG_ID:0:12} hub=${N1_HUB_IMG:0:12})"
    fi
    N1_HEALTH_OK=0
    N1_ST=""
    N1_HL=""
    for _ in $(seq 1 120); do
      N1_ST=$(container_state "${STACK_PREFIX}hub")
      N1_HL=$(container_health "${STACK_PREFIX}hub")
      if [ "$N1_ST" = "running" ] && [ "$N1_HL" = "healthy" ]; then
        N1_HEALTH_OK=1
        break
      fi
      sleep 1
    done
    N1_READY_OK=0
    if [ "$N1_HEALTH_OK" = "1" ]; then
      N1_READY_BODY=$(docker exec "${STACK_PREFIX}hub" curl -fsS --max-time 5 \
        http://127.0.0.1:8095/ready 2>/dev/null || true)
      if printf '%s' "$N1_READY_BODY" | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("ready") is True else 1)' 2>/dev/null; then
        N1_READY_OK=1
      fi
    fi
    if [ "$N1_HEALTH_OK" = "1" ] && [ "$N1_READY_OK" = "1" ]; then
      ok "neg1 depois: hub healthy e /ready ready:true com imagem corrigida do registry"
    else
      fail "neg1 depois: hub healthy e /ready ready:true com imagem corrigida do registry (estado=${N1_ST:-?} health=${N1_HL:-?} ready=$N1_READY_OK)"
    fi
  fi
  if [ "$TAG_LOCK_HELD" = "1" ] || [ "$TAG_TOUCHED" = "1" ]; then
    if restore_original_hub_tag; then
      ok "neg1 depois: tag global do hub restaurada ao ID original"
    else
      fail "neg1 depois: tag global do hub restaurada ao ID original"
    fi
  fi

  # -------------------------------------------------------------------------
  # NEGATIVO 2: sync/primeiro install falha com hub unhealthy (environment
  # derivado com HUB_HEALTH_TIMEOUT_SECS=0): erro nomeado, rollback sem
  # restore-up em first install, zero arquivo parcial e cleanup total.
  # -------------------------------------------------------------------------
  NEG_FAIL_PARENT="$TMP_HOME/.e2e/fail-parent"
  mkdir -p "$NEG_FAIL_PARENT"
  FAIL_PRE_COUNT=$(find "$NEG_FAIL_PARENT" -mindepth 1 -maxdepth 1 -name 'media-stack-*' 2>/dev/null | wc -l | tr -d ' ')
  if [ "$FAIL_PRE_COUNT" -eq 0 ] && [ ! -e "$NEG_FAIL_PARENT/.env" ] && [ ! -e "$NEG_FAIL_PARENT/docker-compose.yml" ]; then
    ok "neg2 antes: destino de falha vazio sem media-stack-* previo"
  else
    fail "neg2 antes: destino de falha vazio sem media-stack-* previo"
  fi
  FAIL_MANIFEST_DIR="$E2E_DIR/fail-manifest"
  mkdir -p "$FAIL_MANIFEST_DIR"
  FAIL_MANIFEST_READY=0
  RAW_MANIFEST_URL=$(source_to_raw_url "$E2E_SOURCE")
  if curl -fsSL --max-time 30 "$RAW_MANIFEST_URL" -o "$FAIL_MANIFEST_DIR/nerv.base.json" 2>/dev/null \
    && python3 - "$FAIL_MANIFEST_DIR/nerv.base.json" "$FAIL_MANIFEST_DIR/nerv.json" <<'PY' 2>/dev/null
import json, sys
src, dst = sys.argv[1], sys.argv[2]
with open(src, "r", encoding="utf-8") as f:
    cfg = json.load(f)
pipelines = cfg.get("pipelines") or []
if len(pipelines) != 1:
    raise SystemExit(1)
pipeline = pipelines[0]
stages = pipeline.get("stages") or []
sync_stage = next((s for s in stages if s.get("name") == "sync-stack"), None)
if sync_stage is None:
    raise SystemExit(1)
for stage in stages:
    stage["max_attempts"] = 1
env_list = list(sync_stage.get("env") or [])
if "HUB_HEALTH_TIMEOUT_SECS" not in env_list:
    env_list.append("HUB_HEALTH_TIMEOUT_SECS")
sync_stage["env"] = env_list
inputs = pipeline.get("inputs") or []
if not any(item.get("name") == "HUB_DATA" for item in inputs if isinstance(item, dict)):
    inputs.append({
        "name": "HUB_DATA",
        "label": "Hub data dir",
        "kind": "text",
        "required": False,
        "hidden": True,
    })
pipeline["inputs"] = inputs
with open(dst, "w", encoding="utf-8") as f:
    json.dump(cfg, f, indent=2, ensure_ascii=False)
    f.write("\n")
PY
  then
    FAIL_MANIFEST_READY=1
    ok "neg2 antes: manifesto de falha derivado com HUB_HEALTH_TIMEOUT_SECS no sync-stack, max_attempts=1 e input HUB_DATA"
  else
    fail "neg2 antes: manifesto de falha derivado com HUB_HEALTH_TIMEOUT_SECS no sync-stack, max_attempts=1 e input HUB_DATA"
  fi
  NEG_FAIL_HUB_DATA="$E2E_DIR/fail-hub-data"
  mkdir -p "$NEG_FAIL_HUB_DATA/nervature.db"
  if [ -d "$NEG_FAIL_HUB_DATA/nervature.db" ]; then
    ok "neg2 antes: HUB_DATA invalido preparado para deixar o hub unhealthy no up"
  else
    fail "neg2 antes: HUB_DATA invalido preparado para deixar o hub unhealthy no up"
  fi
  NEG2_HUB_READY=0
  if [ "$FAIL_MANIFEST_READY" = "1" ] && [ "$CREATED_CONTAINER" = "1" ] \
    && [ "$(container_state "$CONTAINER")" = "running" ]; then
    docker exec "$CONTAINER" bash -c '
      pkill -x nervature >/dev/null 2>&1 || true
      for _ in $(seq 1 50); do
        pgrep -x nervature >/dev/null 2>&1 || break
        sleep 0.1
      done
      mkdir -p "$HOME/.local/state/nervature"
      HUB_HEALTH_TIMEOUT_SECS=0 nohup /usr/bin/nervature --port 8097 --db "$HOME/.local/state/nervature/nervature.db" >/tmp/nervature-hub-fail.log 2>&1 </dev/null &
    ' >/dev/null 2>&1 || true
    for _ in $(seq 1 150); do
      NEG2_READY_RESP=$(docker exec "$CONTAINER" python3 -c '
import json, urllib.request
try:
    with urllib.request.urlopen("http://127.0.0.1:8097/ready", timeout=2) as r:
        print(r.status)
        print(r.read().decode("utf-8", "replace"))
except Exception as e:
    print(getattr(e, "code", 0))
    print("")
' 2>/dev/null || true)
      if [ "$(printf '%s\n' "$NEG2_READY_RESP" | sed -n '1p')" = "200" ] \
        && printf '%s\n' "$NEG2_READY_RESP" | sed -n '2p' | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("ready") is True else 1)' 2>/dev/null; then
        NEG2_HUB_READY=1
        break
      fi
      sleep 0.2
    done
  fi
  if [ "$NEG2_HUB_READY" = "1" ]; then
    ok "neg2 antes: hub do sandbox reiniciado com HUB_HEALTH_TIMEOUT_SECS=0 e /ready 200"
  else
    fail "neg2 antes: hub do sandbox reiniciado com HUB_HEALTH_TIMEOUT_SECS=0 e /ready 200"
  fi
  FAIL_OUT="$E2E_DIR/neg-fail.out"
  FAIL_ERR="$E2E_DIR/neg-fail.err"
  FAIL_RC=1
  FAIL_DURING_DIR=""
  FAIL_DURING_PROJECT=""
  FAIL_DURING_ENV=0
  FAIL_DURING_CONTAINERS=0
  if [ "$FAIL_MANIFEST_READY" = "1" ] && [ "$CREATED_CONTAINER" = "1" ] \
    && [ "$(container_state "$CONTAINER")" = "running" ]; then
    set +e
    timeout --foreground "$E2E_PIPELINE_TIMEOUT" docker exec "$CONTAINER" \
      bash -c 'cd "$HOME/.e2e/fail-manifest" && nrv pipeline run --input MEDIA_DIR="$HOME/.e2e/fail-parent" --input STACK=anideck --input HUB_DATA="$HOME/.e2e/fail-hub-data"' \
      >"$FAIL_OUT" 2>"$FAIL_ERR" &
    FAIL_PID=$!
    FAIL_POLLS=0
    while kill -0 "$FAIL_PID" 2>/dev/null; do
      DURING_DIR=$(find "$NEG_FAIL_PARENT" -mindepth 1 -maxdepth 1 -type d -name 'media-stack-*' 2>/dev/null | head -1 || true)
      if [ -n "$DURING_DIR" ]; then
        if [ -z "$FAIL_DURING_DIR" ]; then
          FAIL_DURING_DIR="$DURING_DIR"
          FAIL_DURING_PROJECT=$(basename "$DURING_DIR")
        fi
        if [ -f "$DURING_DIR/.env" ] && [ -f "$DURING_DIR/docker-compose.yml" ]; then
          FAIL_DURING_ENV=1
        fi
        if [ -n "$FAIL_DURING_PROJECT" ]; then
          DURING_CONTAINERS=$(docker ps -aq --filter "label=com.docker.compose.project=$FAIL_DURING_PROJECT" 2>/dev/null | wc -l | tr -d ' ')
          if [ "${DURING_CONTAINERS:-0}" -gt 0 ]; then
            FAIL_DURING_CONTAINERS="$DURING_CONTAINERS"
          fi
        fi
      fi
      if [ "$FAIL_DURING_ENV" = "1" ] && [ "$FAIL_DURING_CONTAINERS" -gt 0 ]; then
        break
      fi
      FAIL_POLLS=$((FAIL_POLLS + 1))
      if [ "$FAIL_POLLS" -ge 6000 ]; then
        break
      fi
      sleep 0.05
    done
    wait "$FAIL_PID"
    FAIL_RC=$?
    set -e
  fi
  if [ -n "$FAIL_DURING_PROJECT" ]; then
    NEG_FAIL_PROJECT="$FAIL_DURING_PROJECT"
  fi
  if [ -n "$FAIL_DURING_DIR" ] && [ "$FAIL_DURING_ENV" = "1" ] && [ "$FAIL_DURING_CONTAINERS" -gt 0 ]; then
    ok "neg2 durante: sync escreveu destino temporario e tentou subir containers antes do rollback"
  else
    fail "neg2 durante: sync escreveu destino temporario e tentou subir containers antes do rollback (dir=${FAIL_DURING_DIR:-nenhum} env=$FAIL_DURING_ENV containers=$FAIL_DURING_CONTAINERS)"
  fi
  if [ "$FAIL_RC" -ne 0 ]; then
    ok "neg2 depois: run de falha termina exit != 0 (rc=$FAIL_RC)"
  else
    fail "neg2 depois: run de falha termina exit != 0 (rc=$FAIL_RC)"
  fi
  if grep -Fq 'hub did not become healthy within 0s (deadline hub-health)' "$FAIL_ERR" "$FAIL_OUT" 2>/dev/null; then
    ok "neg2 depois: erro nomeado de hub unhealthy (deadline hub-health)"
  else
    fail "neg2 depois: erro nomeado de hub unhealthy (deadline hub-health)"
  fi
  if grep -Fq 'production sync failed after writing' "$FAIL_ERR" "$FAIL_OUT" 2>/dev/null \
    && grep -Fq 'destination restore up skipped: no previous destination stack to restore' "$FAIL_ERR" "$FAIL_OUT" 2>/dev/null; then
    ok "neg2 depois: rollback nomeado sem restore-up em first install"
  else
    fail "neg2 depois: rollback nomeado sem restore-up em first install"
  fi
  if grep -Fq '"status": "succeeded"' "$FAIL_OUT" "$FAIL_ERR" 2>/dev/null; then
    fail "neg2 depois: saida do run de falha nao contem status succeeded"
  else
    ok "neg2 depois: saida do run de falha nao contem status succeeded"
  fi
  FAIL_PARTIAL_TRIPLE=$(find "$NEG_FAIL_PARENT" -type f \( -name '.env' -o -name 'docker-compose*.yml' \) 2>/dev/null | wc -l | tr -d ' ')
  FAIL_PARTIAL_ANY=$(find "$NEG_FAIL_PARENT" -type f 2>/dev/null | wc -l | tr -d ' ')
  if [ "$FAIL_PARTIAL_TRIPLE" -eq 0 ]; then
    ok "neg2 depois: zero stack/arquivo parcial no destino de falha (.env/docker-compose.yml ausentes)"
  else
    fail "neg2 depois: zero stack/arquivo parcial no destino de falha (.env/docker-compose.yml ausentes; env/compose=$FAIL_PARTIAL_TRIPLE arquivos_totais=$FAIL_PARTIAL_ANY)"
  fi
fi

# ---------------------------------------------------------------------------
# Cleanup + verificação final dos protegidos.
# ---------------------------------------------------------------------------
if [ "$E2E_KEEP" = "1" ]; then
  print_keep_cleanup
  ok "cleanup: preservado por E2E_KEEP=1 (limpeza manual impressa)"
else
  cleanup
  # Container/volume/rede de qualquer projeto nascido do home temporário.
  leftover_containers=0
  for cid in $(docker ps -aq 2>/dev/null); do
    cwd=$(docker inspect "$cid" --format '{{index .Config.Labels "com.docker.compose.project.working_dir"}}' 2>/dev/null || true)
    cproj=$(docker inspect "$cid" --format '{{index .Config.Labels "com.docker.compose.project"}}' 2>/dev/null || true)
    mounts=$(docker inspect "$cid" --format '{{range .Mounts}}{{.Source}}{{"\n"}}{{end}}' 2>/dev/null || true)
    if printf '%s\n' "$mounts" | grep -Fq -- "$TMP_HOME"; then
      leftover_containers=$((leftover_containers + 1))
      continue
    fi
    case "$cwd" in
      "$TMP_HOME"|"$TMP_HOME"/*) leftover_containers=$((leftover_containers + 1)) ;;
      *) if [ -n "$cproj" ] && printf '%s\n' "$COLLECTED_PROJECTS" | grep -Fxq -- "$cproj"; then
           leftover_containers=$((leftover_containers + 1))
         fi ;;
    esac
  done
  leftover_volumes=0
  leftover_networks=0
  while IFS= read -r proj; do
    [ -n "$proj" ] || continue
    vcount=$(docker volume ls -q --filter "label=com.docker.compose.project=$proj" 2>/dev/null | wc -l | tr -d ' ')
    ncount=$(docker network ls -q --filter "label=com.docker.compose.project=$proj" 2>/dev/null | wc -l | tr -d ' ')
    leftover_volumes=$((leftover_volumes + vcount))
    leftover_networks=$((leftover_networks + ncount))
  done <<< "$COLLECTED_PROJECTS"
  if [ "$leftover_containers" -eq 0 ] && [ "$leftover_volumes" -eq 0 ] && [ "$leftover_networks" -eq 0 ]; then
    ok "cleanup: zero containers/volumes/redes originados do home temporario"
  else
    fail "cleanup: zero containers/volumes/redes originados do home temporario (containers=$leftover_containers volumes=$leftover_volumes redes=$leftover_networks)"
  fi
  if ! docker inspect "$CONTAINER" >/dev/null 2>&1 && [ ! -e "$TMP_HOME" ]; then
    ok "cleanup: container de teste e home temporario removidos"
  else
    fail "cleanup: container de teste e home temporario removidos"
  fi
  if [ "$E2E_SKIP_NEGATIVES" != "1" ]; then
    neg_fail_left=0
    if [ -n "$NEG_FAIL_PROJECT" ]; then
      neg_c=$(docker ps -aq --filter "label=com.docker.compose.project=$NEG_FAIL_PROJECT" 2>/dev/null | wc -l | tr -d ' ')
      neg_v=$(docker volume ls -q --filter "label=com.docker.compose.project=$NEG_FAIL_PROJECT" 2>/dev/null | wc -l | tr -d ' ')
      neg_n=$(docker network ls -q --filter "label=com.docker.compose.project=$NEG_FAIL_PROJECT" 2>/dev/null | wc -l | tr -d ' ')
      neg_fail_left=$((neg_c + neg_v + neg_n))
    fi
    if [ -n "$NEG_FAIL_PROJECT" ] && [ "$neg_fail_left" -eq 0 ]; then
      ok "cleanup: zero containers/volumes/redes do cenario de falha do primeiro install"
    else
      fail "cleanup: zero containers/volumes/redes do cenario de falha do primeiro install (projeto=${NEG_FAIL_PROJECT:-nenhum} residuos=$neg_fail_left)"
    fi
  fi
fi

# Protegidos: assinaturas iguais + healthy + /opt/stacks intocado.
prot_issues=""
if [ -z "$PROTECTED_SANDBOX_ID" ] || [ "$(docker inspect nerv-sandbox --format '{{.Id}}' 2>/dev/null || true)" != "$PROTECTED_SANDBOX_ID" ] \
  || [ "$(docker inspect nerv-sandbox --format '{{.State.StartedAt}}' 2>/dev/null || true)" != "$PROTECTED_SANDBOX_STARTED" ] \
  || [ "$(container_state nerv-sandbox)" != "running" ]; then
  prot_issues="${prot_issues} nerv-sandbox-mudou"
fi
PROTECTED_READY_BODY=$(docker exec nerv-sandbox curl -fsS --max-time 5 http://127.0.0.1:8097/ready 2>/dev/null || true)
if ! printf '%s' "$PROTECTED_READY_BODY" | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("ready") is True else 1)' 2>/dev/null; then
  prot_issues="${prot_issues} nerv-sandbox-hub-indisponivel"
fi
if [ "$(protected_stack_signature)" != "$PROTECTED_STACK_SIG" ]; then
  prot_issues="${prot_issues} media-stack-dcf2a958-mudou"
fi
if [ "$(container_health media-stack-dcf2a958-hub)" != "healthy" ]; then
  prot_issues="${prot_issues} media-stack-dcf2a958-hub-nao-healthy"
fi
PROTECTED_ALT_PORT=$(docker port media-stack-dcf2a958-nginx 80/tcp 2>/dev/null | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p' | head -1)
if [ -n "$PROTECTED_ALT_PORT" ]; then
  prot_code=$(curl -sS --max-time 10 -o /dev/null -w '%{http_code}' "http://127.0.0.1:${PROTECTED_ALT_PORT}/" 2>/dev/null || true)
  if [ "$prot_code" != "200" ]; then
    prot_issues="${prot_issues} media-stack-dcf2a958-http-${prot_code:-erro}"
  fi
else
  prot_issues="${prot_issues} media-stack-dcf2a958-porta"
fi
if [ "$(protected_stacks_dirs)" != "$PROTECTED_STACKS_DIRS" ] || [ "$(protected_stacks_signature)" != "$PROTECTED_STACKS_SIG" ]; then
  prot_issues="${prot_issues} opt-stacks-mudou"
fi
if [ -z "$prot_issues" ]; then
  ok "protegidos: nerv-sandbox e media-stack-dcf2a958 healthy/intactos e /opt/stacks intocado"
else
  fail "protegidos: nerv-sandbox e media-stack-dcf2a958 healthy/intactos e /opt/stacks intocado (${prot_issues# })"
fi

finish
