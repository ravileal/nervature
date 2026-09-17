#!/usr/bin/env bash
# and2and-cleanup.sh — the faxina of_the containers orphans of_the executor in_the boot of_the hub.
#
# Monta the cenario: the container with the ROTULO of_the executor already parado (the orphan tipico, that sai
# with exit 0 and ninguem remove), the with the rotulo ainda rodando, and the vizinho SEM the rotulo mas
# with the MESMA imagem (prova that the filtro and by rotulo, not by imagem). Sobe the hub contra the
# banco temporario and confere: the parado sai, the rodando and the vizinho ficam.
set -uo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
BIN="$(cd "$DIR/../.." && pwd)/target/release/webhook-bus"
IMG="${EXECUTOR_IMAGEM:-bus-executor:local}"
PORTA="${PORTA:-18099}"
DB="$DIR/cleanup-test.db"
LOG="$DIR/cleanup-test.log"

FALHAS=0
linha(){ printf '  %-46s %s\n' "$1" "$2"; }
failure(){ echo "  !! FALHOU: $1"; FALHAS=$((FALHAS+1)); }

exists(){ docker ps -a --format '{{.Names}}' | grep -qx "$1"; }

limpar(){
  [ -n "${PID_HUB:-}" ] && kill "$PID_HUB" 2>/dev/null
  docker rm -f e2e-orphan-parado e2e-orphan-rodando e2e-vizinho >/dev/null 2>&1
  rm -f "$DB" "$DB"-* "$LOG"
}
trap limpar EXIT

echo "== E2E da faxina de executors orphans"
limpar

echo "  montando o cenario (imagem $IMG):"
# `--entrypoint` porque the imagem of_the executor tem ENTRYPOINT proprio (python3 /runner.py):
# without the override the command nem roda (the runner not conhece "sleep") and the container already nasce parado.
docker run -d --name e2e-orphan-parado  --label webhook-bus.executor=1 --entrypoint /bin/true "$IMG" >/dev/null
docker run -d --name e2e-orphan-rodando --label webhook-bus.executor=1 --entrypoint sleep "$IMG" 120 >/dev/null
docker run -d --name e2e-vizinho --entrypoint sleep "$IMG" 120 >/dev/null
sleep 2

for name in e2e-orphan-parado e2e-orphan-rodando e2e-vizinho; do
  exists "$name" && linha "created $name" "ok" || failure "nao consegui create $name"
done

echo
echo "  subindo o hub (a faxina e no boot):"
"$BIN" --db "$DB" --port "$PORTA" >"$LOG" 2>&1 &
PID_HUB=$!
sleep 4
linha "hub de pe (port $PORTA)" "$(curl -s --max-time 5 "http://127.0.0.1:$PORTA/health" || echo 'without resposta')"

echo
echo "  checagens:"
grep -q "faxina: executor e2e-orphan-parado" "$LOG" && linha "log da faxina no orphan parado" "ok" \
  || failure "o log nao citou a remocao do orphan parado"
grep -q "e2e-orphan-rodando.*ainda rodando" "$LOG" && linha "aviso do orphan rodando" "ok" \
  || failure "faltou o aviso do container rodando"

exists e2e-orphan-parado  && failure "o orphan parado NAO foi removed" || linha "orphan parado removed" "ok"
exists e2e-orphan-rodando && linha "orphan rodando preservado" "ok" || failure "o container rodando foi removed"
exists e2e-vizinho       && linha "vizinho sem rotulo preservado" "ok" || failure "removeu container sem o rotulo"

echo
if [ "$FALHAS" = "0" ]; then echo "== E2E LIMPEZA: PASSOU"; else echo "== E2E LIMPEZA: $FALHAS FALHA(S)"; fi
exit 0
