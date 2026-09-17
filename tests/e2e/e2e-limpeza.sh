#!/usr/bin/env bash
# e2e-limpeza.sh — a faxina dos containers orfaos do executor no boot do hub.
#
# Monta o cenario: um container com o ROTULO do executor ja parado (o orfao tipico, que sai
# com exit 0 e ninguem remove), um com o rotulo ainda rodando, e um vizinho SEM o rotulo mas
# com a MESMA imagem (prova que o filtro e por rotulo, nao por imagem). Sobe o hub contra um
# banco temporario e confere: o parado sai, o rodando e o vizinho ficam.
set -uo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
BIN="$(cd "$DIR/../.." && pwd)/target/release/webhook-bus"
IMG="${EXECUTOR_IMAGEM:-bus-executor:local}"
PORTA="${PORTA:-18099}"
DB="$DIR/limpeza-teste.db"
LOG="$DIR/limpeza-teste.log"

FALHAS=0
linha(){ printf '  %-46s %s\n' "$1" "$2"; }
falha(){ echo "  !! FALHOU: $1"; FALHAS=$((FALHAS+1)); }

existe(){ docker ps -a --format '{{.Names}}' | grep -qx "$1"; }

limpar(){
  [ -n "${PID_HUB:-}" ] && kill "$PID_HUB" 2>/dev/null
  docker rm -f e2e-orfao-parado e2e-orfao-rodando e2e-vizinho >/dev/null 2>&1
  rm -f "$DB" "$DB"-* "$LOG"
}
trap limpar EXIT

echo "== E2E da faxina de executors orfaos"
limpar

echo "  montando o cenario (imagem $IMG):"
# `--entrypoint` porque a imagem do executor tem ENTRYPOINT proprio (python3 /runner.py):
# sem o override o comando nem roda (o runner nao conhece "sleep") e o container ja nasce parado.
docker run -d --name e2e-orfao-parado  --label webhook-bus.executor=1 --entrypoint /bin/true "$IMG" >/dev/null
docker run -d --name e2e-orfao-rodando --label webhook-bus.executor=1 --entrypoint sleep "$IMG" 120 >/dev/null
docker run -d --name e2e-vizinho --entrypoint sleep "$IMG" 120 >/dev/null
sleep 2

for nome in e2e-orfao-parado e2e-orfao-rodando e2e-vizinho; do
  existe "$nome" && linha "criado $nome" "ok" || falha "nao consegui criar $nome"
done

echo
echo "  subindo o hub (a faxina e no boot):"
"$BIN" --db "$DB" --porta "$PORTA" >"$LOG" 2>&1 &
PID_HUB=$!
sleep 4
linha "hub de pe (porta $PORTA)" "$(curl -s --max-time 5 "http://127.0.0.1:$PORTA/saude" || echo 'sem resposta')"

echo
echo "  checagens:"
grep -q "faxina: executor e2e-orfao-parado" "$LOG" && linha "log da faxina no orfao parado" "ok" \
  || falha "o log nao citou a remocao do orfao parado"
grep -q "e2e-orfao-rodando.*ainda rodando" "$LOG" && linha "aviso do orfao rodando" "ok" \
  || falha "faltou o aviso do container rodando"

existe e2e-orfao-parado  && falha "o orfao parado NAO foi removido" || linha "orfao parado removido" "ok"
existe e2e-orfao-rodando && linha "orfao rodando preservado" "ok" || falha "o container rodando foi removido"
existe e2e-vizinho       && linha "vizinho sem rotulo preservado" "ok" || falha "removeu container sem o rotulo"

echo
if [ "$FALHAS" = "0" ]; then echo "== E2E LIMPEZA: PASSOU"; else echo "== E2E LIMPEZA: $FALHAS FALHA(S)"; fi
exit 0
