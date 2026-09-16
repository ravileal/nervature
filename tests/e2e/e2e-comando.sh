#!/usr/bin/env bash
# E2E da entrega por COMANDO: o hub cria um container descartavel da imagem informada,
# roda o comando com o evento no ambiente, le stdout/stderr, REMOVE o container e registra
# codigo_saida + saida no /entregas.
set -uo pipefail

BIN="$(cd "$(dirname "$0")/../.." && pwd)/target/release/webhook-bus"
DIR="$(cd "$(dirname "$0")" && pwd)"
IMAGEM=bus-executor:local
BASE=http://127.0.0.1:8098
FALHAS=0
linha(){ printf '  %-46s %s\n' "$1" "$2"; }
falha(){ echo "  !! FALHOU: $1"; FALHAS=$((FALHAS+1)); }

pkill -f "webhook-bus --db $DIR/cmd.db" >/dev/null 2>&1
sleep 1
rm -f "$DIR/cmd.db" "$DIR/cmd.db-wal" "$DIR/cmd.db-shm"
: > "$DIR/cmd.log"

echo "== E2E de entrega por COMANDO (container descartavel)"
echo
"$BIN" --db "$DIR/cmd.db" --porta 8098 \
  --docker-socket /var/run/docker.sock --executor-imagem "$IMAGEM" \
  --executor-timeout-ms 60000 >> "$DIR/cmd.log" 2>&1 &
sleep 3

curl -sS -o /dev/null -X POST "$BASE/topicos" -H 'Content-Type: application/json' \
  -d '{"nome":"onAddMedia"}'
# assinante tipo=comando: roda o script `eco` (imprime o evento recebido e sai 0)
curl -sS -o /dev/null -X POST "$BASE/topicos/onAddMedia/assinantes" -H 'Content-Type: application/json' \
  -d '{"nome":"executor-eco","tipo":"comando","comando":"eco","max_tentativas":2,"backoff_ms":1000}'
# e um comando que nao existe, pra exercitar o caminho de falha + retry
curl -sS -o /dev/null -X POST "$BASE/topicos/onAddMedia/assinantes" -H 'Content-Type: application/json' \
  -d '{"nome":"executor-falho","tipo":"comando","comando":"nao-existe","max_tentativas":2,"backoff_ms":1000}'

curl -sS -o /dev/null -X POST "$BASE/eventos/onAddMedia" -H 'Content-Type: application/json' \
  -d '{"titulo":"teste de comando","caminho":"/animes/Mushoku/S03E12.mkv"}'

for _ in $(seq 1 20); do
  ENTR=$(curl -sS --max-time 10 "$BASE/entregas")
  echo "$ENTR" | grep -q '"entregue"' && echo "$ENTR" | grep -q 'falha_permanente' && break
  sleep 3
done

echo "  entregas:"
echo "$ENTR" | python3 -c '
import json,sys
d=json.load(sys.stdin)
i=d if isinstance(d,list) else d.get("entregas",[])
for e in i:
    print("    %-15s %-18s codigo=%-4s saida=%r" % (
        e["assinante"], e["status"], e.get("codigo_saida"), (e.get("saida") or "")[:70]))
'

echo "$ENTR" | python3 -c '
import json,sys
d=json.load(sys.stdin)
i=d if isinstance(d,list) else d.get("entregas",[])
eco=next((e for e in i if e["assinante"]=="executor-eco"), None)
falho=next((e for e in i if e["assinante"]=="executor-falho"), None)
ok = bool(eco) and eco["status"]=="entregue" and eco.get("codigo_saida")==0 \
     and "teste de comando" in (eco.get("saida") or "")
ok2 = bool(falho) and falho["status"]=="falha_permanente" \
      and "desconhecido" in (falho.get("saida") or "")
print("  comando rodou e a saida foi capturada:", "OK" if ok else "FALHOU")
print("  comando inexistente -> falha permanente com saida:", "OK" if ok2 else "FALHOU")
sys.exit(0 if ok and ok2 else 1)
' || falha "as entregas por comando nao se comportaram como esperado"

# o container tem que ter sido removido (nenhum sobrando)
SOBROU=$(docker ps -a --filter ancestor="$IMAGEM" --format '{{.Names}}' | wc -l)
linha "containers do executor sobrando" "$SOBROU [esperado 0]"
[ "$SOBROU" = "0" ] || falha "sobrou container do executor"

echo
if [ "$FALHAS" = "0" ]; then echo "== E2E COMANDO: PASSOU"; else echo "== E2E COMANDO: $FALHAS FALHA(S)"; fi
pkill -f "webhook-bus --db $DIR/cmd.db" >/dev/null 2>&1
exit 0
