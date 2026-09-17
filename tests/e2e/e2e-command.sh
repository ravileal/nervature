#!/usr/bin/env bash
# E2E of_the delivery by COMANDO: the hub cria the container descartavel of_the imagem informada,
# roda the command with the event in_the ambiente, le stdout/stderr, REMOVE the container and registra
# exit_code + output in_the /deliveries.
set -uo pipefail

BIN="$(cd "$(dirname "$0")/../.." && pwd)/target/release/webhook-bus"
DIR="$(cd "$(dirname "$0")" && pwd)"
IMAGEM=bus-executor:local
BASE=http://127.0.0.1:8098
FALHAS=0
linha(){ printf '  %-46s %s\n' "$1" "$2"; }
failure(){ echo "  !! FALHOU: $1"; FALHAS=$((FALHAS+1)); }

pkill -f "webhook-bus --db $DIR/cmd.db" >/dev/null 2>&1
sleep 1
rm -f "$DIR/cmd.db" "$DIR/cmd.db-wal" "$DIR/cmd.db-shm"
: > "$DIR/cmd.log"

echo "== E2E de delivery por COMANDO (container descartavel)"
echo
"$BIN" --db "$DIR/cmd.db" --port 8098 \
  --docker-socket /var/run/docker.sock --executor-imagem "$IMAGEM" \
  --executor-timeout-ms 60000 >> "$DIR/cmd.log" 2>&1 &
sleep 3

curl -sS -o /dev/null -X POST "$BASE/topics" -H 'Content-Type: application/json' \
  -d '{"name":"onAddMedia"}'
# subscriber kind=command: roda the script `eco` (imprime the event received and sai 0)
curl -sS -o /dev/null -X POST "$BASE/topics/onAddMedia/subscribers" -H 'Content-Type: application/json' \
  -d '{"name":"executor-eco","kind":"command","command":"eco","max_attempts":2,"backoff_ms":1000}'
# and the command that not exists, pra exercitar the path of failure + retry
curl -sS -o /dev/null -X POST "$BASE/topics/onAddMedia/subscribers" -H 'Content-Type: application/json' \
  -d '{"name":"executor-falho","kind":"command","command":"nao-exists","max_attempts":2,"backoff_ms":1000}'

curl -sS -o /dev/null -X POST "$BASE/events/onAddMedia" -H 'Content-Type: application/json' \
  -d '{"title":"test de command","path":"/animes/Mushoku/S03E12.mkv"}'

for _ in $(seq 1 20); do
  ENTR=$(curl -sS --max-time 10 "$BASE/deliveries")
  echo "$ENTR" | grep -q '"delivered"' && echo "$ENTR" | grep -q 'permanent_failure' && break
  sleep 3
done

echo "  deliveries:"
echo "$ENTR" | python3 -c '
import json,sys
d=json.load(sys.stdin)
i=d if isinstance(d,list) else d.get("deliveries",[])
for e in i:
    print("    %-15s %-18s code=%-4s output=%r" % (
        e["subscriber"], e["status"], e.get("exit_code"), (e.get("output") or "")[:70]))
'

echo "$ENTR" | python3 -c '
import json,sys
d=json.load(sys.stdin)
i=d if isinstance(d,list) else d.get("deliveries",[])
eco=next((e for e in i if e["subscriber"]=="executor-eco"), None)
falho=next((e for e in i if e["subscriber"]=="executor-falho"), None)
ok = bool(eco) and eco["status"]=="delivered" and eco.get("exit_code")==0 \
     and "test de command" in (eco.get("output") or "")
ok2 = bool(falho) and falho["status"]=="permanent_failure" \
      and "desconhecido" in (falho.get("output") or "")
print("  command rodou e a output foi capturada:", "OK" if ok else "FALHOU")
print("  command not_found -> failure permanente com output:", "OK" if ok2 else "FALHOU")
sys.exit(0 if ok and ok2 else 1)
' || failure "as deliveries por command nao se comportaram como expected"

# the container tem that ter sido removed (nenhum sobrando)
SOBROU=$(docker ps -a --filter ancestor="$IMAGEM" --format '{{.Names}}' | wc -l)
linha "containers do executor sobrando" "$SOBROU [expected 0]"
[ "$SOBROU" = "0" ] || failure "sobrou container do executor"

echo
if [ "$FALHAS" = "0" ]; then echo "== E2E COMANDO: PASSOU"; else echo "== E2E COMANDO: $FALHAS FALHA(S)"; fi
pkill -f "webhook-bus --db $DIR/cmd.db" >/dev/null 2>&1
exit 0
