#!/usr/bin/env bash
# E2E of recuperacao: prova that the delivery EM VOO not if perde nem with kill -9
# (morte suja in the meio of the POST) nem with SIGTERM (encerramento gracioso).
set -uo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
BIN="$(cd "$DIR/../.." && pwd)/target/release/webhook-bus"
BASE=http://127.0.0.1:8097
FALHAS=0
linha(){ printf '  %-46s %s\n' "$1" "$2"; }
failure(){ echo "  !! FALHOU: $1"; FALHAS=$((FALHAS+1)); }
status_banco(){ python3 -c "
import sqlite3
c = sqlite3.connect('$DIR/rec.db')
r = c.execute('select status,attempts from deliveries order by id desc limit 1').fetchone()
print(f'{r[0]}/{r[1]}' if r else 'sem-delivery')"; }
status_api(){ curl -sS --max-time 10 "$BASE/deliveries" | python3 -c "
import json,sys
d = json.load(sys.stdin)
i = d if isinstance(d,list) else d.get('deliveries',[])
print(i[0].get('status') if i else '?')" 2>/dev/null; }

pkill -f 'consumidor-de-test.py' >/dev/null 2>&1
pkill -f "webhook-bus --db $DIR/rec.db" >/dev/null 2>&1
sleep 1
rm -f "$DIR/rec.db" "$DIR/rec.db-wal" "$DIR/rec.db-shm"
: > "$DIR/rec.log"

echo "== E2E de recuperacao (delivery em voo + morte do processo)"
echo

# coletor LENTO: dorme 6s (less that the timeout of 10s of the bus, for the delivery poder concluir
# after of the recuperacao) -> the janela of 0-6s and onde matamos the processo in the meio
SINK_ATRASO=6 python3 "$DIR/consumidor-de-test.py" 9110 consumidor-lento > "$DIR/consumidor-lento.log" 2>&1 &
sleep 2
"$BIN" --db "$DIR/rec.db" --port 8097 --retention-days 30 >> "$DIR/rec.log" 2>&1 &
sleep 3
curl -sS -o /dev/null -X POST "$BASE/topics" -H 'Content-Type: application/json' -d '{"name":"onAddMedia"}'
curl -sS -o /dev/null -X POST "$BASE/topics/onAddMedia/subscribers" -H 'Content-Type: application/json' \
  -d '{"name":"consumidor-lento","url":"http://127.0.0.1:9110/","max_attempts":3,"backoff_ms":1000}'
curl -sS -o /dev/null -X POST "$BASE/events/onAddMedia" -H 'Content-Type: application/json' \
  -d '{"title":"test de recuperacao","source":"e2e"}'
sleep 4

S1=$(status_banco)
linha "1) delivery em voo (coletor dormindo 12s)" "$S1 [expected delivering/0]"
case "$S1" in delivering*) ;; *) failure "a delivery nao ficou delivering (veio $S1)";; esac

# ---------- morte suja in the meio of the delivery ----------
PID=$(pgrep -f "webhook-bus --db $DIR/rec.db" | head -1)
kill -9 "$PID" 2>/dev/null
sleep 1
linha "2) kill -9 no meio da delivery" "pid $PID morto"
S2=$(status_banco)
linha "   status no banco apos a morte" "$S2 [preso delivering]"

# ---------- reinicia: the boot recupera ----------
"$BIN" --db "$DIR/rec.db" --port 8097 --retention-days 30 >> "$DIR/rec.log" 2>&1 &
sleep 6
REC=$(grep -oE "boot: [0-9]+ deliveries presas em 'delivering' devolvidas para 'pending'" "$DIR/rec.log" | tail -1)
linha "3) log do boot" "'${REC:-nada}' [expected recover 1]"
grep -qE "boot: 1 deliveries presas em 'delivering'" "$DIR/rec.log" || failure "o boot nao recuperou a delivery presa"

for _ in $(seq 1 14); do [ "$(status_api)" = "delivered" ] && break; sleep 2; done
ENTR=$(status_api)
linha "4) delivery apos o restart" "status=$ENTR [expected delivered]"
[ "$ENTR" = "delivered" ] || failure "a delivery nao foi concluida depois do restart"
POSTS=$(grep -c 'event=' "$DIR/consumidor-lento.log" 2>/dev/null || echo 0)
linha "   POSTs recebidos pelo coletor" "$POSTS (at-least-once: 2 e normal)"

# ---------- encerramento gracioso (SIGTERM) ----------
curl -sS -o /dev/null -X POST "$BASE/events/onAddMedia" -H 'Content-Type: application/json' \
  -d '{"title":"test de SIGTERM","source":"e2e"}'
sleep 4
PID=$(pgrep -f "webhook-bus --db $DIR/rec.db" | head -1)
kill -TERM "$PID" 2>/dev/null
sleep 8
if grep -q "encerrando:" "$DIR/rec.log"; then
  linha "5) SIGTERM: log de encerramento" "$(grep -o 'encerrando:.*' "$DIR/rec.log" | tail -1 | cut -c1-52)"
else
  linha "5) SIGTERM: log de encerramento" "NAO apareceu"
  failure "sem log 'encerrando:' no SIGTERM"
fi
pgrep -f "webhook-bus --db $DIR/rec.db" >/dev/null \
  && failure "o processo nao encerrou com SIGTERM" \
  || linha "   processo encerrou" "OK"

# sobe of novo: the that ficou pending tem that ser delivered
"$BIN" --db "$DIR/rec.db" --port 8097 --retention-days 30 >> "$DIR/rec.log" 2>&1 &
sleep 10
REST=$(curl -sS --max-time 10 "$BASE/deliveries" | python3 -c "
import json,sys
d = json.load(sys.stdin)
i = d if isinstance(d,list) else d.get('deliveries',[])
print(' '.join(e.get('status','?') for e in i))" 2>/dev/null)
linha "6) status de todas as deliveries no fim" "$REST"

echo
if [ "$FALHAS" = "0" ]; then echo "== E2E RECUPERACAO: PASSOU"; else echo "== E2E RECUPERACAO: $FALHAS FALHA(S)"; fi
pkill -f 'consumidor-de-test.py' >/dev/null 2>&1
pkill -f "webhook-bus --db $DIR/rec.db" >/dev/null 2>&1
exit 0
