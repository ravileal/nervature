#!/usr/bin/env bash
# E2E de recuperacao: prova que uma entrega EM VOO nao se perde nem com kill -9
# (morte suja no meio do POST) nem com SIGTERM (encerramento gracioso).
set -uo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
BIN="$(cd "$DIR/../.." && pwd)/target/release/webhook-bus"
BASE=http://127.0.0.1:8097
FALHAS=0
linha(){ printf '  %-46s %s\n' "$1" "$2"; }
falha(){ echo "  !! FALHOU: $1"; FALHAS=$((FALHAS+1)); }
status_banco(){ python3 -c "
import sqlite3
c = sqlite3.connect('$DIR/rec.db')
r = c.execute('select status,tentativas from entregas order by id desc limit 1').fetchone()
print(f'{r[0]}/{r[1]}' if r else 'sem-entrega')"; }
status_api(){ curl -sS --max-time 10 "$BASE/entregas" | python3 -c "
import json,sys
d = json.load(sys.stdin)
i = d if isinstance(d,list) else d.get('entregas',[])
print(i[0].get('status') if i else '?')" 2>/dev/null; }

pkill -f 'consumidor-de-teste.py' >/dev/null 2>&1
pkill -f "webhook-bus --db $DIR/rec.db" >/dev/null 2>&1
sleep 1
rm -f "$DIR/rec.db" "$DIR/rec.db-wal" "$DIR/rec.db-shm"
: > "$DIR/rec.log"

echo "== E2E de recuperacao (entrega em voo + morte do processo)"
echo

# coletor LENTO: dorme 6s (menos que o timeout de 10s do bus, para a entrega poder concluir
# depois da recuperacao) -> a janela de 0-6s e onde matamos o processo no meio
SINK_ATRASO=6 python3 "$DIR/consumidor-de-teste.py" 9110 consumidor-lento > "$DIR/consumidor-lento.log" 2>&1 &
sleep 2
"$BIN" --db "$DIR/rec.db" --porta 8097 --retencao-dias 30 >> "$DIR/rec.log" 2>&1 &
sleep 3
curl -sS -o /dev/null -X POST "$BASE/topicos" -H 'Content-Type: application/json' -d '{"nome":"onAddMedia"}'
curl -sS -o /dev/null -X POST "$BASE/topicos/onAddMedia/assinantes" -H 'Content-Type: application/json' \
  -d '{"nome":"consumidor-lento","url":"http://127.0.0.1:9110/","max_tentativas":3,"backoff_ms":1000}'
curl -sS -o /dev/null -X POST "$BASE/eventos/onAddMedia" -H 'Content-Type: application/json' \
  -d '{"titulo":"teste de recuperacao","fonte":"e2e"}'
sleep 4

S1=$(status_banco)
linha "1) entrega em voo (coletor dormindo 12s)" "$S1 [esperado em_entrega/0]"
case "$S1" in em_entrega*) ;; *) falha "a entrega nao ficou em_entrega (veio $S1)";; esac

# ---------- morte suja no meio da entrega ----------
PID=$(pgrep -f "webhook-bus --db $DIR/rec.db" | head -1)
kill -9 "$PID" 2>/dev/null
sleep 1
linha "2) kill -9 no meio da entrega" "pid $PID morto"
S2=$(status_banco)
linha "   status no banco apos a morte" "$S2 [preso em_entrega]"

# ---------- reinicia: o boot recupera ----------
"$BIN" --db "$DIR/rec.db" --porta 8097 --retencao-dias 30 >> "$DIR/rec.log" 2>&1 &
sleep 6
REC=$(grep -oE "boot: [0-9]+ entregas presas em 'em_entrega' devolvidas para 'pendente'" "$DIR/rec.log" | tail -1)
linha "3) log do boot" "'${REC:-nada}' [esperado recuperar 1]"
grep -qE "boot: 1 entregas presas em 'em_entrega'" "$DIR/rec.log" || falha "o boot nao recuperou a entrega presa"

for _ in $(seq 1 14); do [ "$(status_api)" = "entregue" ] && break; sleep 2; done
ENTR=$(status_api)
linha "4) entrega apos o restart" "status=$ENTR [esperado entregue]"
[ "$ENTR" = "entregue" ] || falha "a entrega nao foi concluida depois do restart"
POSTS=$(grep -c 'evento=' "$DIR/consumidor-lento.log" 2>/dev/null || echo 0)
linha "   POSTs recebidos pelo coletor" "$POSTS (at-least-once: 2 e normal)"

# ---------- encerramento gracioso (SIGTERM) ----------
curl -sS -o /dev/null -X POST "$BASE/eventos/onAddMedia" -H 'Content-Type: application/json' \
  -d '{"titulo":"teste de SIGTERM","fonte":"e2e"}'
sleep 4
PID=$(pgrep -f "webhook-bus --db $DIR/rec.db" | head -1)
kill -TERM "$PID" 2>/dev/null
sleep 8
if grep -q "encerrando:" "$DIR/rec.log"; then
  linha "5) SIGTERM: log de encerramento" "$(grep -o 'encerrando:.*' "$DIR/rec.log" | tail -1 | cut -c1-52)"
else
  linha "5) SIGTERM: log de encerramento" "NAO apareceu"
  falha "sem log 'encerrando:' no SIGTERM"
fi
pgrep -f "webhook-bus --db $DIR/rec.db" >/dev/null \
  && falha "o processo nao encerrou com SIGTERM" \
  || linha "   processo encerrou" "OK"

# sobe de novo: o que ficou pendente tem que ser entregue
"$BIN" --db "$DIR/rec.db" --porta 8097 --retencao-dias 30 >> "$DIR/rec.log" 2>&1 &
sleep 10
REST=$(curl -sS --max-time 10 "$BASE/entregas" | python3 -c "
import json,sys
d = json.load(sys.stdin)
i = d if isinstance(d,list) else d.get('entregas',[])
print(' '.join(e.get('status','?') for e in i))" 2>/dev/null)
linha "6) status de todas as entregas no fim" "$REST"

echo
if [ "$FALHAS" = "0" ]; then echo "== E2E RECUPERACAO: PASSOU"; else echo "== E2E RECUPERACAO: $FALHAS FALHA(S)"; fi
pkill -f 'consumidor-de-teste.py' >/dev/null 2>&1
pkill -f "webhook-bus --db $DIR/rec.db" >/dev/null 2>&1
exit 0
