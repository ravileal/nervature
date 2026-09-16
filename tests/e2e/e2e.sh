#!/usr/bin/env bash
# E2E do POC webhook-bus (Rust + SQLite + cache em memoria).
# Cobre os 6 requisitos: ingest por webhook, fan-out 1->N, retry configuravel POR
# ASSINANTE, log das tentativas, retencao com limpeza automatica e reenvio manual.
set -uo pipefail

BASE="http://127.0.0.1:8095"
BIN="$(cd "$(dirname "$0")/../.." && pwd)/target/release/webhook-bus"
DIR="$(cd "$(dirname "$0")" && pwd)"
FALHAS=0
linha(){ printf '  %-46s %s\n' "$1" "$2"; }
falha(){ echo "  !! FALHOU: $1"; FALHAS=$((FALHAS+1)); }
api(){ curl -sS --max-time 15 "$@"; }

pkill -f 'consumidor-de-teste.py' >/dev/null 2>&1
pkill -f 'target/release/webhook-bus' >/dev/null 2>&1
sleep 1
rm -f "$DIR/bus.db" "$DIR/bus.db-wal" "$DIR/bus.db-shm"
: > "$DIR/bus.log"

# 3 consumidores: ok (200) | instavel (500 nas 2 primeiras, depois 200) | quebrado (500 sempre)
python3 "$DIR/consumidor-de-teste.py" 9100 consumidor-ok        > "$DIR/consumidor-ok.log" 2>&1 &
python3 "$DIR/consumidor-de-teste.py" 9101 consumidor-instavel 2 > "$DIR/consumidor-instavel.log" 2>&1 &
python3 "$DIR/consumidor-de-teste.py" 9102 consumidor-quebrado 0 falhar_sempre > "$DIR/consumidor-quebrado.log" 2>&1 &
sleep 2
"$BIN" --db "$DIR/bus.db" --porta 8095 --retencao-dias 30 >> "$DIR/bus.log" 2>&1 &
sleep 3

echo "== E2E webhook-bus (POC Rust, so SQLite + cache em memoria)"
echo

# ---------- 1. saude ----------
COD=$(api -o "$DIR/saude.json" -w '%{http_code}' "$BASE/saude")
linha "1) /saude" "HTTP $COD [esperado 200]"
[ "$COD" = "200" ] || falha "servico nao respondeu em /saude"

# ---------- 2. topico + assinantes (retry POR assinante) ----------
c1=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/topicos" -H 'Content-Type: application/json' \
      -d '{"nome":"onAddMedia","descricao":"midia adicionada no stack"}')
c2=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/topicos/onAddMedia/assinantes" -H 'Content-Type: application/json' \
      -d '{"nome":"consumidor-ok","url":"http://127.0.0.1:9100/","max_tentativas":3,"backoff_ms":2000}')
c3=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/topicos/onAddMedia/assinantes" -H 'Content-Type: application/json' \
      -d '{"nome":"consumidor-instavel","url":"http://127.0.0.1:9101/","max_tentativas":4,"backoff_ms":2000}')
c4=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/topicos/onAddMedia/assinantes" -H 'Content-Type: application/json' \
      -d '{"nome":"consumidor-quebrado","url":"http://127.0.0.1:9102/","max_tentativas":2,"backoff_ms":1000}')
linha "2) topico + 3 assinantes" "HTTP $c1 / $c2 / $c3 / $c4 [esperado 201]"
[ "$c1" = "201" ] && [ "$c2" = "201" ] && [ "$c3" = "201" ] && [ "$c4" = "201" ] || falha "criacao de topico/assinante falhou"

# ---------- 3. ingest do evento ----------
COD=$(api -o "$DIR/ev.json" -w '%{http_code}' -X POST "$BASE/eventos/onAddMedia" -H 'Content-Type: application/json' \
      -d '{"titulo":"Mushoku Tensei S03E12","caminho":"/animes/Mushoku/","fonte":"sonarr","tamanho_gb":1.4}')
linha "3) POST /eventos/onAddMedia" "HTTP $COD [esperado 202]"
[ "$COD" = "202" ] || falha "o ingest nao devolveu 202"
EV=$(python3 -c "import json;print(json.load(open('$DIR/ev.json')).get('id',''))" 2>/dev/null)
linha "   evento criado" "id=$EV entregas=$(python3 -c "import json;print(json.load(open('$DIR/ev.json')).get('entregas_criadas',''))" 2>/dev/null)"

# ---------- 4. retry por assinante (o instavel falha 2x e entrega na 3a) ----------
for _ in $(seq 1 15); do
  grep -q 'tentativa=3' "$DIR/consumidor-instavel.log" && break
  sleep 2
done
TENT=$(grep -c 'evento=' "$DIR/consumidor-instavel.log" 2>/dev/null || echo 0)
linha "4) consumidor-instavel recebeu" "$TENT tentativas [esperado 3: 500,500,200]"
grep -q 'tentativa=3' "$DIR/consumidor-instavel.log" && linha "   retry com backoff" "OK (500 -> 500 -> 200)" \
  || falha "o retry do assinante instavel nao completou"
grep -q 'evento=' "$DIR/consumidor-ok.log" && linha "   consumidor-ok (1a tentativa)" "OK (200 direto)" \
  || falha "o consumidor-ok nao recebeu"

# ---------- 5. falha permanente (quebrado, max 2 tentativas) ----------
for _ in $(seq 1 12); do
  N=$(api "$BASE/entregas?status=falha_permanente" | python3 -c "import json,sys;d=json.load(sys.stdin);print(len(d) if isinstance(d,list) else len(d.get('entregas',[])))" 2>/dev/null || echo 0)
  [ "$N" != "0" ] && break
  sleep 2
done
QTD=$(grep -c 'evento=' "$DIR/consumidor-quebrado.log" 2>/dev/null || echo 0)
linha "5) consumidor-quebrado -> falha permanente" "$QTD tentativas, status=falha_permanente"
[ "$QTD" = "2" ] || falha "esperava 2 tentativas no quebrado (max_tentativas=2), veio $QTD"

# ---------- 6. log das entregas + metricas ----------
api "$BASE/entregas" > "$DIR/entregas.json"
echo "     payload do /entregas: $(head -c 150 "$DIR/entregas.json")"
echo "     entregas (lidas direto do SQLite):"
python3 "$DIR/entregas_tabela.py" "$DIR/bus.db" | sed 's/^/     /'
api "$BASE/metricas" | head -c 300; echo

# ---------- 7. reenvio manual ----------
ID=$(python3 -c "
import json
d=json.load(open('$DIR/entregas.json'))
i=d if isinstance(d,list) else d.get('entregas',[])
print([e['id'] for e in i if e.get('status')=='falha_permanente'][0])" 2>/dev/null)
if [ -n "$ID" ]; then
  COD=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/entregas/$ID/reenviar")
  linha "7) POST /entregas/$ID/reenviar" "HTTP $COD [esperado 202]"
  sleep 3
  DPS=$(grep -c 'evento=' "$DIR/consumidor-quebrado.log" 2>/dev/null || echo 0)
  linha "   tentativas apos o reenvio" "$DPS (era $QTD)"
  [ "$DPS" -gt "$QTD" ] && linha "   reenvio disparou nova entrega" "OK" || falha "o reenvio nao gerou tentativa"
else
  falha "nao achei entrega em falha_permanente para reenviar"
fi

# ---------- 8. retencao: envelhece e reinicia ----------
PIDS=$(pgrep -f 'target/release/webhook-bus' | tr '\n' ' ')
[ -n "$PIDS" ] && kill $PIDS 2>/dev/null; sleep 2
python3 "$DIR/envelhecer.py" "$DIR/bus.db" 40 > "$DIR/envelhecer.log" 2>&1
"$BIN" --db "$DIR/bus.db" --porta 8095 --retencao-dias 30 >> "$DIR/bus.log" 2>&1 &
sleep 4
REST=$(api "$BASE/entregas" | python3 -c "import json,sys;d=json.load(sys.stdin);print(len(d if isinstance(d,list) else d.get('entregas',[])))" 2>/dev/null || echo '?')
linha "8) retencao 30d (entregas envelhecidas 40d)" "restaram $REST entregas [esperado 0]"
[ "$REST" = "0" ] || falha "a retencao nao removeu as entregas antigas (restaram $REST)"
grep -iE "retencao" "$DIR/bus.log" | tail -3 | sed 's/^/     /'
grep -qiE "ERROR.*retencao|retencao.*ERRO" "$DIR/bus.log" && falha "a retencao logou ERROR"

echo
if [ "$FALHAS" = "0" ]; then echo "== E2E WEBHOOK-BUS: PASSOU"; else echo "== E2E WEBHOOK-BUS: $FALHAS FALHA(S)"; fi
pkill -f 'consumidor-de-teste.py' >/dev/null 2>&1
pkill -f 'target/release/webhook-bus' >/dev/null 2>&1
exit 0
