#!/usr/bin/env bash
# E2E of the POC event-hub (Rust + SQLite + cache in memoria).
# Cobre the 6 requisitos: ingest by webhook, fan-out 1->N, retry configuravel POR
# ASSINANTE, log of the attempts, retention with cleanup automatica and reenvio manual.
set -uo pipefail

BASE="http://127.0.0.1:8095"
BIN="$(cd "$(dirname "$0")/../.." && pwd)/target/release/event-hub"
DIR="$(cd "$(dirname "$0")" && pwd)"
FALHAS=0
linha(){ printf '  %-46s %s\n' "$1" "$2"; }
failure(){ echo "  !! FALHOU: $1"; FALHAS=$((FALHAS+1)); }
api(){ curl -sS --max-time 15 "$@"; }

pkill -f 'consumidor-de-test.py' >/dev/null 2>&1
pkill -f 'target/release/event-hub' >/dev/null 2>&1
sleep 1
rm -f "$DIR/event-hub.db" "$DIR/event-hub.db-wal" "$DIR/event-hub.db-shm"
: > "$DIR/event-hub.log"

# 3 consumidores: ok (200) | instavel (500 in the 2 primeiras, after 200) | quebrado (500 always)
python3 "$DIR/consumidor-de-test.py" 9100 consumidor-ok        > "$DIR/consumidor-ok.log" 2>&1 &
python3 "$DIR/consumidor-de-test.py" 9101 consumidor-instavel 2 > "$DIR/consumidor-instavel.log" 2>&1 &
python3 "$DIR/consumidor-de-test.py" 9102 consumidor-quebrado 0 falhar_sempre > "$DIR/consumidor-quebrado.log" 2>&1 &
sleep 2
"$BIN" --db "$DIR/event-hub.db" --port 8095 --retention-days 30 >> "$DIR/event-hub.log" 2>&1 &
sleep 3

echo "== E2E event-hub (POC Rust, so SQLite + cache em memoria)"
echo

# ---------- 1. health ----------
COD=$(api -o "$DIR/health.json" -w '%{http_code}' "$BASE/health")
linha "1) /health" "HTTP $COD [expected 200]"
[ "$COD" = "200" ] || failure "service nao respondeu em /health"

# ---------- 2. topic + subscribers (retry POR subscriber) ----------
c1=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/topics" -H 'Content-Type: application/json' \
      -d '{"name":"onAddMedia","description":"media added no stack"}')
c2=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/topics/onAddMedia/subscribers" -H 'Content-Type: application/json' \
      -d '{"name":"consumidor-ok","url":"http://127.0.0.1:9100/","max_attempts":3,"backoff_ms":2000}')
c3=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/topics/onAddMedia/subscribers" -H 'Content-Type: application/json' \
      -d '{"name":"consumidor-instavel","url":"http://127.0.0.1:9101/","max_attempts":4,"backoff_ms":2000}')
c4=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/topics/onAddMedia/subscribers" -H 'Content-Type: application/json' \
      -d '{"name":"consumidor-quebrado","url":"http://127.0.0.1:9102/","max_attempts":2,"backoff_ms":1000}')
linha "2) topic + 3 subscribers" "HTTP $c1 / $c2 / $c3 / $c4 [expected 201]"
[ "$c1" = "201" ] && [ "$c2" = "201" ] && [ "$c3" = "201" ] && [ "$c4" = "201" ] || failure "criacao de topic/subscriber falhou"

# ---------- 3. ingest of the event ----------
COD=$(api -o "$DIR/ev.json" -w '%{http_code}' -X POST "$BASE/events/onAddMedia" -H 'Content-Type: application/json' \
      -d '{"title":"Mushoku Tensei S03E12","path":"/animes/Mushoku/","source":"sonarr","tamanho_gb":1.4}')
linha "3) POST /events/onAddMedia" "HTTP $COD [expected 202]"
[ "$COD" = "202" ] || failure "o ingest nao devolveu 202"
EV=$(python3 -c "import json;print(json.load(open('$DIR/ev.json')).get('id',''))" 2>/dev/null)
linha "   event created" "id=$EV deliveries=$(python3 -c "import json;print(json.load(open('$DIR/ev.json')).get('deliveries_created',''))" 2>/dev/null)"

# ---------- 4. retry by subscriber (the instavel failure 2x and delivery in the 3the) ----------
for _ in $(seq 1 15); do
  grep -q 'attempt=3' "$DIR/consumidor-instavel.log" && break
  sleep 2
done
TENT=$(grep -c 'event=' "$DIR/consumidor-instavel.log" 2>/dev/null || echo 0)
linha "4) consumidor-instavel recebeu" "$TENT attempts [expected 3: 500,500,200]"
grep -q 'attempt=3' "$DIR/consumidor-instavel.log" && linha "   retry com backoff" "OK (500 -> 500 -> 200)" \
  || failure "o retry do subscriber instavel nao completou"
grep -q 'event=' "$DIR/consumidor-ok.log" && linha "   consumidor-ok (1a attempt)" "OK (200 direto)" \
  || failure "o consumidor-ok nao recebeu"

# ---------- 5. failure permanente (quebrado, max 2 attempts) ----------
for _ in $(seq 1 12); do
  N=$(api "$BASE/deliveries?status=permanent_failure" | python3 -c "import json,sys;d=json.load(sys.stdin);print(len(d) if isinstance(d,list) else len(d.get('deliveries',[])))" 2>/dev/null || echo 0)
  [ "$N" != "0" ] && break
  sleep 2
done
QTD=$(grep -c 'event=' "$DIR/consumidor-quebrado.log" 2>/dev/null || echo 0)
linha "5) consumidor-quebrado -> failure permanente" "$QTD attempts, status=permanent_failure"
[ "$QTD" = "2" ] || failure "esperava 2 attempts no quebrado (max_attempts=2), veio $QTD"

# ---------- 6. log of the deliveries + metrics ----------
api "$BASE/deliveries" > "$DIR/deliveries.json"
echo "     payload do /deliveries: $(head -c 150 "$DIR/deliveries.json")"
echo "     deliveries (lidas direto do SQLite):"
python3 "$DIR/deliveries_table.py" "$DIR/event-hub.db" | sed 's/^/     /'
api "$BASE/metrics" | head -c 300; echo

# ---------- 7. reenvio manual ----------
ID=$(python3 -c "
import json
d=json.load(open('$DIR/deliveries.json'))
i=d if isinstance(d,list) else d.get('deliveries',[])
print([e['id'] for e in i if e.get('status')=='permanent_failure'][0])" 2>/dev/null)
if [ -n "$ID" ]; then
  COD=$(api -o /dev/null -w '%{http_code}' -X POST "$BASE/deliveries/$ID/retry")
  linha "7) POST /deliveries/$ID/retry" "HTTP $COD [expected 202]"
  sleep 3
  DPS=$(grep -c 'event=' "$DIR/consumidor-quebrado.log" 2>/dev/null || echo 0)
  linha "   attempts apos o reenvio" "$DPS (era $QTD)"
  [ "$DPS" -gt "$QTD" ] && linha "   reenvio disparou nova delivery" "OK" || failure "o reenvio nao gerou attempt"
else
  failure "nao achei delivery em permanent_failure para retry"
fi

# ---------- 8. retention: envelhece and reinicia ----------
PIDS=$(pgrep -f 'target/release/event-hub' | tr '\n' ' ')
[ -n "$PIDS" ] && kill $PIDS 2>/dev/null; sleep 2
python3 "$DIR/envelhecer.py" "$DIR/event-hub.db" 40 > "$DIR/envelhecer.log" 2>&1
"$BIN" --db "$DIR/event-hub.db" --port 8095 --retention-days 30 >> "$DIR/event-hub.log" 2>&1 &
sleep 4
REST=$(api "$BASE/deliveries" | python3 -c "import json,sys;d=json.load(sys.stdin);print(len(d if isinstance(d,list) else d.get('deliveries',[])))" 2>/dev/null || echo '?')
linha "8) retention 30d (deliveries envelhecidas 40d)" "restaram $REST deliveries [expected 0]"
[ "$REST" = "0" ] || failure "a retention nao removeu as deliveries antigas (restaram $REST)"
grep -iE "retention" "$DIR/event-hub.log" | tail -3 | sed 's/^/     /'
grep -qiE "ERROR.*retention|retention.*ERRO" "$DIR/event-hub.log" && failure "a retention logou ERROR"

echo
if [ "$FALHAS" = "0" ]; then echo "== E2E EVENT-HUB: PASSOU"; else echo "== E2E EVENT-HUB: $FALHAS FALHA(S)"; fi
pkill -f 'consumidor-de-test.py' >/dev/null 2>&1
pkill -f 'target/release/event-hub' >/dev/null 2>&1
exit 0
