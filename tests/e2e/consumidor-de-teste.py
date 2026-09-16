"""Coletor do E2E do webhook-bus: registra cada POST e responde conforme o modo.

  python3 coletor.py <porta> <nome> [falhar_ate] [falhar_sempre]

- falhar_ate N   : devolve 500 nas N primeiras tentativas (por evento) e 200 depois
- falhar_sempre  : devolve 500 sempre
"""
import os
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer

PORTA = int(sys.argv[1])
NOME = sys.argv[2]
FALHAR_ATE = int(sys.argv[3]) if len(sys.argv) > 3 else 0
FALHAR_SEMPRE = len(sys.argv) > 4 and sys.argv[4] == "falhar_sempre"
# SINK_ATRASO=n: demora n segundos antes de responder (segura a entrega em 'em_entrega')
ATRASO = int(os.environ.get("SINK_ATRASO", "0"))
# SINK_HOST: interface de escuta. 127.0.0.1 para teste rodando no host do bus;
# 0.0.0.0 quando o coletor roda em OUTRO container (senao o bus nao o alcanca).
HOST = os.environ.get("SINK_HOST", "127.0.0.1")
contador = defaultdict(int)
trava = threading.Lock()


class H(BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        corpo = self.rfile.read(n).decode("utf-8", "replace")
        ev = self.headers.get("X-Webhook-Bus-Evento", "?")
        tent = self.headers.get("X-Webhook-Bus-Tentativa", "?")
        if ATRASO:
            print(f"{datetime.now():%H:%M:%S} [{NOME}] evento={ev} tentativa={tent} dormindo {ATRASO}s...", flush=True)
            time.sleep(ATRASO)
        with trava:
            contador[ev] += 1
            k = contador[ev]
        status = 500 if (FALHAR_SEMPRE or k <= FALHAR_ATE) else 200
        print(f"{datetime.now():%H:%M:%S} [{NOME}] evento={ev} tentativa={tent} -> {status} :: {corpo[:120]}",
              flush=True)
        self.send_response(status)
        self.end_headers()
        self.wfile.write(b"ok" if status == 200 else b"falha proposital")

    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(NOME.encode())

    def log_message(self, *a):
        pass


print(f"[{NOME}] ouvindo {HOST}:{PORTA} falhar_ate={FALHAR_ATE} sempre={FALHAR_SEMPRE}", flush=True)
HTTPServer((HOST, PORTA), H).serve_forever()
