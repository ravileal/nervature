"""Coletor do E2E do webhook-bus: registra cada POST e responde conforme o modo.

  python3 coletor.py <port> <name> [falhar_ate] [falhar_sempre]

- falhar_ate N   : devolve 500 nas N primeiras attempts (por event) e 200 depois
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
# SINK_ATRASO=n: demora n segundos before of responder (segura the delivery in 'delivering')
ATRASO = int(os.environ.get("SINK_ATRASO", "0"))
# SINK_HOST: interface of escuta. 127.0.0.1 for test rodando in_the host of_the bus;
# 0.0.0.0 quando the coletor roda in OUTRO container (senao the bus not the alcanca).
HOST = os.environ.get("SINK_HOST", "127.0.0.1")
contador = defaultdict(int)
trava = threading.Lock()


class H(BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(n).decode("utf-8", "replace")
        ev = self.headers.get("X-Webhook-Bus-Event", "?")
        tent = self.headers.get("X-Webhook-Bus-Attempt", "?")
        if ATRASO:
            print(f"{datetime.now():%H:%M:%S} [{NOME}] event={ev} attempt={tent} dormindo {ATRASO}s...", flush=True)
            time.sleep(ATRASO)
        with trava:
            contador[ev] += 1
            k = contador[ev]
        status = 500 if (FALHAR_SEMPRE or k <= FALHAR_ATE) else 200
        print(f"{datetime.now():%H:%M:%S} [{NOME}] event={ev} attempt={tent} -> {status} :: {body[:120]}",
              flush=True)
        self.send_response(status)
        self.end_headers()
        self.wfile.write(b"ok" if status == 200 else b"failure proposital")

    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(NOME.encode())

    def log_message(self, *a):
        pass


print(f"[{NOME}] ouvindo {HOST}:{PORTA} falhar_ate={FALHAR_ATE} sempre={FALHAR_SEMPRE}", flush=True)
HTTPServer((HOST, PORTA), H).serve_forever()
