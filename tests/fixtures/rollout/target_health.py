"""Alvo sintetico do teste de rollout: HTTP 200 em qualquer path.

Nao representa producao: existe so para a topologia gw-f2-* medir rota,
interceptacao e health sem tocar em container real do anime2.
"""

import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer

PORT = int(os.environ.get("TARGET_PORT", "8080"))
NAME = os.environ.get("TARGET_NAME", "target")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        body = json.dumps({"marker": "gw-f2-" + NAME, "path": self.path}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        print("REQ path=%s" % self.path, flush=True)


if __name__ == "__main__":
    print("READY target=%s port=%d" % (NAME, PORT), flush=True)
    HTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
