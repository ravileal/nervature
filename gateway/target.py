"""Alvo HTTP local do teste: devolve metadados do payload, nunca o payload."""

import hashlib
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("TARGET_PORT", "8080"))
MARKER = os.environ.get("TARGET_MARKER", "gateway-alvo-v1")


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _reply(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        result = json.dumps(
            {
                "ok": True,
                "marker": MARKER,
                "body_sha256": hashlib.sha256(body).hexdigest(),
                "bytes": len(body),
            },
            separators=(",", ":"),
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(result)))
        self.end_headers()
        self.wfile.write(result)
        print(f"request method={self.command} bytes={len(body)}", flush=True)

    def do_GET(self):
        self._reply()

    def do_POST(self):
        self._reply()

    def log_message(self, fmt, *args):
        return


print(f"READY target port={PORT} marker={MARKER}", flush=True)
ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
