#!/usr/bin/env python3
"""E2E real do chat nativo WS-only contra o hub 8097 já deployado.

Lê o token de /home/ravi/.config/event-hub/mesh-token (nunca o imprime),
abre dois WebSockets no mesmo canal e prova hello/history, pong e broadcast
com o contrato de seis chaves, além da ausência das rotas HTTP/SSE.
"""

import json
import os
import socket
import struct
import urllib.error
import urllib.request

HOST = "127.0.0.1"
PORT = 8097
TOKEN_FILE = "/home/ravi/.config/event-hub/mesh-token"
CHANNEL = "deploy-e2e-" + str(os.getpid())
KEYS = {"id", "channel", "from", "ts", "type", "payload"}


def token():
    with open(TOKEN_FILE, encoding="utf-8") as handle:
        return handle.read().strip()


class WS:
    def __init__(self, channel, name):
        self.socket = socket.create_connection((HOST, PORT), timeout=5)
        self.buffer = b""
        request = (
            f"GET /agent-chat/{channel}/ws?name={name}&limit=50 HTTP/1.1\r\n"
            f"Host: {HOST}:{PORT}\r\n"
            "Connection: Upgrade\r\nUpgrade: websocket\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            f"x-mesh-token: {token()}\r\n\r\n"
        )
        self.socket.sendall(request.encode())
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = self.socket.recv(4096)
            if not chunk:
                raise RuntimeError("handshake fechado")
            head += chunk
        self.status = head.split(b"\r\n")[0].decode()
        if "101" not in self.status:
            raise RuntimeError(f"upgrade falhou: {self.status}")

    def recv_exact(self, size):
        while len(self.buffer) < size:
            chunk = self.socket.recv(65536)
            if not chunk:
                raise RuntimeError("socket fechado")
            self.buffer += chunk
        out, self.buffer = self.buffer[:size], self.buffer[size:]
        return out

    def frame(self):
        header = self.recv_exact(2)
        opcode = header[0] & 0x0F
        length = header[1] & 0x7F
        if length == 126:
            length = struct.unpack("!H", self.recv_exact(2))[0]
        elif length == 127:
            length = struct.unpack("!Q", self.recv_exact(8))[0]
        return opcode, self.recv_exact(length).decode()

    def json_frame(self):
        _, text = self.frame()
        return json.loads(text)

    def send_text(self, text):
        data = text.encode()
        mask = os.urandom(4)
        head = bytes([0x81])
        if len(data) < 126:
            head += bytes([0x80 | len(data)])
        elif len(data) <= 0xFFFF:
            head += bytes([0x80 | 126]) + struct.pack("!H", len(data))
        else:
            head += bytes([0x80 | 127]) + struct.pack("!Q", len(data))
        payload = bytes(byte ^ mask[i % 4] for i, byte in enumerate(data))
        self.socket.sendall(head + mask + payload)


def contract(value, label):
    assert isinstance(value, dict) and set(value) == KEYS, f"{label} fora do contrato: {value}"
    return value


def absent_route(method, path):
    request = urllib.request.Request(
        f"http://{HOST}:{PORT}{path}",
        method=method,
        data=b'{"text":"x"}' if method == "POST" else None,
        headers={"x-mesh-token": token(), "content-type": "application/json"},
    )
    try:
        urllib.request.urlopen(request, timeout=3)
        return False
    except urllib.error.HTTPError as error:
        return error.code in (404, 405)


def main():
    first = WS(CHANNEL, "agent-a")
    second = WS(CHANNEL, "agent-b")
    checks = {}

    hello_a = contract(first.json_frame(), "hello A")
    history_a = first.json_frame()
    hello_b = contract(second.json_frame(), "hello B")
    history_b = second.json_frame()
    checks["hello"] = (
        hello_a["type"] == "hello"
        and hello_b["type"] == "hello"
        and hello_a["channel"] == CHANNEL
        and hello_b["channel"] == CHANNEL
        and "last_id" in hello_a["payload"]
        and "last_id" in hello_b["payload"]
    )
    checks["history"] = all(
        isinstance(history, list) and all(contract(row, "history")["type"] for row in history)
        for history in (history_a, history_b)
    )

    first.send_text('{"type": "ping"}')
    pong = contract(first.json_frame(), "pong")
    checks["pong"] = pong["type"] == "pong"

    first.send_text('{"type":"msg","text":"ola"}')
    from_a = contract(first.json_frame(), "broadcast A")
    from_b = contract(second.json_frame(), "broadcast B")
    checks["broadcast"] = (
        from_a["type"] == "msg"
        and from_b["type"] == "msg"
        and from_a["id"] == from_b["id"]
        and from_a["from"] == "agent-a"
    )

    checks["no_http_sse"] = all(
        [
            absent_route("POST", f"/agent-chat/{CHANNEL}/msg"),
            absent_route("GET", f"/agent-chat/{CHANNEL}/history"),
            absent_route("GET", f"/agent-chat/{CHANNEL}/stream"),
        ]
    )
    print(json.dumps({"channel": CHANNEL, "checks": checks, "all_pass": all(checks.values())}))
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
