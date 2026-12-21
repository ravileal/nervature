"""Hub de teste: proxy TPROXY transparente + ingestão local de span (stdlib).

O proxy le o destino original com SO_ORIGINAL_DST, repassa o stream TCP ao
alvo e posta um span sintetico no proprio endpoint de ingestao do hub. Nao
registra payload nem token: so destino original, contadores e metadados do span.
"""

import json
import os
import queue
import secrets
import select
import socket
import struct
import subprocess
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

SO_ORIGINAL_DST = getattr(socket, "SO_ORIGINAL_DST", 80)
IP_TRANSPARENT = getattr(socket, "IP_TRANSPARENT", 19)

# VIP fora da subnet dos containers: sem a rota /32 o cliente vai ao default
# gateway e nao chega ao hub; com a rota, o next-hop e o proprio hub. Assim a
# rota e o discriminador real, sem depender de arp_ignore (read-only no Docker).
DEFAULT_VIP = os.environ.get("VIP", "10.99.0.100")
HUB_IP = os.environ.get("HUB_IP", "172.28.0.2")
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "18081"))
DEFAULT_BACKEND_HOST = os.environ.get("ALVO_HOST", "172.28.0.4")
DEFAULT_BACKEND_PORT = int(os.environ.get("ALVO_PORT", "8080"))
INGEST_PORT = int(os.environ.get("INGEST_PORT", "18082"))
MESH_TOKEN = os.environ.get("MESH_TOKEN", "gateway-local-token")
INGEST_URL = os.environ.get("INGEST_URL", f"http://127.0.0.1:{INGEST_PORT}/trace/spans/ingest")
NF_TABLES = "/gateway/nftables.conf"
# Contagem deterministica: logs de docker podem perder linhas sob concorrencia.
SPAN_FILE = "/tmp/hub-gateway-spans.jsonl"
SPAN_LOCK = threading.Lock()
# Fila limitada: relay nunca bloqueia no POST de span.
SPAN_QUEUE = queue.Queue(maxsize=2048)
SPAN_DROPPED = 0
SPAN_DROPPED_LOCK = threading.Lock()


class Target:
    """Par configurado: destino virtual (VIP:dport) e backend real."""

    __slots__ = ("vip", "dport", "backend_host", "backend_port")

    def __init__(self, vip, dport, backend_host, backend_port):
        self.vip = vip
        self.dport = dport
        self.backend_host = backend_host
        self.backend_port = backend_port

    @property
    def backend(self):
        return f"{self.backend_host}:{self.backend_port}"


def _target_fields(item, index):
    """Valida um item do JSON sem ecoar segredo ou payload em erro."""
    if not isinstance(item, dict):
        raise SystemExit(f"GATEWAY_TARGETS[{index}] deve ser objeto")
    for key in ("vip", "backend_host"):
        value = item.get(key)
        if not isinstance(value, str) or not value.strip():
            raise SystemExit(f"GATEWAY_TARGETS[{index}].{key} ausente ou vazio")
    ports = {}
    for key in ("dport", "backend_port"):
        try:
            ports[key] = int(item.get(key))
        except (TypeError, ValueError):
            raise SystemExit(f"GATEWAY_TARGETS[{index}].{key} nao e inteiro")
        if not 1 <= ports[key] <= 65535:
            raise SystemExit(f"GATEWAY_TARGETS[{index}].{key} fora de 1..65535")
    return Target(item["vip"].strip(), ports["dport"],
                  item["backend_host"].strip(), ports["backend_port"])


def load_targets():
    """Lista declarativa de alvos; ausente vira o item unico legado."""
    raw = os.environ.get("GATEWAY_TARGETS", "").strip()
    if not raw:
        return [Target(DEFAULT_VIP, DEFAULT_BACKEND_PORT,
                       DEFAULT_BACKEND_HOST, DEFAULT_BACKEND_PORT)]
    try:
        parsed = json.loads(raw)
    except ValueError:
        raise SystemExit("GATEWAY_TARGETS invalido: JSON malformado")
    if not isinstance(parsed, list) or not parsed:
        raise SystemExit("GATEWAY_TARGETS invalido: lista vazia")
    targets = [_target_fields(item, i) for i, item in enumerate(parsed)]
    keys = [(t.vip, t.dport) for t in targets]
    if len(set(keys)) != len(keys):
        raise SystemExit("GATEWAY_TARGETS invalido: par vip+dport duplicado")
    return targets


TARGETS = load_targets()
# Decisao unica do mapeamento: (vip, dport) -> backend real.
TARGET_MAP = {(t.vip, t.dport): t for t in TARGETS}
VIPS = []
for _t in TARGETS:
    if _t.vip not in VIPS:
        VIPS.append(_t.vip)


def _run(argv):
    """Executa comando de rede; falha e registrada sem expor dado de trafego."""
    try:
        subprocess.run(
            argv, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"setup warn cmd={argv[0]} error={type(exc).__name__}", flush=True)


def render_nftables():
    """Instancia a lista de alvos sobre o esqueleto unico das regras nft.

    O template so guarda as chains e os hooks; drop/tproxy/DNAT sao gerados um
    por alvo, entao nao existe dport/LISTEN fixo no arquivo. Um drop por VIP
    fica antes dos accepts para cortar o pacote reentrante com ct invalid.
    """
    with open(NF_TABLES, "r", encoding="utf-8") as fh:
        text = fh.read()
    prerouting = [f"    ip daddr {vip} ct state invalid counter drop" for vip in VIPS]
    prerouting += [
        f"    ip daddr {t.vip} tcp dport {t.dport} "
        f"counter tproxy to :{LISTEN_PORT} accept"
        for t in TARGETS
    ]
    relay_output = [
        f"    ip daddr {t.vip} tcp dport {t.dport} dnat to {t.backend}"
        for t in TARGETS
    ]
    text = text.replace("@@GATEWAY_PREROUTING@@", "\n".join(prerouting))
    text = text.replace("@@GATEWAY_RELAY_OUTPUT@@", "\n".join(relay_output))
    path = "/tmp/hub-gateway-nftables.conf"
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)
    return path


def setup_network():
    """Torna cada VIP entregavel no hub e aplica o TPROXY escopado por destino.

    Policy routing por `ip rule iif eth0 to VIP`, sem fwmark: marcar a resposta
    a desviaria via lo e derrubaria a conexao (medido no spike anterior).
    """
    # iif e obrigatorio: uma rule apenas por destino tambem sequestra o OUTPUT
    # do proprio hub, a tabela local ganha antes do DNAT e o relay morre com
    # ENETUNREACH (medido). Assim so o pacote que chega de eth0 usa a tabela 100.
    for vip in VIPS:
        _run(["/sbin/ip", "rule", "add", "iif", "eth0", "to", f"{vip}/32", "lookup", "100"])
        _run(["/sbin/ip", "route", "add", "local", f"{vip}/32", "dev", "lo", "table", "100"])
    _run(["/usr/sbin/nft", "-f", render_nftables()])


def original_dst(conn):
    """Destino original antes do TPROXY (sockaddr_in), ou (None, None)."""
    try:
        raw = conn.getsockopt(socket.SOL_IP, SO_ORIGINAL_DST, 16)
        _, port, addr = struct.unpack("=HH4s8x", raw)
        return socket.inet_ntoa(addr), socket.ntohs(port)
    except OSError:
        return None, None


def traceparent_from(data):
    """Extrai (trace_id, parent_id) do header traceparent sem alterar o bytes."""
    head = data.split(b"\r\n\r\n", 1)[0]
    for line in head.split(b"\r\n")[1:]:
        if line.lower().startswith(b"traceparent:"):
            parts = line.split(b":", 1)[1].strip().decode("ascii", "replace").split("-")
            if len(parts) >= 3 and len(parts[0]) == 2 and len(parts[1]) == 32:
                return parts[1], parts[2]
    return None, None


def post_span(trace_id, parent_id, start_ns, duration_ns, status, original,
              vip, backend):
    """POST de span no endpoint de ingestao do hub; token so em header."""
    span = {
        "trace_id": trace_id,
        "span_id": secrets.token_hex(8),
        "parent_id": parent_id,
        "name": "gateway.hop",
        "start_ns": start_ns,
        "duration_ns": duration_ns,
        "status": status,
        "service": "nervature-hub-gateway",
        "attributes": {
            "gateway.hub": HUB_IP,
            "gateway.vip": vip,
            "original_dst": original,
            "gateway.backend": backend,
        },
    }
    body = json.dumps({"spans": [span]}, separators=(",", ":")).encode("utf-8")
    url = INGEST_URL
    try:
        req = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json", "x-mesh-token": MESH_TOKEN},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=3) as resp:
            resp.read()
    except Exception as exc:
        print(f"span post error={type(exc).__name__} trace_id={trace_id}", flush=True)


def enqueue_span(*args):
    """Nao bloqueia o relay: span perdido e contado, nunca acumulado."""
    global SPAN_DROPPED
    try:
        SPAN_QUEUE.put_nowait(args)
    except queue.Full:
        with SPAN_DROPPED_LOCK:
            SPAN_DROPPED += 1
        print("span drop reason=queue_full", flush=True)


def span_worker():
    while True:
        args = SPAN_QUEUE.get()
        try:
            post_span(*args)
        finally:
            SPAN_QUEUE.task_done()


class IngestHandler(BaseHTTPRequestHandler):
    """Sink local que representa o endpoint de ingestao do hub de teste."""

    protocol_version = "HTTP/1.1"

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        authorized = self.headers.get("x-mesh-token") == MESH_TOKEN
        if self.path != "/trace/spans/ingest" or not authorized:
            self.send_response(401)
            self.send_header("Content-Length", "0")
            self.end_headers()
            print("span ingest rejected reason=auth", flush=True)
            return
        try:
            spans = json.loads(body).get("spans", [])
        except ValueError:
            spans = []
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()
        with SPAN_LOCK:
            with open(SPAN_FILE, "a", encoding="utf-8") as fh:
                for span in spans:
                    trace_id = str(span.get("trace_id", "unknown"))
                    attrs = span.get("attributes") or {}
                    fh.write(json.dumps({
                        "trace_id": trace_id,
                        "name": str(span.get("name", "unknown")),
                        "status": str(span.get("status", "unknown")),
                        "original_dst": str(attrs.get("original_dst", "unknown")),
                        "backend": str(attrs.get("gateway.backend", "unknown")),
                    }, separators=(",", ":")) + "\n")
            for span in spans:
                print(
                    f"span ingest trace_id={span.get('trace_id', 'unknown')} "
                    f"name={span.get('name', 'unknown')} status={span.get('status', 'unknown')}",
                    flush=True,
                )

    def log_message(self, fmt, *args):
        return


def start_ingest():
    """Sobe o sink de span no loopback do hub; nada e exposto na rede."""
    # Single-thread: um worker posta por vez, sem pilha de threads no sink.
    server = HTTPServer(("127.0.0.1", INGEST_PORT), IngestHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    threading.Thread(target=span_worker, daemon=True).start()
    print(f"READY span ingest port={INGEST_PORT}", flush=True)


def relay(conn):
    """Encaminha para o backend mapeado e emite um span sintetico por request."""
    start_ns = time.time_ns()
    t0 = time.monotonic_ns()
    dst_host, dst_port = original_dst(conn)
    original = "unavailable" if dst_host is None else f"{dst_host}:{dst_port}"
    if dst_host is None:
        # Fallback so existe sem original_dst e com exatamente 1 alvo: com mais
        # de um par nao ha como escolher backend sem inventar decisao.
        if len(TARGETS) != 1:
            print(
                f"relay error=no_original_dst targets={len(TARGETS)}",
                flush=True,
            )
            conn.close()
            return
        target = TARGETS[0]
        vip, via = target.vip, "fallback"
    else:
        target = TARGET_MAP.get((dst_host, dst_port))
        if target is None:
            # Destino fora do mapa nao roteia: responder por chute seria pior que falhar.
            print(
                f"relay error=unmapped_target original_dst={original} "
                f"targets={len(TARGETS)}",
                flush=True,
            )
            conn.close()
            return
        vip, via = target.vip, "original_dst"
    target_host, target_port = target.backend_host, target.backend_port
    backend_label = target.backend

    trace_id = parent_id = None
    head_buf = b""
    header_too_large = False
    up = down = 0
    try:
        try:
            backend = socket.create_connection((target_host, target_port), timeout=5)
        except OSError as exc:
            print(
                f"relay error={type(exc).__name__} original_dst={original} "
                f"via={via} backend={backend_label}",
                flush=True,
            )
            return
        try:
            peers = (conn, backend)
            while True:
                readable, _, _ = select.select(peers, (), (), 15)
                if not readable:
                    break
                for sock in readable:
                    chunk = sock.recv(65536)
                    if not chunk:
                        return
                    if sock is conn:
                        # Cabecalho pode chegar em mais de um chunk: acumular
                        # ate \r\n\r\n antes de decidir, sem alterar o bytes.
                        if (trace_id is None and not header_too_large
                                and b"\r\n\r\n" not in head_buf):
                            if len(head_buf) + len(chunk) > 65536:
                                header_too_large = True
                                print(
                                    "span skip reason=header-too-large "
                                    f"original_dst={original} head_bytes={len(head_buf)}",
                                    flush=True,
                                )
                            else:
                                head_buf += chunk
                                if b"\r\n\r\n" in head_buf:
                                    trace_id, parent_id = traceparent_from(head_buf)
                        up += len(chunk)
                    else:
                        down += len(chunk)
                    other = backend if sock is conn else conn
                    other.sendall(chunk)
        finally:
            backend.close()
            print(
                f"relay original_dst={original} via={via} vip={vip} "
                f"backend={backend_label} up={up} down={down}",
                flush=True,
            )
    finally:
        conn.close()
        if not trace_id and not header_too_large:
            print(
                f"span skip reason=no-traceparent original_dst={original} "
                f"head_bytes={len(head_buf)}",
                flush=True,
            )
        if trace_id:
            duration_ns = time.monotonic_ns() - t0
            enqueue_span(
                trace_id,
                parent_id or "0000000000000000",
                start_ns,
                duration_ns,
                "ok" if down > 0 else "error",
                original,
                vip,
                backend_label,
            )


def main():
    setup_network()
    start_ingest()
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.setsockopt(socket.SOL_IP, IP_TRANSPARENT, 1)
    listener.bind(("0.0.0.0", LISTEN_PORT))
    listener.listen(128)
    print(
        f"READY hub proxy listen={LISTEN_PORT} vips={','.join(VIPS)} "
        f"targets={len(TARGETS)} tproxy=1",
        flush=True,
    )
    while True:
        conn, _ = listener.accept()
        threading.Thread(target=relay, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    main()
