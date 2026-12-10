"""Proxy TPROXY transparente do spike — apenas Python stdlib.

Le o destino original com SO_ORIGINAL_DST e repassa o stream TCP ao alvo
configurado. Nao registra payload nem dado sensivel: so o destino original,
o backend e contadores de bytes.
"""

import os
import select
import socket
import struct
import subprocess
import threading

SO_ORIGINAL_DST = getattr(socket, "SO_ORIGINAL_DST", 80)
IP_TRANSPARENT = getattr(socket, "IP_TRANSPARENT", 19)

VIP = os.environ.get("VIP", "172.30.7.100")
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "18081"))
TPROXY_ENABLE = os.environ.get("TPROXY_ENABLE", "1") == "1"
BACKEND_HOST = os.environ.get("BACKEND_HOST", "spike-target")
BACKEND_PORT = int(os.environ.get("BACKEND_PORT", "8080"))


def _run(argv):
    """Executa um comando de rede; falha e registrada sem expor dados de trafego."""
    try:
        subprocess.run(
            argv, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
    except (OSError, subprocess.CalledProcessError) as exc:
        print(f"setup warn cmd={argv[0]} error={type(exc).__name__}", flush=True)


def setup_network():
    """IP virtual no proxy + caminho padrao de policy routing do TPROXY.

    A regra fwmark/rota local e instalada conforme o desenho do spike. A regra
    nft atual nao marca pacotes: como o VIP e local ao proxy, marcar faz a
    resposta herdar o mark e ser desviada via lo (medido neste kernel).
    """
    _run(["/sbin/ip", "addr", "add", f"{VIP}/32", "dev", "eth0"])
    _run(
        ["/sbin/ip", "route", "add", "local", "0.0.0.0/0", "dev", "lo", "table", "100"]
    )
    _run(["/sbin/ip", "rule", "add", "fwmark", "1", "lookup", "100"])
    if TPROXY_ENABLE:
        _run(["/usr/sbin/nft", "-f", "/spike/nftables.conf"])


def original_dst(conn):
    """Destino original antes do redirecionamento TPROXY (sockaddr_in)."""
    try:
        raw = conn.getsockopt(socket.SOL_IP, SO_ORIGINAL_DST, 16)
        _, port, addr = struct.unpack("=HH4s8x", raw)
        return socket.inet_ntoa(addr), socket.ntohs(port)
    except OSError:
        return None, None


def relay(conn):
    """Encaminha para o destino original; o backend configurado e so fallback.

    O dono da decisao e o SO_ORIGINAL_DST: BACKEND_HOST/BACKEND_PORT entram
    apenas quando a descoberta falha, para nao mascarar interceptacao errada.
    """
    dst_host, dst_port = original_dst(conn)
    original = "unavailable" if dst_host is None else f"{dst_host}:{dst_port}"
    if dst_host is None:
        target_host, target_port = BACKEND_HOST, BACKEND_PORT
        via = "fallback"
    else:
        target_host, target_port = dst_host, dst_port
        via = "original_dst"
    target = f"{target_host}:{target_port}"

    try:
        try:
            backend = socket.create_connection((target_host, target_port), timeout=5)
        except OSError as exc:
            print(
                f"relay error={type(exc).__name__} original_dst={original} "
                f"via={via} backend={target}",
                flush=True,
            )
            return

        up = down = 0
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
                    other = backend if sock is conn else conn
                    other.sendall(chunk)
                    if sock is conn:
                        up += len(chunk)
                    else:
                        down += len(chunk)
        finally:
            backend.close()
            print(
                f"relay original_dst={original} via={via} backend={target} "
                f"up={up} down={down}",
                flush=True,
            )
    finally:
        conn.close()


def main():
    setup_network()
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.setsockopt(socket.SOL_IP, IP_TRANSPARENT, 1)
    listener.bind(("0.0.0.0", LISTEN_PORT))
    listener.listen(128)
    print(f"READY proxy listen={LISTEN_PORT} tproxy_enable={int(TPROXY_ENABLE)}", flush=True)

    while True:
        conn, _ = listener.accept()
        threading.Thread(target=relay, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    main()
