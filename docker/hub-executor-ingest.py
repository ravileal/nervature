#!/usr/bin/env python3
"""Executor entrypoint: mede /runner.py e posta o span filho no hub.

Stdlib puro. Sem SDK OTel e sem desligamento de provider: os retries são drenados
sincronicamente antes de devolver o código de saída do runner ao chamador.
Este entrypoint é o DONO ÚNICO de `nervature.executor.task`: o hub só propaga o
TRACEPARENT no `docker run`, não cria nem insere esse span.
O token de mesh vive apenas no header x-mesh-token — nunca em URL, corpo,
stdout ou stderr.
"""

import ipaddress
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request

HUB_URL_DEFAULT = "http://hub:8095"
INGEST_PATH = "/trace/spans/ingest"
MAX_ATTEMPTS = 3
TIMEOUT_S = 2
BACKOFF_S = (0.05, 0.1)
SPAN_NAME = "nervature.executor.task"
SERVICE_NAME = "nervature"
HEX = frozenset("0123456789abcdef")


def _warn(message):
    print("hub-executor-ingest: aviso " + message, file=sys.stderr)


def _resolve_iface(ip_bin, hub):
    """Deriva o dev do next-hop; None quando o hub nao esta on-link."""
    try:
        proc = subprocess.run(
            [ip_bin, "route", "get", hub],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    line = (proc.stdout.splitlines() or [""])[0]
    if " via " in line:
        return None
    parts = line.split()
    for index, part in enumerate(parts):
        if part == "dev" and index + 1 < len(parts):
            return parts[index + 1]
    return None


def _inject_peer_routes():
    """Best-effort: GATEWAY_PEER_ROUTES="<ip>=<hub_ip> ..." vira rota /32 via hub.

    Roda no netns do executor (cap NET_ADMIN opt-in no spawn). Qualquer falha e'
    `setup warn` e a task segue: legs east-west degradam, a task nunca quebra.
    """
    raw = os.environ.get("GATEWAY_PEER_ROUTES", "").strip()
    if not raw:
        return
    ip_bin = shutil.which("ip")
    if not ip_bin:
        _warn("setup warn reason=peer-routes-no-ip")
        return
    iface_override = os.environ.get("GATEWAY_PEER_IFACE", "").strip()
    for pair in raw.split():
        ip_str, sep, hub = pair.partition("=")
        if not sep:
            _warn("setup warn reason=peer-routes-malformed")
            continue
        try:
            ipaddress.IPv4Address(ip_str)
            ipaddress.IPv4Address(hub)
        except ValueError:
            _warn("setup warn reason=peer-routes-not-ipv4")
            continue
        iface = iface_override or _resolve_iface(ip_bin, hub)
        if not iface:
            _warn("setup warn reason=peer-routes-iface-unresolved")
            continue
        try:
            proc = subprocess.run(
                [ip_bin, "route", "replace", ip_str + "/32", "via", hub, "dev", iface],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        except OSError:
            _warn("setup warn reason=peer-routes-exec")
            continue
        if proc.returncode != 0:
            _warn("setup warn reason=peer-routes-rc")


def _drop(reason, count):
    """Conta o descarte sem imprimir token, corpo de resposta ou outro valor sensível."""
    print(
        "hub-executor-ingest: drop reason=%s spans=%d" % (reason, count),
        file=sys.stderr,
    )


def _ingest_disabled(payload):
    """2xx {"enabled":false,"accepted":0} é descarte, não entrega."""
    try:
        return json.loads(payload.decode("utf-8", "replace")).get("enabled") is False
    except Exception:
        return False


def parse_traceparent(s):
    """W3C `00-<32hex>-<16hex>-<flags>` → dict ou None.

    `flags=01` (bit de amostragem ligado) envia o span; `flags=00` não envia.
    Entrada vazia/ausente (tracing off) é no-op silencioso. Entrada malformada
    só avisa: nenhum span é criado nem postado.
    """
    if not isinstance(s, str) or not s.strip():
        return None
    parts = s.strip().split("-")
    if len(parts) != 4 or parts[0] != "00":
        _warn("traceparent malformado: formato")
        return None
    trace_id, span_id, flags = parts[1], parts[2], parts[3]
    if (
        len(trace_id) != 32
        or len(span_id) != 16
        or len(flags) != 2
        or not set(trace_id) <= HEX
        or not set(span_id) <= HEX
        or not set(flags) <= HEX
        or trace_id == "0" * 32
        or span_id == "0" * 16
    ):
        _warn("traceparent malformado: ids ou flags")
        return None
    return {
        "trace_id": trace_id,
        "parent_id": span_id,
        "sampled": (int(flags, 16) & 1) == 1,
        "flags": flags,
    }


def build_span(parent, start_ns, duration_ns, status, error_message=None):
    """Span filho: mesmo trace_id, parent_id recebido e span_id novo de 16 hex."""
    attributes = {}
    if error_message is not None:
        attributes["error.message"] = str(error_message)[:4000]
    return {
        "trace_id": parent["trace_id"],
        "span_id": secrets.token_hex(8),
        "parent_id": parent["parent_id"],
        "name": SPAN_NAME,
        "start_ns": start_ns,
        "duration_ns": max(0, duration_ns),
        "status": status,
        "attributes": attributes,
        "service": SERVICE_NAME,
    }


def post_batch(spans):
    """POST /trace/spans/ingest com x-mesh-token; True só em entrega confirmada.

    Qualquer falha (URL sem scheme, header inválido, rede, HTTP) vira drop
    contado e `False`: o exit code do runner nunca é substituído por um traceback.
    """
    token = os.environ.get("NERVATURE_TOKEN", "")
    if not token:
        _drop("token_ausente", len(spans))
        return False
    hub_url = os.environ.get("NERVATURE_HUB_URL") or HUB_URL_DEFAULT

    try:
        url = hub_url.rstrip("/") + INGEST_PATH
        body = json.dumps({"spans": spans}, separators=(",", ":")).encode("utf-8")

        for attempt in range(1, MAX_ATTEMPTS + 1):
            request = urllib.request.Request(
                url,
                data=body,
                method="POST",
                headers={"Content-Type": "application/json", "x-mesh-token": token},
            )
            try:
                with urllib.request.urlopen(request, timeout=TIMEOUT_S) as response:
                    payload = response.read()
                    if 200 <= response.status < 300:
                        if _ingest_disabled(payload):
                            _drop("ingest_desabilitado", len(spans))
                            return False
                        return True
                    _drop("http_%d" % response.status, len(spans))
                    return False
            except urllib.error.HTTPError as exc:
                # 4xx é decisão permanente do hub: não reenvia e não ecoa o corpo.
                try:
                    if exc.code < 500:
                        _drop("http_%d" % exc.code, len(spans))
                        return False
                    _warn(
                        "ingest falhou (http=%d, tentativa=%d/%d)"
                        % (exc.code, attempt, MAX_ATTEMPTS)
                    )
                finally:
                    exc.close()
            except (urllib.error.URLError, OSError, TimeoutError):
                _warn("ingest indisponível (tentativa=%d/%d)" % (attempt, MAX_ATTEMPTS))
            if attempt < MAX_ATTEMPTS:
                time.sleep(BACKOFF_S[attempt - 1])
    except Exception as exc:
        # ValueError de URL/header e qualquer outra exceção de urllib são drops:
        # o runner já terminou e seu exit code precisa chegar ao chamador.
        _warn("ingest exceção (%s)" % type(exc).__name__)
        _drop("ingest_excecao", len(spans))
        return False

    _drop("retries_esgotados", len(spans))
    return False


def main(argv=None):
    args = sys.argv[1:] if argv is None else list(argv)
    _inject_peer_routes()
    parent = parse_traceparent(os.environ.get("TRACEPARENT", ""))
    start_ns = time.time_ns()
    code = subprocess.call(["python3", "/runner.py", *args])
    duration_ns = time.time_ns() - start_ns

    if parent is not None and parent["sampled"]:
        status = "ok" if code == 0 else "error"
        error_message = None if code == 0 else "runner exit code %d" % code
        post_batch([build_span(parent, start_ns, duration_ns, status, error_message)])
    elif parent is not None:
        _drop("nao_amostrado", 1)
    # Fim: sem desligamento de provider — o post síncrono drenou os retries acima.
    return code


if __name__ == "__main__":
    sys.exit(main())
