#!/usr/bin/env python3
"""Executor entrypoint: mede /runner.py e posta o span filho no hub.

Stdlib puro. Sem SDK OTel e sem desligamento de provider: os retries são drenados
sincronicamente antes de devolver o código de saída do runner ao chamador.
O token de mesh vive apenas no header x-mesh-token — nunca em URL, corpo,
stdout ou stderr.
"""

import json
import os
import secrets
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

DROP_COUNT = 0


def _warn(message):
    print("hub-executor-ingest: aviso " + message, file=sys.stderr)


def _drop(reason, count):
    """Conta o descarte sem imprimir token, corpo de resposta ou outro valor sensível."""
    global DROP_COUNT
    DROP_COUNT += count
    print(
        "hub-executor-ingest: drop reason=%s spans=%d total=%d"
        % (reason, count, DROP_COUNT),
        file=sys.stderr,
    )


def parse_traceparent(s):
    """W3C `00-<32hex>-<16hex>-<flags>` → dict ou None.

    `flags=01` (bit de amostragem ligado) envia o span; `flags=00` não envia.
    Entrada malformada só avisa: nenhum span é criado nem postado.
    """
    if not isinstance(s, str):
        _warn("traceparent malformado: tipo")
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
    """POST /trace/spans/ingest com x-mesh-token; True só em resposta 2xx."""
    token = os.environ.get("NERVATURE_TOKEN", "")
    if not token:
        _drop("token_ausente", len(spans))
        return False
    hub_url = os.environ.get("NERVATURE_HUB_URL") or HUB_URL_DEFAULT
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
                if 200 <= response.status < 300:
                    return True
                _drop("http_%d" % response.status, len(spans))
                return False
        except urllib.error.HTTPError as exc:
            # 4xx é decisão permanente do hub: não reenvia e não ecoa o corpo.
            if exc.code < 500:
                _drop("http_%d" % exc.code, len(spans))
                return False
            _warn("ingest falhou (http=%d, tentativa=%d/%d)" % (exc.code, attempt, MAX_ATTEMPTS))
        except (urllib.error.URLError, OSError, TimeoutError):
            _warn("ingest indisponível (tentativa=%d/%d)" % (attempt, MAX_ATTEMPTS))
        if attempt < MAX_ATTEMPTS:
            time.sleep(BACKOFF_S[attempt - 1])

    _drop("retries_esgotados", len(spans))
    return False


def main(argv=None):
    args = sys.argv[1:] if argv is None else list(argv)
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
