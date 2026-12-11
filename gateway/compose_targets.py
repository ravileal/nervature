#!/usr/bin/env python3
"""Edita a lista GATEWAY_TARGETS dentro de um compose, por ENTRADA (vip+dport).

Fonte unica da decisao de "qual entrada remover" no modo hub do rollback: o
rollback passa o alvo e este modulo casa `vip` + `dport` (ou `backend_host`)
contra cada item, nunca contra o VIP inteiro. Aceita as formas em que o
GATEWAY_TARGETS aparece em compose de producao e de teste:

  - env do servico:        GATEWAY_TARGETS: '[{"vip":...}]'
  - flag com aspas:        --gateway-targets '[{"vip":...}]'
  - flag com igual:        --gateway-targets=[{"vip":...}]
  - flag sem aspas:        --gateway-targets [{"vip":...}]
  - lista YAML/JSON:       "--gateway-targets", '[{"vip":...}]'
  - JSON escapado:         --gateway-targets "[{\\"vip\\":...}]"

Todas as ocorrencias encontradas precisam conter a entrada e sao reescritas em
sincronia; `--json-out` grava a lista restante para o rollback comparar com o
que o hub live carregou.

Exit codes: 0 ok; 2 entrada ausente/ambigua ou JSON invalido; 3 a lista ficaria
vazia (nesse caso o rollback global e' o caminho).
"""

import argparse
import json
import re
import sys

FLAG = "--gateway-targets"
# Separadores aceitos entre a flag e o JSON (quotes de shell/YAML, virgula da
# lista, '=' da forma curta, espacos e quebra de linha).
SKIP = set(" \t\r\n,'\"=-")
ENV_RE = re.compile(r"(?m)^(\s*GATEWAY_TARGETS:\s*)(['\"])(.*?)\2\s*$")
# environment como lista: `- GATEWAY_TARGETS=...` (mapa vira lista no compose).
# Aspas so casam quando fecham o valor (sem backtracking para o texto seguinte).
LIST_ENV_QUOTED_RE = re.compile(r"(?m)^(\s*-\s*GATEWAY_TARGETS=)(['\"])(.*?)\2\s*$")
LIST_ENV_PLAIN_RE = re.compile(r"(?m)^(\s*-\s*GATEWAY_TARGETS=)(\[.*\])\s*$")


class ComposeError(Exception):
    pass


class EmptyList(ComposeError):
    pass


def load_items(payload, where):
    try:
        items = json.loads(payload)
    except ValueError as exc:
        raise ComposeError("%s: JSON invalido (%s)" % (where, exc))
    if not isinstance(items, list):
        raise ComposeError("%s: GATEWAY_TARGETS nao e lista" % where)
    for item in items:
        if not isinstance(item, dict):
            raise ComposeError("%s: item nao e objeto" % where)
    return items


def match_indexes(items, vip, dport, ip):
    """Decisao unica: entrada = vip + (dport|backend_host); sem ambos, so VIP unico."""
    if dport is not None:
        hit = [i for i, item in enumerate(items)
               if str(item.get("vip")) == vip and str(item.get("dport")) == str(dport)]
        if not hit:
            raise ComposeError("GATEWAY_TARGETS sem entrada vip=%s dport=%s" % (vip, dport))
        if len(hit) > 1:
            raise ComposeError("entrada duplicada vip=%s dport=%s" % (vip, dport))
        return hit
    if ip is not None:
        hit = [i for i, item in enumerate(items)
               if str(item.get("vip")) == vip and str(item.get("backend_host")) == ip]
        if not hit:
            raise ComposeError("GATEWAY_TARGETS sem entrada vip=%s backend=%s" % (vip, ip))
        if len(hit) > 1:
            raise ComposeError("entrada duplicada vip=%s backend=%s" % (vip, ip))
        return hit
    hit = [i for i, item in enumerate(items) if str(item.get("vip")) == vip]
    if not hit:
        raise ComposeError("GATEWAY_TARGETS sem item vip %s" % vip)
    if len(hit) > 1:
        raise ComposeError(
            "VIP compartilhado (%s tem %d entradas): informe dport/backend "
            "(ROLLBACK_TARGETS_FILE) para remover so a entrada" % (vip, len(hit)))
    return hit


def remove_entry(payload, vip, dport, ip, where, kept):
    items = load_items(payload, where)
    items.pop(match_indexes(items, vip, dport, ip)[0])
    if not items:
        raise EmptyList("%s: GATEWAY_TARGETS ficaria vazio; use o rollback global" % where)
    kept.append(items)
    return items


def json_span_end(text, start):
    """Indice do ']' que fecha um array JSON valido iniciado em `start`.

    Aceita a forma escapada de shell (`\"` em cada aspas): testa o candidato
    cru e o desescapado, entao acha o fechamento sem depender de heuristica de
    quoting.
    """
    limite = min(len(text), start + 200_000)
    for end in range(start + 1, limite):
        if text[end] != "]":
            continue
        candidate = text[start:end + 1]
        for variant in (candidate, candidate.replace('\\"', '"')):
            try:
                doc = json.loads(variant)
            except ValueError:
                continue
            if isinstance(doc, list):
                return end
    return None


def rewrite_env(text, vip, dport, ip, kept):
    def replace(match):
        items = remove_entry(match.group(3), vip, dport, ip, "env", kept)
        return match.group(1) + match.group(2) + json.dumps(items, separators=(",", ":")) + match.group(2)

    return ENV_RE.sub(replace, text)


def rewrite_list_env(text, vip, dport, ip, kept):
    def replace_quoted(match):
        items = remove_entry(match.group(3), vip, dport, ip, "env-lista", kept)
        return match.group(1) + match.group(2) + json.dumps(items, separators=(",", ":")) + match.group(2)

    def replace_plain(match):
        items = remove_entry(match.group(2), vip, dport, ip, "env-lista", kept)
        return match.group(1) + json.dumps(items, separators=(",", ":"))

    text = LIST_ENV_QUOTED_RE.sub(replace_quoted, text)
    return LIST_ENV_PLAIN_RE.sub(replace_plain, text)


def rewrite_flags(text, vip, dport, ip, kept):
    out = []
    cursor = 0
    while True:
        pos = text.find(FLAG, cursor)
        if pos < 0:
            out.append(text[cursor:])
            return "".join(out)
        flag_end = pos + len(FLAG)
        scan = flag_end
        while scan < len(text) and text[scan] in SKIP:
            scan += 1
        end = json_span_end(text, scan) if scan < len(text) and text[scan] == "[" else None
        if end is None:
            out.append(text[cursor:flag_end])
            cursor = flag_end
            continue
        payload = text[scan:end + 1]
        escaped = '\\"' in payload
        plain = payload.replace('\\"', '"') if escaped else payload
        items = remove_entry(plain, vip, dport, ip, "flag", kept)
        serialized = json.dumps(items, separators=(",", ":"))
        if escaped:
            serialized = serialized.replace('"', '\\"')
        out.append(text[cursor:scan])
        out.append(serialized)
        cursor = end + 1


def main():
    parser = argparse.ArgumentParser(description="remove uma entrada do GATEWAY_TARGETS do compose")
    parser.add_argument("mode", choices=["remove"])
    parser.add_argument("--file", required=True)
    parser.add_argument("--vip", required=True)
    parser.add_argument("--dport")
    parser.add_argument("--ip")
    parser.add_argument("--json-out")
    args = parser.parse_args()

    kept = []
    try:
        text = open(args.file, encoding="utf-8").read()
        new_text = rewrite_env(text, args.vip, args.dport, args.ip, kept)
        new_text = rewrite_list_env(new_text, args.vip, args.dport, args.ip, kept)
        new_text = rewrite_flags(new_text, args.vip, args.dport, args.ip, kept)
        if not kept:
            raise ComposeError("GATEWAY_TARGETS nao encontrado no compose")
        if new_text == text:
            raise ComposeError("compose nao mudou apos o rewrite")
        # Ocorrencias em env e flag tem de listar o mesmo conjunto restante.
        referencia = json.dumps(kept[0], sort_keys=True)
        for items in kept[1:]:
            if json.dumps(items, sort_keys=True) != referencia:
                raise ComposeError("ocorrencias de GATEWAY_TARGETS divergem apos o rewrite")
    except EmptyList as exc:
        print("COMPOSE_FAIL %s" % exc, file=sys.stderr)
        return 3
    except ComposeError as exc:
        print("COMPOSE_FAIL %s" % exc, file=sys.stderr)
        return 2

    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(kept[0], fh, separators=(",", ":"))
    sys.stdout.write(new_text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
