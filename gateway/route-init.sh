#!/bin/sh
# Sidecar de injecao de rota: uma rota /32 por destino via hub, nunca default.
#
# Fonte da decisao, na ordem:
#   1. ROUTES: lista explicita "<vip>=<hub_ip>" separada por espaco (contrato do rollout);
#   2. GATEWAY_TARGETS: JSON do gateway, filtrado por TARGET_HOST (mesma fonte dos destinos);
#   3. legado VIP/HUB_IP: um unico par, comportamento anterior preservado.
# ROUTE_ENABLE=0 desliga a injecao (cenario direto/ANTES do teste funcional).
set -eu

ROUTE_ENABLE="${ROUTE_ENABLE:-1}"
HUB_IP="${HUB_IP:-172.23.0.2}"

if [ "$ROUTE_ENABLE" != "1" ]; then
    echo "ROUTE skipped enable=${ROUTE_ENABLE}"
    exit 0
fi

# IPv4 pontilhado valido em POSIX sh (sem depender de binario extra).
# Exige 4 octetos nao vazios e <= 255; "1.2.3." e recusado aqui, nao no `ip`.
is_ipv4() {
    awk -v ip="$1" 'BEGIN {
        if (ip !~ /^[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*$/) exit 1
        n = split(ip, oct, ".")
        if (n != 4) exit 1
        for (i = 1; i <= 4; i++) if (oct[i] + 0 > 255) exit 1
        exit 0
    }'
}

pairs="${ROUTES:-}"
if [ -z "$pairs" ] && [ -n "${GATEWAY_TARGETS:-}" ] && [ -n "${TARGET_HOST:-}" ]; then
    pairs="$(GATEWAY_TARGETS="$GATEWAY_TARGETS" TARGET_HOST="$TARGET_HOST" HUB_IP="$HUB_IP" python3 - <<'PY'
import json
import os

target = os.environ["TARGET_HOST"]
hub = os.environ["HUB_IP"]
try:
    items = json.loads(os.environ["GATEWAY_TARGETS"])
except ValueError:
    raise SystemExit("ROUTE reject reason=targets-invalid-json")
if not isinstance(items, list):
    raise SystemExit("ROUTE reject reason=targets-not-list")

out = []
for item in items:
    if not isinstance(item, dict):
        continue
    if str(item.get("backend_host", "")) != target:
        continue
    vip = str(item.get("vip", ""))
    if vip and vip not in [pair.split("=", 1)[0] for pair in out]:
        out.append("%s=%s" % (vip, hub))
print(" ".join(out))
PY
)"
fi
if [ -z "$pairs" ]; then
    pairs="${VIP:-10.99.0.100}=$HUB_IP"
fi

# PEER_ROUTES: mesma gramatica de ROUTES, aplicada ALEM da rota propria do alvo.
# Usada pelo complete-tracing (Task 2) para entregar legs east-west de IP real ao
# hub. Toda a lista (propria e peers) e' validada ANTES de qualquer `ip`, para uma
# entrada malformada nao deixar rota parcial.
peer_pairs="${PEER_ROUTES:-}"

validate_pairs() { # <lista> <rotulo>; 0 ok, 1 reject (imprime e sai no chamador)
    for pair in $1; do
        vip="${pair%%=*}"
        hub="${pair#*=}"
        if [ "$vip" = "$pair" ] || [ -z "$vip" ] || [ -z "$hub" ]; then
            echo "ROUTE reject reason=malformed-${2} pair=${pair}"
            return 1
        fi
        if ! is_ipv4 "$vip" || ! is_ipv4 "$hub"; then
            echo "ROUTE reject reason=not-ipv4-${2} pair=${pair}"
            return 1
        fi
        # Nunca instala default nem rota de rede: o prefixo e sempre /32 e o
        # destino nao pode ser endereco universal.
        if [ "$vip" = "0.0.0.0" ] || [ "$vip" = "255.255.255.255" ]; then
            echo "ROUTE reject reason=invalid-${2} pair=${pair}"
            return 1
        fi
    done
    return 0
}

validate_pairs "$pairs" "route" || exit 1
validate_pairs "$peer_pairs" "peer" || exit 1

# A interface NAO e' fixa: o alvo pode ter varias redes (o nginx vivo ganhou a
# ingress como eth0 e a media virou eth1), entao o dev e' derivado do next-hop.
# `ip route get <hub>` com " via " significa que o hub nao esta on-link -> a rota
# /32 via ele falharia; nesse caso falhamos fechado ANTES de instalar qualquer ip.
resolve_iface() { # <hub>; imprime o dev ou retorna 1
    _line="$(ip route get "$1" 2>/dev/null | head -1)"
    case "$_line" in
        *" via "*) return 1 ;;
    esac
    printf '%s\n' "$_line" | awk '{
        for (i = 1; i <= NF; i++) if ($i == "dev") { print $(i + 1); exit }
    }'
}

resolved=""
for pair in $pairs $peer_pairs; do
    vip="${pair%%=*}"
    hub="${pair#*=}"
    iface="$(resolve_iface "$hub")" || iface=""
    if [ -z "$iface" ]; then
        echo "ROUTE reject reason=iface-unresolved pair=${pair}"
        exit 1
    fi
    resolved="${resolved} ${vip}|${hub}|${iface}"
done

# O hub pode ainda nao estar com a interface pronta quando o route-init sobe
# (service_started nao garante rede): tenta por ate ~10s antes de falhar.
apply_route() { # <ip> <hub> <iface>
    _i=0
    while [ "$_i" -lt 50 ]; do
        if ip route replace "$1/32" via "$2" dev "$3" 2>/dev/null; then
            return 0
        fi
        _i=$((_i + 1))
        sleep 0.2
    done
    return 1
}

applied=0
for item in $resolved; do
    vip="${item%%|*}"
    rest="${item#*|}"
    hub="${rest%%|*}"
    iface="${rest#*|}"
    # `replace` e' idempotente: re-run do route-init nao falha com "File exists".
    apply_route "$vip" "$hub" "$iface" ||
        { echo "ROUTE reject reason=apply-failed pair=${vip}=${hub}"; exit 1; }
    echo "ROUTE add ${vip}/32 via ${hub} dev ${iface}"
    applied=$((applied + 1))
done

if [ "$applied" -eq 0 ]; then
    echo "ROUTE reject reason=no-route"
    exit 1
fi
