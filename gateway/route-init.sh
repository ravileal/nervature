#!/bin/sh
# Sidecar de injeção de rota: uma rota /32 por destino via hub, nunca default.
# Dono da decisao e o parametro ROUTE_ENABLE; com 0 a rota nao existe e o
# cliente fala direto com o alvo (cenário RED do teste funcional).
set -eu

VIP="${VIP:-172.28.0.100}"
HUB_IP="${HUB_IP:-172.28.0.2}"

if [ "${ROUTE_ENABLE:-1}" != "1" ]; then
  echo "ROUTE skipped enable=${ROUTE_ENABLE}"
  exit 0
fi

ip route replace "${VIP}/32" via "${HUB_IP}" dev eth0
echo "ROUTE add ${VIP}/32 via ${HUB_IP}"
