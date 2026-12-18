#!/bin/sh
# Entrypoint do sandbox Arch (ver docker/Dockerfile.sandbox).
# Num container sem systemd, simula `systemctl --user enable --now nervature`
# subindo o hub local com as MESMAS flags da unit instalada pelo pacote
# (`/usr/lib/systemd/user/nervature.service`).
mkdir -p "$HOME/.local/state/nervature"
nohup /usr/bin/nervature --port 8097 --db "$HOME/.local/state/nervature/nervature.db" > /tmp/nervature-hub.log 2>&1 &
exec "$@"
