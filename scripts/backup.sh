#!/usr/bin/env bash
#
# Backup consistente of_the SQLite via VACUUM INTO (funciona with WAL active).
#
# uso: scripts/backup.sh <file.db> <dir-destination> [quantas-copias=7]
#
# Gera <dir-destination>/bus-AAAAMMDD-HHMMSS.db, mantem the N copias more recentes
# and remove the antigas. Imprime the path and the tamanho of_the backup gerado.

set -euo pipefail

uso() {
    echo "uso: $0 <file.db> <dir-destination> [quantas-copias=7]" >&2
    exit 2
}

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    uso
fi

origem=$1
destination=$2
keep=${3:-7}

if [ ! -f "$origem" ]; then
    echo "erro: banco de origem nao encontrado: $origem" >&2
    exit 1
fi

if ! command -v sqlite3 >/dev/null 2>&1; then
    echo "erro: 'sqlite3' nao encontrado no PATH" >&2
    exit 1
fi

if ! [[ "$keep" =~ ^[0-9]+$ ]] || [ "$keep" -lt 1 ]; then
    echo "erro: quantas-copias deve ser um inteiro >= 1 (received: '$keep')" >&2
    exit 1
fi

if ! mkdir -p "$destination"; then
    echo "erro: nao foi possivel create o diretorio de destination: $destination" >&2
    exit 1
fi

base="$destination/bus-$(date +%Y%m%d-%H%M%S)"
alvo="$base.db"
n=1
while [ -e "$alvo" ]; do
    alvo="${base}-${n}.db"
    n=$((n + 1))
done

if ! sqlite3 "$origem" "VACUUM INTO '$alvo'"; then
    echo "erro: failure ao gerar backup com VACUUM INTO de '$origem'" >&2
    exit 1
fi

tamanho=$(du -h "$alvo" | cut -f1)
echo "backup: $alvo ($tamanho)"

mapfile -t backups < <(ls -1t "$destination"/bus-*.db 2>/dev/null || true)
if [ "${#backups[@]}" -gt "$keep" ]; then
    for antigo in "${backups[@]:$keep}"; do
        rm -f -- "$antigo"
        echo "rotacao: removed $antigo"
    done
fi
