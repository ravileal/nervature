#!/usr/bin/env bash
#
# Backup consistente do SQLite via VACUUM INTO (funciona com WAL ativo).
#
# uso: scripts/backup.sh <arquivo.db> <dir-destino> [quantas-copias=7]
#
# Gera <dir-destino>/bus-AAAAMMDD-HHMMSS.db, mantem as N copias mais recentes
# e remove as antigas. Imprime o caminho e o tamanho do backup gerado.

set -euo pipefail

uso() {
    echo "uso: $0 <arquivo.db> <dir-destino> [quantas-copias=7]" >&2
    exit 2
}

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    uso
fi

origem=$1
destino=$2
manter=${3:-7}

if [ ! -f "$origem" ]; then
    echo "erro: banco de origem nao encontrado: $origem" >&2
    exit 1
fi

if ! command -v sqlite3 >/dev/null 2>&1; then
    echo "erro: 'sqlite3' nao encontrado no PATH" >&2
    exit 1
fi

if ! [[ "$manter" =~ ^[0-9]+$ ]] || [ "$manter" -lt 1 ]; then
    echo "erro: quantas-copias deve ser um inteiro >= 1 (recebido: '$manter')" >&2
    exit 1
fi

if ! mkdir -p "$destino"; then
    echo "erro: nao foi possivel criar o diretorio de destino: $destino" >&2
    exit 1
fi

base="$destino/bus-$(date +%Y%m%d-%H%M%S)"
alvo="$base.db"
n=1
while [ -e "$alvo" ]; do
    alvo="${base}-${n}.db"
    n=$((n + 1))
done

if ! sqlite3 "$origem" "VACUUM INTO '$alvo'"; then
    echo "erro: falha ao gerar backup com VACUUM INTO de '$origem'" >&2
    exit 1
fi

tamanho=$(du -h "$alvo" | cut -f1)
echo "backup: $alvo ($tamanho)"

mapfile -t backups < <(ls -1t "$destino"/bus-*.db 2>/dev/null || true)
if [ "${#backups[@]}" -gt "$manter" ]; then
    for antigo in "${backups[@]:$manter}"; do
        rm -f -- "$antigo"
        echo "rotacao: removido $antigo"
    done
fi
