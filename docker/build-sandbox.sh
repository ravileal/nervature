#!/bin/bash
# build-sandbox.sh — gera a imagem local `nerv-sandbox:latest` (Arch fiel ao
# usuário final com o nerv instalado) a partir do código deste repo, sem
# depender do repo pacman remoto nem esperar propagação do GitHub Pages.
#
# Faz: cargo build --release --locked -> empacota com nfpm (archlinux) ->
# docker build com o pacote local via `pacman -U` (resto das camadas fica em
# cache entre updates do nerv).
#
# Uso (da raiz ou de qualquer lugar):
#   docker/build-sandbox.sh                # VERSION = version do Cargo.toml
#   VERSION=1.15.0 docker/build-sandbox.sh # sobrescreve a versão do pacote
#
# Env:
#   VERSION       versão do pacote Arch (default: version do Cargo.toml)
#   NFPM_BIN      caminho do nfpm (default: command -v nfpm, senão baixa do GitHub)
#   IMAGE_TAG     tag da imagem (default: nerv-sandbox:latest)
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
IMAGE_TAG=${IMAGE_TAG:-nerv-sandbox:latest}
NFPM_BIN=${NFPM_BIN:-$(command -v nfpm || true)}

log() { printf 'build-sandbox: %s\n' "$*" >&2; }
# cargo pode não estar no PATH de shells não-interativos
PATH="${CARGO_HOME:-$HOME/.cargo}/bin:$PATH"
export PATH

cd "$REPO"

if [ -z "${VERSION:-}" ]; then
  VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
  [ -n "$VERSION" ] || { log "cannot read version from Cargo.toml"; exit 1; }
fi
log "version=$VERSION image=$IMAGE_TAG"

# 1. binários da versão atual do checkout
cargo build --release --locked >/dev/null

# 2. nfpm (se não houver no PATH, baixa a última release como no packaging/README)
if [ -z "$NFPM_BIN" ] || [ ! -x "$NFPM_BIN" ]; then
  TOOLS="${XDG_CACHE_HOME:-$HOME/.cache}/nervature-tools"
  mkdir -p "$TOOLS"
  NFPM_BIN="$TOOLS/nfpm"
  if [ ! -x "$NFPM_BIN" ]; then
    log "downloading nfpm from GitHub releases"
    URL=$(curl -sSfL https://api.github.com/repos/goreleaser/nfpm/releases/latest \
      | python3 -c "import sys,json; assets=json.load(sys.stdin)['assets']; print([a['browser_download_url'] for a in assets if a['name'].endswith('_Linux_x86_64.tar.gz')][0])")
    curl -sSfL "$URL" -o "$TOOLS/nfpm.tar.gz"
    tar -xzf "$TOOLS/nfpm.tar.gz" -C "$TOOLS" nfpm
    chmod +x "$NFPM_BIN"
    rm -f "$TOOLS/nfpm.tar.gz"
  fi
fi

# 3. pacote Arch local
CTX=$(mktemp -d "${TMPDIR:-/tmp}/nerv-sandbox-build.XXXXXX")
trap 'rm -rf "$CTX"' EXIT
cp "$HERE/Dockerfile.sandbox" "$CTX/Dockerfile"
cp "$HERE/sandbox-entrypoint.sh" "$CTX/"
VERSION="$VERSION" "$NFPM_BIN" package -f packaging/nfpm.yaml -p archlinux -t "$CTX" >/dev/null
PKG=$(ls "$CTX"/nervature-*.pkg.tar.zst | head -1)
[ -n "$PKG" ] || { log "nfpm did not produce a package"; exit 1; }
mv "$PKG" "$CTX/nervature-local.pkg.tar.zst"
log "package=$(basename "$PKG") ($(du -h "$CTX/nervature-local.pkg.tar.zst" | cut -f1))"

# 4. imagem local (camadas base em cache; só a do pacote refaz)
docker build -t "$IMAGE_TAG" "$CTX" >/dev/null
log "built $IMAGE_TAG"
