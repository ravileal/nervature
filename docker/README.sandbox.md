# Sandbox Arch — usuário final com o nerv instalado

Imagem de **bancada de teste** (não é a imagem de produção do hub). Simula uma
máquina Arch limpa no ponto em que o usuário final já tem o `nerv` e suas
dependências instalados, pronta para rodar:

```bash
nrv pipeline run --from https://github.com/ravileal/media-server-stack@develop:nerv.json
```

## O que a imagem contém

- base `archlinux:latest`;
- repositório `[nervature]` do `pacman.conf` + pacote `nervature` oficial
  (instala `/usr/bin/nervature`, `/usr/bin/nrv`, `/usr/bin/nerv_mcp` e a unit
  `/usr/lib/systemd/user/nervature.service`; a dependência `git` é resolvida
  pelo pacote);
- dependências para instalar o media-stack: `python` (python3), `docker`,
  `docker-compose`, `docker-buildx`;
- usuário comum `ravi` (uid 1000), sem media-stack pré-instalado.

A imagem tem ~1,67 GB. Ela **não** é publicada no GHCR/Docker Hub — é
construída localmente a partir deste Dockerfile. Para atualizar o nerv dentro
de um sandbox em execução basta `pacman -Sy nervature` (~17 MB).

## Build

Da raiz do repo:

```bash
docker build -f docker/Dockerfile.sandbox -t nerv-sandbox:latest .
```

## Run

O socket do Docker do host é montado com o GID dele (`--group-add`), para o
hub do sandbox usar o daemon do host. O home do sandbox é um bind NO MESMO
CAMINHO no host e no container: é o diretório onde o wizard do
`nrv pipeline run` cria o `media-stack-<uuid8>/` (o daemon do host precisa
enxergar o mesmo path para os containers do stack).

```bash
HOME_DIR="$HOME/nerv-sandbox"   # mesmo path no host e no container
mkdir -p "$HOME_DIR"
docker run -d --name nerv-sandbox \
  --group-add "$(stat -c %g /var/run/docker.sock)" \
  -e HOME="$HOME_DIR" -w "$HOME_DIR" \
  -v "$HOME_DIR:$HOME_DIR" \
  -v /var/run/docker.sock:/var/run/docker.sock \
  nerv-sandbox:latest
```

O entrypoint (`sandbox-entrypoint.sh`) sobe o hub (`nervature --port 8097
--db "$HOME/.local/state/nervature/nervature.db"`, as mesmas flags da unit) e
o CLI pareia o token sozinho via `~/.local/state/nervature/mesh-token`. Log do
hub: `/tmp/nervature-hub.log` dentro do container.

```bash
docker exec -it nerv-sandbox bash
# dentro do sandbox, o cwd default ($HOME_DIR) é gravável e visível pelo host:
nrv pipeline run --from https://github.com/ravileal/media-server-stack@develop:nerv.json
```

Limpeza:

```bash
docker rm -f nerv-sandbox
docker rmi nerv-sandbox:latest
```
