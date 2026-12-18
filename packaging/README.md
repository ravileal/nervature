# Packaging — pacotes distro do nervature

Um pacote único `nervature` (via [nfpm](https://nfpm.goreleaser.com/),
config em `packaging/nfpm.yaml`, modelo copiado do `epomaker-linux`) com os
três binários em `/usr/bin` (0755) — `nervature` (hub), `nrv` (CLI) e
`nerv_mcp` — mais a unidade systemd de usuário
`/usr/lib/systemd/user/nervature.service` (0644, ver abaixo).
Dependência única: `git` (mesmo nome nos quatro formatos, sem overrides).
Maintainer `Ravi Leal <pauloravileal@outlook.com>`, homepage
`https://github.com/ravileal/nervature`.

**Licença registrada:** `MIT` no campo `license` do nfpm, conforme o que o
repo já declara — badge no `README.md`, `license = { text = "MIT" }` em
`packages/python/pyproject.toml` e `"license": "MIT"` em
`packages/npm/package.json`. **Não há arquivo `LICENSE` na raiz do repo**
(conferido em 2026-12-17): o campo MIT é só metadado do pacote e nenhum
texto de licença é embarcado neles.

## Versão e build

O `Cargo.toml` do repo fica na versão de desenvolvimento (hoje `1.1.0`); não
há bump de versão no repo. A versão da release vem do input/tag pinada da
pipeline e é injetada no build (mesmo `sed` em `Cargo.toml` antes do
`cargo build --release --locked` que o histórico `publish-linux` usava), de
modo que binários, `/health` e os pacotes nfpm (`VERSION=<versão>`) carreguem
a versão exata da release.

Build comum (commit/branch/PR) gera apenas artefatos locais no executor/hub,
sem push; publicação só existe em release explícita pela pipeline do hub
(`nrv pipeline run`), nunca por cron ou rotina automática.

## Gerar os pacotes (local / pipeline)

O caminho normal é o estágio de build de pacotes da pipeline no `media-stack`
(`media-stack/executor/scripts/pipeline-package-build.sh`): checkout do
commit/tag em diretório temporário, injeção da versão da release, `cargo
build --release --locked`, tarball `nerv-linux-x86_64.tar.gz` +
`SHA256SUMS-linux-x86_64.txt`, os quatro pacotes nfpm e smoke local de
instalação/execução.

Reprodução manual interna (mesmos passos do script; não é caminho de
publicação):

```sh
cargo build --release --locked   # deixa os binários em target/release/

# nfpm pela última release do goreleaser (mesmo método do antigo workflow):
NFPM_URL=$(curl -sSfL https://api.github.com/repos/goreleaser/nfpm/releases/latest \
  | python3 -c "import sys,json; assets=json.load(sys.stdin)['assets']; print([a['browser_download_url'] for a in assets if a['name'].endswith('_Linux_x86_64.tar.gz')][0])")
curl -sSfL "$NFPM_URL" -o /tmp/nfpm.tar.gz
tar -xzf /tmp/nfpm.tar.gz -C /tmp nfpm
sudo install -m 0755 /tmp/nfpm /usr/local/bin/nfpm

VERSION=1.14.0 nfpm package -f packaging/nfpm.yaml -p deb        -t .
VERSION=1.14.0 nfpm package -f packaging/nfpm.yaml -p rpm        -t .
VERSION=1.14.0 nfpm package -f packaging/nfpm.yaml -p apk        -t .
VERSION=1.14.0 nfpm package -f packaging/nfpm.yaml -p archlinux  -t .
```

Isso produz `nervature_1.14.0_amd64.deb`,
`nervature-1.14.0-1.x86_64.rpm`, `nervature_1.14.0_x86_64.apk` e
`nervature-1.14.0-1-x86_64.pkg.tar.zst` (versão via `${VERSION}`).

## Publicação pela pipeline (4 formatos, `gh-pages`)

- **Build + publish:** `pipeline-package-build.sh` gera os pacotes e smoke
  local; `pipeline-package-publish.sh` monta `public/` com o layout
  `apt/`, `rpm/`, `apk/`, `pacman/` e `index.html`, gera `SHA256SUMS`
  obrigatório cobrindo os 4 pacotes e os arquivos de índice, valida o tree
  localmente e faz o smoke local.
- **Git HTTPS com `GITHUB_TOKEN`:** o publish lê o estado atual do
  `gh-pages` do `ravileal/nervature`, registra o SHA do commit anterior como
  backup e cria um commit normal (sem `force_orphan`, preservando o
  histórico). O push usa HTTPS com `GITHUB_TOKEN` do ambiente do hub via
  header `git` (credencial só em env/arquivo; nunca em URL, argv ou log).
- **Smoke pós-push e rollback:** depois do push, o smoke instala cada formato
  em container limpo pela URL do repo; em falha, faz `force-push` com lease
  para o commit anterior e verifica que o índice antigo voltou. Não há
  rollback por GitHub API nem dependência de Actions.
- **Canais:** release estável publica os pacotes e promove os índices
  estáveis (`stable`/dists/repo metadata) só depois do smoke verde; release
  pré-release publica somente arquivos/metadados da versão exata, sem alterar
  o índice estável nem criar canal mutável.
- **Poda (cleanup):** depois do verde, `pipeline-package-prune.sh` reconstrói
  o tree mantendo somente a versão mais recente publicada (mais a tag de
  rollback imediato apenas se decisão explícita do operador), lista as
  versões removidas e bloqueia a remoção de versão ainda referenciada por
  stack/nó em uso. O push do tree limpo é o commit de cleanup após o verde.
- **SHA256 e assinatura:** `SHA256SUMS` dos 4 artefatos e dos índices é
  obrigatório e verificado no smoke (falha se faltar/divergir); pacote
  corrompido ou índice ausente/quebrado falha de forma nomeada. Assinatura
  GPG continua fora desta frente como decisão separada do operador — os
  repositórios seguem unsigned e o índice declara as opções confiáveis
  (`trusted=yes`, `gpgcheck=0`, `--allow-untrusted`, `SigLevel = Never`).

## Repositórios publicados (GitHub Pages)

O branch `gh-pages` do `ravileal/nervature` é publicado pela pipeline com o
layout abaixo (o mesmo do antigo workflow, sem `force_orphan`):

| Repo | Layout | Índice |
|---|---|---|
| APT | `public/apt/pool/main/` + `dists/stable/main/binary-amd64/` | `dpkg-scanpackages` + `Release` com MD5/SHA256 |
| RPM | `public/rpm/packages/` | `createrepo_c public/rpm` (`repodata/`) |
| APK | `public/apk/` | `apk index` em container `alpine:3.20` (`APKINDEX.tar.gz`) |
| pacman | `public/pacman/` | `repo-add nervature.db.tar.gz nervature-*.pkg.tar.zst` em container `archlinux` |

**Repositórios unsigned** (sem chave de assinatura, como na fonte):
a página de índice declara isso e usa as opções confiáveis de cada
família — `trusted=yes`, `gpgcheck=0`, `--allow-untrusted` e, no pacman,
`SigLevel = Never`.

```sh
# APT (Debian/Ubuntu)
echo "deb [trusted=yes] https://ravileal.github.io/nervature/apt stable main" \
  | sudo tee /etc/apt/sources.list.d/nervature.list
sudo apt-get update && sudo apt-get install nervature

# RPM (Fedora/RHEL/openSUSE) — /etc/yum.repos.d/nervature.repo com
# baseurl=https://ravileal.github.io/nervature/rpm, gpgcheck=0, repo_gpgcheck=0
sudo dnf install nervature

# APK (Alpine)
echo "https://ravileal.github.io/nervature/apk" | sudo tee -a /etc/apk/repositories
sudo apk update --allow-untrusted && sudo apk add --allow-untrusted nervature

# pacman (Arch) — bloco em /etc/pacman.conf:
#   [nervature]
#   SigLevel = Never
#   Server = https://ravileal.github.io/nervature/pacman
sudo pacman -Sy nervature
```

Depois de instalar por qualquer família, o fluxo de uso é sempre o mesmo:
`systemctl --user enable --now nervature` uma vez; daí em diante,
`nrv pipeline run ...` puro.

## Serviço systemd de usuário

`packaging/nervature.service` roda o hub sem flags manuais
(`[Unit] Description=Nervature hub`; `ExecStart=/usr/bin/nervature
--port 8097 --db %h/.local/state/nervature/nervature.db` —
`%h` é o specifier systemd para a home do usuário dono do manager,
válido em user units; `Restart=on-failure`; `WantedBy=default.target`).
A unidade vai nos quatro formatos (.deb/.rpm/.apk/.pkg.tar.zst), sem
scripts de pós-instalação e **sem enable automático** — habilita uma vez:

```sh
systemctl --user enable --now nervature
nrv pipeline run ...   # puro: sem --port/--db, sem background manual
```

Em sistemas sem manager systemd de usuário (ex.: Alpine/OpenRC) a unidade
é instalada mas inerte; o fluxo acima vale onde há `systemctl --user`.

## Workflows históricos (desligados)

GitHub Actions está `disabled_manually` neste repo e **não** é caminho de
publicação/deploy. `.github/workflows/release.yml` (mantido com esse nome por
causa da identidade OIDC dos trusted publishers PyPI) e
`.github/workflows/publish-packages-repo.yml` ficam apenas como referência
histórica desligada; o antigo `force_orphan: true` sem SHA256/rollback não é
o caminho. Reativar Actions é decisão explícita do operador e, mesmo assim,
publicação/deploy seguem pela pipeline do hub.

## Validação local (2026-12-17, binários do release v1.14.0)

Com os binários de `nerv-linux-x86_64-cc5b339.tar.gz` (release `v1.14.0`)
no layout `target/release/`, o nfpm 2.49.2 gerou os quatro pacotes
(.deb 17537270 bytes, .rpm 18023511, .apk 18214234,
.pkg.tar.zst 16335350), todos com os três binários em `/usr/bin` e a
unidade em `/usr/lib/systemd/user/nervature.service` — conferidos com
`dpkg-deb -c`/`-I` (deb via container `ubuntu:24.04`), `tar -tf`
(.pkg.tar.zst e .apk) e `rpm -qlp` (.rpm). A unidade passou em
`systemd-analyze verify --user` dentro do container com o .deb instalado
(`%h` confere com `systemd.unit(5)`: home do usuário do manager).
Os quatro índices foram montados pelos steps literais do workflow:
APT (`Packages` com `Depends: git`), RPM (`primary.xml` com o pacote),
APK (`APKINDEX` com `P:nervature`, `V:1.14.0`; o container de índice
avisa que `git` não tem provider local — no sistema-alvo ele vem do
repo main do Alpine) e pacman (`nervature.db.tar.gz` legível via
`tar -tzf`, entrada `nervature-1.14.0-1/desc` com `git` em `%DEPENDS%`).
