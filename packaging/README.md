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

## Gerar os pacotes

```sh
cargo build --release --locked   # deixa os binários em target/release/

# nfpm pela última release do goreleaser (mesmo método do workflow):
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
No CI, o job `publish-linux` do `.github/workflows/release.yml` faz o
build a partir da tag, monta o tarball `nerv-linux-x86_64.tar.gz` +
`SHA256SUMS-linux-x86_64.txt` (mesmo desenho do `publish-macos`) e sobe
os quatro pacotes como assets do release com `gh release upload --clobber`.

## Repositórios publicados (GitHub Pages)

O workflow `.github/workflows/publish-packages-repo.yml` (em
`release: [published]` ou `workflow_dispatch` com a tag) baixa os assets
do release e monta `public/` para publicar no branch `gh-pages` com
`force_orphan: true` (cada publicação substitui o branch):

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

## Actions desligado — publicação manual

O GitHub Actions está `disabled_manually` nestes repos
(AGENTS-DEVELOPMENT.md): os workflows acima **não disparam sozinhos**.
Reativar é decisão explícita (`gh workflow enable`). Enquanto isso, a
publicação manual repete exatamente os mesmos passos: gerar os quatro
pacotes e subir como assets do release da tag, montar os índices em
`public/` com as ferramentas acima e publicar `public/` no `gh-pages`
com `force_orphan`.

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
