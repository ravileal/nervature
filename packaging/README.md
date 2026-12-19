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
`SHA256SUMS-linux-x86_64.txt`, os quatro pacotes nfpm assinados e smoke local
de instalação/execução com verificação de assinatura.

A assinatura embutida é obrigatória no build: `packaging/nfpm.yaml` lê
`${NFPM_SIGN_KEY_FILE}` (deb e rpm), `${NFPM_APK_KEY_FILE}` (apk),
`NFPM_PASSPHRASE` e `NFPM_APK_PASSPHRASE` do ambiente da chamada do `nfpm`.
A biblioteca de assinatura do executor materializa as chaves em arquivos
temporários 0600 e exporta essas variáveis só no processo do `nfpm` (nunca em
argv); ausência/invalidez de chave ou passphrase falha antes de gerar ou
publicar artefato, e cada assinatura é verificada explicitamente. As chaves
privadas e passphrases ficam somente na custódia do operador e no ambiente do
hub, nunca no repositório.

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

# Exporte NFPM_SIGN_KEY_FILE, NFPM_APK_KEY_FILE, NFPM_PASSPHRASE e
# NFPM_APK_PASSPHRASE apenas no ambiente do processo abaixo, apontando para
# a custódia de segredos do operador; nunca commite chaves privadas.
VERSION=1.14.0 nfpm package -f packaging/nfpm.yaml -p deb        -t .
VERSION=1.14.0 nfpm package -f packaging/nfpm.yaml -p rpm        -t .
VERSION=1.14.0 nfpm package -f packaging/nfpm.yaml -p apk        -t .
VERSION=1.14.0 nfpm package -f packaging/nfpm.yaml -p archlinux  -t .
```

Isso produz `nervature_1.14.0_amd64.deb`,
`nervature-1.14.0-1.x86_64.rpm`, `nervature_1.14.0_x86_64.apk` e
`nervature-1.14.0-1-x86_64.pkg.tar.zst` (versão via `${VERSION}`), com
assinatura embutida no deb/rpm/apk e `.sig` destacado gerado para o pacote
pacman. O build da pipeline ainda verifica `_gpgorigin` no deb,
`rpm --checksig`, `apk verify --keys-dir` e `gpg --verify` do `.sig` pacman.

## Publicação pela pipeline (4 formatos, `gh-pages`)

- **Build + publish:** `pipeline-package-build.sh` gera os pacotes assinados e
  smoke local com verificação de assinatura; `pipeline-package-publish.sh`
  monta `public/` com o layout `apt/`, `rpm/`, `apk/x86_64/` (prerelease em
  `apk/prerelease/<versão>/x86_64/`), `pacman/`, `keys/` e `index.html`, gera
  `SHA256SUMS` obrigatório cobrindo todos os arquivos regulares publicados
  (pacotes, índices, assinaturas, chaves e página), valida o tree e assina
  índices localmente e faz o smoke local.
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
- **SHA256 e assinatura:** `SHA256SUMS` cobre todos os arquivos regulares
  publicados (incluindo chaves públicas e assinaturas) e é verificado no
  smoke; pacote corrompido ou índice ausente/quebrado falha de forma nomeada.
  Os quatro formatos são assinados com chaves dedicadas: o `nfpm` assina
  `.deb` (`_gpgorigin`), `.rpm` e `.apk`; a pipeline assina `Release`
  (`InRelease` + `Release.gpg`), `repomd.xml` (`repomd.xml.asc`),
  `APKINDEX.tar.gz` no formato RSA/SHA1 do Alpine
  (`.SIGN.RSA.nervature-apk-e9744779da154175.rsa.pub`) e
  `nervature.db.tar.gz`/`nervature.files.tar.gz` do pacman, além dos `.sig`
  de cada pacote pacman. As públicas ficam em `packaging/keys/` (versionadas)
  e são publicadas em `keys/`; as privadas/passphrases ficam só na custódia do
  operador e no ambiente do hub. O publish estável é em duas fases (fase 1:
  artefatos + `.sig` + `keys/`; fase 2: índices assinados + `index.html`) com
  rollback ao commit anterior em falha pós-push; o prune preserva `keys/`,
  remove `.sig` órfão, re-assina os índices regenerados e faz smoke pós-push
  com rollback.

## Repositórios publicados (GitHub Pages)

O branch `gh-pages` do `ravileal/nervature` é publicado pela pipeline com o
layout assinado abaixo (o mesmo do antigo workflow, sem `force_orphan`):

| Repo | Layout | Índice e assinatura |
|---|---|---|
| APT | `apt/pool/main/` + `apt/dists/stable/main/binary-amd64/` | `Packages` + `Release` com MD5/SHA256 assinada (`InRelease`, `Release.gpg`) |
| RPM | `rpm/packages/` | `createrepo_c rpm` (`repodata/`) + `repomd.xml.asc` |
| APK | `apk/x86_64/` (prerelease `apk/prerelease/<versão>/x86_64/`) | `apk index` (`APKINDEX.tar.gz`) assinado RSA/SHA1 com `.SIGN.RSA.nervature-apk-e9744779da154175.rsa.pub` |
| pacman | `pacman/` | `repo-add nervature.db.tar.gz nervature-*.pkg.tar.zst` + `.sig` de db/files e de cada pacote |
| chaves | `keys/` | públicas versionadas (append-only, preservadas no prune) |

URLs estáveis:

- Repositórios: `https://ravileal.github.io/nervature/apt`,
  `https://ravileal.github.io/nervature/rpm`,
  `https://ravileal.github.io/nervature/apk` e
  `https://ravileal.github.io/nervature/pacman`.
- Chave pública GPG (APT/RPM/pacman):
  `https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc`
- Chave pública RSA do APK:
  `https://ravileal.github.io/nervature/keys/nervature-apk-e9744779da154175.rsa.pub`

Identidade para verificação fora-de-banda:

- GPG RSA-4096 sign-only, UID `nervature release signing
  <pauloravileal@outlook.com>`, fingerprint
  `C15736F4DDC4BA2B38D8E3265779C88E23E83A59` (key ID
  `5779c88e23e83a59`, arquivo `keys/nervature-5779c88e23e83a59.asc`).
- RSA do APK: ID `e9744779da154175` = primeiros 16 hex do SHA256 do SPKI DER
  (`e9744779da15417570e07779c7dc4836a5ad87f1950317f9c22556cbb867fd67`);
  SHA256 do arquivo público publicado
  `7fee7d6b15ff0a5084a6e6bb70e1be0c15d02dea4fbb07203b6619a2521b2a7d`.

```sh
# Conferir as públicas diretamente no gh-pages:
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc \
  | gpg --show-keys --with-fingerprint
# Deve mostrar C15736F4DDC4BA2B38D8E3265779C88E23E83A59

curl -fsSL https://ravileal.github.io/nervature/keys/nervature-apk-e9744779da154175.rsa.pub \
  | sha256sum
# Deve imprimir 7fee7d6b15ff0a5084a6e6bb70e1be0c15d02dea4fbb07203b6619a2521b2a7d
```

Instalação assinada (sem opções que desligam verificação):

```sh
# APT (Debian/Ubuntu)
sudo install -d -m 0755 /etc/apt/keyrings
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc \
  | sudo tee /etc/apt/keyrings/nervature.asc >/dev/null
echo "deb [signed-by=/etc/apt/keyrings/nervature.asc] https://ravileal.github.io/nervature/apt stable main" \
  | sudo tee /etc/apt/sources.list.d/nervature.list
sudo apt-get update && sudo apt-get install nervature

# RPM (Fedora/RHEL/openSUSE) — /etc/yum.repos.d/nervature.repo
sudo tee /etc/yum.repos.d/nervature.repo >/dev/null <<'EOF'
[nervature]
name=Nervature
baseurl=https://ravileal.github.io/nervature/rpm
enabled=1
gpgcheck=1
repo_gpgcheck=1
gpgkey=https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc
EOF
sudo dnf install nervature

# APK (Alpine) — o cliente anexa /x86_64 à URL do repositório
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-apk-e9744779da154175.rsa.pub \
  | sudo tee /etc/apk/keys/nervature-apk-e9744779da154175.rsa.pub >/dev/null
echo "https://ravileal.github.io/nervature/apk" | sudo tee -a /etc/apk/repositories
sudo apk update && sudo apk add nervature

# pacman (Arch)
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc -o /tmp/nervature.asc
sudo pacman-key --add /tmp/nervature.asc
sudo pacman-key --lsign-key C15736F4DDC4BA2B38D8E3265779C88E23E83A59
rm /tmp/nervature.asc
sudo tee -a /etc/pacman.conf >/dev/null <<'EOF'
[nervature]
SigLevel = Required DatabaseOptional
Server = https://ravileal.github.io/nervature/pacman
EOF
sudo pacman -Sy nervature
```

## Rotação de chaves

As chaves atuais não expiram; a rotação é manual e com sobreposição de chaves
públicas (o pipeline não assina com duas chaves ao mesmo tempo):

1. Gere uma nova chave dedicada (GPG RSA-4096 sign-only sem subchave; RSA APK
   PKCS#1 tradicional cifrado) na custódia do operador
   (`~/.config/nervature-release-secrets/`, diretório 0700/arquivos 0600) e
   atualize os segredos do ambiente do hub; privadas/passphrases nunca entram
   no repositório, log, argv ou artefato.
2. Copie as novas públicas para `packaging/keys/` com os nomes versionados
   `nervature-<keyid>.asc` e `nervature-apk-<16hex>.rsa.pub`, mantendo as
   antigas ao lado; atualize o `key_name` literal da chave APK em
   `packaging/nfpm.yaml` e registre neste README e no `README.md` o novo
   fingerprint GPG e o SHA256/16hex da pública APK.
3. Publique um release estável pela pipeline: as chaves novas vão para
   `keys/` junto das antigas (append-only) e os novos índices/pacotes passam a
   ser assinados pela chave nova.
4. Atualize a configuração dos clientes para confiar na chave nova (APT
   `signed-by`, RPM `gpgkey`, APK `/etc/apk/keys/`, pacman `--add` e
   `--lsign-key`) antes de retirar a confiança na chave antiga.
5. Só remova a pública antiga de `packaging/keys/`/`keys/` quando não existir
   mais pacote ou índice publicado assinado por ela; até lá o prune preserva
   `keys/` e re-assina os índices regenerados com a chave ativa.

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

## Validação histórica de conteúdo (2026-12-17, binários do release v1.14.0)

Medição anterior à assinatura e ao layout `apk/x86_64/`, mantida como
histórico de conteúdo dos pacotes. Com os binários de
`nerv-linux-x86_64-cc5b339.tar.gz` (release `v1.14.0`)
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
O fluxo atual assina pacotes/índices e publica `keys/` (ver seções acima);
a verificação de assinatura é feita no build, no publish/prune e no smoke por
URL em container limpo.
