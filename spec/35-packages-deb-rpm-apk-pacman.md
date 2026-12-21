Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 35 — Pacotes .deb/.rpm/.apk/.pkg.tar.zst + repos publicados (cópia do modelo Epomaker, com pacman)

## Pedido (operador, 2026-12-17)
Copiar o modelo de packaging do `epomaker-linux` para o nervature, adicionando também o repositório pacman (o Epomaker gera o `.pkg.tar.*` via nfpm mas não publica índice pacman).

## Modelo-fonte medido (`~/projects/epomaker-linux`)
- `packaging/nfpm-{cli,gui}.yaml`: nfpm com `contents` (binários → `/usr/bin`, modo 0755), `depends` por formato via `overrides:` (deb: `libudev1`, rpm/apk: `libudev`, archlinux: `systemd-libs`), maintainer/homepage/license/version `${VERSION}`.
- `.github/workflows/build-release.yml`: job em `release: [published]` — build, tarball, instala nfpm pela última release do goreleaser, `nfpm package` deb+rpm, apk+archlinux, upload `--clobber` de todos os assets.
- `.github/workflows/publish-packages-repo.yml`: baixa assets do release, monta APT (`dpkg-scanpackages` + `Release` com hashes), RPM (`createrepo_c`), APK (índice via docker `alpine`), página de índice com snippets de instalação (unsigned assumido: `trusted=yes`, `gpgcheck=0`, `--allow-untrusted`), publica `public/` no branch `gh-pages` com `peaceiris/actions-gh-pages` + `force_orphan: true`.

## Estado do nervature (medido)
- Sem job Linux no `release.yml` (só macOS/npm/pypi/homebrew/docker); tarball Linux é upload manual do gestor. Binários: `nervature` (hub), `nrv` (de `nervature-cli`), `nerv_mcp`.
- Sem `LICENSE` na raiz do repo. Dependência de runtime real: `git` (clone do executor); Docker é via socket, não pacote.

## Comportamento esperado
1. `packaging/nfpm.yaml` (um pacote só): name `nervature`, os três binários em `/usr/bin` (0755), `depends: [git]` nos formatos (overrides só se um formato exigir nome diverso), maintainer/homepage do repo, license coerente com o repo (sem LICENSE: usar o campo que o nfpm aceita sem inventar licença — conferir e registrar), version `${VERSION}`.
2. Job novo `publish-linux` no `release.yml` espelhando `publish-macos` (checkout da tag, versão no `Cargo.toml`, build release, tarball+SHA256SUMS como hoje) + instalar nfpm (mesmo método do Epomaker) + gerar `deb`, `rpm`, `apk`, `archlinux` e subir tudo como assets do release (`--clobber`). Gated igual aos outros (`needs.release.outputs.published == 'true'`).
3. Novo workflow `publish-packages-repo.yml` adaptado do Epomaker: em `release: [published]`/`workflow_dispatch` com tag — baixa `*.deb *.rpm *.apk *.pkg.tar.zst`, monta APT/RPM/APK igual à fonte, **e monta o repo pacman**: diretório `public/pacman/` com os `.pkg.tar.zst` + índice gerado por `repo-add` rodando em container `archlinux` via docker (mesmo padrão do passo APK), página de índice com os quatro snippets (pacman: bloco `[nervature]` com `SigLevel = Never` + `$baseurl` do Pages, assumindo unsigned como os demais), publicação no `gh-pages` com `force_orphan`.
4. `packaging/README.md`: como cada repo é montado, como instalar em cada família, e a nota de que Actions está `disabled_manually` (publicação manual repete os mesmos passos; o workflow vale quando for reativado).

## Contrato
- Um dono por artefato: `packaging/nfpm.yaml` (pacotes), job `publish-linux` (assets), `publish-packages-repo.yml` (repos+Pages). Nenhum script solto duplicando lógica.

## Owner paths
- `packaging/nfpm.yaml`, `packaging/README.md`
- `.github/workflows/release.yml` (job novo)
- `.github/workflows/publish-packages-repo.yml` (novo)
- `spec/35-packages-deb-rpm-apk-pacman.md`, `TODO.md` (item PACKAGES-1)

## Ban-list
- Sem reativar Actions, sem disparar workflow, sem publicar release/gh-pages nesta frente (gate do gestor publica a v1.14.0 atual replicando os passos).
- Sem mudar binários/código Rust, sem tocar os jobs existentes além de não quebrá-los (diff do `release.yml` é aditivo: job novo no fim, antes/depois dos existentes sem reordenar).
- Sem assinar com chave inexistente: repos unsigned declarados na página, como no Epomaker.

## Aceite (antes/durante/depois, medido localmente)
1. Com os binários atuais (extrair o tarball do release `v1.14.0` para o layout esperado): os 4 `nfpm package` geram artefato; `dpkg-deb -c` lista os 3 binários em `/usr/bin`; `tar -tf` do `.pkg.tar.zst` idem; nomes de arquivo conferidos.
2. Repo pacman montado em container `archlinux`: `repo-add nervature.db.tar.gz nervature-*.pkg.tar.zst` gera índice legível (`tar -tzf nervature.db.tar.gz` mostra a entrada do pacote).
3. APT/RPM/APK: geração dos índices reproduzida localmente (dpkg-scanpackages/createrepo_c/apk index conforme ferramenta disponível; o que não houver localmente, validar por leitura contra a fonte Epomaker e registrar).
4. YAMLs parseiam (python yaml), scripts com `bash -n` onde aplicável, `git diff --check` limpo.
5. Disco: sem cargo build novo se reutilizar binários do release; se compilar, regras normais (`CARGO_TARGET_DIR` compartilhado, df antes, piso 11010048 KiB).
6. Commit local na branch, caminhos explícitos, TODO na mesma ação, sem push/merge. Gate do gestor: conferir artefatos gerados, merge/push, gerar pacotes da `v1.14.0`, subir assets e publicar o `gh-pages`.

## Adendo do operador (2026-12-17, durante a execução)

Serviço systemd de usuário no pacote, para dispensar `--port`/`--db` no comando do usuário: `packaging/nervature.service` (`Description=Nervature hub`; `ExecStart=/usr/bin/nervature --port 8097 --db %h/.local/state/nervature/nervature.db` — `%h` conferido em `systemd.unit(5)` como a home do usuário dono do manager em user units; `Restart=on-failure`; `WantedBy=default.target`), incluído no `packaging/nfpm.yaml` como `/usr/lib/systemd/user/nervature.service` (0644) nos quatro formatos. Sem scripts de pós-instalação, sem enable automático. Fluxo documentado no `packaging/README.md` e na página de índice: instalar o pacote + `systemctl --user enable --now nervature` uma vez + `nrv pipeline run ...` puro. Critério estendido: a unidade consta dentro dos 4 pacotes gerados (`dpkg-deb -c`, `tar -tf` etc.) e passa em `systemd-analyze verify --user` com o pacote instalado.

## TODO (processo)
- [done] Step 1: `packaging/nfpm.yaml` (com a unidade do adendo) + job `publish-linux` no `release.yml` (diff aditivo no fim).
- [done] Step 2: `publish-packages-repo.yml` com APT/RPM/APK + pacman (repo-add via docker archlinux) + página com os 4 snippets e o fluxo do serviço de usuário.
- [done] Step 3: validação local dos 4 pacotes e dos índices (apt/rpm/apk/pacman) com os binários da `v1.14.0`, `packaging/README.md`, commit explícito. Gate do gestor pendente (conferir artefatos, merge/push, gerar/subir pacotes da `v1.14.0`, publicar gh-pages).
