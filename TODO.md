# TODO - Ephemeral services

- [x] Criar worktree `feat/ephemeral-services` a partir de `main`
- [x] Escrever design doc curto
- [x] Escrever plano de implementação
- [x] Implementar modelo/config + migration + DB
- [x] Implementar reconcile/provision + validação
- [x] Implementar manager (touch access, wake/stop docker, state)
- [x] Implementar gate HTTP (A) + touch de acesso no hub (B)
- [x] Implementar reaper + wiring no main
- [x] Implementar endpoints de status/wake/sleep
- [x] Testes (config/DB/manager/gate/reaper) — 3 testes passam (validação, DB round-trip/touch, manager touch namespace)
- [x] Rodar suíte (cargo test --test ephemeral: 3/3 pass; suíte completa: falha única pré-existente run_api::run_returns_stdout_and_exit_code_of_the_command), revisar diff, commit

## Rename Task 2 — crate e binário (branch docs/nervature-rename)

- [x] Renomear `[package]`, `[lib]` e `[[bin]]` para `nervature` em `Cargo.toml` — prova: `cargo metadata --no-deps --format-version 1` → pacote `nervature 1.1.0`, targets lib/bin `nervature` + bin `event-hub`.
- [x] Substituir `event_hub::` por `nervature::` em `src/` e `tests/` — prova: `grep -rn 'event_hub::' src tests` sem saída; diff de `tests/` e `src/main.rs` contém só essa substituição literal.
- [x] Criar `src/bin/event-hub.rs` com aviso na stderr + exec do binário irmão resolvido via `current_exe().with_file_name("nervature")` — prova: aviso medido na stderr; exit 2 propagado em `--flag-inexistente`.
- [x] Declarar `[[bin]] name = "event-hub"` apontando para o wrapper — prova: `target/release/event-hub` (519 KB) e `target/release/nervature` (25,8 MB) existem.
- [x] Ajustar `#[command(name = ...)]` em `src/main.rs` para `nervature` — prova: `./target/release/nervature --version` → `nervature 1.1.0`.
- [x] Rodar `cargo test && cargo build --release` — resultado: `cargo test` FAIL (exit 101) por erro pré-existente `missing field limits` em 5 fixtures de teste, medido ANTES das edições; `cargo build --release` PASS (exit 0); `cargo test --lib` PASS (125/125).
- [x] Provar wrapper: `./target/release/event-hub --version` — prova: stdout `nervature 1.1.0`, stderr `aviso: 'event-hub' foi renomeado para 'nervature'; use o novo comando`, exit 0.
- [x] Commitar com paths explícitos e self-review do diff — prova: `git diff --check` limpo; `git status` limpo após o commit.

## Rename Task 3 — repositório, README, docs e front (branch docs/nervature-rename)

- [x] Renomear repo GitHub para `ravileal/nervature` e atualizar remote — prova: `gh repo rename nervature --yes` exit 0; `gh repo view --json name,nameWithOwner,url` → `nervature`, `ravileal/nervature`, `https://github.com/ravileal/nervature`; `git remote -v` → `https://github.com/ravileal/nervature.git`.
- [x] Rebrand README (título, tagline exata na linha 2, badges, nomes de comando/imagem/pacotes) mantendo contratos (headers, env, `.event-hub.yml`, `event-hub.db`, serviço compose).
- [x] Rebrand front: `index.html`, `package.json`, `front/README.md`, texto visível em `Shell.tsx` e placeholder de imagem em `MeshView.tsx`.
- [x] Rebrand docs/`*.md` e docs/superpowers/**, exceto design doc e plano; contratos preservados (`.event-hub.yml`, `X-Event-Hub-*`, `~/.config/event-hub/`, paths históricos).
- [x] Rebuild do bundle: `cd front && pnpm install --frozen-lockfile && npm run build`; prova: build exit 0, `front/dist/dashboard.html` (306859 bytes) com 2× `Nervature`, `<title>Nervature — live graph</title>`, 0× `Event Hub`; `npm test` 124/124 e `npm run typecheck` exit 0.
- [x] Gate adaptado (resolução 1): grep com exclusão de design doc/plano/node_modules/dist; restam apenas contratos (`X-Event-Hub-*`, `.event-hub.yml`, `event-hub.db`, serviço compose, `~/.config/event-hub/`, paths históricos) e falsos positivos de classe CSS (`hub-event hub-event--`). Gate original segue RED só em npm/PyPI (Task 4).
- [x] Commitar com paths explícitos e self-review do diff — prova: `git diff --check` limpo; diff revisado item a item; commit com `git add README.md TODO.md docs front`.

## Rename Task 4 — SDKs npm e PyPI com espelhos (branch docs/nervature-rename)

- [x] Renomear pacote npm para `@ravileal/nervature` (descrição/keywords/URLs sem `event-hub`) e sincronizar `package-lock.json` — prova: `grep -n event-hub packages/npm/package.json` sem saída; `npm install --prefix packages/npm` exit 0 e lock com `@ravileal/nervature`.
- [x] Criar espelho npm `@ravileal/event-hub` (`private: false`, `deprecated`, dependência do pacote novo, `export *`) — prova: `npm pack --dry-run` em `packages/npm-legacy` exit 0, tarball `@ravileal/event-hub 0.0.0` com `index.js` + `package.json`.
- [x] Renomear pacote PyPI para `nervature` (descrição/keywords/URLs/package-data `nervature`) e o módulo importável `src/event_hub` → `src/nervature` — prova: wheel `nervature-0.0.0` contém `nervature/{__init__,client,signature}.py` + `nervature/py.typed`, nenhum `event_hub/`.
- [x] Criar espelho PyPI `full-event-hub` com `nervature_legacy/__init__.py` (`from nervature import *`) — prova: `python3 -m build --outdir /tmp/opencode/nervature-dist-legacy packages/python-legacy` exit 0; wheel contém `nervature_legacy/__init__.py`.
- [x] Atualizar READMEs publicados dos SDKs para os nomes novos — prova: install lines são `npm install @ravileal/nervature` e `pip install nervature`; só menções ao nome antigo são as notas de depreciação.
- [x] Provar os quatro artefatos (`npm pack --dry-run` ×2 e `python3 -m build` ×2) e a API idêntica dos espelhos — prova: quatro comandos exit 0; `node -e "import('./packages/npm-legacy/index.js')..."` → `true` com 7 símbolos idênticos; Python `nervature.__all__` == `dir(nervature_legacy)` (9 símbolos); `python3 -m unittest discover -s packages/python/tests` 6/6 OK.
- [x] Rodar `bash scripts/check-nervature-names.sh` — prova: exit 0, nenhuma linha `FALHA`.
- [x] Commitar com paths explícitos e self-review do diff — prova: `git diff --check` limpo; diff revisado item a item; commit com `git add` de paths explícitos; `git status` limpo após o commit.

## Rename Task 5 — workflows de release (branch docs/nervature-rename)

- [x] Trocar tags GHCR para `ghcr.io/ravileal/nervature` mantendo `event-hub` como alias de versão exata, floating e `latest` — prova: `release.yml:74,77` com os dois nomes; expansão medida para `1.2.3` (6 tags) e `1.2.3-beta.1` (2 tags); E2E em `release.yml:118` usa o nome canônico.
- [x] Publicar npm nos dois nomes — prova: URL de verificação `@ravileal%2fnervature`, tarball `nervature-$V.tgz` em `release.yml:208,246,252`; `packages/npm-legacy` publicado em `release.yml:223`; injeção e asserção de `version` + `dependencies.@ravileal/nervature` dentro do próprio step de publish (`release.yml:237-238`), medida em cópia do `package.json`; aviso `npm deprecate @ravileal/event-hub` registrado como comentário para o operador.
- [x] Publicar PyPI nos dois nomes — prova: URL `https://pypi.org/pypi/nervature/$V/json` em `release.yml:293`; `packages/python-legacy` versionado/buildado (`release.yml:308-314`), enviado como artifact e publicado pelo job `publish-pypi-legacy` (`release.yml:331-348`) — exatamente uma invocação de `pypa/gh-action-pypi-publish` por job; comentário exige pending publishers para `nervature` e `full-event-hub`.
- [x] Verificar aliases no CI — prova: `ci.yml:42-50` (mesma injeção + asserção do release, quebra se o shim ficar com `^0.0.0`; `npm pack --dry-run` medido localmente) e `ci.yml:66-69` (`python -m build` no wheel legado).
- [x] Validar YAML e nomes — prova: `python3 -c "import yaml; [yaml.safe_load(open(f)) for f in ['.github/workflows/release.yml','.github/workflows/ci.yml']]"` exit 0; checagem por job de `pypa/gh-action-pypi-publish` → `{'publish-pypi': 1, 'publish-pypi-legacy': 1}`; `grep -c nervature .github/workflows/release.yml` → 13.
- [x] Commitar com paths explícitos e self-review do diff — prova: `git diff --check` limpo; diff revisado item a item; `git add` somente dos paths alterados; nenhuma publicação executada.

## Rename Task 6 — deploy, stacks, imagem local, systemd e skill (branch docs/nervature-rename)

- [x] Dockerfile canônico: `nervature` binário, `/data/nervature.db`, ENTRYPOINT/CMD novos; `.dockerignore` mínimo para o build não enviar `target/` (8,1 GB) — prova: `docker image inspect` → `Entrypoint=["nervature"] Cmd=["--port","8095","--db","/data/nervature.db"]`.
- [x] `docker build -t nervature:local .` no worktree e alias `event-hub:local` mantido na imagem nova (ID antigo `9adb5e4fba41` guardado em `/tmp/opencode/task6-backups/image-id.txt`) — prova: BUILD_EXIT=0 em 105 s de compilação; as duas tags apontam para `0b99ff027f12`.
- [x] Templates do media-stack (`docker-compose.hub.yml`, `setup.sh`) com imagem/DB/comentários canônicos e HUB_DIR antigo como fallback — prova: `bash -n` OK; `docker compose config -q` válido com `-f docker-compose.yml -f docker-compose.hub.yml` (MEDIA_DIR/DOWNLOAD_DIR explícitos); ID do pipeline `event-hub` preservado como contrato.
- [x] Stacks deployados (`/opt/stacks/anime2/docker-compose.hub.yml`, `.env`; `/opt/stacks/plex/.env`) alinhados — prova: `docker compose config -q` exit 0 nos dois; anime2 compose byte-igual ao template commitado em `df3d30f` (`316f662c0888`), sem as flags alheias ainda não commitadas.
- [x] Instância systemd: estado novo com binário/DB/events/token/registry copiados, `nervature.service` ativo e `event-hub-host.service` como alias — prova: `is-active` = active nos dois nomes; listeners 8097/9301 em `nervature-bin`; hash do DB idêntico ao original; `/health` 200 e `/ephemeral/services` com `couple-finance-api`.
- [x] Skill `nervature-deploy-trigger` publicada e `event-hub-deploy-trigger` como stub — prova: catálogo de skills lista os dois com os nomes novos/alias.
- [x] DBs copiados (`event-hub.db*` → `nervature.db*`) nos dois hubs de container e containers recriados com `nervature:local` — prova: anime2 26.076 events/330 pipeline_runs; plex 31.675 events; ambos `healthy` com a imagem nova.
- [x] Passo descoberto: `/opt/stacks/plex/docker-compose.hub.yml` (fora da lista do brief) também tem `/data/event-hub.db` — ajustar só image/db, SEM copiar o template — prova: só duas linhas alteradas; `docker inspect hub` → `--db /data/nervature.db`; mesh/deploy flags ausentes como antes.
- [x] Prova final: `is-active` = active, `docker ps` com anime2-hub/hub/host healthy, `/health` 200 nos dois, `/ephemeral/services` com `couple-finance-api` — prova: comandos medidos no relatório `task-6-report.md`.
- [x] Commits com paths explícitos (worktree: Dockerfile/.dockerignore/TODO.md; media-stack: templates) e self-review dos diffs — prova: media-stack `df3d30f`; alterações alheias em `executor/scripts/` e nas flags `--executor-*-mb/cpus` ficaram fora do commit e intactas no working tree.
- [x] Avisar agentes dos projetos dependentes — 3 arquivos NERVATURE-RENAME.md criados e commitados (media-stack, anime-tracker, couple-finance); canal ai-memory indisponível nesta sessão.

## Rename Task 7 — fix wave dos minors do review final (branch docs/nervature-rename)

- [x] Minor 1: criar `packages/npm-legacy/index.d.ts` com `export * from '@ravileal/nervature'` e apontar `types`/`exports` do `packages/npm-legacy/package.json` para ele; prova: `npm pack --dry-run` exit 0 com `index.d.ts`, `index.js`, `package.json` (3 arquivos); consumidor TS `Node16` com `tsc --noEmit` exit 0 resolvendo `EventHubClient` pelo alias.
- [x] Minor 2: copiar `/app/target/release/event-hub` para `/usr/local/bin/event-hub` no Dockerfile; prova: `docker build -t nervature:local .` exit 0 (101 s, layer `#18` copiado), `docker run --rm --entrypoint sh nervature:local -c 'test -x /usr/local/bin/event-hub'` exit 0 e `docker run --rm --entrypoint event-hub nervature:local --version` → `nervature 1.1.0`, exit 0; alias `event-hub:local` retagueado para o mesmo ID.
- [x] Minor 3: pinar `nervature==$V` no alias PyPI em `release.yml` (injeção + asserção no mesmo step, padrão do npm-legacy) e fixar a dependência base em `pyproject.toml`; prova: `yaml.safe_load` em todos os workflows OK; step extraído do YAML e executado com V=9.9.9 em cópia temporária → `version = "9.9.9"` e `dependencies = ["nervature==9.9.9"]`, exit 0.
- [x] Minor 4: trocar só a string do log de startup em `src/main.rs` para `nervature`; manter o fallback de mesh `event-hub` (ruling do controller: identidade) — prova: `grep -n` mostra `:219` com `event-hub` intacto e `:670` com `nervature ouvindo`.
- [x] Rodar checks: `cargo test --lib` exit 0 (125 passed, 0 failed), `bash scripts/check-nervature-names.sh` exit 0 sem FALHA, `npm pack --dry-run` em `packages/npm-legacy` com o `.d.ts`, parse YAML OK. `cargo test` integral tem FAIL pré-existente `E0063 limits` em fixtures — fora de escopo.
- [x] Commitar com paths explícitos (`fix: close final review minors`) e anexar comandos/saídas ao `.superpowers/sdd/2026-12-08-nervature-rename/task-7-report.md` (arquivo fora do git, apenas em disco).
