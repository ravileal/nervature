# Nervature Rename Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Renomear `event-hub` para `nervature` em todas as camadas (crate, binário, repositório, SDKs, imagem, deploy e docs) sem mudar comportamento nem quebrar consumidores.

**Architecture:** A migração é uma troca de identidade em sete camadas, com aliases temporários na última: (1) crate + binário com wrapper `event-hub`; (2) repositório, README, docs e front; (3) SDKs npm/PyPI com pacotes-espelho; (4) workflows de release publicando nos dois nomes; (5) imagem, stacks, systemd e skill; (6) aviso cross-project aos agentes dos repos dependentes; (7) verificação E2E e merge. Cada camada é independentemente testável e committed.

**Tech Stack:** Rust/Cargo, npm, PyPI, GitHub Actions, Docker/GHCR, systemd user, OpenCode skills, bash.

**Spec:** `docs/superpowers/specs/2026-12-08-nervature-rename-design.md`

## Global Constraints

- Tagline exata: `O sistema nervoso da sua infraestrutura.`
- Nomes canônicos: repositório `ravileal/nervature`, crate `nervature`, lib `nervature`, binário `nervature`, npm `@ravileal/nervature`, PyPI `nervature`, imagem `ghcr.io/ravileal/nervature`, imagem local `nervature:local`.
- Não mudar endpoints, contrato de config, formato de revisão assinada nem histórico de runs.
- Manter aliases `event-hub` por pelo menos uma release, com aviso em log/stderr.
- Commits com paths explícitos (`git add <paths>`), nunca `git add -A`.
- Não fazer merge/push sem verificação verde e autorização explícita.

## Review Focus

- Binário `event-hub` ainda no PATH ou no systemd → Task 2 testa que o wrapper imprime aviso e executa o binário novo.
- Imagem `event-hub:local` nos stacks → Task 6 testa `docker compose config` com `nervature:local` e alias `docker tag`.
- Consumidores dos SDKs antigos → Task 4 testa que os pacotes-espelho exportam a mesma API.
- Workflows publicando só no nome antigo → Task 5 testa que os dois nomes aparecem nos manifestos de release.
- Bundle do front com `<title>Event Hub</title>` → Task 3 testa que o HTML inline gerado contém `Nervature`.

---

### Task 1: Teste de inventário (falha antes)

**Files:**
- Create: `scripts/check-nervature-names.sh`
- Test: `scripts/check-nervature-names.sh`

**Interfaces:**
- Consumes: nada.
- Produces: script usado pela Task 7 como gate final.

- [ ] **Step 1: Escrever o script de verificação**

```bash
#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
fail=0
check() {
  local file="$1" pattern="$2"
  if grep -qiE "$pattern" "$root/$file" 2>/dev/null; then
    echo "FALHA: $file ainda contém $pattern"
    fail=1
  fi
}
check Cargo.toml '^name = "event-hub"$'
check Cargo.toml '^name = "event_hub"$'
check packages/npm/package.json '"name": "@ravileal/event-hub"'
check packages/python/pyproject.toml '^name = "full-event-hub"$'
check front/index.html '<title>Event Hub'
check README.md '^# event-hub$'
exit "$fail"
```

- [ ] **Step 2: Rodar e verificar que falha**

Run: `bash scripts/check-nervature-names.sh`
Expected: saída com pelo menos 6 linhas `FALHA:` e `exit 1`.

- [ ] **Step 3: Commitar o teste**

```bash
git add scripts/check-nervature-names.sh
git commit -m "test: add nervature naming gate"
```

### Task 2: Crate e binário

**Files:**
- Modify: `Cargo.toml:2,7,11`
- Create: `src/bin/event-hub.rs`
- Modify: todos os `tests/*.rs` e `src/*.rs` que usam `event_hub::` (via substituição literal)
- Test: `cargo build --release`, `cargo test`

**Interfaces:**
- Consumes: Task 1 (gate).
- Produces: binários `target/release/nervature` e `target/release/event-hub`; biblioteca `nervature`.

- [ ] **Step 1: Renomear pacote no Cargo.toml**

`name = "nervature"` em `[package]`, `name = "nervature"` em `[lib]`, `name = "nervature"` em `[[bin]]`.

- [ ] **Step 2: Substituir `event_hub::` por `nervature::` em `src/` e `tests/`**

Run: `grep -rl 'event_hub::' src tests | xargs sed -i 's/event_hub::/nervature::/g'`
Expected: `grep -rn 'event_hub::' src tests` sem saída.

- [ ] **Step 3: Criar o wrapper de compatibilidade**

`src/bin/event-hub.rs` deve: imprimir `aviso: 'event-hub' foi renomeado para 'nervature'; use o novo comando` na stderr; coletar `std::env::args().skip(1)`; executar `nervature` com `std::process::Command`; propagar `status.code().unwrap_or(1)`.

- [ ] **Step 4: Declarar o segundo binário no Cargo.toml**

Adicionar `[[bin]] name = "event-hub" path = "src/bin/event-hub.rs"`.

- [ ] **Step 5: Rodar testes e build**

Run: `cargo test && cargo build --release`
Expected: todos os testes verdes; `target/release/nervature` e `target/release/event-hub` existem.

- [ ] **Step 6: Provar o wrapper**

Run: `./target/release/event-hub --version`
Expected: aviso na stderr e versão `nervature 1.1.0` na stdout.

- [ ] **Step 7: Commitar**

```bash
git add Cargo.toml src tests
git commit -m "refactor: rename crate and binary to nervature"
```

### Task 3: Repositório, README, docs e front

**Files:**
- Modify: `README.md`, `front/index.html`, `front/package.json`, `front/src/**`, `docs/**`
- Create: nenhum
- Test: `bash scripts/check-nervature-names.sh`, `cd front && npm run build`

**Interfaces:**
- Consumes: Task 2.
- Produces: repo `ravileal/nervature`, front bundle com título novo.

- [ ] **Step 1: Renomear o repositório no GitHub**

Run: `gh repo rename nervature --yes && git remote set-url origin https://github.com/ravileal/nervature.git`
Expected: `gh repo view --json name` retorna `nervature`.

- [ ] **Step 2: Atualizar README e badges**

`# Nervature`, tagline exata na linha 2, badges apontando para `@ravileal/nervature`, `nervature`, `ravileal/nervature`.

- [ ] **Step 3: Atualizar front**

`front/index.html` com `<title>Nervature — live graph</title>`; `front/package.json` com `"name": "nervature-front"` e descrição do painel de controle; textos visíveis em `front/src/` que digam “Event Hub”.

- [ ] **Step 4: Atualizar docs**

Substituir `event-hub` por `nervature` em `docs/*.md` e `docs/superpowers/**`, exceto no design doc e no plano (que registram a origem histórica).

- [ ] **Step 5: Rebuild do bundle**

Run: `cd front && npm run build`
Expected: `front/dist/dashboard.html` existe e contém `Nervature`.

- [ ] **Step 6: Rodar o gate de nomes**

Run: `bash scripts/check-nervature-names.sh`
Expected: `exit 0`.

- [ ] **Step 7: Commitar**

```bash
git add README.md front docs
git commit -m "docs: rebrand project as Nervature"
```

### Task 4: SDKs npm e PyPI com espelhos

**Files:**
- Modify: `packages/npm/package.json`, `packages/python/pyproject.toml`
- Create: `packages/npm-legacy/package.json`, `packages/npm-legacy/index.js`, `packages/python-legacy/pyproject.toml`, `packages/python-legacy/nervature_legacy/__init__.py`
- Test: `npm pack --dry-run`, `python3 -m build`

**Interfaces:**
- Consumes: Task 3.
- Produces: pacotes novos e pacotes-espelho com a mesma API pública.

- [ ] **Step 1: Renomear pacote npm**

`packages/npm/package.json`: `"name": "@ravileal/nervature"`, descrição e keywords sem `event-hub`, URLs para `ravileal/nervature`.

- [ ] **Step 2: Criar espelho npm**

`packages/npm-legacy/package.json` com `"name": "@ravileal/event-hub"`, `"private": false`, `"deprecated": "use @ravileal/nervature"`, dependência `@ravileal/nervature`. `index.js`: `export * from '@ravileal/nervature';`

- [ ] **Step 3: Renomear pacote Python**

`packages/python/pyproject.toml`: `name = "nervature"`, descrição nova, keywords, URLs e módulo `nervature = ["py.typed"]`.

- [ ] **Step 4: Criar espelho PyPI**

`packages/python-legacy/pyproject.toml` com `name = "full-event-hub"`, descrição `Deprecated: use nervature`, dependência `nervature`. `nervature_legacy/__init__.py`: `from nervature import *`.

- [ ] **Step 5: Provar empacotamento**

Run: `npm pack --dry-run --prefix packages/npm && npm pack --dry-run --prefix packages/npm-legacy && python3 -m build --outdir /tmp/opencode/nervature-dist packages/python && python3 -m build --outdir /tmp/opencode/nervature-dist-legacy packages/python-legacy`
Expected: quatro artefatos gerados sem erro.

- [ ] **Step 6: Provar API do espelho**

Run: `node -e "import('./packages/npm-legacy/index.js').then(m => console.log(Object.keys(m).length > 0))"`
Expected: `true`.

- [ ] **Step 7: Commitar**

```bash
git add packages/npm packages/npm-legacy packages/python packages/python-legacy
git commit -m "feat(sdk): publish nervature packages with legacy shims"
```

### Task 5: Workflows de release

**Files:**
- Modify: `.github/workflows/release.yml`, `.github/workflows/ci.yml`
- Test: parse YAML + grep dos nomes
- Test: `python3 -c "import yaml; [yaml.safe_load(open(f)) for f in ['.github/workflows/release.yml','.github/workflows/ci.yml']]"`

**Interfaces:**
- Consumes: Tasks 3 e 4.
- Produces: publicação nos nomes novos e antigos.

- [ ] **Step 1: Trocar tags GHCR**

Em `release.yml`, trocar `ghcr.io/ravileal/event-hub` por `ghcr.io/ravileal/nervature` nas linhas 72, 75 e 116, mantendo a tag antiga como alias adicional.

- [ ] **Step 2: Publicar npm nos dois nomes**

Trocar a URL de verificação `@ravileal%2fevent-hub` por `@ravileal%2fnervature`, o tarball `event-hub-$V.tgz` por `nervature-$V.tgz` e adicionar publicação de `packages/npm-legacy`.

- [ ] **Step 3: Publicar PyPI nos dois nomes**

Trocar `https://pypi.org/pypi/full-event-hub/$V/json` por `nervature` e adicionar publicação de `packages/python-legacy`.

- [ ] **Step 4: Validar YAML e nomes**

Run: `python3 -c "import yaml; yaml.safe_load(open('.github/workflows/release.yml'))" && grep -c 'nervature' .github/workflows/release.yml`
Expected: parse ok e contagem >= 6.

- [ ] **Step 5: Commitar**

```bash
git add .github/workflows
git commit -m "ci: release nervature with legacy aliases"
```

### Task 6: Deploy, stacks, imagem e skill

**Files:**
- Modify: `~/projects/media-stack/docker-compose.hub.yml`, `~/projects/media-stack/setup.sh`, `/opt/stacks/anime2/docker-compose.hub.yml`, `/opt/stacks/plex/.env`, `~/.config/opencode/skills/event-hub-deploy-trigger/SKILL.md`
- Create: `/home/ravi/.local/state/nervature/run.sh`, `~/.config/systemd/user/nervature.service`
- Test: `docker compose config`, `systemctl --user is-active`, `curl /health`

**Interfaces:**
- Consumes: Task 2 (binário) e Task 5 (imagem).
- Produces: hubs rodando como `nervature` com aliases antigos.

- [ ] **Step 1: Atualizar templates do media-stack**

`docker-compose.hub.yml`: `image: ${HUB_IMAGE:-nervature:local}`, `/data/nervature.db`, comentário com novo nome. `setup.sh`: referências a `event-hub` viram `nervature` (manter `HUB_DIR` antigo como fallback).

- [ ] **Step 2: Atualizar stacks deployados**

`/opt/stacks/anime2/docker-compose.hub.yml` com o mesmo conteúdo do template; `/opt/stacks/plex/.env` com `HUB_IMAGE=nervature:local` e comentário com o valor antigo.

- [ ] **Step 3: Criar alias da imagem local**

Run: `docker tag event-hub:local nervature:local && docker images --format '{{.Repository}}:{{.Tag}}' | grep nervature`
Expected: `nervature:local` presente.

- [ ] **Step 4: Migrar instância systemd**

Criar `/home/ravi/.local/state/nervature/` com `run.sh` apontando para `nervature-bin` e `nervature.service`. Manter `event-hub-host.service` como alias que ExecStart o mesmo `run.sh`. Copiar `event-hub.db`, `events.json`, token e registry para o novo diretório.

- [ ] **Step 5: Publicar skill novo com stub antigo**

Copiar a skill para `~/.config/opencode/skills/nervature-deploy-trigger/`, trocar `event-hub` por `nervature` no `name` e `description`; deixar `event-hub-deploy-trigger/SKILL.md` como stub de 3 linhas apontando para a nova.

- [ ] **Step 6: Reiniciar e provar**

Run: `systemctl --user daemon-reload && systemctl --user restart nervature.service && docker compose -p anime2 -f docker-compose.yml -f docker-compose.hub.yml up -d --no-deps --force-recreate hub && docker compose -p plex -f docker-compose.yml -f docker-compose.hub.yml up -d --no-deps --force-recreate hub`
Expected: `systemctl --user is-active nervature.service` = `active`; `docker ps | grep -E 'hub'` mostra os três healthy.

- [ ] **Step 7: Provar endpoints e namespace**

Run: `curl -fsS http://127.0.0.1:8097/health && curl -fsS http://127.0.0.1:9301/health`
Expected: `{"ok":true,...}` nos dois; `GET /ephemeral/services` ainda lista `couple-finance-api`.

- [ ] **Step 8: Commitar templates**

```bash
cd ~/projects/media-stack && git add docker-compose.hub.yml setup.sh
git commit -m "chore: point hub templates at nervature image"
```

### Task 6b: Avisar os agentes dos projetos dependentes

**Files:**
- Modify: `TODO.md` (registro das mensagens enviadas)
- Create: nenhum arquivo de código; saída via `memory_message_send`
- Test: `memory_message_list` com `box="outbox"`

**Interfaces:**
- Consumes: Tasks 3 e 6 (nome novo já público e deploy migrado).
- Produces: mensagens na caixa de entrada dos projetos `ravileal-media-server-stack`, `ravileal-anime-tracker` e `ravileal-couple-finance` (workspace `default`).

- [ ] **Step 1: Enviar para `default/ravileal-media-server-stack`**

Chamar `memory_message_send` com `from_workspace: "default"`, `from_project: "ravileal-event-hub"`, `to_workspace: "default"`, `to_project: "ravileal-media-server-stack"` e corpo self-contained:

```text
O projeto event-hub foi renomeado para Nervature (repo ravileal/nervature, tagline "O sistema nervoso da sua infraestrutura"). Atualize referências em docker-compose.hub.yml, setup.sh, documentação e skills: HUB_IMAGE agora é nervature:local (alias event-hub:local mantido), serviço systemd nervature.service (event-hub-host.service é alias), imagem publicada ghcr.io/ravileal/nervature. Os namespaces e contratos de config não mudaram; o arquivo .event-hub.yml continua válido. Confirme que os pipelines de deploy e o trigger de pipeline ainda funcionam com o nome novo.
```

- [ ] **Step 2: Enviar para `default/ravileal-anime-tracker`**

Mesmo remetente, corpo:

```text
O hub que consome os eventos do anime-tracker agora se chama Nervature (repo ravileal/nervature). O mapeamento GitHub do repo continua ravileal/anime-tracker -> namespace anime-tracker e o arquivo .event-hub.json não muda. Atualize menções a event-hub em docs/skills para nervature; os endpoints /events, /ingest e /config/sync/github seguem idênticos.
```

- [ ] **Step 3: Enviar para `default/ravileal-couple-finance`**

Mesmo remetente, corpo:

```text
O hub que aplica a config do couple-finance agora se chama Nervature (repo ravileal/nervature). O namespace couple-finance, o .event-hub.yml, o cron dos dias 1-6 e o serviço efêmero couple-finance-api não mudaram. Atualize menções a event-hub em docs/skills para nervature; o gate efêmero e os endpoints /config/* seguem idênticos.
```

- [ ] **Step 4: Provar envio**

Run: `memory_message_list` com `box="outbox"` e `workspace="default"`, `project="ravileal-event-hub"`.
Expected: três mensagens pendentes, uma para cada destinatário acima.

- [ ] **Step 5: Registrar no TODO**

Append: `- [x] Avisar agentes dos projetos dependentes — 3 mensagens enviadas (media-server-stack, anime-tracker, couple-finance) via memory_message_send; prova: outbox com 3 itens.`Commitar `TODO.md`.

### Task 7: Verificação final e merge

**Files:**
- Modify: `TODO.md`
- Test: gate de nomes + suíte completa + reviewer

**Interfaces:**
- Consumes: Tasks 1–6.
- Produces: `main` com a migração completa.

- [ ] **Step 1: Gate de nomes**

Run: `bash scripts/check-nervature-names.sh`
Expected: `exit 0`.

- [ ] **Step 2: Suíte completa**

Run: `cargo test && cargo build --release && cd front && npm test && npm run typecheck`
Expected: verde (exceto a falha ambiental pré-existente `run_api::run_returns_stdout_and_exit_code_of_the_command`, se ainda presente).

- [ ] **Step 3: Reviewer separado**

Despachar reviewer read-only com spec + `git diff`, pedindo veredito por item do Review Focus, citando `arquivo:linha`.

- [ ] **Step 4: Corrigir e re-review**

Executar a lista do reviewer, reenviar para re-review até veredito PASS.

- [ ] **Step 5: Atualizar TODO e merge/push**

Marcar itens com a prova measured; fazer merge em `main` e push somente após autorização explícita do operador.

## Notas de execução

- A worktree é `~/projects/.worktrees/event-hub-rename`, branch `docs/nervature-rename`, criada a partir de `main`.
- O design doc e este plano já estão commitados nela; a implementação continua na mesma branch.
- Mudanças em `/opt/stacks`, `~/.config` e `~/.local/state` não são versionadas; são registradas no TODO com comando e resultado medido.
