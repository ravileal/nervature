# 54 — Reconcile de `environments` em pipelines

Leia `~/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-env-reconcile` (branch `fix/pipeline-environments-reconcile`, base `main` `ea70bf2`).
Não tocar no repo principal `/home/ravi/projects/nervature`.

## Problema (causa raiz)

No release 1.17.0 o `/config/reload` não reaplicou `environments` de um pipeline cujas stages
não mudaram. `provision::divergiu_pipeline` compara `name`, `description`, `stages` (normalizadas),
`executor_source`, `queue`, `default_environment` e `enabled`, mas **não** compara `environments`.
Como o upsert só roda quando `divergiu_pipeline` é verdadeiro, uma alteração apenas em
`environments` no JSON de eventos é silenciosamente ignorada e o banco fica com o valor velho.

`db::pipelines::upsert_pipeline` já persiste a coluna `environments` (`serde_json` do mapa), mas o
modelo `db::pipelines::Pipeline`, o `PIPELINE_SELECT`/`PipelineRow` e `pipeline_from` não carregam
essa coluna.

## Contrato

1. `db::pipelines::Pipeline` ganha o campo
   `pub environments: std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>`.
2. `PIPELINE_SELECT` seleciona também `environments`; `PipelineRow` inclui a coluna; `pipeline_from`
   desserializa o JSON (string vazia/NULL/inválido → mapa vazio, mesmo fallback tolerante de
   `environments_for_pipeline`). Ordem das colunas do tuple deve casar com o SELECT.
3. `divergiu_pipeline` compara `atual.environments != cfg.environments` (comparação exata do mapa,
   igual ao que o upsert grava). Nenhum outro campo muda de semântica (não alterar `normalize_stages`
   nem validações).
4. `provision::aplicar` passa a reportar `pipelines_updated += 1` e regravar a linha quando só
   `environments` diverge; segunda passada idêntica não escreve (`!mudou()`, `pipelines_updated == 0`);
   `dry_run=true` reporta a divergência sem alterar o banco. Nada de logar valores de env (podem ser
   segredo); logs existentes de "updated (divergia of file)" bastam.
5. Não expor `environments` em novas respostas da API nem alterar `environments_for_pipeline`
   (continua existindo e retornando o mesmo mapa).

## TDD obrigatório (vermelho antes, verde depois)

Editar `tests/pipelines_config.rs` PRIMEIRO e rodar antes do fix para capturar o vermelho real.

Cobrir ao menos:
- **Antes:** config inicial com pipeline declarando `environments` (ex.: `anime-tracker` com
  `{"release":{"FOO":"1"}}`) é criada; `environments_for_pipeline` e `list_pipelines` retornam o valor.
- **Mudança só de env:** alterar apenas um valor de `environments` no config (stages/name idênticos);
  `aplicar` real retorna `pipelines_created == 0`, `pipelines_updated == 1`, `mudou() == true`;
  positivo: banco/modelo têm o valor novo e o mapa novo; negativo: o valor velho não está mais no
  banco (checar via `environments_for_pipeline` e/ou `Pipeline.environments`).
- **Dry-run / Durante:** com o config divergente, `aplicar(&pool, &cfg, true, false)` retorna
  `pipelines_updated == 1` e `mudou() == true`, mas o banco continua com o valor velho (positivo+negativo).
- **Depois idempotente:** terceira passada com o mesmo config retorna `!mudou()` e
  `pipelines_updated == 0`.
- Cobertura adicional barata: adicionar uma chave de environment nova (sem mexer nas existentes)
  também conta update; pipeline desabilitado redesenhado com `environments` diferente é reabilitado
  com o mapa novo (`pipelines_updated == 1`).

## Critérios de aceite

- [x] RED registrado: rodar `PATH=/home/ravi/.cargo/bin:$PATH cargo test --test pipelines_config`
  antes do fix e anexar em `## Resultado` a falha real (ex.: esperado `pipelines_updated == 1`, obtido 0)
  — o teste novo precisa falhar por causa da ausência da comparação, não por erro de compilação.
- [x] GREEN: após a implementação mínima, `PATH=/home/ravi/.cargo/bin:$PATH cargo test --test pipelines_config`
  passa com contagem real (passed/failed/ignored).
- [x] Regressão: `PATH=/home/ravi/.cargo/bin:$PATH cargo test --test pipelines_db --test pipeline_worker`
  (e `--test pipelines_trigger` se aplicável) sem falha nova; registrar contagens reais.
- [x] `git diff --check` EXIT=0; `git status --short` no worktree mostra apenas os owner paths.
- [x] Commit local na branch do worktree com caminhos explícitos, mensagem conventional
  (`fix(provision): reconcile pipeline environments on config reload`), **sem push/merge/deploy**.
- [x] Atualizar `TODO.md` (seção desta frente) com status e provas reais e `## Resultado` neste spec.

## Owner paths (permitidos no worktree)

- `src/db/pipelines.rs`
- `src/provision.rs`
- `tests/pipelines_config.rs`
- `spec/54-pipeline-environments-reconcile.md`
- `TODO.md`

## Ban-list

- Não fazer push, merge ou deploy; não tocar em `/opt/stacks`, containers, imagens ou no hub.
- Não tocar em `/home/ravi/projects/nervature` (repo principal) nem em outros worktrees.
- Não rodar `git add -A`; não reescrever histórico; não commitar segredos/logs.
- Não alterar `events.json`, nem `media-stack`, nem a API pública.

## Prova e relatório

Anexar em `## Resultado`: comandos e contagens reais (RED, GREEN e regressão), hash do commit,
arquivos alterados e qualquer pendência.

## Resultado

- RED medido antes de qualquer alteração de código (5 testes novos em `tests/pipelines_config.rs`, total 18 com os 13 pré-existentes, compilando e falhando por comportamento): `PATH=/home/ravi/.cargo/bin:$PATH cargo test --test pipelines_config` → `test result: FAILED. 15 passed; 3 failed; 0 ignored; 0 measured` (log `/tmp/opencode/env-rec-red.log`). Falhas: `mudanca_so_de_environment_vira_update_e_reconcilia`, `dry_run_reporta_mudanca_de_environment_sem_gravar` e `nova_chave_de_environment_tambem_conta_update`, todas com `assertion left == right failed: ... left: 0 right: 1` para `pipelines_updated` (ex.: `env-only change must update once`), confirmando a ausência da comparação de `environments` e não erro de compilação. Depois do fix, o teste inicial ganhou as asserções de `Pipeline.environments`/`list_pipelines` e o 6º teste (fallback) entrou, total 19.
- GREEN medido após a implementação mínima (`Pipeline.environments`, `PIPELINE_SELECT`/`PipelineRow`/`pipeline_from` com fallback tolerante, `divergiu_pipeline` comparando o mapa): `PATH=/home/ravi/.cargo/bin:$PATH cargo test --test pipelines_config` → `test result: ok. 19 passed; 0 failed; 0 ignored; 0 measured` (log `/tmp/opencode/env-rec-green.log`). Cobertura: 6 testes novos — inicial persistido/listado no modelo e na helper; mudança só de env (`created=0`, `updated=1`, `mudou=true`) com positivo do mapa novo no banco/modelo e negativo do mapa/valor velho; dry-run (`updated=1`, `mudou=true`, banco/modelo continuam no valor velho e sem o novo); terceira passada idempotente (`!mudou`, `updated=0`); chave de environment nova conta update; pipeline desabilitado redeclarado com env diferente reabilita (`updated=1`, `enabled=1`, mapa novo); fallback para JSON vazio/inválido retorna mapa vazio em `Pipeline.environments` e `environments_for_pipeline`.
- Regressão medida: `PATH=/home/ravi/.cargo/bin:$PATH cargo test --test pipelines_db --test pipeline_worker --test pipelines_trigger` → `42 passed; 0 failed; 0 ignored` (pipeline_worker 20, pipelines_db 14, pipelines_trigger 8), EXIT=0 (log `/tmp/opencode/env-rec-regression-2.log`). Ressalva honesta: a primeira execução da mesma regressão teve 1 falha intermitente em `pipeline_worker::shutdown_drains_the_in_flight_run` (`DURING: one detached run handle is tracked`, left 0 right 1); o teste passou isolado (`1 passed; 0 failed; 19 filtered out`, log `/tmp/opencode/env-rec-worker-isolated.log`) e passou na repetição completa junto dos outros alvos; nenhum código do worker foi tocado pelo diff.
- Gates: `git diff --check` EXIT=0; `git status --short` só mostra os owner paths; `rustfmt --edition 2021 --check` nos 3 arquivos Rust tocados não aponta diff nas linhas novas (os 12 hunks apontados em `src/db/pipelines.rs` são pré-existentes no arquivo). Nenhum log expõe valores de environment (log existente `updated (divergia of file)` preservado); `environments_for_pipeline` e a API pública não foram alterados.
- Arquivos alterados: `src/db/pipelines.rs` (campo `environments`, `PipelineRow`/`PIPELINE_SELECT`/`pipeline_from`), `src/provision.rs` (`divergiu_pipeline` compara `environments`), `tests/pipelines_config.rs` (6 testes novos), `spec/54-pipeline-environments-reconcile.md`, `TODO.md`.
- Reviewer separado (read-only, sessão própria): PASS nos itens 1–5 do contrato e nos critérios de aceite, sem achado obrigatório; 2 opcionais de documentação/processo endereçados (RED com 18 testes e 6º teste posterior explicitado acima; registro de docs em commit próprio).
- Commit de código: `eb932cf` (`fix(provision): reconcile pipeline environments on config reload`, 5 files, +417/-3). Sem push/merge/deploy; sem pendência funcional aberta.

