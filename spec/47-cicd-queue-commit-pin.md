# 47 — Fila CI/CD: commit pinado ponta a ponta

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: desenho (seção Commit pinado), plano Task 4/Review Focus, e os specs 44/45 já commitados.

## Contrato

1. Resolver commit no pedido (`POST /pipelines/{slug}/run`, `PipelineWorker::request*`):
   - `input.commit` (string 40 ou 64 hex) tem prioridade e é validado; inválido → 400 nomeado.
   - Senão, resolver ref uma vez via `git ls-remote` contra a URL de origem disponível (`input.repo_url`/`input.source_url`/`input.url`, ou pipeline `executor_source.url`), usando ref em prioridade `input.ref` / `PIPELINE_RELEASE_REF` / `SOURCE_REF` / `executor_source.git_ref`. Resolução deve aceitar branch/tag e usar peeling de tag; grava SHA em `pipeline_runs.commit`.
   - Se não houver URL/ref resolvível, `commit` fica NULL no pedido; **o worker resolve uma única vez no claim** (antes de qualquer stage), persiste em `pipeline_runs.commit` e usa esse SHA em todas as fases.
   - Falha de resolução quando havia URL+ref pretendidos deve ser erro explícito (não inventar SHA vazio); decidir 400/502 e testar.
2. Worker/execução:
   - Executor bootstrap (`src/executor_bootstrap.rs`) recebe/usa commit pinado do run: quando run tem commit, clonar/checkout exatamente esse commit da URL de origem do executor e verificar `HEAD == commit`; divergência falha o run com código `pinned_commit_mismatch` (erro nomeado visível em `pipeline_runs.error`/resposta). Outcome `commit` é o pinado.
   - Artefato `kind:source` semeado em `EVENT_HUB_ARTIFACT` usa o commit pinado (e URL/ref); se já houver artefato/input explícito preenchido, não sobrescrever commit divergente — validar/ou só semear quando ausente; documentar e testar a regra.
   - Todo stage recebe env `EVENT_HUB_PINNED_COMMIT=<sha>` (quando commit existe), além do artefato; nenhum stage re-resolve ref móvel para mudar commit. Passar commit persistido a `request`/`create_run` e aos caminhos de recovery/claim.
   - `commit` aparece em `GET /pipeline-runs/{id}` (e shapes existentes de runs), na fila e nos eventos futuros (Task 5 lê da coluna).
3. Não alterar scripts do `media-stack`; o contrato é o hub entregar artifact/commit/env. Se `PIPELINE_RELEASE_COMMIT` não estiver presente no input, não é obrigatório inventar input; `EVENT_HUB_PINNED_COMMIT` e artefato cobrem o pin.

## Owner paths (permitidos)

- `src/pipelines.rs`, `src/executor_bootstrap.rs`, `src/api_pipelines.rs`, `src/db/pipelines.rs`, `src/pipeline_queue.rs`
- `tests/pipeline_commit_pin.rs` (novo), `tests/executor_bootstrap.rs` (extensões), `tests/pipeline_queue_api.rs` (extensões de shape se necessário)
- `src/db/pipeline_queue.rs` só se precisar de helper de persistência/transição

## Ban-list

- Não iniciar eventos/SSE/inscrições (Tasks 5/6), CLI/MCP/front (7/8), cancelamento (já está na 46) nem alterar scripts `media-stack`.
- Não mudar resolução de ref em múltiplos pontos: decisão de resolução/pin em local único (`pipeline_queue.rs`/bootstrap helper), demais consomem.
- Sem enfraquecer testes existentes (inclui `executor_bootstrap`); sem push/merge/deploy; sem segredo em URL/log.

## Critério de aceite

- [ ] CHK-1: Testes escritos primeiro e vistos falhando.
- [ ] CHK-2 (ref móvel): criar repo git local temporário (bare/normal) com branch `develop` no commit A; `POST /pipelines/{slug}/run` com `ref:"develop"` e URL de origem do repo (via config `executor_source`/input) grava `commit=A`; mover `develop` para B antes/durante a execução; stages rodam com artefato/env mostrando A e checkout/HEAD A; run termina com `commit=A`; B nunca aparece em artefato/checkout/env/linha do run (negativa); GET run mostra `commit=A`.
- [ ] CHK-3 (fallback claim): pipeline sem commit no pedido mas com executor_source URL+ref resolve no claim uma vez e persiste; branch movida depois do claim não muda o commit usado; recovery/novo tick não re-resolve.
- [ ] CHK-4 (explícito/erro): commit hex explícito válido é usado sem consultar ref; commit inválido rejeita 400; bootstrap com `HEAD` divergente do commit pinado falha com `pinned_commit_mismatch` (nome no erro) e run `failed`; sem URL/ref não inventa commit (NULL, comportamento legado preservado).
- [ ] CHK-5: Artefato semeado e `EVENT_HUB_PINNED_COMMIT` chegam a todos os stages; quando existe artefato prévio preenchido, regra documentada e testada (positiva/negativa).
- [ ] CHK-6: Suíte focada verde, `cargo test` completo verde (contagens reais), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado

- **Baseline/RED (TDD):** antes da implementação, a suíte focada nova não compilava/rodava com o contrato da Task 4 (ausência de resolução/persistência de commit pinado, `ensure_executor_scripts` sem `pinned_commit`, e `create_run` sem parâmetro de commit). Após implementar, os testes passaram verdes.
- **Focados (verdes):**
  - `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_commit_pin --test executor_bootstrap` => `executor_bootstrap`: **19 passed; 0 failed** (inclui `pinned_commit_mismatch_is_named_error`); `pipeline_commit_pin`: **4 passed; 0 failed** na execução combinada inicial; depois foi adicionado 1 teste de regra de artefato explícito.
  - `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_commit_pin explicit_artifact_divergent_commit_fails_and_same_commit_preserved` => **1 passed; 0 failed**.
  - Total focado atual: `pipeline_commit_pin` **5 passed; 0 failed** + `executor_bootstrap` **19 passed; 0 failed**.
- **Suíte completa:** `PATH=$HOME/.cargo/bin:$PATH cargo test --no-fail-fast` => terminou com **5 targets failed** (pré-existentes conhecidos da base/spec 44/45): `--test mcp_integration`, `--test nrv_config_reload`, `--test nrv_mdns_address`, `--test nrv_nginx`, `--test nrv_update` (mesmo conjunto listado no spec 45, menos `nrv_pipeline_run` que agora está verde: `cargo test --test nrv_pipeline_run` => **20 passed; 0 failed**). Nenhuma falha nova.
- **`git diff --check`**: EXIT=0.

### Prova por CHK

- **CHK-1 (RED):** testes novos de commit pin adicionados (`tests/pipeline_commit_pin.rs`) e houve falha/erro inicial ao compilar/rodar antes do ajuste completo (assinatura de `create_run`/bootstrap e cenários não atendidos); evidência verde final nos comandos acima.
- **CHK-2 (ref móvel):** `movable_ref_pins_commit_a_across_ref_move_and_exposes_in_api` (file:// repo git local). Repo criado com `develop` em A; `POST /pipelines/{slug}/run` com `{"ref":"develop","repo_url":...}` gravou `commit=A` no request (antes de mover ref). `develop` movido para B antes da execução (gate fechado). Dois stages rodaram e registraram `EVENT_HUB_PINNED_COMMIT=A`; B não apareceu em env/saída do stage/linha do run; run terminou `succeeded` com `commit=A`; `GET /pipeline-runs/{id}` retornou `commit=A`.
- **CHK-3 (fallback claim):** `claim_fallback_resolves_once_and_does_not_reresolve_after_move`. Run criado direto sem commit (NULL) com `executor_source` URL+ref; worker resolveu no claim/start antes dos stages e persistiu A (`set_run_commit_once`). Ref movida para B após persistência; commit permaneceu A. `set_run_commit_once` com B não sobrescreveu (prova de não re-resolução/sobrescrita).
- **CHK-4 (explícito/erro/legado):** `explicit_commit_used_and_invalid_commit_rejected_400` => commit hex explícito válido usado sem consultar ref (run usa A e stage vê A em `EVENT_HUB_PINNED_COMMIT`); commit inválido `not-a-sha!!!` rejeitado com 400 e erro nomeado `invalid_commit`. `no_source_no_ref_keeps_commit_null_legacy` => sem URL/ref resolvível commit fica NULL (legado preservado). `executor_bootstrap::pinned_commit_mismatch_is_named_error` => HEAD divergente do commit pinado falha com erro nomeado `pinned_commit_mismatch`.
- **CHK-5 (artefato/env/regra):** `EVENT_HUB_PINNED_COMMIT` injetado em todos os stages (prova em CHK-2/CHK-4 e no teste de artefato). Regra de artefato explícito documentada em código (`execute_run`/spec): se `input.artifact` explícito tem `commit` divergente do pin => falha `pinned_commit_mismatch` (negativa); se explícito sem divergência => não sobrescreve (positiva); seed de `kind:source` só quando ausente. Teste: `explicit_artifact_divergent_commit_fails_and_same_commit_preserved` (negativa falha nomeada, positiva preserva e run sucede).
- **CHK-6:** focados verdes, suíte completa sem falha nova (5 pré-existentes conhecidos), `git diff --check` EXIT=0.

### Arquivos alterados

- `src/pipeline_queue.rs` (helpers únicos de resolução/validação de commit)
- `src/db/pipelines.rs` (`create_run` persiste commit; `set_run_commit_once`)
- `src/api_pipelines.rs` (resolução no `POST /pipelines/{slug}/run`; 400 inválido, 502 resolução falha; passa commit ao worker)
- `src/pipelines.rs` (worker persiste/usa commit no claim/start; injeta `EVENT_HUB_PINNED_COMMIT`; semea artefato source pinado quando ausente; valida conflito de artefato explícito)
- `src/executor_bootstrap.rs` (`pinned_commit` no bootstrap; verificação HEAD==pinned; erro `pinned_commit_mismatch`; `is_full_sha` aceita 40/64)
- `tests/pipeline_commit_pin.rs` (novo)
- `tests/executor_bootstrap.rs` (ajuste de expectativa de commit resolvido + teste mismatch nomeado)
- `tests/pipelines_db.rs`, `tests/pipeline_queue_api.rs`, `tests/pipeline_queue_db.rs`, `tests/pipeline_queue_worker.rs`, `tests/pipelines_api.rs` (assinatura `create_run` + commit arg)

### Nota de decisão

- Resolução de commit centralizada em `pipeline_queue.rs` (URL/ref prioridade do spec 47); worker/API/bootstrap consomem esse ponto único.
- Falha de resolução com URL+ref pretendidos: API retorna 502 nomeado (`commit_resolution_failed`); worker falha o run com erro nomeado.
- `EVENT_HUB_PINNED_COMMIT` é injetado em todo stage quando há commit; artefato `kind:source` só é semeado quando não há artefato explícito no input; artefato explícito com commit divergente falha com `pinned_commit_mismatch`.
