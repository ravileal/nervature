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

Adicionar `## Resultado` com comandos/contagens reais, hash do commit, arquivos alterados e evidência de A vs B.
