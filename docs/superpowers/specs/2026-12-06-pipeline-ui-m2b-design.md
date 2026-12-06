# M2b — UI de pipelines no dashboard

Data: 2026-12-06 · Repo: `event-hub` (front React + hub embedded)

## Intenção

A aba **Pipelines** no dashboard do event-hub para ver, sem abrir SQL/API na mão, quais
pipelines existem e o histórico de runs/steps (status, tentativas, output, duração).
Read-only no M2b; cancel/retry e SSE ficam para depois.

## Objetivos

1. Nova aba `Pipelines` no switch de views (sem router — padrão local do `App`).
2. Listar pipelines (`GET /pipelines`) e, para o selecionado, runs (`GET /pipelines/{slug}/runs`).
3. Detalhe de um run via `GET /pipeline-runs/{id}` (steps + attempts + output).
4. Reusar `Section`/`ListRow`/`DetailSheet` e os padrões de `Schedules`/`ListView`.
5. Testes SSR puros por fixture (sem DOM) e typecheck/build verdes.
6. Atualizar `static/dashboard.html` via `pnpm build` (inline) para o hub servir a nova aba.
7. Prova viva: hub rebuildado com o front novo, aba visível e dados coerentes com a API.

## Não-objetivos

- Cancelar/re-disparar run pela UI (fica na API/CLI).
- SSE/tempo real (poll de 10 s continua).
- Edição de pipelines (declarativos no config).

## Desenho

- `View` ganha `'pipelines'` e `VIEWS`/`isView`/`LS_VIEW` continuam funcionando.
- `api.ts`: tipos `Pipeline` (`{slug,name,description,stages,enabled}`) e `PipelineRun`/`PipelineStep`
  (shape de `GET /pipeline-runs/{id}`) + `fetchPipelines`, `fetchPipelineRuns`, `fetchPipelineRun`.
- `App.tsx`: estado `pipelines`/`pipelineRuns`/`selectedRun`; fetch no poll quando a aba ativa;
  bloco condicional renderizando `PipelinesView`.
- `PipelinesView.tsx`: seletor de pipeline, lista de runs, botão "detalhe" abrindo `DetailSheet`
  com steps/attempts/output truncado.
- `Shell.tsx`: adicionar `{ value: 'pipelines', label: 'Pipelines' }` ao `TABS`.
- Fixtures: `front/src/__fixtures__/pipelines.json` e `pipeline-run.json`.

## Riscos

- Sem router: estado da aba é local; refresh mantém a aba via `LS_VIEW` (já persistido).
- A página servida é `static/dashboard.html` gerado por `inline.mjs`; esquecer o build/inline
  deixa a aba invisível em produção.
- Tipos devem bater com a API (`stages` pode ser string JSON no backend — normalizar).
- Testes SSR não tocam fetch; os testes de view são puros.

## Marcos seguintes

M2b fecha o M2. Depois: M2d-b (secret store em arquivo) se desejado; blue/green (backlog P2 #18).