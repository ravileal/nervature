# M2b — UI de pipelines — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: subagent-driven-development. Checkboxes for tracking.

**Goal:** Aba Pipelines no dashboard, read-only, consumindo a API do M2a.

**Architecture:** Nova view no switch local, componente `PipelinesView`, funções `fetch*` em `api.ts`, fixtures + testes SSR. Build/inline atualiza `static/dashboard.html`.

**Tech Stack:** React 18 + TS + Vite + `@ravileal/ui`; vitest (SSR, sem DOM).

**Spec:** `docs/superpowers/specs/2026-12-06-pipeline-ui-m2b-design.md`

## Global Constraints

- Sem router; aba é estado local em `App`.
- Testes SSR puros (`renderToStaticMarkup`), sem jsdom/fetch mock, seguindo `render.test.tsx`.
- Tipos TS devem bater com a API; `stages` pode vir como string JSON — normalizar.
- Build: `pnpm -C front test && pnpm -C front exec tsc --noEmit && pnpm -C front build` verdes.
- Commit com paths explícitos; não tocar código Rust.

## Review Focus

- Tipos desalinhados com a API (stages string vs array).
- View não renderizando em SSR por hook fora de ordem.
- Build/inline esquecido deixando a UI invisível em produção.
- Testes que assertam markup inexistente.

---

### Task 1: Tipos e fetch em `api.ts`

**Files:** `front/src/api.ts`, `front/src/__fixtures__/pipelines.json`, `front/src/__fixtures__/pipeline-run.json`, `front/src/__tests__/api.test.ts`

**Interfaces:** `Pipeline`, `PipelineRun`, `PipelineStep`, `fetchPipelines()`, `fetchPipelineRuns(slug, limite)`, `fetchPipelineRun(id)`.

- [ ] Step 1: teste falhando — parse dos fixtures, envio de `limite`, 404/erro.
- [ ] Step 2: RED `pnpm -C front test`.
- [ ] Step 3: implementar tipos/fetch; normalizar `stages`.
- [ ] Step 4: GREEN.
- [ ] Step 5: commit `feat(ui): add pipeline api types and fetchers`.

### Task 2: componente `PipelinesView`

**Files:** `front/src/components/PipelinesView.tsx`, `front/src/components/PipelinesView.test.tsx`

- [ ] Step 1: teste SSR falhando — lista de pipelines, runs, status por step, empty states, erro.
- [ ] Step 2: RED. Step 3: implementar reusando `Section`/`ListRow`/`DetailSheet`.
- [ ] Step 4: GREEN. Step 5: commit `feat(ui): add the Pipelines view`.

### Task 3: ligar na aba e build/inline + prova viva

**Files:** `front/src/views.ts`, `front/src/components/Shell.tsx`, `front/src/App.tsx`, `static/dashboard.html`

- [ ] Step 1: adicionar `'pipelines'` ao `View`/`TABS`/`isView` e bloco condicional no `App` (fetch quando a aba ativa).
- [ ] Step 2: typecheck + test + build.
- [ ] Step 3: `pnpm -C front build` (inline) e verificar o HTML contém `Pipelines`.
- [ ] Step 4: prova viva: rebuild `nervature:local`, restart do hub, aba visível com dados coerentes (Playwright ou curl).
- [ ] Step 5: commit `feat(ui): wire the Pipelines tab and ship the bundle`.

## Self-Review

Cobertura: tipos/fetch (1), view (2), integração/build/prova (3). Fora: cancel/retry, SSE, edição.