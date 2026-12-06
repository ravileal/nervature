# M2e-a — detalhes da pipeline — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: subagent-driven-development. Checkboxes for tracking.

**Goal:** Aba Pipelines ganha um modo diagrama (etapas em ordem com status/duração) e detalhe mais rico, sem mudar a execução.

**Architecture:** Componente `PipelineDiagram` puro (SSR), toggle na `PipelinesView`, metadados opcionais `description`/`depends_on` nos tipos, build/inline, prova viva.

**Tech Stack:** React 18 + TS + Vite + `@ravileal/ui`; vitest SSR.

**Spec:** `docs/superpowers/specs/2026-12-06-pipeline-details-m2e-design.md`

## Global Constraints

- Sem router; estado local na view.
- SSR puro (`renderToStaticMarkup`), sem jsdom/fetch mock.
- `pnpm test` + `tsc --noEmit` + `pnpm build` verdes.
- Commit com paths explícitos; não tocar Rust.
- `static/dashboard.html` regenerado e hub rebuildado para a prova viva.

## Review Focus

- Componente quebrando SSR por acesso a `window`/`document`.
- Testes que assertam markup inexistente.
- Build/inline esquecido.
- Tipos desalinhados com a API.

---

### Task 1: diagrama + metadados

**Files:** `front/src/components/PipelineDiagram.tsx`, `front/src/components/PipelineDiagram.test.tsx`, `front/src/api.ts`, `front/src/__fixtures__/pipelines.json`

- [ ] Step 1: teste SSR falhando — nós por etapa, status por run, setas, empty state, erro, duração.
- [ ] Step 2: RED. Step 3: implementar componente puro.
- [ ] Step 4: GREEN. Step 5: commit `feat(ui): add a pipeline diagram view`.

### Task 2: ligar toggle + build/inline + prova viva

**Files:** `front/src/components/PipelinesView.tsx`, `front/src/App.tsx`, `front/src/components/Shell.tsx` (se necessário), `static/dashboard.html`

- [ ] Step 1: adicionar toggle Lista/Diagrama e painel de detalhe no modo diagrama.
- [ ] Step 2: typecheck + test + build.
- [ ] Step 3: verificar HTML contém `Pipelines` e marcadores do diagrama.
- [ ] Step 4: prova viva: rebuild `event-hub:local`, restart do hub, aba visível com dados.
- [ ] Step 5: commit `feat(ui): ship the pipeline diagram`.

## Self-Review

Cobertura: diagrama (1), integração/build/prova (2). Fora: execução paralela, aprovação, matriz.