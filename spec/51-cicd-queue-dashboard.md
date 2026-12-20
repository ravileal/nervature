# 51 — Fila CI/CD: dashboard (painel Fila)

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: desenho (seção Superfícies), plano Task 8, API `GET /pipeline-queue` e `GET /pipeline-events` já commitadas.

## Skill obrigatória

Antes de codar, carregar a skill `web-design-guidelines` (`skill` id `web-design-guidelines`) e seguir seus achados; registrar no relatório que foi carregada e o que foi aplicado. Revisar contra ela antes de reportar.

## Contrato

1. Nova view no dashboard React (`front/src`): "Fila" (nav/aba junto das views existentes `Pipelines`/etc.), consumindo `GET /pipeline-queue` e `GET /pipeline-events?limit=...` via `front/src/api.ts`:
   - Runs não terminais/ativos agrupados ou listados com status (incluindo `waiting_dependencies`, `waiting_lock`, `waiting`), motivo/bloqueador legível, pipeline, commit curto, ambiente/service/stack.
   - Tabela/lista de locks (resource, holder run/pipeline, expires_at) e grafo textual ou lista de dependências por pipeline (slug → prerequisitos/service), deixando claro quando não há locks/dependências.
   - Últimas entradas de eventos (tipo, run, pipeline, stage/status, timestamp) com filtro simples por pipeline/status se couber no esforço; pelo menos exibir o feed e estados.
   - Estados: carregando, vazio (fila sem trabalho/locks/eventos), erro de rede com retry, dados degradados/parciais (ex.: endpoint de eventos falha mas fila carrega). Manter polling/atualização compatível com o padrão atual do App (sem quebrar as views existentes).
   - Acessibilidade: papéis/labels, tabela ou listas semânticas, foco visível, contraste/tokens do design system (`@ravileal/ui` e padrões atuais), `aria-live` para mudança de estado quando aplicável.
2. Testes de front (vitest/jsdom, padrão `front/src/__tests__`): cobrir render por props/estados (loading/sucesso/vazio/erro/degradado), ausência do que não deve aparecer (ex.: sem bloqueio não mostra alerta; sem locks mostra empty state), interação (retry, seleção de filtro/aba se houver), dados do servidor via fixture, determinismo; cobrir itens do checklist de 16 do AGENTS-DEVELOPMENT aplicáveis e declarar não aplicáveis.
3. Build: garantir que o artefato gerado (`front/dist` e/ou `static/dashboard.html` conforme o fluxo real do repo) é atualizado se versionado; rodar `pnpm test`, `pnpm typecheck`, `pnpm build` (usar caminho/ambiente conforme `front/README.md`; não usar `~/.local/bin/env` shim).
4. Prints: subir forma de preview (vite/preview ou fixture estática) e capturar screenshots reais dos estados vazio/fila com bloqueios e locks/erro via Playwright/browser disponível; salvar em `/tmp/opencode/cicd-queue-ui/` e citar caminhos no relatório (não commitar prints). Se não houver browser disponível, reportar bloqueio nomeado e usar o que houver, sem fingir print.

## Owner paths (permitidos)

- `front/src/**` (incluindo `api.ts`, `App.tsx`, `views.ts`, componentes novos/testes)
- Artefato de build versionado correspondente (`front/dist/**`, `static/dashboard.html` conforme o repo exigir)
- `tests/dashboard.rs` ou outro teste Rust somente se o servidor precisar servir o novo asset/rota (justificar)

## Ban-list

- Não alterar backend/API além de eventual inclusão do asset gerado; não tocar CLI/MCP; não quebrar views/testes existentes; sem push/merge/deploy.

## Critério de aceite

- [ ] CHK-1: Skill `web-design-guidelines` carregada antes do código e referenciada no relatório com achados aplicados.
- [ ] CHK-2: Testes falhando escritos antes dos componentes/API client; depois verdes cobrindo loading/sucesso/vazio/erro/degradado, ausência, interação e fixture de contrato real.
- [ ] CHK-3: `pnpm test` (vitest) verde, `pnpm typecheck` verde, `pnpm build` verde — contagens reais reportadas.
- [ ] CHK-4: Prints reais dos estados (vazio, com fila/bloqueios/locks, erro) salvos e citados; visual revisado contra a skill (layout, hierarquia, contraste, estados, sem truncamento/sobreposição).
- [ ] CHK-5: Views existentes continuam funcionando (testes existentes verdes); `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, caminhos dos prints, hash do commit e arquivos alterados.

## Resultado

### Skill (CHK-1)
- Skill `web-design-guidelines` carregada antes do código: cópia local lida em `.superpowers/sdd/2026-12-19-cicd-queue/web-interface-guidelines.md` (fonte autoritativa: https://raw.githubusercontent.com/vercel-labs/web-interface-guidelines/main/command.md).
- Achados aplicados na view `QueueView`: HTML semântico (`<table>`, `<th scope="col">`, `<ul>/<li>` para dependências), `aria-live="polite"` na região de estado, `role="alert"` via `Alert` do kit no erro, labels acessíveis nos filtros (`ariaLabel` em `Select`), botões reais (`Button`) com nome acessível, estado de carregamento em texto (`carregando fila…` / `carregando eventos…` com `…`), números/tempos com `font-variant-numeric: tabular-nums`, conteúdo longo com `overflow-wrap: anywhere`/`min-width: 0`, sem `transition: all`/sem `outline-none`/sem handlers em `<div>`, estados vazios/erro/degradado explícitos, tokens `var(--ui-*)` do design system (sem cor hardcoded). Layout real conferido nos prints Playwright.

### Testes (CHK-2) — TDD / checklist 16 itens
- Testes escritos antes do código (já presentes no worktree) e mantidos verdes após o wiring final.
- Cobertura (mapeada no cabeçalho de `front/src/components/QueueView.test.tsx`): (1) render por props; (2) variantes null/empty/no-locks/no-deps/no-pipelines; (3) ausência (sem retry/alert/bloqueio/tabela quando não aplicável); (4) interação (retry, filtros por pipeline/status, combinação e limpeza); (5) proteção contra repetição (retry desabilitado enquanto `retrying`, duplo clique = 0 chamadas); (6) estado interno (filtro preservado após re-render/poll); (7) transição de estado (loading→dados, dados→erro, erro→retry sucesso) com asserções antes/durante/depois; (8) ciclo assíncrono/degradado (fila ok + eventos erro; fila erro + eventos ok; props fora de ordem); (9) dados degradados (campos null, payload não-array, `blocked_on` ausente); (10) acessibilidade (`aria-live`, `role=alert`, `th scope`, `aria-label` dos filtros, `title`/label dos status dots); (11) estilo observável (classes `hub-queue-*`, classe condicional `hub-queue-run--blocked`); (12) layout real = N/A em jsdom, coberto por prints Playwright (CHK-4); (13) fronteira de erro = N/A (app sem ErrorBoundary, padrão existente; payload malformado coberto no item 9); (14) contrato com backend (fixtures `front/src/__fixtures__/pipeline-queue.json` e `pipeline-events.json` transcritas dos serializers Rust, + `front/src/__tests__/api.queue.test.ts`); (15) conteúdo/formato (commit curto `9fa5ffa1…` com SHA completo só no `title`, `#id`, `HH:MM:SS` via `hhmmss`, contagens); (16) determinismo (SSR duas vezes com relógio congelado = markup idêntico; duas montagens = mesmas contagens).

### Comandos / contagens reais (CHK-3)
- `cd front && /home/ravi/.local/bin/pnpm test` → **12 test files passed, 183 tests passed** (inclui `src/components/QueueView.test.tsx` 38 tests, `src/__tests__/api.queue.test.ts` 5 tests). Duration 1.25s.
- `cd front && /home/ravi/.local/bin/pnpm exec tsc --noEmit` → exit 0 (sem saída).
- `cd front && /home/ravi/.local/bin/pnpm build` → vite build ok (95 modules transformed), `dist/dashboard.html` 0.48 kB + assets; `inline: wrote dist/dashboard.html (320.2 kB) from 1 script(s) + 1 stylesheet(s)`. Exit 0.
- `git diff --check` → EXIT=0 (antes do commit do código).

### Prints reais (CHK-4)
- Salvos em `/tmp/opencode/cicd-queue-ui/` (não commitados):
  - `/tmp/opencode/cicd-queue-ui/queue-blocked.png` — estado com fila/bloqueios/locks (runs `running`/`waiting_lock`/`waiting_dependencies`, razão + `blocked_on` legível, tabela de locks com holder/expira/renovado, dependências, feed de eventos).
  - `/tmp/opencode/cicd-queue-ui/queue-blocked-full.png` — mesma tela, página inteira.
  - `/tmp/opencode/cicd-queue-ui/queue-empty.png` — estado vazio ("fila sem trabalho", sem runs/locks/eventos).
  - `/tmp/opencode/cicd-queue-ui/queue-error.png` — estado de erro/degradado (alerta "fila indisponível" HTTP 500 + retry; "eventos indisponíveis: HTTP 503" + retry).
- Captura via Playwright (Chromium) contra servidor estático local servindo `front/dist/dashboard.html` com fixtures/erros mockados (`/empty/`, `/blocked/`, `/err/`); view "Fila" selecionada.

### Integração / não-regressão (CHK-5)
- Views existentes preservadas: nenhum teste existente alterado; suíte completa do front verde (12 files / 183 tests). `git diff --check` EXIT=0.
- Owner paths respeitados (somente `front/src/**` + `static/dashboard.html`). Nenhum backend/API/CLI/MCP alterado; sem push/merge/deploy.

### Arquivos alterados (commit de código)
- `front/src/App.tsx` (wiring da view Fila + fetch/poll/refresh independente de fila e eventos)
- `front/src/api.ts` (tipos + `fetchPipelineQueue`/`fetchPipelineEvents`/URLs)
- `front/src/app.css` (estilos da fila, tokens existentes)
- `front/src/components/Shell.tsx` (aba "Fila")
- `front/src/views.ts` (view `queue`)
- `front/src/components/QueueView.tsx` (view pura por props)
- `front/src/components/QueueView.test.tsx` (38 testes, checklist 16 itens mapeado)
- `front/src/__tests__/api.queue.test.ts` (5 testes de contrato de URL/parsing)
- `front/src/__fixtures__/pipeline-queue.json` (fixture transcrita do serializer Rust)
- `front/src/__fixtures__/pipeline-events.json` (fixture transcrita do serializer Rust)
- `static/dashboard.html` (artefato buildado/inline atualizado)

### Commit
- Código: `5ce9404` — `front: add CI/CD queue dashboard view` (11 files, +1450/-20).
- Registro: (este commit do spec).
