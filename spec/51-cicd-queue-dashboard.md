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
