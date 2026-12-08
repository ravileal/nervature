# M2e-a — detalhes da pipeline (diagrama + histórico rico)

Data: 2026-12-06 · Repo: `nervature` (front React)

## Intenção

A aba Pipelines hoje mostra uma lista. O pedido é ver a pipeline como um diagrama dos passos
(como no CircleCI) e mais detalhe por run: ordem/dependência, status por etapa, tentativas,
duração e artefato. Este corte é **só visualização** — não muda a execução.

## Objetivos

1. Componente `PipelineDiagram` que desenha as etapas em ordem (linear ou DAG por `depends_on`),
   com status (pending/running/succeeded/failed/interrupted), duração e seta de dependência.
2. Aba Pipelines ganha alternância **Lista / Diagrama**; no diagrama, selecionar uma etapa
   mostra o run selecionado com timeline de steps e attempts.
3. Metadado opcional `description` por etapa (config) exibido no diagrama e no detalhe.
4. Reusar `Section`/`ListRow`/`DetailSheet`/`ToneText` e os padrões SSR do repo.
5. Testes SSR puros por fixture; `pnpm test` + `tsc --noEmit` + `pnpm build` verdes.
6. `static/dashboard.html` atualizado e hub rebuildado (prova viva).

## Não-objetivos (este corte)

- Execução paralela / DAG real (M2e-b).
- Aprovação manual, matriz de parâmetros, environments (M2e-c).
- Edição de pipelines.

## Desenho

- `views.ts`: `View` permanece `'pipelines'`; o modo Lista/Diagrama é estado local do
  `PipelinesView`.
- `Pipeline` ganha `stages[].description?` e `depends_on?: string[]` (opcionais, default linear).
- `PipelineDiagram.tsx`: recebe `pipeline`, `run` opcional; renderiza uma coluna de nós ligados
  por setas; cada nó é um `ListRow` com status dot, nome, duração; nós independentes ficam em
  colunas paralelas quando `parallel`/`depends_on` indicam.
- `PipelinesView.tsx`: toggle `SegmentedControl` (Lista/Diagrama); no modo diagrama mostra o
  diagrama + painel de detalhe do step selecionado.
- Fixtures: adicionar `depends_on`/`description` ao `pipelines.json`.

## Riscos

- DAG real exige layout; este corte aceita colunas por "nível" (topological) e só exibe
  dependências, não um layout arbitrário.
- Sem router: estado local; refresh mantém a aba via `LS_VIEW`.
- `static/dashboard.html` precisa ser regenerado; esquecer deixa a aba invisível.

## Marcos seguintes

- M2e-b: etapas em paralelo + `depends_on` real no motor.
- M2e-c: aprovação manual, matriz, ambientes.
- M2b (UI): já feito.
- Blue/green: backlog P2 #18.