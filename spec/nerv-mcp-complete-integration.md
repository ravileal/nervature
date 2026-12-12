Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de comecar.

# Spec — integracao completa nerv-mcp (leitura + escrita gated)

Base `f89c0ca9814b05e6ee565f050f4377b921eaaa59`. Branch
`feat/nerv-mcp-complete-integration`, worktree
`~/projects/.worktrees/nervature-mcp-complete-integration`. Entradas:
lote leitura `06f7c6f+06a8514+95cc32e+34e4779` (`feat/nerv-mcp-read-tools`,
revisor executor-1 APROVADO id 115) e lote escrita
`6e1e284+6b9b5c9+9eebdbc+e924b71+106e888` (`feat/nerv-mcp-write-tools`,
revisor executor-2 APROVADO id 121). Sem push/merge em develop ate ok
final do operador apos o relatorio consolidado do manager.

Ordem: leitura primeiro (merge limpo sobre a base), escrita em seguida.
Conflitos e resolucao (preservando os dois lados):

- `TODO.md`: secoes dos dois lotes mantidas (leitura, depois escrita).
- `src/mcp_hub.rs`: os 16 arms gated da escrita ficam antes do fallback
  `other => plan_get(...)` da leitura; o `unknown_tool` literal da escrita
  e substituido pelo fallback, que devolve `unknown_tool` para nome fora
  do catalogo de leitura (comportamento preservado). `tools.extend` da
  leitura e as entradas gated da escrita coexistem.
- `tests/mcp_integration.rs`: conjuntos unificados — 27 de leitura
  (8 P1 + 19) e 26 gated (10 P2 + 16 escrita); assert gate-on 53.
- `tests/mcp_read.rs` (pos-merge, commit proprio): contagem gate-on
  `37` -> `53` (27 leitura + 26 gated), nome do teste ajustado.
- `src/lib.rs` auto-merge limpo (quatro modulos mcp presentes).

Contagens medidas na integrada: gate off 27, gate on 53 (8 P1 + 19
leitura + 26 gated). Focados combinados e suite completa 1x com EXIT e
totais no contrato ao manager. Reviewer separado (executor-2) apos o
contrato, uma passada reexecutando focados.
