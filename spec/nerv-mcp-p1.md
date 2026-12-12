Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# nerv-mcp P1 — servidor MCP stdio read-only (executor-1)

Base: `19b6c04fba8d0a519bb10bc3b4790ec85e2508aa` (HEAD de `develop`).
Worktree: `~/projects/.worktrees/nervature-mcp-p1`, branch `feat/nerv-mcp-p1`.
Sem push/merge sem ok do operador. Proposta do manager; decisão final do operador.

## Contrato

Servidor MCP stdio, newline-delimited JSON-RPC 2.0 sobre stdin/stdout; logs somente
em stderr (stdout carrega apenas respostas JSON-RPC, uma por linha). Métodos:
`initialize`, `ping`, `tools/list`, `tools/call`; notificações (sem `id`) não geram
resposta; método desconhecido gera erro JSON-RPC `-32601`. Erros de domínio de
`tools/call` (tool desconhecida, argumento inválido, hub fora/erro do hub, skill
ausente) voltam como `result.isError=true` com `content[0].text` em JSON
`{"error": "<codigo>", "message": "...", "hub_status": <n>?}` — nunca panic.

Configuração por env (lida uma vez na subida):
- `NERV_MCP_HUB_URL` (padrão `http://127.0.0.1:8095`)
- `NERV_MCP_HUB_TOKEN` (opcional; se definida e não-vazia, enviada como header
  `x-mesh-token` — os endpoints de trace do hub a exigem quando o hub tem token
  configurado, `src/api.rs:526-549`; nunca em URL, log ou resultado)
- `NERV_MCP_SKILLS_DIR` (padrão `~/.config/opencode/skills`)

## Tabela tool -> endpoint real (descoberta no HEAD base)

| tool | alvo real | origem |
|---|---|---|
| `health.get` | `GET /health` | `src/api.rs:129,794-796` (`{"ok":true,"version":...}`) |
| `pipelines.list` | `GET /pipelines` | `src/api_pipelines.rs:30,192-201` (sem auth) |
| `pipelines.get` | `GET /pipelines/{slug}` | `src/api_pipelines.rs:31,203-210` (404 `pipeline_not_found`) |
| `traces.list` | `GET /trace?{ancora}=valor` com exatamente uma âncora entre `tvdb|tmdb|imdb|torrent|path` | `src/api.rs:170,2128-2179` (0 ou 2+ âncoras = 400 no hub; validado antes da chamada) |
| `traces.get` | `GET /trace/{trace_id}/spans?limit=N` | `src/api.rs:173,2261-2322`; formato do id validado com o dono único `spanstore::is_valid_trace_id` (`src/spanstore.rs:133-135`) |
| `flame.get` | `GET /trace/flame?window=&limit=` (repassa os dois; o hub prioriza `limit`) | `src/api.rs:172,2372-2442` |
| `skills.list` | FALLBACK filesystem RO: filhos de `NERV_MCP_SKILLS_DIR` com `SKILL.md` | sem endpoint de skills no hub (grep `skills` em `src/` = 0 matches no HEAD base) |
| `skills.get` | FALLBACK filesystem RO: `<dir>/<nome>/SKILL.md`, guarda anti path-traversal | idem; sinalizado com `"source":"filesystem_fallback"` no resultado |

Não existe endpoint de listagem de traces por id no hub: `traces.list` é a busca
por âncora de `GET /trace` (único endpoint de consulta de trace sem id), e
`traces.get` é o detalhe por `trace_id` em `/spans`. Nenhum endpoint inventado.

## Critérios de aceite (reviewer verifica um a um, citando arquivo:linha)

- A1 Protocolo: `initialize` responde `protocolVersion` ecoada (ou padrão),
  `capabilities.tools` e `serverInfo.name="nerv-mcp"`; `ping` responde `{}`;
  notificação sem `id` não gera resposta; método desconhecido = `-32601`.
- A2 `tools/list` expõe exatamente as 8 tools acima, cada uma com `description`
  e `inputSchema`; nenhuma tool de escrita existe no servidor P1.
- A3 `health.get` faz um único `GET /health` e devolve o corpo do hub como texto JSON.
- A4 `pipelines.list` -> `GET /pipelines`; `pipelines.get{slug}` ->
  `GET /pipelines/{slug}` com o slug percent-encoded; 404 do hub vira
  `isError` com `error="not_found"` e `hub_status=404`.
- A5 `traces.list` exige exatamente uma âncora não-vazia; zero ou 2+ âncoras =
  `invalid_arguments` com ZERO requisições ao hub.
- A6 `traces.get` exige `trace_id` válido (32 hex minúsculos, dono único
  `spanstore::is_valid_trace_id`) e `limit` inteiro >= 1 quando presente;
  inválido = `invalid_arguments` com ZERO requisições ao hub.
- A7 `flame.get` repassa `window` (string não-vazia) e/ou `limit` (inteiro >= 1)
  para `GET /trace/flame`; tipo inválido = `invalid_arguments`, zero requisições.
- A8 Skills (fallback RO, sem tocar na rede): `skills.list` retorna os nomes
  ordenados dos diretórios com `SKILL.md`; `skills.get{name}` retorna o conteúdo
  com `"source":"filesystem_fallback"`; nome com `/`, `\`, `..`, vazio ou absoluto
  = erro explícito sem ler arquivo fora do diretório; skill inexistente = erro explícito.
- A9 Hub fora do ar: `isError` com `error="hub_unavailable"`, sem panic e sem
  resultado de sucesso falso. Token (se houver) só no header `x-mesh-token`.
- A10 Tool desconhecida e argumento faltante/inválido: `isError` explícito com
  ZERO requisições ao hub (asserção negativa).
- A11 Read-only estrutural: toda chamada ao hub é `GET`; skills só lêem arquivos;
  `Cargo.toml` intocado (zero dependência nova: `serde_json`/`reqwest` já existem);
  `src/mcp_gated.rs` e paths do executor-2 intocados. Única fiação fora dos paths
  listados: uma linha `pub mod mcp_hub;` em `src/lib.rs` (dono do módulo no crate).
- A12 TDD: RED medido (comando + EXIT + contagem) registrado em `TODO.md` antes
  do GREEN; estados antes/durante/depois com asserção positiva e negativa nos
  testes de integração; reviewer separado read-only em uma passada.

## Owner paths / ban-list

Owner: `src/bin/nerv_mcp.rs`, `src/mcp_hub.rs`, `tests/mcp_hub.rs`, `spec/nerv-mcp-p1.md`,
seção própria em `TODO.md` (+ a linha em `src/lib.rs` do A11).
Ban: `src/mcp_gated.rs`, testes do executor-2, `Cargo.toml`, árvore principal do repo,
push/merge, produção, hub 8097 (chat) — a API do hub é a porta 8095.
