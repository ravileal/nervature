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

## Integracao P2 gated (proposta)

Preparação pedida pelo manager (id 58) a partir da nota de integração do
executor-2 em `~/projects/.worktrees/nervature-mcp-p2/spec/nerv-mcp-p2.md`
(linhas 63-122, somente leitura) conferida contra `src/mcp_gated.rs` do P2
(commit `8d6ec6e`) e contra este módulo no commit `c797620`. **Nada aqui é
código ainda**: a integração real (trazer `mcp_gated`, resolver `src/lib.rs` e
`TODO.md` — únicos conflitos medidos, `merge-tree` EXIT=1 só nesses dois paths)
só anda com ok do operador. Ordem prevista: P1 (`c797620`) entra primeiro, P2
(`8d6ec6e`) depois mantendo as duas linhas `pub mod` em `src/lib.rs` e as duas
seções em `TODO.md`; o wiring abaixo é o passo seguinte, na mesma worktree.

### Ponto exato de dispatch

`handle_request` (`src/mcp_hub.rs:427-468`) → `call_tool` (`:322-402`): as 10
tools gated entram como arms novos do `match name`, **antes** do arm
`other => unknown_tool` (`:397-400`). Nenhum gated chama `hub_get` (que só faz
GET) nem monta POST à mão: todo arm gated delega ao helper `gated_call`, que é
o único ponto de contato com `crate::mcp_gated`. `tools_list()` (`:257`, hoje
estática) passa a receber a policy e compor a lista (ver regra de exposição).

### As 10 tools e o parsing de argumentos na camada MCP

Nomes = `GatedAction::name()` (`src/mcp_gated.rs:75-88`). A camada MCP só faz
parse de **tipo/presença**; toda validação semântica (slug, comando, id > 0,
namespace/config, payload/evento objeto) continua dona única em `plan()`
(`src/mcp_gated.rs:281-405`) — não duplicar regra no binário. Campos comuns:
`confirm: bool` e `dry_run: bool`, default `false` quando ausentes; presente e
não-bool = `invalid_arguments` (mais estrito que o exemplo da nota do P2, que
usava `unwrap_or(false)` — direção segura para `confirm`, mas erro explícito é
melhor que silêncio).

| tool | argumentos (parse MCP) | ação P2 |
|---|---|---|
| `pipeline.trigger` | `slug` string req.; `input` qualquer (default `null`) | `PipelineTrigger{slug,input}` |
| `pipeline.deploy` | idem trigger | `PipelineDeploy{slug,input}` |
| `pipeline.approve` | `run_id` inteiro req. | `PipelineApprove{run_id}` |
| `pipeline.reject` | `run_id` inteiro req. | `PipelineReject{run_id}` |
| `config.apply` | `namespace`, `config` strings req.; `prune` bool default `false` | `ConfigApply{..}` |
| `config.plan` | `namespace`, `config` strings req. | `ConfigPlan{..}` |
| `config.rollback` | `namespace` string req. | `ConfigRollback{..}` |
| `config.sync_github` | `payload` qualquer (default `null`; `plan()` exige objeto) | `ConfigSyncGithub{payload}` |
| `executor.run` | `command` string req.; `event` qualquer (default `null`); `timeout_ms` inteiro >= 1 opcional (`opt_pos_int`) | `ExecutorRun{command,event,timeout_ms}` |
| `docker.nginx_apply` | `peer` string não-vazia opcional (`opt_str`) | `NginxApply{peer}` |

Strings obrigatórias reusam `req_str` (trim + não-vazia); `run_id`/`timeout_ms`
inteiros via `as_i64`/`opt_pos_int` existentes. Erro de parse nesta camada =
`ToolError` P1 `invalid_arguments`, zero rede — distinto de propósito do
`invalid_argument` (singular) que vem de `GateError::code()` quando quem
rejeita é o `plan()` do P2.

### Helper e mapeamento GateError -> erro MCP

```rust
use crate::mcp_gated::{execute, GateError, GatePolicy, GatedAction, GatedCall,
                       GatedOutcome, HttpGateTransport};

async fn gated_call(cfg: &McpConfig, action: GatedAction, arguments: &Value)
    -> Result<Value, ToolError> {
    let policy = GatePolicy::from_env(); // relida a CADA chamada, nunca cacheada
    gated_call_with_policy(cfg, &policy, action, arguments).await
}

async fn gated_call_with_policy(cfg: &McpConfig, policy: &GatePolicy,
    action: GatedAction, arguments: &Value) -> Result<Value, ToolError> {
    let confirm = opt_bool(arguments, "confirm")?;   // default false; não-bool = erro
    let dry_run = opt_bool(arguments, "dry_run")?;
    let transport = HttpGateTransport::new(cfg.hub_url.clone(), cfg.hub_token.clone());
    match execute(policy, &transport, GatedCall { action, confirm, dry_run }).await {
        Ok(GatedOutcome::DryRun(p)) => Ok(json!({
            "dry_run": true, "action": p.action, "method": p.method,
            "path": p.path, "body": p.body })),
        Ok(GatedOutcome::Executed { body, .. }) => Ok(body),
        Err(e) => Err(ToolError {
            code: e.code().to_string(),
            message: e.to_string(),
            hub_status: match &e {
                GateError::HubRejected { status, .. } => Some(*status),
                _ => None,
            },
        }),
    }
}
```

`execute(policy, transport, call)` (`src/mcp_gated.rs:414-447`) roda nesta
ordem: `plan()` valida → `dry_run` devolve o plano → sem env recusa
(`write_actions_disabled`) → sem confirm recusa (`confirm_required`) → um
único envio. Mapeamento: `code` = `GateError::code()` (`invalid_argument` |
`write_actions_disabled` | `confirm_required` | `hub_rejected` |
`transport_error`, `src/mcp_gated.rs:216-224`), `message` = `Display` (já traz
a instrução de ligar `NERV_MCP_ENABLE_WRITE_ACTIONS=1`), `hub_status` só no
`HubRejected`; `tool_result()` (`src/mcp_hub.rs:412-423`) embrulha como
`isError: true` sem mudança. `Executed` devolve o body do hub como payload da
tool; `DryRun` devolve o plano. O token sai de `cfg.hub_token`
(`NERV_MCP_HUB_TOKEN`) e vai só no header `x-mesh-token` dentro do
`HttpGateTransport` — nunca em URL/log/resultado.

### Regra de exposição (proposta, mais estrita que a nota do P2)

A nota do P2 (regra 3) pede só descrição honesta em `tools/list`. A frente do
manager pede gated só **aparece/executa** com env — proposta adotada aqui, em
duas camadas independentes (apresentação + execução):

1. `tools/list` com GatePolicy desligada devolve **somente as 8 tools
   read-only do P1**. As 10 gated só aparecem quando
   `GatePolicy::from_env()` está ligada — lida a cada chamada de `tools/list`,
   nunca cacheada na subida do processo. Com env ligada, cada descrição gated
   diz que é escrita e exige env + `confirm=true` (`dry_run=true` só planeja).
2. Mesmo chamada diretamente sem estar listada (cliente que ignora a lista),
   action gated com env desligada volta `write_actions_disabled` com **zero
   HTTP** — o `execute()` é a trava real; esconder da lista nunca é a única
   barreira.
3. A instrução do `initialize` (`src/mcp_hub.rs:443`, hoje "Writes are not
   exposed") passa a refletir o modo vigente: read-only quando desligada;
   quando ligada, avisa que as tools gated executam escritas no hub sob
   env + `confirm=true`.
4. Proibido contorno: nenhum arm gated chama `transport.send`/POST direto;
   `confirm` nunca hardcoded `true`; policy nunca cacheada como `true`.

### Plano de testes da integração (antes/durante/depois, asserções +/-)

Seam de teste: `gated_call_with_policy` recebe a `GatePolicy` explicitamente
(testes injetam sem mexer em env global, em paralelo); o wrapper
`gated_call` que lê `GatePolicy::from_env()` a cada chamada tem 1 teste próprio
de env (serial, com restauração). Hub fake HTTP (o mesmo padrão de
`tests/mcp_hub.rs`) conta requisições método/path/body/header; contador de
envios é a asserção negativa central.

1. **Gate off (antes: 0; durante/depois: 0):** `tools/list` lista só as 8 do
   P1; cada uma das 10 gated chamada direto → `write_actions_disabled` e o
   fake hub continua com 0 requisições.
2. **Sem confirm (env ligada):** `confirm` ausente/`false` → `confirm_required`,
   0 requisições; `confirm: "true"` (não-bool) → `invalid_arguments`, 0.
3. **Env + confirm (1 envio exato):** para cada tool, exatamente 1 POST com
   método/path/body da tabela do P2 (fixture por ação), token só no header
   `x-mesh-token`; payload MCP = body do hub, sem `isError`.
4. **Dry-run (env + confirm ligados):** `dry_run=true` → plano
   `{dry_run,action,method,path,body}` da tool, 0 requisições. E dry-run com
   gate off também devolve o plano (ordem do `execute` acima), 0 requisições.
5. **Validação do `plan()`:** slug/comando/id/payload inválidos de cada família
   → `invalid_argument` com 0 requisições (uma asserção por família, não por
   tool: trigger representa slug, `executor.run` representa comando/evento).
6. **Hub rejeita / transporte falha:** fake devolve 404/401 → `hub_rejected` +
   `hub_status`; hub fora do ar → `transport_error` (P2), sem panic e sem
   sucesso falso.
7. **Não-regressão do P1:** as 8 tools read-only seguem nas duas listas (com e
   sem env) e `tests/mcp_hub.rs` continua verde sem alteração de contrato;
   suíte completa `cargo test --no-fail-fast` 1 passada + focados
   `mcp_hub`/`mcp_gated`; reviewer separado read-only em uma passada.
