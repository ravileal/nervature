# Spec P2 — nerv-mcp gated actions (executor-2-nerv-mcp)

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de comecar.

## Contexto

- Repo: `/home/ravi/projects/nervature` (arvore principal suja pre-existente, NAO tocar).
- Worktree: `~/projects/.worktrees/nervature-mcp-p2`, branch `feat/nerv-mcp-p2`, base HEAD `19b6c04fba8d0a519bb10bc3b4790ec85e2508aa`.
- Objetivo do run: servidor MCP do Nervature stdio; P2 = acoes gated (pipeline trigger/deploy, config scripts, ops docker via executor). Sem push/merge sem ok do operador.

## Tabela acao -> endpoint real do hub (descoberta medida no codigo, base 19b6c04)

| Acao MCP (nome estavel) | Metodo+path real | Fonte | Auth no hub |
|---|---|---|---|
| `pipeline.trigger` | `POST /pipelines/{slug}/run` | `src/api_pipelines.rs:41,327` | token fail-closed `x-mesh-token` (`src/api.rs:215-217`) |
| `pipeline.deploy` | `POST /pipelines/{slug}/run` (mesmo endpoint) | sem endpoint de deploy distinto: `grep deploy src/` so acha comentarios (`src/routes.rs:606`, `src/pipelines.rs:1173`, `src/main.rs:547`); deploy e uma pipeline cujos stages rodam o script | idem trigger |
| `pipeline.approve` | `POST /pipeline-runs/{id}/approve` | `src/api_pipelines.rs:34` | sem layer nesta rota no router atual |
| `pipeline.reject` | `POST /pipeline-runs/{id}/reject` | `src/api_pipelines.rs:35` | sem layer nesta rota no router atual |
| `config.apply` | `POST /config/apply` `{namespace,config,dry_run,prune}` | `src/api.rs:150,236-262` | `require_mesh_token` |
| `config.plan` | `POST /config/plan` `{namespace,config}` (sempre dry-run la dentro) | `src/api.rs:151,326-336` | `require_mesh_token` |
| `config.rollback` | `POST /config/rollback` `{namespace}` | `src/api.rs:152,355-383` | `require_mesh_token` |
| `config.sync_github` | `POST /config/sync/github` payload JSON opaco | `src/api.rs:163,737-752` | `require_mesh_token` |
| `executor.run` (ops docker via executor) | `POST /run` `{command,event,timeout_ms?}` | `src/api.rs:142-148,1219-1271,1324` | sem token layer nesta rota hoje; executa no container descartavel do executor (`src/destinations/command.rs:56-96`) |
| `docker.nginx_apply` (recreate docker via plugin) | `POST /nginx/apply` `{peer?}` | `src/nginx_plugin.rs:138,777`; recreate e `DockerControl::recreate` (`src/docker_plugin.rs:323-340`) | token fail-closed (`src/nginx_plugin.rs:165-168`, layer em `src/api.rs:200-205`) |
| restart/recreate generico de servico docker | **BLOCKED: sem endpoint HTTP** | `src/docker_plugin.rs` e trait interna (`DockerControl`), sem rota; so o caminho nginx acima expoe recreate | — |

## Contrato do modulo

Dono dos paths: `src/mcp_gated.rs`, `tests/mcp_gated.rs`, secao propria em `TODO.md`, este spec.
Ban-list: `src/bin/nerv_mcp.rs`, `src/mcp_hub.rs` (P1 do executor-1), `Cargo.toml` (zero dep nova), push/merge, producao, anime2, `/opt/stacks`, hub 8097.

API publica:

- `GateTransport` (trait injetavel): `send(PlannedRequest) -> GateFuture<Result<TransportResponse, String>>`. `PlannedRequest { action, method, path, body }`.
- `HttpGateTransport`: base_url + `reqwest::Client` + token opcional em header `x-mesh-token`; token nunca vai para URL nem log.
- `GatePolicy { write_actions_enabled: bool }`, `GatePolicy::from_env_value(Option<&str>)`: so `"1"` exato liga; `from_env()` le `NERV_MCP_ENABLE_WRITE_ACTIONS`.
- `GatedAction` (enum acima), `GatedCall { action, confirm, dry_run }`.
- `execute(policy, transport, call) -> Result<GatedOutcome, GateError>`:
  1. valida a acao ANTES de qualquer envio (slug via `routes::slug_valido`, command via `routes::comando_valido` — dono unico da regra, ids > 0, namespace/config nao-vazios, `input`/`event` objeto): erro `invalid_argument`;
  2. `dry_run=true`: devolve `GatedOutcome::DryRun(plan)`, zero envios, mesmo com env+confirm ligados;
  3. sem env: erro explicito `write_actions_disabled`, zero envios;
  4. sem `confirm=true`: erro explicito `confirm_required`, zero envios;
  5. com env+confirm: envia UMA vez via `GateTransport`; 2xx vira `Executed{status,body}`, nao-2xx vira `HubRejected{status,body}`, falha de transporte vira `Transport`.
- `plan(action) -> Result<PlannedRequest, GateError>`: montagem pura metodo/path/body, testavel sem rede.

Ponto exato de integracao no binario P1 (dono executor-1, nao executado aqui): em `tools/call`, despachar nomes `pipeline.trigger` etc. para `mcp_gated::execute(GatePolicy::from_env(), &HttpGateTransport::new(base_url, token), GatedCall{...})` mapeando `GateError::code()` para o erro MCP; ligar `pub mod mcp_gated;` em `src/lib.rs` e declarar o modulo — feito aqui porque sem isso o modulo nao compila/testa; o binario continua banido.

Nota de escopo: `src/lib.rs` nao estava na lista de paths do manager, mas declarar o modulo e necessario para `tests/mcp_gated.rs` importar `nervature::mcp_gated`; mudanca de 1 linha, sem edicao em binario P1. Registrado para o reviewer julgar.

## Aceite (verificavel, com antes/durante/depois e assercao positiva+negativa)

1. Matriz de gate: (a) sem env, (b) sem confirm, (c) env+confirm executa exatamente 1 envio, (d) dry-run com env+confirm retorna plano com 0 envios. Em (a),(b),(d): erro/plano explicito E contador do fake transport == 0 (negativo); em (c): 1 envio com metodo/path/body exatos da tabela (positivo).
2. Cada acao da tabela gera o `PlannedRequest` certo (metodo, path com slug/id, body) — inclusive `pipeline.deploy` caindo no trigger e o BLOCKED de docker generico documentado.
3. Validacao: slug invalido (`../`, espaco, maiuscula, vazio, >64), command invalido (`/` , espaco, vazio), id 0, namespace vazio, input/event nao-objeto => `invalid_argument` com 0 envios.
4. `from_env_value`: so `"1"` liga; `None`, `""`, `"0"`, `"true"`, `" 1"` desligam.
5. Hub rejeita (fake com 404/401) => `HubRejected` com status/body preservados; transporte falhando => `Transport`.
6. TDD: RED medido (teste escrito, modulo ausente/falha) antes do GREEN; suite `cargo test --test mcp_gated` verde com numeros; `cargo test --lib` ou suite completa executada 1 passada; fmt dos paths tocados; `git diff --check` EXIT=0.
7. Reviewer separado read-only em uma passada, veredito por item citando `arquivo:linha`; executor corrige a lista e re-review.
8. Sem `Cargo.toml` tocado, sem `src/bin/nerv_mcp.rs`/`src/mcp_hub.rs`, sem push/merge.

Estados (antes/durante/depois) por chamada: ANTES = plano montado e validado, 0 envios; DURANTE = gate decidido (dry-run/recusa/execucao) com contador do transport observavel; DEPOIS = `Executed`/`DryRun`/`GateError` explicito e contador final (0 ou 1). Nada executa em silencio.

## Nota de integracao final para o executor-1 (pos-re-review, fila nova executada)

Pontos reais no P1 (conforme lidos na worktree `nervature-mcp-p1`, somente leitura): `tools/call` entra em `handle_request` (`src/mcp_hub.rs:449-461`) e cai em `call_tool(name, &arguments, cfg, http)` (`src/mcp_hub.rs:322-402`, fallback `unknown_tool` em `:397-400`); `tools/list` vem de `tools_list()` (`src/mcp_hub.rs:448`); config e `McpConfig { hub_url, hub_token, skills_dir }` com `from_env()` lendo `NERV_MCP_HUB_URL`/`NERV_MCP_HUB_TOKEN` (`src/mcp_hub.rs:16-46`); erro de tool e `ToolError { code, message, hub_status }` serializado por `to_json()` e embrulhado com `isError: true` em `tool_result()` (`src/mcp_hub.rs:56-84,412-423`). As linhas podem deslocar quando o P1 integrar; os nomes de funcao/tipo sao a referencia.

### Tools novas (10) — names = `GatedAction::name()`

`pipeline.trigger`, `pipeline.deploy`, `pipeline.approve`, `pipeline.reject`, `config.apply`, `config.plan`, `config.rollback`, `config.sync_github`, `executor.run`, `docker.nginx_apply`.

Args por tool (alem de `confirm: bool` e `dry_run: bool`, ambos default `false` quando ausentes): trigger/deploy `{slug, input?}`; approve/reject `{run_id}`; config.apply `{namespace, config, prune?}`; config.plan `{namespace, config}`; config.rollback `{namespace}`; config.sync_github `{payload}`; executor.run `{command, event, timeout_ms?}`; docker.nginx_apply `{peer?}`.

### Trecho exato de dispatch (dentro de `call_tool`, antes do arm `other => unknown_tool`)

```rust
use crate::mcp_gated::{execute, GateError, GatePolicy, GatedAction, GatedCall, GatedOutcome, HttpGateTransport};

// helper (mesmo modulo de call_tool):
async fn gated_call(cfg: &McpConfig, action: GatedAction, arguments: &Value) -> Result<Value, ToolError> {
    let confirm = arguments.get("confirm").and_then(Value::as_bool).unwrap_or(false);
    let dry_run = arguments.get("dry_run").and_then(Value::as_bool).unwrap_or(false);
    let transport = HttpGateTransport::new(cfg.hub_url.clone(), cfg.hub_token.clone());
    match execute(&GatePolicy::from_env(), &transport, GatedCall { action, confirm, dry_run }).await {
        Ok(GatedOutcome::DryRun(p)) => Ok(json!({
            "dry_run": true, "action": p.action, "method": p.method, "path": p.path, "body": p.body
        })),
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

// arms em call_tool (exemplos; os demais seguem a tabela de args acima):
"pipeline.trigger" => gated_call(cfg, GatedAction::PipelineTrigger {
    slug: req_str(arguments, "slug")?,
    input: arguments.get("input").cloned().unwrap_or(Value::Null),
}, arguments).await,
"pipeline.approve" => gated_call(cfg, GatedAction::PipelineApprove {
    run_id: <int positivo de arguments.run_id, senao ToolError::invalid>,
}, arguments).await,
"executor.run" => gated_call(cfg, GatedAction::ExecutorRun {
    command: req_str(arguments, "command")?,
    event: arguments.get("event").cloned().unwrap_or(Value::Null),
    timeout_ms: <opt_pos_int(arguments, "timeout_ms")?>,
}, arguments).await,
```

Mapeamento de erro: todo `GateError` vira `ToolError` MCP com `code = GateError::code()` (`invalid_argument` | `write_actions_disabled` | `confirm_required` | `hub_rejected` | `transport_error`), `message = Display` do erro (inclui a instrucao de ligar `NERV_MCP_ENABLE_WRITE_ACTIONS=1` quando recusado) e `hub_status` preenchido so no ramo `HubRejected`; `tool_result()` ja embrulha como `isError: true`. `Executed` devolve o body do hub como payload; `DryRun` devolve o plano montado.

### Regras que o executor-1 nao pode quebrar

1. **Nunca expor acao gated sem gate**: todo arm gated passa OBRIGATORIAMENTE por `gated_call`/`execute`; proibido chamar `transport.send(...)` ou montar `POST` direto ao hub para essas tools.
2. **Nunca contornar a policy**: `GatePolicy::from_env()` e lido a cada chamada (nao cachear `true`, nao hardcodar `confirm: true`); `confirm`/`dry_run` vem dos argumentos da chamada, default `false`.
3. `tools/list`: descricao de cada tool gated diz que e escrita gated e exige env + `confirm=true`; atualizar a instrucao do `initialize` ("Writes are not exposed", `src/mcp_hub.rs:443` na leitura) quando o P2 entrar.
4. A validacao do P2 roda antes do gate e de qualquer rede: argumento invalido volta `invalid_argument` com zero requisicoes — nao duplicar essa validacao no binario; deixar o `plan()` decidir.
5. O token sai de `cfg.hub_token` (env `NERV_MCP_HUB_TOKEN` do P1) e vai so no header `x-mesh-token` dentro de `HttpGateTransport`; nao montar URL com token nem logar o valor.

## Levantamento de conflito P1 x P2 (read-only, pos-commits dos dois lados)

Estado medido: P2 = `8d6ec6e` em `feat/nerv-mcp-p2` (5 arquivos); P1 = `c797620` em `feat/nerv-mcp-p1` (6 arquivos: `TODO.md`, `spec/nerv-mcp-p1.md`, `src/bin/nerv_mcp.rs`, `src/lib.rs`, `src/mcp_hub.rs`, `tests/mcp_hub.rs`); base comum `19b6c04`. Simulaçao read-only com `git merge-tree --write-tree --name-only --merge-base 19b6c04 c797620 8d6ec6e` → EXIT=1, conflitos somente em `TODO.md` e `src/lib.rs` (nenhuma ref movida, nenhuma worktree tocada).

| Path | P1 (`c797620`) | P2 (`8d6ec6e`) | Conflito? |
|---|---|---|---|
| `src/lib.rs` | `+pub mod mcp_hub;` apos `pub mod ingest;` (base `:21`) | `+pub mod mcp_gated;` apos o MESMO `pub mod ingest;` (base `:21`) | **SIM — mesma ancora, linhas diferentes** |
| `TODO.md` | secao propria appendada no EOF apos a linha F2.6 (base `:858`, hunk `@@ -856,3 +856,13 @@`) | secao propria appendada no MESMO EOF apos a MESMA linha F2.6 (hunk `@@ -856,3 +856,23 @@`) | **SIM — append no mesmo ponto do EOF** |
| `spec/nerv-mcp-p1.md` / `src/bin/nerv_mcp.rs` / `src/mcp_hub.rs` / `tests/mcp_hub.rs` | novos do P1 | ausentes | nao (so P1) |
| `spec/nerv-mcp-p2.md` / `src/mcp_gated.rs` / `tests/mcp_gated.rs` | ausentes | novos do P2 | nao (so P2) |

### Ordem de resolucao proposta para a integracao futura

1. Entrar **P1 primeiro** (`feat/nerv-mcp-p1` sobre a base): entra limpo, sem tocar paths do P2.
2. Trazer o **P2 em seguida** (`8d6ec6e`): os 3 arquivos novos do P2 entram limpos; resolver so os 2 conflitos:
   - `src/lib.rs`: manter as DUAS linhas apos `pub mod ingest;` (`pub mod mcp_gated;` e `pub mod mcp_hub;`, ordem alfabetica dessa forma).
   - `TODO.md`: manter as DUAS secoes — a do P1 (que entrou primeiro) seguida da secao P2 reaplicada logo abaixo; descartar apenas o separador duplicado no ponto do conflito.
3. So depois dos dois lados assentados, o dono do binario (executor-1) liga o dispatch gated descrito na nota acima — a integracao de codigo do P2 no `nerv_mcp.rs`/`mcp_hub.rs` e passo separado, nao parte desta resolucao de conflito.
