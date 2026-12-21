Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de comecar.

# Spec — integracao local nerv-mcp P1+P2+hub-skill (executor-1-nerv-mcp2, Frente 1, run nerv-mcp2)

Base: `19b6c04`. Entradas: P1 `c797620+0ce7e61` (`feat/nerv-mcp-p1`), P2
`8d6ec6e+65b7353` (`feat/nerv-mcp-p2`), hub-skill `2438b74`
(`feat/nerv-mcp-hub-skill`, base `65b7353`). Branch de integracao:
`feat/nerv-mcp-integration`, worktree
`~/projects/.worktrees/nervature-mcp-integration`. Sem push e sem merge em
develop ate ok final do operador. Escopo confirmado pelo operador (canal,
id 28): merge local + wiring gated no binario + wiring da skill embutida,
com TDD e reviewer separado despachado pelo manager apos o contrato.

## Merges e conflitos (ordem executada)

1. `0ce7e61` (P1) -> merge `feat/nerv-mcp-p2`: conflitos somente em
   `src/lib.rs` (mesma ancora apos `pub mod ingest;`) e `TODO.md` (append
   no mesmo EOF). Resolucao: as duas linhas de modulo em ordem alfabetica
   (`mcp_gated`, `mcp_hub`) e as duas secoes do TODO preservadas (P1 depois
   P2, separador unico).
2. Merge `feat/nerv-mcp-hub-skill`: conflito somente em `src/lib.rs`
   (`mcp_hub_skill` na mesma ancora); `TODO.md` auto-merge limpo. Resolucao:
   tres linhas (`mcp_gated`, `mcp_hub`, `mcp_hub_skill`).
3. Nenhum arquivo de codigo dos tres lados foi alterado pelos merges alem
   das linhas de modulo; `src/mcp_hub.rs` do P1 entra intocado nesta etapa.

Dono dos paths desta etapa de wiring: `src/mcp_hub.rs`, `src/bin/nerv_mcp.rs`
(so o comentario de cabeca), `tests/mcp_integration.rs` (novo),
`tests/mcp_hub.rs` (so a expectativa de `skills.list` composta),
`spec/nerv-mcp-integration.md`, secao propria em `TODO.md`.
Ban-list: `Cargo.toml`, `src/mcp_gated.rs`, `src/mcp_hub_skill.rs`,
`skills/`, specs P1/P2/hub-skill, worktrees alheias, push/merge em develop.

## Wiring gated (nota de integracao do spec/nerv-mcp-p2.md, regras 1-5)

- 10 tools novas, nomes de `GatedAction::name()`: `pipeline.trigger`,
  `pipeline.deploy`, `pipeline.approve`, `pipeline.reject`, `config.apply`,
  `config.plan`, `config.rollback`, `config.sync_github`, `executor.run`,
  `docker.nginx_apply`. Args alem de `confirm`/`dry_run` (bool, default
  `false` quando ausentes): trigger/deploy `{slug, input?}`; approve/reject
  `{run_id}`; config.apply `{namespace, config, prune?}`; config.plan
  `{namespace, config}`; config.rollback `{namespace}`; config.sync_github
  `{payload}`; executor.run `{command, event, timeout_ms?}`;
  docker.nginx_apply `{peer?}`.
- Todo arm gated passa obrigatoriamente por `gated_call` ->
  `mcp_gated::execute(GatePolicy::from_env(), &HttpGateTransport, ...)`:
  nenhum POST montado a mao, nenhuma validacao duplicada (o `plan()` do P2
  decide; slug/command invalidos voltam do P2 com zero requisicoes).
  Extracao de argumento ausente/tipo errado no binario (ex.: `run_id` sem
  inteiro positivo) volta `invalid_arguments` do P1 antes do gate.
- Erros: `GateError::code()` -> `ToolError.code` (`invalid_argument`,
  `write_actions_disabled`, `confirm_required`, `hub_rejected`,
  `transport_error`), `message` = Display do `GateError`, `hub_status` so
  no ramo `HubRejected`; success `Executed` devolve o body do hub,
  `DryRun` devolve `{dry_run, action, method, path, body}`.
- `tools/list`: as 10 tools gated so aparecem com
  `NERV_MCP_ENABLE_WRITE_ACTIONS=1` no ambiente do processo (leitura via
  `GatePolicy::from_env()` a cada chamada a `tools_list()`); cada descricao
  diz que e escrita gated e exige env + `confirm=true`. Sem a env, a lista
  segue exatamente as 8 tools read-only do P1.
- `initialize`: instrucoes deixam de dizer "Writes are not exposed" e
  passam a declarar as escritas gated atras de env + confirm.
- Token: so de `cfg.hub_token` dentro do `HttpGateTransport`, header
  `x-mesh-token`; nunca em URL nem log.

## Wiring da skill embutida (ponto exato do spec/nerv-mcp-hub-skill.md)

- `skills.get`: depois de `req_str(name)` e antes do filesystem, tentar
  `serve_hub_skill(name)`; em `Ok`, devolver `{name, source:
  "mcp_embedded", content}` (precedencia do embutido); `Err` so vira
  `ToolError` quando o nome e exatamente `nervature-hub-context` — demais
  nomes seguem o caminho atual do P1, com `valid_skill_name`/`get_skill`
  como dono unico da regra anti-traversal.
- `skills.list` (decisao do integrador, nomeada): compoe os nomes do
  fallback filesystem com `nervature-hub-context` sem duplicar, ordenados;
  o payload ganha o campo aditivo `embedded_skills:
  ["nervature-hub-context"]` e mantem `source: "filesystem_fallback"` e o
  formato dos nomes no campo `skills` (compatibilidade com consumidores do
  P1; a proveniencia por skill continua legivel no `skills.get`). Se o
  diretorio de skills nao for legivel, o comportamento do P1 nao muda
  (erro explicito `skills_dir_unreadable`).
- `tools/list`: descricoes de `skills.list`/`skills.get` mencionam a skill
  embutida alem do fallback.

## Aceite (antes/durante/depois, assercao positiva e negativa)

1. Gate no binario: sem env, `pipeline.trigger` com `confirm=true` volta
   `write_actions_disabled` com ZERO HTTP ao hub falso (antes da chamada:
   contador 0; durante: recusa; depois: contador continua 0). Sem confirm
   (env ligada): `confirm_required`, zero HTTP. Com env+confirm: exatamente
   1 POST no path/body do plano e o body do hub volta como payload.
   `dry_run=true` com env+confirm: plano devolvido, zero HTTP.
2. Validacao do P2 antes da rede: slug invalido volta `invalid_argument`
   com zero HTTP mesmo com env+confirm; `run_id` ausente/zero no binario
   volta erro com zero HTTP.
3. `tools/list`: sem env, exatamente as 8 tools do P1 (nenhuma gated —
   assercao negativa); com env, as 18 (8 + 10 gated, descricoes de gated
   citando env+confirm).
4. `skills.get` embutida: nome `nervature-hub-context` com diretorio de
   skills vazio devolve `source=mcp_embedded` e conteudo com as ancoras
   factuais; nome normal do filesystem continua `filesystem_fallback`;
   traversal continua `invalid_arguments` sem vazar conteudo.
5. `skills.list` composta: nomes do diretorio + embutido sem duplicar,
   `embedded_skills` presente, e o caso diretorio contendo a propria
   `nervature-hub-context/` nao duplica nem muda a precedencia do `get`.
6. TDD: RED medido em `tests/mcp_integration.rs` antes do wiring; focados
   `mcp_hub`, `mcp_gated`, `mcp_hub_skill`, `mcp_integration` verdes;
   suite completa 1 passada com totais; `rustfmt --check` nos paths
   tocados; `git diff --check` EXIT=0.
7. Reviewer separado read-only despachado pelo manager apos o contrato,
   veredito por item com `arquivo:linha`; sem reviewer, a frente fica
   `in progress`, nao `done`. Decisao final do operador.
