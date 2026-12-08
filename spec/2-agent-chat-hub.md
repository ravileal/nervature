Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# Spec 2 — Agent Chat WS-only: protocolo + hub (Task 2)

## Contexto
- Repo: `/home/ravi/projects/.worktrees/nervature-agent-chat-ws` (branch `feat/agent-chat-ws`).
- Design: `docs/superpowers/specs/2026-12-08-agent-chat-design.md` (WS-only)
- Plano: `docs/superpowers/plans/2026-12-08-agent-chat.md` (executar **Task 2** apenas).
- Task 1 já concluída (db/agent_chat.rs + migration + exports).

## Objetivo
Implementar protocolo/tipos/validação e hub de broadcast em memória (Task 2).

## Owner paths
- `src/agent_chat.rs` (novo)
- `src/lib.rs`
- `tests/agent_chat.rs` (adicionar testes)
- `TODO.md`

## Ban list
- Não tocar `src/api.rs`, `src/main.rs`, `src/stream.rs`.
- Não implementar rotas/endpoints.
- Sem push/merge.

## Contrato
1. Criar `src/agent_chat.rs`:
   - `pub fn validate_name(s: &str) -> Result<(), &'static str>`: aceita `[a-z0-9._-]`, len 1..=120; rejeita vazio, maiúsculas, espaço, chars inválidos, >120.
   - `ChatHub` com `new()`, `subscribe(channel: &str) -> tokio::sync::broadcast::Receiver<AgentChatMessage>`, `publish(msg: AgentChatMessage)` (no-op sem subscribers; não bloqueia).
   - Tipos serde `ClientMsg` (tagged `type`): `msg { text: String }`, `history { before: Option<i64>, limit: Option<i64> }`, `ping`.
   - Tipos serde `ServerMsg` (tagged `type`): `hello { channel, name, last_id }`, `history { messages: Vec<MsgOut> }`, `msg` (MsgOut), `error { code, message }`, `pong`.
   - `MsgOut { id, channel, from, text, ts, kind }` onde `from` é serializado como `from` (rename de from_name) para bater com spec.
2. `src/lib.rs`: adicionar `pub mod agent_chat;`.
3. Testes em `tests/agent_chat.rs`:
   - `validates_names` (casos válidos e inválidos, inclusive limite 120)
   - `hub_broadcasts_to_subscribers` (recebe msg publicada)
   - `hub_publish_without_subscribers_does_not_panic`
   - teste de serde/shape mínimo para `ClientMsg`/`ServerMsg` (msg/history/ping e msg out com campo `from`)

## TDD
Escrever testes primeiro (RED), implementar, GREEN. Evidência RED/GREEN no relatório.

## Verificação
- `cargo test --test agent_chat validates_names -v`
- `cargo test --test agent_chat hub_broadcasts_to_subscribers -v`
- `cargo test --test agent_chat -v`
- `cargo test --lib -q`

## Critério de aceite
- Validação de nome cobre casos positivos/negativos.
- Hub faz broadcast para subscriber.
- Publish sem subscriber não panica.
- JSON de saída usa `from` (não `from_name`).
- Sem rotas/endpoints adicionados.
