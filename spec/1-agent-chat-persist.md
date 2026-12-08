Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# Spec 1 — Agent Chat WS-only: persistência (Task 1)

## Contexto
- Repo: `/home/ravi/projects/.worktrees/nervature-agent-chat-ws` (branch `feat/agent-chat-ws`, base `main`).
- Design aprovado (WS-only): `docs/superpowers/specs/2026-12-08-agent-chat-design.md`
- Plano: `docs/superpowers/plans/2026-12-08-agent-chat.md` (executar **Task 1** apenas).
- Decisão do operador: WebSocket único, SEM fallback HTTP/SSE. Não implementar rotas HTTP/SSE.

## Objetivo
Implementar a camada de persistência do agent chat (Task 1 do plano): tabela SQLite + módulo DB + export.

## Owner paths (só estes arquivos podem mudar)
- `Cargo.toml`
- `src/db/migration.rs`
- `src/db/agent_chat.rs` (novo)
- `src/db/mod.rs`
- `tests/agent_chat.rs` (novo)
- `TODO.md` (novo/atualizado)

## Ban list
- Não tocar `src/api.rs`, `src/main.rs`, `src/stream.rs`, `src/lib.rs` além do que for estritamente necessário para compilar o módulo db (não criar rotas WS nesta task).
- Não implementar HTTP/SSE endpoints.
- Não mexer em outros worktrees.
- Não push, não merge.

## Contrato (Task 1)
1. Em `Cargo.toml` habilitar feature `ws` do axum: `axum = { version = "0.8", features = ["ws"] }`.
2. Em `src/db/migration.rs` adicionar na `SCHEMA`:
   - `CREATE TABLE IF NOT EXISTS agent_chat_messages (id INTEGER PRIMARY KEY, channel TEXT NOT NULL, from_name TEXT NOT NULL, kind TEXT NOT NULL, text TEXT NOT NULL, ts TEXT NOT NULL);`
   - `CREATE INDEX IF NOT EXISTS idx_agent_chat_messages_channel_id ON agent_chat_messages(channel, id);`
3. Criar `src/db/agent_chat.rs` com:
   - `AgentChatMessage { id:i64, channel:String, from_name:String, kind:String, text:String, ts:String }` (Serialize, Deserialize, Clone, Debug, PartialEq, sqlx FromRow)
   - `pub async fn insert_message(pool: &SqlitePool, channel: &str, from_name: &str, kind: &str, text: &str) -> Result<AgentChatMessage>` (ts via `crate::db::now()`, insert e retorna row)
   - `pub async fn list_messages(pool: &SqlitePool, channel: &str, before: Option<i64>, limit: i64) -> Result<Vec<AgentChatMessage>>` (ordem por id asc; se before Some, só id < before; limit aplicado)
4. Em `src/db/mod.rs` exportar `pub mod agent_chat;` e `pub use agent_chat::AgentChatMessage;`.
5. Criar `tests/agent_chat.rs` com teste `db_persists_and_lists_messages_in_order` exatamente conforme plano (inclui before filter e asserção de ts não vazio). Pode incluir helper `test_pool()` que cria SqlitePool em memória e roda migrate.

## TDD
- Escrever teste primeiro (vermelho), rodar, implementar mínimo, rodar verde.
- Registrar evidência RED/GREEN no relatório final (comando + resultado resumido).

## Verificação (gestor vai rodar)
- `cargo test --test agent_chat db_persists_and_lists_messages_in_order -v`
- `cargo test --lib -q` (sem regressão)

## Critério de aceite
- Teste do plano passa.
- Mensagens persistidas/listadas em ordem, filtro `before` funciona.
- `ts` preenchido pelo servidor.
- Nenhum endpoint HTTP/SSE de chat criado.
- Diff só nos owner paths.

## Relato final
Devolver: arquivos mudados, evidência RED (falha) e GREEN (passou) com contagens, e qualquer risco.
