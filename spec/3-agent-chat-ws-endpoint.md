Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# Spec 3 — Agent Chat WS-only: endpoint WS + wiring (Task 3)

## Contexto
- Repo: `/home/ravi/projects/.worktrees/nervature-agent-chat-ws` (branch `feat/agent-chat-ws`).
- Design: `docs/superpowers/specs/2026-12-08-agent-chat-design.md` (WS-only, decisão do operador)
- Plano: `docs/superpowers/plans/2026-12-08-agent-chat.md` (executar **Task 3**).
- Tasks 1 e 2 concluídas.

## Objetivo
Expor o chat por WebSocket único: `GET /agent-chat/{channel}/ws?name=<name>&limit=<n>`.

## Owner paths
- `src/api_agent_chat.rs` (novo)
- `src/api.rs` (AppState + merge router)
- `src/main.rs` (inicializar ChatHub no AppState)
- `src/lib.rs` (export módulo)
- `tests/agent_chat.rs` (testes de integração WS)
- `TODO.md`

## Ban list
- Não criar rotas HTTP POST/GET history/SSE para chat (`/agent-chat/:channel/msg`, `/history`, `/stream`).
- Não tocar `src/stream.rs`.
- Sem push/merge.

## Contrato
- Rota: `GET /agent-chat/:channel/ws?name=<agent_name>&limit=<n>` (axum 0.8 `any`/`get` com `WebSocketUpgrade`).
- `name` obrigatório e válido (`agent_chat::validate_name`); sem/ inválido => 400 (ou resposta de erro clara) e NÃO cria conexão.
- `channel` validado com `validate_name`.
- `limit` default 50, máx 200.
- Ao conectar: enviar `ServerMsg::hello` (`channel,name,last_id`) e `ServerMsg::history` (últimas `limit` mensagens do DB, em ordem por id asc).
- Receber `ClientMsg::msg` com texto não vazio e <= 8192 bytes: persiste via `db::agent_chat::insert_message`, publica no `ChatHub`, broadcast chega como `ServerMsg::msg` (MsgOut com id/from/ts/channel) para conexões do canal (inclui remetente).
- Receber `ClientMsg::history {before,limit}`: responde `ServerMsg::history`.
- Receber `ClientMsg::ping`: responde `ServerMsg::pong`.
- JSON inválido / msg vazia / >8192 bytes: envia `ServerMsg::error` e mantém conexão.
- `from` nunca vem do cliente; sempre nome da conexão.
- Adicionar `agent_chat: Arc<crate::agent_chat::ChatHub>` no `AppState`; inicializar em `main.rs`; merge router em `api.rs`.

## Testes (integração, TDD)
Adicionar em `tests/agent_chat.rs`:
- `ws_chat_two_agents_exchange_and_receive_history`: conecta 2 agentes, recebe hello+history, envia msg, ambos recebem msg server-stamped (id/from/ts/channel), terceiro conecta e recebe histórico contendo msg.
- `ws_rejects_invalid_name`: nome inválido rejeitado.
- (se viável) `ws_rejects_empty_message`: mensagem vazia gera erro e conexão segue.

## Verificação
- `cargo test --test agent_chat -v`
- `cargo test --lib -q`

## Critério de aceite
- WS único funciona ponta-a-ponta.
- server define id/from/ts.
- histórico na conexão.
- nome inválido rejeitado.
- sem rotas HTTP/SSE de chat.
