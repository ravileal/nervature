# Agent Chat WS-only (nervature-agent-chat-ws)

- [done] Task 1 — Persistência (migration + db/agent_chat.rs + tests) — commit 08dff91, review PASS
- [done] Task 2 — Protocolo + hub (validate_name, ChatHub, tipos)
  - Spec: `spec/2-agent-chat-hub.md`
  - Plano (RED → GREEN):
    1. [done] RED: adicionar testes `validates_names`, `hub_broadcasts_to_subscribers`, `hub_publish_without_subscribers_does_not_panic`, `serde_shapes_match_spec` em `tests/agent_chat.rs` — falha de compilação (módulo `nervature::agent_chat` ausente).
    2. [done] GREEN: criar `src/agent_chat.rs` (validate_name, ChatHub, ClientMsg/ServerMsg/MsgOut) e exportar `pub mod agent_chat` em `src/lib.rs`.
    3. [done] Verificação: testes nomeados + suíte `agent_chat` + `cargo test --lib -q`.
  - Evidência RED: `cargo test --test agent_chat validates_names -v` => 4 erros `E0432: unresolved import \`nervature::agent_chat\`` (módulo inexistente).
  - Evidência GREEN:
    - `cargo test --test agent_chat validates_names -v` => `ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out`
    - `cargo test --test agent_chat hub_broadcasts_to_subscribers -v` => `ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out`
    - `cargo test --test agent_chat hub_publish_without_subscribers_does_not_panic -v` => `ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out`
    - `cargo test --test agent_chat -v` => `ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out`
    - `cargo test --lib -q` => `ok. 127 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out`
- [pending] Task 3 — Endpoint WS `/agent-chat/:channel/ws` + wiring router/main
- [pending] Task 4 — Regressão/smoke + limpeza (`cargo clean`, remover worktree)
