# Agent Chat WS-only (nervature-agent-chat-ws)

- [done] Task 1 — Persistência (migration + db/agent_chat.rs + tests) — spec: `spec/1-agent-chat-persist.md`. Prova: `cargo test --test agent_chat db_persists_and_lists_messages_in_order -v` => 1 passed, 0 failed; `cargo test --lib -q` => 127 passed, 0 failed.
- [pending] Task 2 — Protocolo + hub (validate_name, ChatHub, tipos)
- [pending] Task 3 — Endpoint WS `/agent-chat/:channel/ws` + wiring router/main
- [pending] Task 4 — Regressão/smoke + limpeza (`cargo clean`, remover worktree)
