# TODO — Agent Chat Nativo WS-only (lane `nervature-agent-chat-native`, branch `feat/agent-chat-native`)

Autoridade: `docs/superpowers/specs/2026-12-08-agent-chat-design.md` (v4, WS-only) e `docs/superpowers/plans/2026-12-08-agent-chat-native.md` (reescrito). A v3 foi substituída por decisão do operador.

Histórico: `8e99fec` (store) e `1f3d6c6` (hub) permanecem. `234eed8` (HTTP), `e98cf01` (SSE+WS) e `780c7a4` (correções) contêm rotas HTTP/SSE que a v4 exige remover; a parte WS é mantida e consolidada. Baseline pré-remoção medido: suíte 530 passed / 0 failed e recipe 12/12.

1. [in progress] Task 1 — Remover HTTP/SSE e consolidar WS. Prova: `POST /msg`, `GET /history`, `GET /stream` → 404/405; WS real com `hello`/`error`/`pong` nas seis chaves; `ping` com espaço → `pong`; auth por header e token em query (inclusive `%74oken`) → 401.
   - RED medido ANTES da implementação: `cargo test --test agent_chat_transports` → `1 passed; 3 failed` (rotas HTTP/SSE ainda 200; pong sem as seis chaves; Lagged sem `type:error`).
   - [done] GREEN: transports 4 passed / 0 failed; `cargo test --lib` 127/0; suíte `cargo test --no-fail-fast` 521 passed / 0 failed; recipe 12/12 (seq 17). Router expõe só `GET /agent-chat/:channel/ws`; `POST /msg`, `GET /history` e `GET /stream` respondem 404/405; `hello`/`pong`/`error` com seis chaves; broadcast ao remetente por mensagem enviada no WS; `ping` com espaço → `pong`; token codificado na query → 401; erro de DB sem detalhe cru. Testes HTTP/SSE removidos. `src/main.rs`, `/stream`, `/topics`, pipelines e skill v1.0 intactos.
2. [in progress] Task 2 — Flags de retenção e conexões (500/7/20), isoladas por canal via `retention.rs`.
   - RED medido ANTES da implementação: `cargo test --test agent_chat_retention` → `0 passed; 3 failed` (teto não aplicado, retenção não removeu, flags customizadas ignoradas).
   - [done] GREEN: retenção 3/0, `cargo test --lib` 127/0, suíte 525/0 (522 + 3). `AgentChatConfig` com defaults 500/7/20, `parse_args`, `from_env` e `current`; `publish` faz DELETE por canal antes de inserir; `clean_agent_chat` e `run_agent_chat` em `retention.rs` isolados por canal. Limitação registrada: `src/main.rs` não foi tocado, então o loop `run_agent_chat` ainda não é spawned pelo binário e as flags longas só são realmente aceitas se o parser do hub as conhecer; variantes de ambiente já funcionam.
3. [pending] Task 3 — Regressão `/stream`/skill v1.0/`topics`/pipelines, E2E com dois WS, suíte verde, review, merge, `cargo clean` e remoção da lane. Sem push.

Revisão da Task 1 (`ee6a4d18…`): C3 ainda vácuo (history `[]`, loop não executa); semear mensagem antes do history e exigir exatamente as seis chaves. Opcional: `Lagged` deve afirmar `error:"limit_exceeded"`.
   - RED medido ANTES da correção: `cargo test --test agent_chat_transports ws_upgrade_delivers_contract_broadcast_and_pong` → `0 passed; 1 failed` (history vazio, `rows.len()` 0 vs 1).
   - [done] GREEN: transports 5 passed / 0 failed; `cargo test --lib` 127/0; suíte 522/0. History agora é semeado antes do connect e cada linha é checada com exatamente as seis chaves (sem extras); `Lagged` também afere `payload.error == limit_exceeded`.
   - RED medido ANTES da implementação: `cargo test --test agent_chat_transports` → `4 passed; 1 failed` (C1: ramo `Lagged` não executado mesmo com 1000 mensagens; C2 e C3 passaram).
   - [done] GREEN: transports 5 passed / 0 failed; `cargo test --lib` 127/0; suíte `cargo test --no-fail-fast` 522 passed / 0 failed. C1: atraso injetado apenas no canal `lagtest` via `set_lag_delay_for_tests` executa o ramo `Lagged` e afere `type:error` com seis chaves. C2: dois WS no mesmo canal recebem o mesmo `id`. C3: cada linha de `history` tem as seis chaves e o import `json` não usado foi removido.

Regras: não tocar `src/main.rs`, `/stream`, `/topics`, pipelines ou skill v1.0. Atualizar status na mesma ação que produz a mudança; item `done` só com prova medida.
