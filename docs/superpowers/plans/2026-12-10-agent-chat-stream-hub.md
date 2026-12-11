# Agent-Chat Stream Proto2 (Hub + CLI) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Evoluir o WS `/agent-chat/{channel}/ws` para proto2 opt-in com replay retomável por `since`/`ack`, `synced`, `presence` só-proto2, catch-up pós-lag sem perda silenciosa e ids nunca reutilizados — sem mudar comportamento v1.

**Architecture:** Lado A vive no hub Rust existente: `AgentChatStore` ganha sequência persistente por canal e tabela de cursores; o handler WS ganha ramo proto2 (snapshot de replay + live com posição por conexão); CLI ganha `chat stream` e `send --to`. Lado B (host quente em `nrv-orch`) implementa contra a spec e fixtures, sem depender deste lado vivo.

**Tech Stack:** Rust (axum WS, tokio broadcast, sqlx/SQLite), CLI clap em `src/bin/nervature-cli.rs`.

**Spec:** `/home/ravi/projects/.worktrees/nervature-stream-a/docs/superpowers/specs/2026-12-10-agent-chat-stream-design.md`

## Global Constraints

- Sem `proto=2`: comportamento v1 byte-idêntico (hello + history array + live; `send`/`wait`/`ping`/`join` inalterados).
- Envelope server→client sempre com exatamente seis chaves: `id, channel, from, ts, type, payload`.
- Token só por header `x-mesh-token`; token em query continua rejeitado.
- Ordem por canal = `id` crescente atribuído pelo servidor; broadcast só após commit.
- Ack nunca apaga mensagem; retenção existente (teto por canal, dias) continua dona da limpeza.
- `to` é anotação no payload; hub nunca filtra entrega por `to`.

## Review Focus

- Canal esvaziado pela retenção: ids novos não podem reiniciar nem colidir com ack antigo (Task 1).
- Lag durante o replay inicial: cliente proto2 recebe catch-up + `synced`, nunca erro silencioso (Task 4).
- Reconexão zumbi com mesmo nome: só uma conexão proto2 por `(channel, name)` sobrevive (Task 3).
- Cliente v1 conectado no mesmo canal: nenhum frame proto2 (`synced`/`presence`) vaza para ele (Task 2).
- Ack de consumidor adiantado (`id > last_id` ou ack gravado > `last_id`): `invalid_ack` no primeiro caso, replay truncado no segundo — nunca loop (Task 3).

---

### Task 1: Sequência persistente por canal + tabela de cursores

**Files:**
- Modify: `src/db/migration.rs` (perto do `CREATE TABLE IF NOT EXISTS agent_chat_messages`, linha 360)
- Modify: `src/db/agent_chat.rs` (`insert_message` usa a sequência na mesma transação)
- Test: `tests/agent_chat_stream_db.rs` (criar)

**Interfaces:**
- Produces: `AgentChatStore::get_ack(channel, name) -> Result<i64>` (0 se ausente),
  `set_ack(channel, name, ack_id) -> Result<()>` (grava o valor dado; monotonicidade é regra do hub, Task 3),
  `oldest_id(channel) -> Result<i64>` (0 se vazio), `last_id(channel) -> Result<i64>` (0 somente se o canal nunca teve mensagem; canal esvaziado pela retenção devolve o high-water — ruling do review da Task 1).

- [ ] **Step 1: Write failing tests** — insert após `delete_excess` esvaziar o canal continua `id` maior que o anterior (nunca 1 de novo); rodar a migração/init **duas vezes** com o canal já esvaziado mantém o próximo id maior que o máximo anterior (backfill nunca regride); `set_ack`/`get_ack` round-trip por `(channel, name)` independentes por nome; `oldest_id`/`last_id` em canal vazio = 0.
- [ ] **Step 2: Run to verify fail** — `cargo test --test agent_chat_stream_db` → FAIL (funções/tabelas ausentes).
- [ ] **Step 3: Implement** — tabelas `agent_chat_seq(channel PK, high_water)` e `agent_chat_cursors(channel, name, ack_id, updated_at)` via `CREATE TABLE IF NOT EXISTS`; `insert_message` incrementa a sequência na transação existente em vez de `MAX(id)+1`. Backfill **somente na criação**: `INSERT INTO agent_chat_seq(channel, high_water) SELECT channel, MAX(id) FROM agent_chat_messages GROUP BY channel ON CONFLICT(channel) DO NOTHING` — nunca atualiza linha existente, nunca regride `high_water`; depois disso a sequência é a única fonte do próximo id e a retenção nunca toca `agent_chat_seq`.
- [ ] **Step 4: Run to verify pass** — `cargo test --test agent_chat_stream_db --test agent_chat_db --test agent_chat_retention` PASS.
- [ ] **Step 5: Commit** — `git add src/db/migration.rs src/db/agent_chat.rs tests/agent_chat_stream_db.rs && git commit -m "feat(agent-chat): persistir sequência por canal e cursores de ack"`.

### Task 2: Handshake proto2 — hello estendido, replay, synced

**Files:**
- Modify: `src/api_agent_chat.rs` (`WsQuery` ganha `proto: Option<u8>`, `since: Option<i64>`; ramo proto2 em `get_ws`)
- Modify: `src/db/agent_chat.rs` (query `id > since ORDER BY id ASC` sem teto de 200 para replay proto2)
- Test: `tests/agent_chat_stream_ws.rs` (criar; Tasks 3 e 4 estendem este mesmo arquivo)

**Interfaces:**
- Consumes: Task 1 (`oldest_id`, `last_id`, `get_ack`).
- Produces: sequência proto2 `hello{proto:2,last_id,since,oldest_id,truncated}` → replay ascendente → `synced{last_id=<snapshot>,truncated}` → live; posição por conexão = maior id enviado, usada para descartar live duplicado e pelo catch-up (Task 4).

- [ ] **Step 1: Write failing tests (connect)** — connect `?proto=2&since=2` recebe hello com snapshot, replay dos ids >2 em ordem, `synced` com mesmo `last_id` do hello, depois live; canal vazio: `oldest_id=0`, `truncated=false`, `synced` imediato; convenções `id`/`from`: hello `id=last_id, from=<nome>`, synced `id=last_id, from="server"`, pong pós-ping `id=<last_id do canal>`; connect proto2 com `?token=` na query → 401 `unauthorized` mesmo com header válido (o extrator `WsAuth` roda antes do upgrade, agora com `WsQuery` maior); cliente v1 no mesmo canal não recebe `synced`/`presence` (Review Focus).
- [ ] **Step 2: Write failing tests (replay longo/truncado)** — replay **não** herda o teto de 200 do history v1: semear 250 msgs e `since=0` recebe as 250 em ordem com `synced.last_id=250`; `since` abaixo do retido mais antigo responde truncado (`hello.truncated=true`, `oldest_id` correto) — semear com teto reduzido via `AgentChatConfig { max_msgs_per_channel: 5, .. }` no hub de teste, nunca depender do default de 500; ack gravado > `last_id` idem, nunca `gap` em loop.
- [ ] **Step 3: Run to verify fail** — FAIL (frames proto2 ausentes).
- [ ] **Step 4: Implement** — inscrever broadcast antes do replay (ordem atual em `get_ws`); snapshot `last_id` no momento do replay; live filtrado por posição da conexão; `since` ausente resolve para `get_ack` (0 se nenhum); ack gravado > `last_id` → replay do retido mais antigo com `truncated=true`; `since > last_id` explícito → `error/gap` + close. **Truncation com sentinela:** `oldest_id==0` com `last_id>0` significa canal esvaziado pela retenção — nesse caso `since < last_id` também é truncado (ruling do review da Task 1).
- [ ] **Step 5: Run to verify pass** — testes novos + suíte v1 (`agent_chat_transports`, `agent_chat_hub`, `nrv_chat_wait`) PASS.
- [ ] **Step 6: Commit** — `git add src/api_agent_chat.rs src/db/agent_chat.rs tests/agent_chat_stream_ws.rs && git commit -m "feat(agent-chat): handshake proto2 com replay e synced"`.

### Task 3: Frames `ack`, `msg` com `to`, presence proto2 e conexão exclusiva

**Files:**
- Modify: `src/api_agent_chat.rs` (novos tipos client→server; registro de peers proto2 por canal)
- Modify: `src/agent_chat.rs` (`publish` aceita `to: Option<String>` validado; `ChannelState` ganha mapa nome→estado só proto2)
- Test: `tests/agent_chat_stream_ws.rs` (estender)

**Interfaces:**
- Consumes: Task 1 (`set_ack`/`get_ack`/`last_id`), Task 2 (posição da conexão).
- Produces: `ack` monotônico com `invalid_ack` se `id > last_id`; `presence` com snapshot pós-`synced` só para proto2; segunda conexão proto2 com mesmo nome fecha a primeira com `error/duplicate_connection`.

- [ ] **Step 1: Write failing tests (ack e `to`)** — ack válido grava e resume nova conexão sem `since` a partir dele; ack regressivo ignorado; ack futuro (`id > last_id`, com `last_id` lido da Task 1) = `invalid_ack` sem gravar; `msg` com `to` inválido = `invalid_message` e nada persistido; com `to` válido, payload persistido carrega `to` e todos recebem.
- [ ] **Step 2: Write failing tests (presence e duplicada)** — presence snapshot não inclui o próprio nome; **isolamento v1 da presence**: cliente v1 no mesmo canal não recebe nenhum frame `presence`/`synced` enquanto peer proto2 conecta e muda de estado; duplicada fecha a anterior (Review Focus).
- [ ] **Step 3: Run to verify fail** — FAIL.
- [ ] **Step 4: Implement (ack/`to`)** — tratar `ack` no loop WS com monotonicidade contra `last_id`; validar `to` com o mesmo `valid_token` e persistir `{"text":..., "to":...}`.
- [ ] **Step 5: Implement (presence/kick)** — **registry com dono definido:** `AgentChatHub` (não `get_ws`) é dono do registry proto2 — `HubInner` ganha `Mutex<HashMap<(channel, name), Proto2Peer>>` onde `Proto2Peer { state: PresenceState, tx: mpsc::Sender<Control>, token: u64 }` e `Control::Kick` é canal `mpsc` de capacidade 1. `get_ws` proto2 registra com token novo; se já houver peer, envia `Kick` ao anterior (o loop `select!` dele recebe, emite `error/duplicate_connection` e encerra); ao sair, remove o registro **somente se o token for o seu**. Broadcast de presence somente para sockets proto2; snapshot pós-`synced` lê o mesmo registry.
- [ ] **Step 6: Run to verify pass** — testes novos + regressão v1 PASS.
- [ ] **Step 7: Commit** — `git add src/api_agent_chat.rs src/agent_chat.rs tests/agent_chat_stream_ws.rs && git commit -m "feat(agent-chat): ack, presence proto2 e conexão exclusiva por nome"`.

### Task 4: Catch-up pós-lag proto2

**Files:**
- Modify: `src/api_agent_chat.rs` (ramo `Lagged`: proto2 faz catch-up; v1 mantém comportamento atual)
- Test: `tests/agent_chat_stream_ws.rs` (estender, reusando o atraso injetado do canal `lagtest`)

- [ ] **Step 1: Write failing test (lag em live)** — consumidor proto2 lento durante rajada + DB temporário recebe todos os ids em ordem via catch-up e termina em `synced`, sem `limit_exceeded`.
- [ ] **Step 2: Write failing tests (lag no replay + truncado)** — lag **durante o replay inicial** (rajada >256 msgs enquanto o replay ainda sai) segue o mesmo catch-up e emite `synced` ao final, ordem intacta; trecho apagado pela retenção volta com `truncated=true` no `synced` final — hub de teste com `AgentChatConfig { max_msgs_per_channel: 5, .. }` para o cenário truncado ser determinístico (o default de 500 com rajada de 300 do `lagtest` não truncaria nunca).
- [ ] **Step 3: Run to verify fail** — FAIL (hoje só o erro silencioso).
- [ ] **Step 4: Implement** — no `Lagged`, reler DB de `(posição da conexão, last_id]` ascendente reutilizando a query da Task 2, reemitir, fechar com `synced`; repetir enquanto houver progresso; se `oldest_id` atual > posição+1, marcar `truncated=true`.
- [ ] **Step 5: Run to verify pass** — testes novos + `lagtest` existente PASS.
- [ ] **Step 6: Commit** — `git add src/api_agent_chat.rs tests/agent_chat_stream_ws.rs && git commit -m "feat(agent-chat): catch-up pós-lag sem perda silenciosa no proto2"`.

### Task 5: CLI `chat stream` e `send --to`

**Files:**
- Modify: `src/bin/nervature-cli.rs` (`ChatCommand::Stream { channel, name, since }`, `Send` ganha `--to`; handler com stdin ack quando `--ack`)
- Modify: `src/nrv_chat.rs` (helpers de montagem dos frames `ack`/`msg` com `to`, reutilizando `message_input` estendido)
- Test: `tests/nrv_chat_stream.rs` (criar, contra hub sob demanda como nos testes existentes)

**Interfaces:**
- Produces: `nrv chat stream <canal> --name N [--since ID] [--json] [--ack]` — imprime frames server→client como NDJSON; com `--ack`, repassa linhas `{"type":"ack","id":N}` do stdin. Exit codes: 0 close limpo, 3 config, 4 rede/gap, 1 protocolo. O código 5 (timeout sem mensagem) existe só no `wait` e **não** faz parte desta família — `stream` não tem timeout de ociosidade.

- [ ] **Step 1: Write failing tests** — stream recebe hello/replay/synced/msg como NDJSON; `--ack` grava cursor (nova conexão sem `since` retoma); `send --to w1` persiste payload com `to`; exit codes: `gap` do servidor → processo sai 4, close limpo → sai 0.
- [ ] **Step 2: Run to verify fail** — FAIL (subcomando ausente).
- [ ] **Step 3: Implement** — conectar com `proto=2`, thread stdin→WS só com `--ack`, loop de leitura imprimindo cada frame; close limpo em EOF do stdin quando `--ack` (sem `--ack`, roda até sinal/close do servidor).
- [ ] **Step 4: Run to verify pass** — `cargo test --test nrv_chat_stream --test nrv_chat_wait --test nrv_chat_contract` PASS; suíte completa `cargo test` PASS.
- [ ] **Step 5: Commit** — `git add src/bin/nervature-cli.rs src/nrv_chat.rs tests/nrv_chat_stream.rs && git commit -m "feat(cli): add chat stream proto2 and send --to"`.

### Task 6: Fixtures douradas e gate final

**Files:**
- Create: `docs/superpowers/specs/agent-chat-stream-fixtures.json` (sequências canônicas por cenário, **derivadas das regras da spec**; a spec traz só 2 frames de exemplo — `synced` e `presence` — que servem de semente, o restante é montado a partir do contrato)
- Modify: `TODO.md` (itens proto2 → done com provas)

- [ ] **Step 1:** Registrar fixtures literais no JSON (uma sequência por cenário: connect limpo, resume por ack, truncated, gap, duplicate), cada frame com as convenções `id`/`from` da spec; conferir divergências contra os testes das Tasks 2–4 e corrigir a fixture, nunca o teste verde.
- [ ] **Step 2:** `cargo test` completo + `cargo fmt --check` nos arquivos tocados PASS.
- [ ] **Step 3: Commit** — `git add docs/superpowers/specs/agent-chat-stream-fixtures.json TODO.md && git commit -m "docs(agent-chat): fixtures proto2 e TODO atualizado"`.
