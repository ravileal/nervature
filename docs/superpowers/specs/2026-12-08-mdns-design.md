Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Submódulo `mdns/` — spec

## Intenção

Dar ao hub uma forma **opcional** de se anunciar na rede local (mDNS), hoje feita apenas no stack de mídia. Falha de **runtime** de mDNS é aviso, nunca derruba o hub; configuração **inválida** é erro explícito no boot. Decisão fechada com `agent-novo` (id=29, id=31).

## Nota do review (id=32/33)

- Detecção **real** de nome duplicado entra com os backends `avahi`/`bonjour` na Task 2 (stderr supervisionado → `Failed`); a Task 1 prova o estado `Failed` com `fake` injetando falha.
- Falha de runtime **não** gera código de saída do binário; só `MdnsError::Config` (seleção/build) é mapeado para `exit 3` na Task 2. `MdnsError::InvalidState` e `MdnsError::Runtime` viram `tracing::warn!`, nunca abortam boot.
- `announce()` só é válido em `Disabled`; em `Active`/`Failed` retorna `InvalidState` com warn (transição proibida testada), não `exit 3`.
- Runtime failure emite `tracing::warn!` com `backend`+erro e registra evento observável `warn:<backend>:<erro>`.
- `cleanup()` do `Failed` executa TERM → 1s → KILL (`Child::kill()`, SIGKILL estável; `start_kill` é instável nesta toolchain) + wait; `Drop` permanece best-effort.

## Escopo

- Módulo `src/mdns.rs` com trait `Backend` (`announce(name, port)` / `withdraw()`) e estados **`Disabled` / `Active` / `Failed`**.
  - `none` (default) — `Disabled`, no-op, sem subprocess, sem dependência externa.
  - `avahi` (Linux) — publica via `avahi-publish` (subprocess), remove no shutdown.
  - `bonjour` (macOS) — publica via `dns-sd -R` (subprocess), remove no shutdown.
  - `fake` (injeção em teste) — registra `announce`/`withdraw` e a ordem das chamadas.
- **Configuração:** `--mdns-backend <none|avahi|bonjour>` (default `none`) e `--mdns-name <nome>` com precedência **flag > `mesh.name` > hostname**; validar rótulo mDNS (≤63 bytes) e logar o nome escolhido.
- **Porta:** anunciar `listener.local_addr().port()`, não `--port` (com `--port 0` o anúncio estaria errado). Ordem no boot: `bind → announce → serve`; se `announce` falhar, `serve` segue com o listener.
- **Ciclo de vida:** `withdraw()` explícito no shutdown — `kill -TERM` no pid (sem dependência nova) → timeout 1s → `Child::kill()` (SIGKILL) + `wait`; `Drop` só sinaliza best-effort (sem `await` sob cancelamento). `withdraw()` só de `Active`; `Failed` limpa o subprocess parcial com kill/wait, não chama `withdraw()`, sem retry nesta frente.
- **Distinção config vs runtime:** backend pedido sem a feature Cargo correspondente é **erro de config (`exit 3`)**, deterministicamente corrigível no build; falha de runtime (binário ausente, `spawn`, avahi ocupado) é `tracing::warn!` estruturado com `backend` + erro e o hub continua. Nome duplicado na LAN vira `Failed` + warn, **sem sufixo automático** (sufixo esconderia a colisão real).
- Feature flags Cargo opcionais (`mdns-avahi`, `mdns-bonjour`); build padrão não exige ferramenta do sistema.
- `/health` inalterado; observabilidade extra em `/status` fica para frente separada.

## Fora de escopo

Mudar o mDNS do `media-stack` (projeto separado), `/stream`, chat, pipelines, mesh, config declarativa, mudança de protocolo ou imagem dos hubs, retry/lease, `/status`. `src/main.rs` muda apenas o mínimo: flags, ordem `bind → announce → serve` e `withdraw()` no shutdown.

## Testes (TDD com RED medido)

Cobertura ANTES / DURANTE / DEPOIS com asserção positiva **e** negativa por transição:

1. `Disabled`: default `none`, nenhum subprocess criado (negativa), `withdraw()` no-op.
2. `Disabled → Active`: `fake` registra `announce(name,port)` com a porta real do listener; nome escolhido pela precedência flag > mesh.name > hostname; rótulo >63 bytes rejeitado.
3. `Active → Disabled`: `fake` registra `withdraw()` depois de `announce`, exatamente uma vez.
4. `Failed`: `spawn` inexistente ou nome duplicado vira warn estruturado com `backend`+erro, sem panic; subprocess parcial limpo; `withdraw()` **não** chamado (negativa).
5. Config inválida: backend sem feature e backend desconhecido → `exit 3`, boot abortado; `none` em build sem features → boot normal.
6. Flags aceitas pelo binário (`--mdns-backend none`, `--mdns-name ...`) e documentadas no `--help`.

## Critérios de aceite

- Suíte verde (baseline 551/0) com N testes novos; `cargo fmt --check` nos arquivos da frente.
- E2E local: binário com `--mdns-backend none` sobe, `/health` responde, shutdown limpo (sem warning inesperado).
- Review mútuo com `agent-novo` antes do merge; merge na `main`; `cargo clean` e remoção da worktree. **Sem push.**
- Nenhum hub em produção precisa ser recriado — default `none` mantém comportamento atual.
