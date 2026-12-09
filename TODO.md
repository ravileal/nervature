# TODO — submódulo `mdns` (lane `nervature-mdns`, branch `feat/mdns`)

Spec: `docs/superpowers/specs/2026-12-08-mdns-design.md` (D1–D5 aplicadas). Plano: `docs/superpowers/plans/2026-12-08-mdns.md`.

1. [in progress] Task 1 — revisão W1-W5 (id=35): gate sem regressão silenciosa, `InvalidState` separada, doc drift `Child::kill`, rename de teste e rollback de `spawns`.
   - RED medido ANTES do fix: `cargo test --test mdns_lifecycle` → `4 passed; 1 failed` (spawn falho contava); `cargo test --features mdns-fake --test mdns_lifecycle` → erro de compilação (`MdnsError::InvalidState` não existe). Baseline 558/0.
   - [done] GREEN: gate padrão 5/0 (testes não-fake sempre compilam), gate com `--features mdns-fake` 8/0 via `scripts/mdns-gate.sh` (mínimo 7), lib 127/0, suíte serial 559/0 (558 + 1), fmt ok, `cargo check` com as três features ok.
   - Revisão W1 final: `scripts/mdns-gate.sh` agora roda os DOIS modos e assegura contagem mínima em cada um — `default=5` (mínimo 5) e `feature=8` (mínimo 7), medidos com `PATH=/home/ravi/.cargo/bin:$PATH bash scripts/mdns-gate.sh`. O script usa `cargo` do PATH (`CARGO=${CARGO:-cargo}`), sem caminho hardcoded. W2 `InvalidState` mapeada para warn; W3/W4 docs e nome alinhados a `Child::kill()`; W5 `spawn_count` só incrementa no sucesso.
   - RED medido ANTES da implementação: `cargo test --test mdns_lifecycle` → `1 passed; 4 failed` (seleção/nome/falha ainda stubs). Baseline 551/0.
   - GREEN anterior: `mdns_lifecycle` 5/0, lib 127/0, suíte 556/0.
   - RED do fix medido ANTES da correção: `cargo test --features mdns-fake --test mdns_lifecycle` → `4 passed; 3 failed` (sem warn observável, announce repetido aceito, sem start_kill).
   - [done] GREEN: `mdns_lifecycle` 7/0; lib 127/0; suíte serial `--features mdns-fake -- --test-threads=1` 558/0 (556 + 2); `cargo check --features mdns-avahi,mdns-bonjour,mdns-fake` ok; fmt ok. A6: `std::ChildExt::start_kill` é instável nesta toolchain (E0658), então KILL usa `Child::kill()` no handle; TERM via `kill -TERM` externo; nenhuma dependência `libc`. Spec/plano ajustados com duplicata real na Task 2, runtime sem exit code e transição `announce` só de `Disabled`.
2. [done] Revisão Task 2 (id=39): M1/B1/N1/N2 corrigidos.
   - RED medido ANTES do fix: `cargo test --features mdns-fake --test mdns_cli` → `6 passed; 1 failed` (fake falho não injetado, nenhum warn de runtime).
   - GREEN: `mdns_cli` 7/0 (fake falho mantém `/health`, warn exatamente 1, shutdown limpo), gate 5/0 e 8/0, lib 127/0, suíte serial 566/0 (565 + 1), fmt ok, cargo check com três features ok. B1: `MdnsManager::new` movido para antes do `db::init`; N2: warn único de `src/mdns.rs`; N1: forma original preservada com `#[rustfmt::skip]` para conciliar o pedido de não-reflow com `cargo fmt --check`.
   - RED medido ANTES da implementação: `cargo test --test mdns_cli` → `0 passed; 6 failed` (flags ausentes, erro de config não era 3, health não subia, ordem announce/serve ausente).
   - GREEN: `mdns_cli` 6/0 (help documenta flags, config inválida/sem feature/nome longo saem 3, `none` sobe com `/health` e shutdown limpo, ordem `bind → announce → serve` com `local_addr().port()` e `withdraw()` depois do serve), gate 5/0 e 8/0, lib 127/0, suíte serial 565/0 (559 + 6), fmt ok, cargo check com três features ok. `src/main.rs` recebeu só flags, validação pré-db e chamadas de boot/shutdown.
3. [pending] Task 3 — E2E local (`none`, `/health`, shutdown limpo), review, merge, `cargo clean` e remoção da lane. Sem push.

Regras: falha de runtime = `tracing::warn!` sem panic; config inválida = `exit 3`; `src/main.rs` só na Task 2; nada de `/stream`, chat, pipelines, mesh, config, protocolo ou imagem dos hubs.
