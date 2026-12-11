Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# Spec 22 — cobrir guarda de pid colhido no teste default

## Contexto
Dois testes de `ProcessBackend::signal_only` com pid já colhido ficam atrás de `#[cfg(any(feature="mdns-avahi", feature="mdns-bonjour"))]` (`src/mdns.rs:1014-1015,1054-1055`), porque `ProcessBackend` é feature-gated (`:291`). O repo não tem job `--all-features`; `cargo test` default nunca executa a guarda. Causa investigada: duplicação da lógica de guarda entre `terminate_child_with` (ungated, `:270-277`) e `signal_only_with` (`:322-333`).

## Owner paths
- `src/mdns.rs`
- `TODO.md`
- `spec/22-mdns-default-tests.md` (criar)

## Ban list
Não tocar `Cargo.toml`, features, `src/main.rs`, API, CLI, chat, config, compose, Dockerfile. Sem push/merge/deploy. Um escritor por worktree.

## Correção mínima
1. Em `signal_only_with` (`src/mdns.rs:322-333`), delegar a `terminate_child_with(child, false, send_term)` e remover a guarda duplicada em `:329-331`.
2. No módulo `minors_tests` (já `#[cfg(test)]`, ungated, `src/mdns.rs:880`), acrescentar teste default usando a assinatura existente `terminate_child_with(child: &mut std::process::Child, wait: bool, send_term: &dyn Fn(u32))`:
   - filho colhido (`try_wait` antes) → `recorded(&signals).is_empty()`;
   - filho vivo → `recorded == vec![pid]`.
   Usar o mesmo padrão de spawn de `true`/`sleep` dos testes existentes, sem depender de `ProcessBackend`.

## TDD obrigatório
- RED: escrever os testes e rodar `cargo test --lib minors_tests -v` com a guarda antiga/desligada — o teste de pid colhido deve falhar (TERM enviado a pid já reaped).
- GREEN: aplicar delegação, rodar de novo → PASS.
- Suíte completa `cargo test --no-fail-fast` com `CARGO_TARGET_DIR` em `/home`, 0 falhas; `rustfmt --edition 2021 --check src/mdns.rs` (respeitar baseline pré-existente); `git diff --check`.

## Relato
Arquivos, comandos e contagens RED/GREEN, auto-revisão, concerns. TODO atualizado na mesma ação. Commit com paths explíticos: `test(mdns): pin reaped-child guard in default suite`. Sem push.
