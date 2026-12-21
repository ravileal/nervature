# AGENTS

## Build (Rust)
- `target/` não é limpo automaticamente pelo Cargo e acumula artefatos. Ao terminar uma frente (ou quando o disco apertar), rodar `cargo clean` no repo/worktree e remover worktrees antigas; não deixar `target/` órfão em `~/projects/.worktrees/`.

## Deploy e publicação

O ban global de deploy/publicação e exceções está em `/home/ravi/AGENTS.md` (`## Deploy e publicação (ban global)`); imagens/pacotes deste repo saem pela pipeline do hub (política em `packaging/README.md`), nunca por workflow/Actions ou push manual.
