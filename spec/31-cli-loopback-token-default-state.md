Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 31 — CLI resolve token local por default state dir (loopback, sem configurar mesh)

## Bug
`nrv pipeline run` falha em PC novo com `mesh token required (--token or NERVATURE_TOKEN); nothing was sent` mesmo em loopback com hub local recém-subido. O hub grava o token em `~/.local/state/nervature/mesh-token` (default), mas o CLI só considera esse caminho quando `NERVATURE_STATE_DIR` está setado; sem env, não acha o token e bloqueia.

## Comportamento esperado
- Em loopback, o CLI também tenta `~/.local/state/nervature/mesh-token` (default state dir sob HOME) como candidato, sem exigir `NERVATURE_STATE_DIR` nem config manual de mesh.
- Precedência preservada: flag > env > MESH_TOKEN_FILE > `~/.config/event-hub/mesh-token` > `NERVATURE_STATE_DIR/mesh-token` > default `~/.local/state/nervature/mesh-token`.
- Não-leakback: base não-loopback continua sem ler arquivo algum.
- Sem mudança de auth no servidor.

## Owner paths
- `src/bin/nervature-cli.rs` (resolve_token_from + teste)
- `TODO.md` (nota do item)

## Aceite
1. RED: teste que simula HOME com apenas `~/.local/state/nervature/mesh-token` (sem MESH_TOKEN_FILE, sem NERVATURE_STATE_DIR, sem `~/.config/event-hub/mesh-token`) falha antes e passa depois.
2. GREEN: precedência existente intacta; não-loopback segue sem ler.
3. `cargo test -p nervature --bin nervature-cli -- token_resolution` verde (ou teste dirigido equivalente) com número medido.
