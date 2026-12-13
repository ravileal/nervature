# Task 1 report — paridade do render Rust com aliases explícitos

Status: **done** (branch `feat/nginx-render-parity`, base `a4613ff`).
Scope: `src/nginx_render.rs` + `tests/nginx_render.rs`. Sem migration, sem merge/push/deploy.

## Contrato entregue

- Nome explícito no template base vence: antes de reescrever, o render coleta todos os
  tokens de `server_name` do arquivo e nunca gera um alias que já apareça declarado.
- Regra geral, não hardcoded: vale para qualquer `<nome><sufixo>.<dominio>`, em qualquer
  bloco, e é avaliada domínio a domínio.
- Paridade com `/home/ravi/projects/media-stack/scripts/lan-domain-render.py` (fix
  `bc77be9` na branch `feat/nginx-port-80`): mesma coleta de `explicitos` e mesma
  exclusão `e not in nomes and e not in explicitos`.
- `plex`/`transmission` continuam só com `.localhost` no bloco base; `plex2`/
  `transmission2` mantêm seus destinos sandbox (`192.168.1.12:8497` / `:8491`).

## Mudança

- `src/nginx_render.rs`: parsing de `server_name` extraído para `parse_server_name`
  (um ponto canônico, usado pela coleta e pela reescrita); `apply_lan_domains` monta
  `HashSet` de nomes declarados; `rewrite_server_name` pula extras presentes nele.
- `tests/nginx_render.rs`: fixture com blocos explícitos `plex2`/`transmission2` e um caso
  genérico (`bar.localhost` + `bar2.home.lan` explícito) + invariante global de nenhum
  token de `server_name` repetido.

## TDD medido

- **RED** (`cargo test --test nginx_render explicit_server_names_win`): 1 failed,
  `left: "server_name plex.localhost plex2.home.lan plex2.internal;"`
  vs `right: "server_name plex.localhost;"` — alias explícito duplicado no bloco base.
- **GREEN** (`cargo test --test nginx_render -v`): 13 passed, 0 failed.
- Suítes nginx relacionadas (medição única):
  `config_reload_nginx` 10, `nginx_api` 21, `nginx_config` 20, `nginx_health` 8,
  `nginx_remote` 14, `nginx_render` 13, `nrv_nginx` 14 → **100 passed, 0 failed**.
- `git diff --check` limpo. Warnings de build (`HeaderMap`/`Method`, `CommandFactory`)
  são pré-existentes, fora dos arquivos tocados.

## Concerns

- Comportamento espelhado do Python inclui o caso de bloco explícito `plex2.localhost`
  ainda ganhar `plex22.<dominio>` (o alias `plex22` não é declarado). É inofensivo ao
  contrato (nenhum duplicado), mas é ruído; corrigir nos dois renders, não só no Rust,
  para não criar divergência.
- Aliases explícitos declarados em template com domínio diferente do `render.lan_domain`
  (ex.: template com `ravipc-cachy` e render com `home.lan`) continuam gerando o par
  novo — esperado: a regra compara nomes, não prefixos de domínio.
- Validação de duplicata é por token literal; `server_name` multi-linha fora do formato
  de uma linha por diretiva não é reconhecido (mesma limitação do regex Python).
- Sem `cargo clean`: `target/` do worktree fica para o fechamento da frente.

## Fix round 1 — asserção do destino transmission2 (Important)

Reviewer: o teste afirmava `plex2` → `192.168.1.12:8497` mas não que `transmission2`
conserva `192.168.1.12:8491`.

- `tests/nginx_render.rs`: novo par `server_block_containing(&rendered, "$tr2_upstream")`
  + `assert!(tr2_block.contains("set $tr2_upstream 192.168.1.12:8491;"), ...)`.
  O marcador é a variável, não o valor: com o valor como marcador, uma regressão que
  troca o destino só faria o bloco "não ser encontrado" e a asserção nunca rodaria.
- RED por mutação (o teste passava sem mudança de produção): primeira tentativa trocou
  o destino para `:8499` e o teste falhou em `server_block_containing` (`marker presente`,
  linha 284) — falha certa, prova errada. Com o marcador em `$tr2_upstream`:
  `sed -i '0,/set \$tr2_upstream 192\.168\.1\.12:8491;/s//set $tr2_upstream 192.168.1.12:8499;/' tests/nginx_render.rs`
  → `cargo test --test nginx_render explicit_server_names_win` →
  `1 failed`, panique em `tests/nginx_render.rs:495` com
  `destino sandbox do transmission2 intacto: server { ... }`.
- Revertida a mutação (fixture de volta a `:8491`).
- GREEN: `cargo test --test nginx_render -v` → **13 passed, 0 failed**.
- `git diff --check` limpo (exit 0).
