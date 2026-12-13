# SDD ledger — fix: paridade do render Rust com aliases explícitos

Origem: revisão final do branch `feat/nginx-port-80` (media-stack) bloqueou por duplicata de `plex2`/`transmission2` no `nginx.generated.conf`. O fix foi aplicado no render Python do setup; o hub nervature usa `src/nginx_render.rs:256-268`, que ainda gera o sufixo 2 a partir de `plex.localhost`/`transmission.localhost`.

Ruling do operador: corrigir o render Rust agora (TDD + reviewer) antes de integrar a frente nginx.

Contrato: nome explícito no template base vence; nenhum `server_name` duplicado no render final; `plex`/`transmission` na 80 e `plex2`/`transmission2` nos destinos sandbox atuais.

Pre-flight: um arquivo de código (`src/nginx_render.rs`) + testes; sem dependencias cruzadas.

## Itens

- [done] RED em `tests/nginx_render.rs`: template com `plex2.localhost` explícito + `plex.localhost` base → falha com alias duplicado no bloco base (1 failed, medido).
- [done] Implementação mínima em `src/nginx_render.rs` (`parse_server_name` único + `HashSet` de nomes declarados; explícito vence, paridade com `lan-domain-render.py`).
- [done] GREEN: `cargo test --test nginx_render -v` 13/13; suítes nginx relacionadas 100/100; `git diff --check` limpo; commit com paths explícitos.

- [done] Fix round 1/5 (1 Important): asserção explícita de `transmission2` → `192.168.1.12:8491` com marcador `$tr2_upstream`; RED por mutação (`:8499` → falha na própria asserção), GREEN 13/13, `git diff --check` limpo.
