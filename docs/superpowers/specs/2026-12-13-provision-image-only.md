# Spec — provision engine só com imagens (sem clone/build de apps)

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Base: `3832654` (branch `feat/provision-image-only`, worktree `/home/ravi/projects/.worktrees/nervature-provision-image-only`). Decisão do operador: o provisionador trabalha apenas com imagens publicadas dos apps — nada de clonar repo de app nem buildar imagem de app a partir de fonte dentro do run. O clone do media-stack continua existindo como definição do stack (bootstrap por SHA do hub), não como fonte de app.

## Contrato

1. **Sem checkout de app:** remover o passo de clone do AniDeck do `ProvisionStack` (e o `AniDeckCloner`/`GitAniDeckCloner` se ficarem sem uso). Nenhum perfil clona repo de app; nenhum `git clone` de app acontece em runtime do engine.
2. **Imagem declarada no manifesto:** novo campo opcional por perfil em `ProvisionSpec`: `image` (ex. `ghcr.io/ravileal/anideck-api:latest` no perfil anideck, declarado pelo media-stack). O engine grava `ANIME_IMAGE=<image do perfil>` no `.env` gerado quando o perfil declara `image`; override explícito `ANIME_IMAGE`/`EVENT_HUB_INPUT_ANIME_IMAGE` do contexto vence a declaração. Sem imagem declarada nem override, o perfil anideck falha nomeadamente antes do `up` (“profile anideck requires an image”) — nada de fallback para build local.
3. **Compose usa a imagem:** com `ANIME_IMAGE` de registry no `.env`, o `docker compose up -d` do sibling puxa a imagem publicada (pull policy default do compose) e ignora o bloco `build:` quando a imagem já vem resolvida do registro — garanta que nenhum `--build` seja passado pelo engine e que `ANIME_DIR` não seja mais gravado no `.env` gerado (nem exigido).
4. Precedência documentada no código: input/contexto `ANIME_IMAGE` > campo `image` do perfil > erro nomeado (anideck). Perfis plex/jellyfin não usam o campo (imagens deles já estão nos compose files).
5. Testes: simulação por perfil assertando (a) cloner git nunca é invocado (removido o seam, assertar ausência de chamada/artefato de checkout), (b) `.env` com `ANIME_IMAGE` do manifesto e sem `ANIME_DIR`, (c) override do contexto vence, (d) sem imagem declarada nem override o anideck falha nomeado antes de qualquer compose. Regressão dos demais perfis intacta.

## Owner paths

- `src/provision_engine.rs`, `src/provision_spec.rs`, `src/docker_adapter.rs` (só se o argv do compose precisar de ajuste)
- `tests/provision_engine.rs`, `tests/provision_e2e_sim.rs`, `tests/provision_spec.rs`
- `TODO.md`, `.superpowers/sdd/provision-image-only/report.md`

## Ban-list

- Sem `git clone` de app e sem `docker build` de imagem de app no engine; sem push/merge/publish/deploy nesta frente.
- Não tocar media-stack (frente irmã declara o campo), `/opt/stacks`, `.env` de produção nem imagens `hub-executor:*`.
- Não despachar subagents.

## Aceite

Cinco suítes focadas verdes com contagens medidas; nenhum caminho de código do engine referencia o repo do AniDeck como fonte de build em runtime (grep final no report); commit(s) com paths explícitos.
