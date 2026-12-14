# Report — frente `provision-profiles` (perfis plex/jellyfin executáveis)

## Resultado medido

Cinco suítes focadas, um comando, EXIT=0 — **107 passed, 0 failed**:

| suite | passed |
|---|---|
| `provision_spec` | 23 |
| `provision_engine` | 50 |
| `provision_e2e_sim` | 10 |
| `run_workspace` | 12 |
| `docker_adapter` | 12 |

Baseline antes da frente: 97 (19 + 46 + 8 + 12 + 12). Delta: +10
(spec +4, engine +4, e2e_sim +2), nenhum teste antigo removido — os que
afirmavam a recusa por nome foram reescritos para o novo contrato.

## Contrato implementado

Campos novos por perfil em `ProvisionSpec` (todos opcionais no parse):
`compose_files` (lista base ordenada, sem overlays de vpn/nginx-conf),
`stack_flavor` (valor de `--stack` no render de events) e `nginx_base`
(conf base dentro do run root). Execução consome só o manifesto.

- **Regra de overlay única** (`compose_fileset`): base declarada +
  `docker-compose.vpn-gluetun.yml` + `docker-compose.vpn-netns.yml` quando
  VPN habilitada + `docker-compose.nginx-conf.yml` sempre por último.
  `anideck_compose_files` virou um caso dessa regra (mesma saída de antes).
- **Fallbacks históricos só do anideck** (`resolve_profile_execution`):
  base `docker-compose.yml, headless, hub, anime`, flavor `headless`,
  nginx `nginx/nginx.conf`, campo por campo quando ausente no manifesto.
  Qualquer outro produto sem os três campos falha com o erro nomeado
  `profile incomplete in manifest: <produto> declares no <campo>` antes de
  qualquer efeito (sem checkout, sem `.env`, sem transporte) — coberto por
  teste de efeito negativo.
- **`ensure_profile_migrated`** deixou de recusar plex/jellyfin; só recusa
  produto fora do vocabulário (`unknown product`), antes de qualquer efeito.
- **Anime por perfil**: checkout do AniDeck e bloco `ANIME*` do `.env` só
  quando `profile.anime == true`; events com `--with anideck --anime
  --without sonarr` só nesse caso. Plex/jellyfin rodam sem checkout e sem
  bloco anime (teste assere ausência de `anideck/`, `anideck.cloning`,
  `ANIME`, `ANIME_DATA`).
- **Plex token**: `PLEX_TOKEN` escrito no `.env` do run a partir do input
  `plex_claim`; o valor entra nas redactions da execução, a chave é
  filtrada de todo env de compose (`is_secret_env_key` cobre
  `EVENT_HUB_INPUT_PLEX_CLAIM`) e o teste varre todos os arquivos do run
  provando que só o `.env` carrega o segredo (nem argv, nem output, nem
  summary, nem requests).
- **nginx**: base do manifesto; render headless só quando
  `stack_flavor == "headless"`; rewrite netns (transmission→vpn) mantido
  quando VPN ligada (no-op quando o texto não existe).
- **verify/teardown/sync** passam a usar o fileset derivado do perfil
  (`lenient_compose_files`) quando o caller não fixou o override — antes
  caiam no default do anideck.
- **Seam**: `resolve_seam_plan` resolve o produto com a mesma precedência
  do engine (`EVENT_HUB_INPUT_PRODUCT` > `product` > `PRODUCT`, alias
  `STACK`/`EVENT_HUB_INPUT_STACK`) e carrega o `Profile` declarado no
  `SeamPlan`; `pipelines.rs` só repassa `profile` para o `BuiltinCtx`.

## Decisão sobre `--profile` / `compose_profiles` (evidência do setup)

Não foi criado campo `compose_profiles`. Evidência no `media-stack/setup.sh`:

- `setup.sh:1136-1141`: o flavor **jellyfin troca a base**
  (`COMPOSE_F="-f docker-compose.jellyfin.yml"`), não soma com
  `docker-compose.yml`; headless é que soma
  (`COMPOSE_F="$COMPOSE_F -f docker-compose.headless.yml"`).
- `setup.sh:1141-1145`: `docker-compose.hub.yml` entra em qualquer flavor
  quando `HUB=1` (o plex/jellyfin canônico inclui o hub).
- `setup.sh:2216`: o `up` é `docker compose $COMPOSE_F up -d
  --remove-orphans`, **sem** `--profile media`. O profile `media` só
  existe no overlay headless (`docker-compose.headless.yml:23-40`) e é
  usado no `rm` de containers órfãos (`setup.sh:2226`) e no escape hatch
  documentado — nunca no `up` de plex/jellyfin.

Logo o comportamento por flavor é a **substituição da base**, e a lista
canônica entregue pelo manifesto é: plex `[docker-compose.yml,
docker-compose.hub.yml]`; jellyfin `[docker-compose.jellyfin.yml,
docker-compose.hub.yml]`; anideck `[docker-compose.yml,
docker-compose.headless.yml, docker-compose.hub.yml,
docker-compose.anime.yml]`. Os testes por perfil usam exatamente essas
listas e asserem que o fileset jellyfin **não** contém
`docker-compose.yml` nem `docker-compose.headless.yml` (somar o base do
plex ligaria plex **e** jellyfin no mesmo `up`).

Único `--profile` que o setup usa no fluxo é `anime-db` (ANIME=1 +
libsql, dentro do `COMPOSE_F`) e `ffmpeg-player` via `COMPOSE_PROFILES` no
`.env` — ambos fora do escopo desta frente, que não muda a cadeia
histórica do anideck.

## O que NÃO foi provado aqui

- Daemon Docker, compose real do media-stack, portas publicadas, clone
  real do AniDeck, claim real do Plex no primeiro boot — tudo isso
  continua no run gated do checklist de rollout (decisão do operador).
- O manifesto do media-stack ainda não declara os campos novos nesta
  worktree (frente irmã em paralelo); o engine falha nomeado se um perfil
  não-anideck for executado sem eles.
- A cadeia histórica do anideck no engine não inclui os overlays por flag
  do setup (`ffmpeg`, `proxy`, `dns`) — divergência pré-existente do
  engine simplificado, não tocada aqui.

## Arquivos

- `src/provision_spec.rs` — campos novos, validação de shape
  (path relativo sem `..`, flavor não vazio), precedência
  `EVENT_HUB_INPUT_PRODUCT` na resolução.
- `src/provision_engine.rs` — `compose_fileset`, `resolve_profile_execution`,
  `AniDeckPlan.product/execution`, anime gating (checkout/env/events),
  `PLEX_TOKEN`, nginx base + headless por flavor, fileset por perfil em
  verify/teardown/sync, redactions do claim.
- `src/pipelines.rs` — repassa `profile` do seam para o `BuiltinCtx`.
- `tests/provision_spec.rs`, `tests/provision_engine.rs`,
  `tests/provision_e2e_sim.rs` — parser/shape, execução por perfil com
  transporte fake e simulação completa plex/jellyfin a partir do
  manifesto.
- `docs/superpowers/specs/2026-12-13-provision-profiles.md` (contrato),
  `TODO.md` (PP1 por etapa).
