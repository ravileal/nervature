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

## Fix round 1 (review)

1. `resolve_profile_execution` só é chamado no plano do `ProvisionStack` (`src/provision_engine.rs:595-639,746-748`); `VerifyStack`/teardown contornam e o pipeline prepara o workspace antes (`src/pipelines.rs:1136-1147`). Perfis incompletos devem falhar nomeadamente antes de qualquer efeito, em todas as ações.
2. `effective_compose_files` usa a lista crua do perfil sem fallback histórico (`src/provision_engine.rs:726-731`): AniDeck legado (manifesto sem `compose_files`) pode executar verify/teardown só com overlays. Fallback histórico só para anideck, numa única função usada por provision/verify/teardown.

## Fix round 1 (executor)

Medido após as correções: cinco suítes focadas, um comando, EXIT=0 —
**110 passed, 0 failed** (`provision_engine` 53, `provision_spec` 23,
`provision_e2e_sim` 10, `run_workspace` 12, `docker_adapter` 12).
`git diff --check` limpo.

1. **Completude antes de qualquer efeito, em todas as ações.**
   `execution_profile(ctx)` (`src/provision_engine.rs`) é o único ponto
   que traduz `PRODUCT` + `Profile` declarado em `ProfileExecution`
   (produto desconhecido e campo ausente viram erro nomeado). Ele roda em
   `execute_builtin` ANTES do `execute_builtin_inner` e do cálculo de
   teardown, então `ProvisionStack`, `SyncStack` e `VerifyStack` recusam
   perfil incompleto sem transporte e sem gravar `.env`, summary,
   `events.json` ou checkout — mesmo com teardown `containers_only`, o
   `down` nunca é disparado (`incomplete_profile_fails_every_builtin_action_before_effects`,
   laço nas três ações, asserções negativas por ação). Na costura,
   `resolve_seam_plan` chama `resolve_profile_execution` antes de devolver
   o plano; como `load_seam_plan` roda em `src/pipelines.rs:1080` e
   `RunWorkspace::prepare` fica dentro da closure em `:1136`, o workspace
   não chega a ser criado (`seam_plan_refuses_an_incomplete_profile_before_any_workspace`,
   que também prova que o mesmo manifesto resolve anideck pelo fallback).
   `ensure_profile_migrated` foi absorvido por `execution_profile` (mesma
   decisão, um dono só).
2. **Fallback histórico numa função só.** `resolved_compose_files(ctx,
   vpn_enabled)` é o único resolvedor: override explícito do caller
   (lista completa, como veio) ou base do perfil resolvida por
   `execution_profile` + `compose_fileset` (vpn quando habilitado,
   nginx-conf por último). Provision (plano), verify (config), sync
   (fallback sem `COMPOSE_FILE`) e teardown (`down`) passam por ela; o
   caminho antigo que montava `ctx.profile.compose_files` cru (vazio no
   AniDeck legado) e devolvia só overlays foi removido. Prova:
   `green_verify_triggers_teardown_down` agora assere o fileset histórico
   completo (7 arquivos, `docker-compose.yml` primeiro) no `config` do
   verify **e** no `down` do teardown; `legacy_anideck_sync_uses_the_full_historical_fileset`
   cobre o sync sem `COMPOSE_FILE`.

Sem mudança de contrato do manifesto: nenhum campo novo, nenhum
`compose_profiles`. O que continua fora de escopo é o mesmo do relatório
original (daemon/compose/clone/claim reais no run gated).

## Fix round 2 (re-review)

1. `resolved_compose_files` centraliza verify/sync/teardown, mas o provision ainda decide o fileset em `plan_anideck` com outro condicional + `compose_fileset` (`src/provision_engine.rs:771-776`). Usar o resolvedor único também no plano do provision (um dono só).

## Fix round 2 (executor)

Medido: cinco suítes focadas, um comando, EXIT=0 — **111 passed, 0
failed** (`provision_engine` 54, `provision_spec` 23,
`provision_e2e_sim` 10, `run_workspace` 12, `docker_adapter` 12). `git diff --check` limpo.

1. **Um resolvedor só, inclusive no plano.** `plan_anideck` não monta
   mais o fileset: `AniDeckPlan.compose_files` é preenchido por
   `resolved_compose_files(ctx, vpn_enabled)`, a mesma função usada por
   verify, sync e teardown. O condicional duplicado e a chamada direta a
   `compose_fileset` saíram do caminho do plano; `execution` continua
   sendo resolvido uma vez para flavor/base de nginx/anime.
2. **Prova de identidade plano × verify × teardown**
   (`plan_verify_and_teardown_share_one_fileset_resolver`), loop em três
   cenários com o mesmo `Profile`/env nos dois lados: (a) manifesto com
   lista explícita (plex `[docker-compose.yml, docker-compose.hub.yml]`),
   (b) AniDeck legado sem `compose_files` (fallback histórico completo,
   comparado a `anideck_compose_files(true)`), (c) override explícito do
   caller (usado como veio, sem overlay anexado). Em cada cenário o teste
   assere `plan.compose_files ==` o fileset do `config` do verify **e** do
   `down` do teardown, além da lista esperada por cenário.

## Fix round 3 (re-review)

1. Teste do resolvedor único (`tests/provision_engine.rs:811-818`) confirma duas chamadas e filesets iguais ao plano, mas não que são `config` e `down`; cenário Plex (`:748-750,801`) só exige lista não vazia. Assertar argumentos exatos das chamadas e a lista explícita esperada do manifesto Plex.

## Fix round 3 (executor)

Medido: cinco suítes focadas, um comando, EXIT=0 — **111 passed, 0
failed** (`provision_engine` 54, `provision_spec` 23,
`provision_e2e_sim` 10, `run_workspace` 12, `docker_adapter` 12).
`git diff --check` limpo. Só teste mudou: nenhuma divergência de
comportamento apareceu.

1. **Argv exato:** `plan_verify_and_teardown_share_one_fileset_resolver`
   agora assere o argv capturado por índice —
   `[config, --quiet]` e depois `[down, --remove-orphans]` — antes de
   comparar o fileset de cada chamada, então a prova não aceita duas
   chamadas quaisquer.
2. **Lista explícita por cenário:** o cenário Plex compara
   `plan.compose_files` com a lista literal esperada
   `[docker-compose.yml, docker-compose.hub.yml,
   docker-compose.vpn-gluetun.yml, docker-compose.vpn-netns.yml,
   docker-compose.nginx-conf.yml]` (base declarada + overlays vpn do
   default gluetun + nginx-conf por último), na ordem; o legado AniDeck
   compara com `anideck_compose_files(true)` (histórico completo) e o
   override com a lista do caller exatamente como veio, sem overlay. A
   asserção `!is_empty()` foi removida por ser redundante.

## Read-fail fixture

`production_sync_rolls_back_when_a_later_source_read_fails` simulava a
falha de leitura com modo `0000`; como root lê mesmo assim (gates em
`rust:1-slim` rodam com UID 0), a leitura tinha sucesso e o teste
panica na pré-condição. A fonte agora vira DIRETÓRIO entre a primeira
escrita e a segunda leitura (via costura `before_rename`), então o read
falha com `EISDIR` para qualquer UID; asserções de rollback mantidas
(nested/lib.sh removido, run.sh ausente, `.env` OLD, zero build/compose).
O teste irmão `production_sync_checks_destination_containment_before_reading`
trocou o alvo externo ilegível por diretório vazio e passou a negar
`is a directory` em vez de `permission denied`, provando a ordem sob root.

Medido: cinco suítes focadas no host (UID 1000), um comando, EXIT=0 —
**125 passed, 0 failed** (`provision_engine` 67, `provision_spec` 23,
`provision_e2e_sim` 10, `run_workspace` 12, `docker_adapter` 13); o
teste específico verde. No container `rust:1-slim` como root (UID 0,
worktree montada em `/work/src`): o teste específico **1 passed, 0
failed**; as cinco suítes deram **124 passed, 1 failed** — só
`stack_input_reaches_the_profile_and_media_dir_reaches_env` cai porque
a imagem não tem `git` (`NO-GIT`) e o teste dispara um clone real do
AniDeck; falha de ambiente pré-existente, alheia à fixture. `git diff
--check` limpo.
