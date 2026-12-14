# Spec — perfis Plex/Jellyfin executáveis no provision engine

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Base: `13eda05` (branch `feat/provision-profiles`, worktree `/home/ravi/projects/.worktrees/nervature-provision-profiles`). O manifesto canônico vive no media-stack (`provision.yaml`, branch irmã `feat/provision-profiles`); este spec define os campos que o parser consome.

## Contrato

Hoje `plex`/`jellyfin` só validam e plano; a execução é recusada por nome. Passe a executar os três perfis consumindo SOMENTE dados do manifesto (nerv agnóstico — nenhum arquivo, flavor ou script específico de media-stack hardcoded no engine além dos defaults históricos do perfil anideck):

Campos novos por perfil em `ProvisionSpec` (todos opcionais na desserialização; execução exige os três, senão erro nomeado “profile incomplete in manifest”):
- `compose_files`: lista base ordenada SEM overlays de vpn/nginx-conf. O engine acrescenta `docker-compose.vpn-gluetun.yml` + `docker-compose.vpn-netns.yml` quando vpn habilitada e `docker-compose.nginx-conf.yml` sempre por último (regra genérica).
- `stack_flavor`: string passada ao render de events (`--stack <stack_flavor>`); `--anime` somente quando `profile.anime == true` (campo já existente).
- `nginx_base`: path do conf base (ex. `nginx/nginx.conf`, `nginx/nginx.conf.jellyfin`). Render headless somente quando `stack_flavor == "headless"` (regra genérica por valor declarado).

Comportamento por perfil:
- `anideck`: idêntico ao atual (checkout do AniDeck no run, fileset atual) — os defaults históricos valem quando os campos novos estão ausentes.
- `plex`: sem checkout do AniDeck; `PLEX_TOKEN` gravado no `.env` gerado a partir de `plex_claim` (segredo só no arquivo do run; redigido em plano/outputs/summary/requests além do env do compose), events com `--stack plex`, nginx base do manifesto sem render headless.
- `jellyfin`: sem checkout; events `--stack jellyfin`; nginx base do manifesto sem render headless.
- `ensure_profile_migrated` deixa de recusar `plex`/`jellyfin` (produto desconhecido continua erro nomeado).

## Owner paths

- `src/provision_spec.rs`, `src/provision_engine.rs`, `src/pipelines.rs` (só redações/seam se o claim precisar entrar na lista)
- `tests/provision_spec.rs`, `tests/provision_engine.rs`, `tests/provision_e2e_sim.rs`
- `TODO.md`, `.superpowers/sdd/provision-profiles/report.md`

## Ban-list

- Sem push/merge/publish/deploy, sem tocar media-stack (leitura apenas), sem `/opt/stacks`, sem imagens `hub-executor:*`.
- Nenhum nome de arquivo/flavor de media-stack novo hardcoded: fileset, flavor e nginx_base vêm do manifesto.
- Não despachar subagents.

## Aceite

- Testes: parser aceita os campos novos e rejeita campo desconhecido; simulação por perfil com transporte fake assertando fileset exato (ordem), ausência de checkout em plex/jellyfin, token do Plex só no `.env`; regressão anideck intacta.
- Cinco suítes focadas verdes com contagens medidas; commit(s) com paths explícitos; report no caminho acima.
