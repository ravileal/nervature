Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 28 — Sync aloca subnet própria para destino novo de environment

## Bug (medido em run real)
Run 69 (2026-12-16, hub 8097, binário pós-DEST-3): primeira instalação do environment `teste` contra destino ausente. Semeadura e rebuild passaram; o up do destino falhou com `failed to create network teste_media_net: invalid pool request: Pool overlaps with other one on this address space`. Causa: sem `.env` prévio no destino, o merge promove o `.env` gerado com `MEDIA_NET_SUBNET` da alocação **efêmera** desta run (172.16.0.0/16, medida), e a stack efêmera de validação continua de pé (teardown desligado por padrão) ocupando exatamente essa subnet. Destino existente não sofre porque o merge preserva a `MEDIA_NET_SUBNET` dele (chave em `DESTINATION_ENV_PRESERVE_KEYS`), distinta da efêmera. Agravante derivado: o `WHITELIST` do `.env` gerado e o `rpc-whitelist` do `settings.json` promovido carregam o prefixo `/16` da subnet efêmera (`172.16.*`), que não é a subnet do destino novo.

## Comportamento esperado
- Destino **novo** (ausente antes do sync, ou `.env` do destino sem `MEDIA_NET_SUBNET`): o sync aloca uma subnet **nova e distinta** para o destino, reusando o alocador existente (`existing_subnets` + `allocate_media_subnet`, que sonda o daemon incluindo a rede efêmera viva), e carimba essa subnet nos artefatos promovidos do destino:
  - `MEDIA_NET_SUBNET` no `.env` promovido (merge);
  - prefixo da subnet no valor `WHITELIST` do `.env` promovido e no `rpc-whitelist` do `transmission/config/settings.json` promovido (mesmo prefixo derivado de `subnet_whitelist_prefix`).
- Destino existente **com** `MEDIA_NET_SUBNET` própria: comportamento atual intocado (a chave vence no merge; whitelist/settings como hoje).
- Erro de listagem de redes do daemon = falha fechada nomeada **antes** de qualquer escrita do sync (mesmo padrão fail-closed de `apply_media_net_subnet`), sem up.
- Nenhuma mudança no ciclo de vida da efêmera (não derrubar antes do up do destino) e nenhuma na alocação da efêmera.

## Contrato
- Dono único da decisão: `sync_production` calcula a subnet efetiva do destino uma vez (preservada do `.env` existente OU recém-alocada quando ausente/novo) e a passa ao merge do `.env` e ao ajuste do `settings.json` promovido; `merge_destination_env` e o promote do settings reusam os caminhos existentes.
- O carimbo de whitelist é substituição do prefixo derivado (`subnet_whitelist_prefix` da subnet efêmera → da subnet do destino) apenas nos dois artefatos promovidos, apenas quando uma subnet nova foi alocada neste sync; sem subnet nova, bytes idênticos aos de hoje.
- Rollback intacto: `.env`/`settings.json` restaurados dos backups como hoje; a subnet alocada não precisa de liberação (alocador stateless por sondagem do daemon).

## Owner paths
- `src/provision_engine.rs` (decisão em `sync_production`, merge em `merge_destination_env`, promote do settings)
- `tests/provision_engine.rs` (regressões novas no harness existente)
- `TODO.md` (item DEST-4: status + evidência, mesma ação)

## Ban-list
- Alocador da efêmera (`apply_media_net_subnet`, `allocate_media_subnet`): sem mudança de semântica.
- `src/pipelines.rs`, `src/main.rs`, `src/bin/*`, `docker_adapter.rs` (além de reusar `existing_subnets`/`allocate_media_subnet` já expostos): intocados.
- Sem afrouxar merge/preserve de chaves, contenção, backup/rollback.
- Disco: pre-check `df` antes de cada cargo; piso 11010048 KiB; um cargo por vez; `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ravi/projects/nervature/target`; cruzar o piso = `cargo clean -p nervature` antes. Nunca podar `hub-executor:*`.

## Aceite (antes/durante/depois, positiva e negativa)
1. RED primeiro (3 cenários no fake): (a) destino novo sem `.env` — hoje o promovido carrega a subnet efêmera; (b) destino existente sem `MEDIA_NET_SUBNET` no `.env` — hoje idem; (c) destino existente com subnet própria — pin de compatibilidade (verde antes e depois).
2. GREEN: (a)/(b) destino termina com `MEDIA_NET_SUBNET` alocada distinta da efêmera do cenário, `WHITELIST` e `rpc-whitelist` com o prefixo novo, e o up do transporte chamado com a subnet do destino nos values; (c) subnet/whitelist/settings byte-idênticos ao comportamento atual.
3. Negativo: listagem de redes falhando na alocação do destino → erro nomeado antes de qualquer escrita (zero writes no fake).
4. Suíte focada `provision_engine` verde medida nos bytes exatos; `git diff --check` limpo; rustfmt limpo nos hunks.
5. Commit local na branch `fix/sync-fresh-destination-subnet`, caminhos explícitos; retorno com SHA/números/disco. Merge/push/deploy e o **gate E2E real do gestor** (install destino-ausente + segundo run update no hub real) são do gestor.

## TODO (processo)
- [done] Step 1: RED nos 3 cenários no harness existente — dirigido `destination_subnet`: 1 passed (c, pin verde antes), 3 failed (a/b promoviam a efêmera 172.16.0.0/16; negativo sem listagem sucedia), EXIT=101; disco pré-RED com `cargo clean -p nervature` (projeção cruzava o piso 11010048 KiB), pós-RED 11196408 KiB, piso nunca cruzado.
- [done] Step 2: alocação da subnet do destino no sync + carimbo em `.env`/`WHITELIST`/`settings.json` — decisão única em `sync_production` antes de qualquer escrita: destino com subnet própria preserva sem listar o daemon; destino sem a chave aloca via `existing_subnets`/`allocate_media_subnet` (fonte `DockerNetworkSubnets`; socket de `DOCKER_SOCKET` no env do ctx ou default da plataforma) e carimba a subnet nova e o prefixo derivado nos três artefatos, só quando alocada neste sync; listagem falhando é erro nomeado fail-closed antes de escrever.
- [done] Step 3: GREEN dirigido + suíte `provision_engine`, fmt/diff-check, commit explícito e retorno com números — dirigido 4/4; suíte completa 163/163 (159 baseline + 4 novos) EXIT=0 nos bytes finais; `git diff --check` limpo; rustfmt 26+41 idêntico ao baseline, zero nos hunks; disco final 11141316 KiB, piso nunca cruzado; commit local com caminhos explícitos na branch `fix/sync-fresh-destination-subnet` — merge/push/deploy e o E2E real install+update contra destino removido a ausente são do gestor.
