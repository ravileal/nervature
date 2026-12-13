# Report — frente `provision-engine-anideck` (Task 6)

Continuação da mesma worktree/branch `feat/provision-foundation`, sobre
Tasks 1–4 + fixes aprovados em leitura. Contrato de domínio: manifesto
irmão em `media-provision-yaml/provision.yaml` e seções do setup atual
(`executor/scripts/pipeline-provision-stack.sh`), ambos **somente leitura**
nesta rodada — media-stack não foi editado.

## Estado

**Não verificado — aguardando liberação de CPU.**

Por ordem do operador: nada compilado nem testado (sem `cargo`/`rustc`/
`docker`/suíte); única verificação executada: `git diff --check`. Código e
testes escritos completos e conferidos por leitura contra o setup atual,
mas erro de tipo/comportamento só aparece na primeira compilação/execução.
Nenhum verde é alegado.

## Arquivos

- `src/provision_engine.rs` — semântica AniDeck sobre o esqueleto da
  Task 4 (APIs públicas anteriores preservadas):
  - **Gate de perfil:** produto vem do contexto (`PRODUCT`/
    `EVENT_HUB_INPUT_PRODUCT`, default canônico `anideck`); `plex`/
    `jellyfin` recusam com erro nomeado `profile not yet migrated: <perfil>`
    antes de qualquer efeito (sem checkout, sem `.env`, sem transporte);
    produto desconhecido idem.
  - **Checkout:** `checkout_anideck` + trait `AniDeckCloner` injetável;
    produção é `GitAniDeckCloner` (`git clone --depth 1 --branch main`
    em argv, sem shell); destino é `<run_root>/anideck`; checkout
    existente (`.git`) é preservado intocado; diretório não-vazio sem
    `.git` é recusa nomeada. Credencial, quando há `GITHUB_TOKEN`, vai só
    via env `GIT_CONFIG_*` extraheader (`GIT_TERMINAL_PROMPT=0` sempre) e
    o token entra nas redações locais — nunca em argv/log/plano.
  - **`.env` estruturado:** `build_anideck_env` (mapa `BTreeMap`
    ordenado) + `write_run_env` (tmp+rename atômico, recusa valor com
    newline) + `read_run_env`. Chaves sempre presentes:
    `COMPOSE_PROJECT_NAME`, `NGINX_HTTP_PORT`/`NGINX_ALT_PORT` alocadas,
    `SONARR_BASE=http://127.0.0.1:<alt>`, `TRANSMISSION_HOST`/`URL`
    (`vpn` quando VPN ligada), `WHITELIST`, bloco ANIME
    (`ANIME=1`, `ANIME_IMAGE`/`ANIME_DIR`/`ANIME_REPO`/`ANIME_DATA`/
    `ANIME_IMPORT_MODE` com os defaults do setup), `COMPOSE_FILE`
    (fileset do perfil), `HUB_EXECUTOR_NETWORK=<projeto>_media_net`,
    `NAME_PREFIX=<projeto>-`, `VPN`/`VPN_CONF`. Opcionais ausentes
    (`ANIME_INDEXERS`, `MEDIA_DIR`, `LAN_DOMAIN`, `PUID`/`PGID`/`TZ`)
    são omitidos — regressão do run 6 (variável indefinida) coberta por
    teste. Segredos nunca são inseridos.
  - **VPN:** default `warp` (gluetun + `vpn/warp.conf`) sem prompt;
    `.conf` existente no run é preservado byte a byte; quando ausente, o
    `.env` registra o default mas **nenhum arquivo de credencial é
    fabricado** — o registro da identidade warp continua passo do
    operador/script do setup (limitação registrada aqui, não prompt nem
    placeholder silencioso).
  - **Whitelist:** `derive_whitelist` pura sobre o conteúdo de
    `/proc/net/route` + IP LAN provado via socket UDP (sem binário `ip`);
    prefixo `a.b.c.*` só com rota default e IP provados; fallback
    documentado `127.0.0.1,::1,172.*`; override `WHITELIST` do env vence.
  - **Fileset do perfil:** `anideck_compose_files` espelha a cadeia do
    setup para o flavor AniDeck/headless
    (`docker-compose.yml` + `docker-compose.headless.yml` +
    `docker-compose.hub.yml` + `docker-compose.anime.yml` + overlays
    vpn-gluetun/vpn-netns quando ligada), usado no `act` quando o
    contexto não traz `compose_files` próprios. O `act` continua sendo a
    validação `compose config --quiet` do esqueleto — o `up -d` real é
    rollout gated (Task 7), não foi ligado aqui.
  - **SyncStack:** `ensure_sync_destination` — alvo explícito
    (`STACK_DIR` no env) passa por `assert_destination_allowed` (Task 2,
    produção recusada fora do environment) e precisa ser a própria raiz
    do run; local nunca escreve fora do run root.
  - **VerifyStack:** `verify_stack_with` lê projeto/portas do `.env`
    gerado (nunca fixos de produção), sonda ingress http/alt pela trait
    `HealthProber` injetável (produção: `TcpHealthProber`, GET TCP puro,
    sem `curl`) e persiste `FailureSummary` com as portas lidas quando
    algo está morto; `.env` ausente/inválido é erro nomeado antes de sondar.
  - Falhas de checkout/env no meio do `act` também persistem o resumo
    antes de propagar (mesmo contrato da Task 4).
- `tests/provision_engine.rs` — estendido: `.env` gerado com portas
  alocadas e segredo fora do arquivo/output (antes/durante/depois);
  opcionais ausentes não quebram a geração (regressão run 6);
  `plex` recusado nomeadamente sem efeitos; sync local não atinge
  produção e sync normal passa; derivação da whitelist (com/sem rota
  default, com/sem IP); verify lê as portas geradas (prober fake) e
  grava resumo com elas quando morto, e falha nomeada sem `.env`;
  checkout fake (clona ausente uma vez, preserva existente, recusa
  diretório alheio); `.conf` de VPN existente preservado. Testes
  preexistentes ajustados só para semear checkout `.git` (nada de rede).
- `TODO.md` — seção PEA1 atualizada no mesmo instante de cada status.

Não tocado de propósito: `src/provision.rs` está nos owner paths como
reuso do `Summary` existente, mas esse `Summary` é o render do reconcile
de boot (topics/subscribers), sem relação com o artefato de um run; o
resumo do run continua sendo `FailureSummary` (Task 4). Forçar reuso ali
poluiria os dois contratos — registrado como decisão para o reviewer.

## Comandos que faltam rodar quando a CPU for liberada

1. `/home/ravi/.cargo/bin/cargo test --test provision_engine`
2. `/home/ravi/.cargo/bin/cargo test --test provision_spec --test run_workspace --test docker_adapter`
3. `/home/ravi/.cargo/bin/cargo test --lib`
4. Suíte completa do manager e `rustfmt --edition 2021 --check` nos tocados.

A primeira compilação/execução precisa confirmar em especial: o padrão
de inicialização condicional do contexto com token em `execute_builtin`,
`Send` do `BuiltinCtx` clonado no seam, e o comportamento do
`TcpHealthProber` contra um listener real (os testes usam fake).

## Ban-list respeitada

Sem compilar/testar/docker; sem push/merge/deploy; media-stack apenas
lido (nenhuma edição lá); sem tocar `/opt/stacks`, `.env` de produção ou
imagens `hub-executor:*`; sem shell/heredoc/expansão de variável — geração
do `.env` é mapa estruturado em Rust, clone é argv tipado; segredo nunca
em argv/log/plano; paths explícitos no commit; nenhum subagent.

## Fix round 1 (review, somente leitura — sem compilar/testar)

1. Important: fileset omite `docker-compose.nginx-conf.yml` (`src/provision_engine.rs:373-384`); setup inclui sempre por último.
2. Important: precedência de produto invertida — `PRODUCT` vence `EVENT_HUB_INPUT_PRODUCT` (`src/provision_engine.rs:407-410`), contrário a `pipeline-provision-stack.sh:188-195`.
3. Important: clone direto no destino (`src/provision_engine.rs:316-319`) deixa resíduo em falha; setup usa staging + limpeza.
4. Important: `ctx.env.clone()` encaminha `GITHUB_TOKEN` também ao Compose (`src/provision_engine.rs:826-832`), além do extraheader do clone.

## Fix round 1 (executor — somente escrita, sem compilar/testar)

**Não verificado — aguardando liberação de CPU.** Nada compilado/testado
nesta rodada; única verificação executada: `git diff --check`.

Correções **escritas**, uma por finding:

1. **Fileset completo:** `anideck_compose_files` agora termina sempre com
   `docker-compose.nginx-conf.yml` (com e sem VPN), espelhando o overlay
   final incondicional do setup. Teste novo asserta a lista/ordem completa
   nos dois modos e que o nginx-conf é o último.
2. **Precedência de produto:** `requested_product` consulta
   `EVENT_HUB_INPUT_PRODUCT` **antes** de `PRODUCT`/`product`, como o
   laço `EVENT_HUB_INPUT_<NOME>` do provision atual. Teste novo com ambos
   setados nos dois sentidos: input `plex` recusa apesar de `PRODUCT=anideck`;
   input `anideck` executa apesar de `PRODUCT=plex`.
3. **Clone com staging:** `checkout_anideck` clona para o irmão
   `anideck.cloning` (removido antes se restar de run anterior) e só
   promove ao destino via rename em sucesso; qualquer falha (clone ou
   rename) remove o staging e o destino parcial nunca aparece — espelha
   o fluxo `.cloning` do setup. Teste novo: cloner fake que falha no
   meio não deixa nem destino nem staging.
4. **Credencial fora do Compose:** nenhum request ao compose usa mais
   `ctx.env.clone()`. O `ProvisionStack` passa exatamente os valores do
   `.env` gerado (sem segredos por construção); sync/verify passam
   `compose_request_env` — valores do `.env` gerado quando presente, ou
   o env do contexto com chaves secretas removidas
   (`GITHUB_TOKEN`, `PLEX_CLAIM`, `*_TOKEN`, `*_SECRET`, `*PASSWORD*`).
   O token segue só no extraheader `GIT_CONFIG_*` do clone. Teste novo:
   o request capturado pelo transporte fake não contém `GITHUB_TOKEN`
   nem o valor do token, e carrega os valores gerados.

Continua **não verificado**: compilação e execução (inclusive o teste do
cloner fake agora exercitando o caminho via staging, e os testes
preexistentes de checkout que passam a promover o staging). Comandos
pendentes são os mesmos da seção anterior quando a CPU for liberada.

## Fix round 2 (re-review) — finding em aberto

1. Important (teste): o código sanitiza sync/verify (`src/provision_engine.rs:836-865,965-1005`), mas o teste que captura o request cobre só `ProvisionStack` (`tests/provision_engine.rs:777-809`). Faltam asserções de sanitização nos requests de sync e verify.

## Fix round 2 (executor — somente escrita, sem compilar/testar)

**Não verificado — aguardando liberação de CPU.** Nada compilado/testado
nesta rodada; única verificação executada: `git diff --check`.

- **Testes escritos:** `sync_request_carries_no_credential` e
  `verify_request_carries_no_credential` executam as ações com o
  transporte fake capturador e um ctx com `GITHUB_TOKEN` + `OTHER_SECRET`
  no env, assertando que o `ComposeRequest` capturado não contém nenhuma
  das chaves nem dos valores dos segredos, enquanto a variável legítima
  (`EXAMPLE`) continua presente. Terceiro teste
  (`sync_and_verify_requests_from_generated_env_carry_no_secret`) cobre a
  branch do `.env` gerado nos dois caminhos, com um token plantado no
  próprio arquivo.
- **Vazamento real encontrado ao escrever o terceiro teste e corrigido:**
  `compose_request_env` devolvia os valores do `.env` sem filtrar — um
  token escrito à mão no arquivo passaria ao compose. Agora a branch do
  `.env` também filtra pelas chaves secretas. Aproveitado o mesmo
  caminho: `is_secret_env_key` trocou sufixo (`_TOKEN`/`_SECRET`) por
  contenção (`TOKEN`/`SECRET`/`PASSWORD`), fechando nomes como
  `API_SECRET_KEY` que antes escapariam na branch de fallback do ctx.
- O caminho do `ProvisionStack` segue intocado (valores gerados, teste
  preexistente cobre).

Continua **não verificado**: compilação e execução destes testes —
comandos pendentes são os mesmos das seções anteriores quando a CPU for
liberada.
