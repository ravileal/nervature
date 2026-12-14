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

## Fix round 2 (review)

1. Important: bind `transmission/config` (docker-compose.yml:38) ausente no clone limpo — setup cria a pasta e renderiza `settings.json` do template com whitelist/VPN_PROXY substitution.
2. Critical p/ próximo run: `nginx/nginx.generated.conf` não é rastreado; setup gera pela cadeia §5b (player→lan-domain→headless→netns sed) e o fileset sempre monta esse arquivo.
3. Partial: `VPN_CONF` customizado divergindo de warp.conf existente deve abortar nomeadamente (setup.sh:1037-1047), nunca ignorar em silêncio.

## Fix round 2 (executor — medido)

- **Settings do Transmission (`ensure_transmission_settings`):** cria
  `transmission/config/`; ausente, gera `settings.json` de
  `transmission/settings.template.json` substituindo
  `__LAN_WHITELIST__` pela whitelist do plano e `__VPN_PROXY__` pelo
  proxy do perfil (vazio em gluetun/netns como o setup; fora dele,
  `VPN_PROXY` do ctx ou o default do setup `socks5h://vpn:1080` —
  fonte documentada no código). Existente é preservado.
- **Conf do nginx (`ensure_nginx_conf`, cadeia §5b do perfil):** base
  `nginx/nginx.conf` → player só com `PLAYER=1` → lan-domain só com
  `LAN_DOMAIN`/`VPN_DOMAIN` não vazios (env `LAN_DOMAIN_SUFFIX=""`
  explícita, args posicionais como no shell) → headless sempre →
  netns: reescrita do upstream `transmission:9091`→`vpn:9091` em Rust ao
  gravar `nginx/nginx.generated.conf` (sem netns, cópia). Todo passo
  python via `ArgvRunner` (argv, sem shell); saída inexistente ou exit
  ≠ 0 = erro nomeado **antes** de `config`/`up` (cai no summary do act).
  Ordem no `provision_pre_up_artifacts`: events → binds → vpn →
  transmission → nginx, tudo antes do compose.
- **`VPN_CONF` divergente:** ramo customizado de `ensure_vpn_warp_conf`
  reestruturado — fonte customizada resolvida primeiro; destino em
  `vpn/` existente com conteúdo diferente (bytes) aborta nomeadamente
  sem sobrescrever e sem imprimir conteúdo; idêntico segue preservado;
  ausente copia com permissão `600` (unix). O teste preexistente que
  pinava “preserva e segue” no divergente foi substituído pelo contrato
  novo (divergente falha; idêntico segue).
- **Testes:** `FakeArgvRunner`/`SimArgvRunner` ganharam renders de conf
  (cópia input→output, stub quando falta input); `make_ctx` e o
  `setup_source` da simulação semeiam template + `nginx.conf`; o
  `UpSnapshot` da simulação agora também captura, no instante do `up`,
  upstream `vpn:9091` no conf gerado e settings sem placeholders com a
  whitelist do `.env`. Casos novos na simulação: falha do render
  headless → erro nomeado + summary, zero compose, sem `.env` nem conf
  gerado; VPN_CONF divergente → erro nomeado, arquivo preservado, zero
  compose (e idêntico → sucesso na mesma raiz).
- **Medido:** `cargo test --test provision_e2e_sim` 7/0 e as cinco
  suítes focadas juntas **EXIT=0 — 90 passed / 0 failed**
  (provision_engine 40, provision_spec 19, docker_adapter 12,
  run_workspace 12, provision_e2e_sim 7). `git diff --check` limpo.

## Fix round 3 (executor — medido)

- **Permissão 0600 propagada:** erro de `set_permissions(0o600)` ao copiar
  conf customizado vira erro nomeado do act (summary, zero compose) em vez
  de `let _`. Teste de permissão final `0600` no conf copiado (unix) na
  simulação.
- **`ensure_bind_sources` refeita como passada única sobre valores
  resolvidos** (o mapa do `.env` gerado, calculado antes dos artefatos):
  `MEDIA_DIR`/`DOWNLOAD_DIR`/`ANIME_DATA` dos valores efetivos (relativos
  resolvem contra a raiz), `HUB_DATA` do ctx ou default `./hub-data`,
  `vpn`, JSON binds — sem lista fixa de nomes (constante
  `BIND_SOURCE_DIRS` removida). Pré-up agora roda com os valores já
  calculados e grava o `.env` só depois dos artefatos passarem.
- **Bootstrap absoluto pré-checado:** `HUB_EXECUTOR_BOOTSTRAP_DIR` do ctx
  ou default `/var/lib/nervature/executor-bootstrap` precisa existir como
  diretório no host; ausente = erro nomeado pré-up (nunca criado fora da
  raiz, nunca deixado ao daemon). Relativo resolve contra a raiz.
- **Testes:** simulação assere no instante do `up` que
  `MEDIA_DIR`/`DOWNLOAD_DIR` (removidos da fixture antes do provision:
  quem cria é o engine) e o `ANIME_DATA` customizado relativo existem
  como diretórios; bootstrap ausente (path injetado inexistente) aborta
  nomeado com zero compose; unitário novo para `ANIME_DATA` absoluto
  customizado. Um teste preexistente usava `/data/media` fictício como
  input — com a criação real de diretórios ele passou a escrever fora do
  tempdir; fixture corrigida para caminho no tempdir (asserções iguais).
- **Medido:** cinco suítes EXIT=0 — **92 passed / 0 failed**
  (provision_engine 41, provision_spec 19, docker_adapter 12,
  run_workspace 12, provision_e2e_sim 8). `git diff --check` limpo.

## Fix round 3 (re-review)

1. Parcial: `set_permissions(0600)` do conf copiado tem erro ignorado (`src/provision_engine.rs:1410-1414`) — propagar erro nomeado.
2. Needs fixes: bind-sources sem garantia — `MEDIA_DIR`/`DOWNLOAD_DIR` default `<run_root>/media[/downloads]` não criados pré-up (:765-776); `ANIME_DATA` customizado escapa da garantia fixa `./anime-data`; bind absoluto de bootstrap (`docker-compose.hub.yml:228`) não preparado/conferido pelo engine.

## Fix round 4 (re-review)

1. `HUB_DATA` customizado é criado da ctx mas não entra no `.env` gerado — compose usa o default `./hub-data`. Mesmo para `HUB_EXECUTOR_BOOTSTRAP_DIR` customizado.
2. `resolve_bind_dir` não contém valores relativos: `..` escapa da raiz do run; a passada cria dirs absolutos/customizados fora dela sem política explícita.

## Fix round 4 (executor — medido)

- **Writer do `.env`:** `HUB_DATA` e `HUB_EXECUTOR_BOOTSTRAP_DIR`
  customizados (ctx ou forma `EVENT_HUB_INPUT_*`) são gravados com o
  valor exato no `.env` gerado, para o compose interpolar o mesmo path
  que a passada de bind-sources preparou/conferiu. Sem customização,
  ambas as chaves são omitidas e os defaults do compose valem. A passada
  lê esses valores do mapa gerado primeiro (fonte única), com fallback
  ao ctx/default.
- **Contenção de relativos:** `resolve_bind_dir` passou a
  `Result<PathBuf>` — relativo é normalizado lexicalmente
  (`run_workspace::normalize_lexical`, agora `pub(crate)`) sobre
  `run_root.join(rel)` e rejeitado nomeadamente se escapar da raiz, sem
  criar nada; retorno é o path normalizado. Absolutos só passam pelas
  chaves de operador documentadas no código (`MEDIA_DIR`,
  `DOWNLOAD_DIR`, `ANIME_DATA`, `HUB_DATA`); o bootstrap absoluto segue
  check-only (nunca criado), agora também contido se relativo.
- **Testes:** unitário novo com ambos customizados (`.env` contém os
  valores exatos; `custom-hub-data` criado na raiz, default `hub-data`
  não criado, bootstrap conferido) e unitário de escape
  (`ANIME_DATA=../escape` → erro nomeado, summary, zero compose, nada
  criado fora da raiz). `MEDIA_DIR` absoluto em tempdir segue aceito
  (testes preexistentes).
- **Medido:** cinco suítes EXIT=0 — **94 passed / 0 failed**
  (provision_engine 43, provision_spec 19, docker_adapter 12,
  run_workspace 12, provision_e2e_sim 8). `git diff --check` limpo.

## Fix round 5 (re-review)

1. Contenção lexical não basta: symlink intermediário dentro da raiz pode redirecionar `create_dir_all` para fora (`src/provision_engine.rs:1439-1441`). Antes de criar, canonicalizar o ancestral existente mais próximo e conferir contenção no root canônico; divergência = erro nomeado sem criar nada.

## Fix round 5 (executor — medido)

- **Contenção canônica em duas camadas** (`ensure_bind_dir_contained`, aplicada
  a toda criação de bind-source lexicalmente dentro da raiz na passada —
  relativos resolvidos e absolutos internos gerados; absolutos de operador
  fora da raiz e o bootstrap check-only mantêm a política aprovada):
  antes de criar, canonicaliza a raiz e o ancestral existente mais próximo
  do alvo e exige `canonical_ancestor.starts_with(canonical_root)` —
  divergência (incl. symlink intermediário para fora) é erro nomeado sem
  criar nada; ancestral não canonicalizável (dangling) também recusa.
  Depois do `create_dir_all`, canonicaliza o alvo final e reconfirma; em
  escape pós-criação remove apenas o diretório que esta chamada criou
  (conteúdo pré-existente intocado) e recusa nomeadamente.
- **Testes:** symlink dentro da raiz apontando para tempdir externo +
  `ANIME_DATA=link-out/subdir` → erro nomeado “escapes the run root”,
  summary persistido, zero compose, nada criado fora; symlink interno
  resolvendo dentro da raiz (`link-in/sub` → `real-data/sub`) aceito e
  criado através dele. (A primeira versão do teste de escape colocou o
  alvo *dentro* da raiz e passou — fixture corrigida para tempdir
  separado, fora da raiz.)
- **Medido:** cinco suítes EXIT=0 — **96 passed / 0 failed**
  (provision_engine 45, provision_spec 19, docker_adapter 12,
  run_workspace 12, provision_e2e_sim 8). `git diff --check` limpo.

## Fix round 6 (re-review)

1. Pós-check de contenção remove só o diretório final e ignora erro de limpeza; diretórios aninhados criados pelo `create_dir_all` podem sobrar e um criador concorrente pode ter o diretório removido. Registrar exatamente os segmentos ausentes antes de criar e remover só esses (mais profundo primeiro, `remove_dir`); erro de limpeza entra na mensagem sem mascarar o erro primário.

## Fix round 6 (executor — medido)

- **Segmentos registrados antes de criar:** a caminhada ao ancestral
  existente agora acumula a lista exata de segmentos ausentes
  (mais profundo primeiro), que é a única lista candidata à limpeza —
  nada pré-existente entra nela.
- **Limpeza pós-escape precisa:** em escape tardio,
  `remove_created_bind_segments` remove somente esses segmentos com
  `remove_dir` (mais profundo primeiro); falhas de remoção (ex.:
  diretório não vazio — inclusive conteúdo colocado por ator concorrente
  depois da caminhada) entram na mensagem de erro de contenção sem
  mascarar o erro primário, e nada além dos segmentos registrados é
  tocado. O raciocínio (empty-only como proteção de conteúdo alheio)
  está documentado na função.
- **Testes:** unitário novo exercitando a limpeza registrada — dois
  níveis aninhados removidos com o pai pré-existente intacto; segmento
  pré-existente com conteúdo preservado enquanto os ausentes abaixo
  dele somem; segmento não vazio reporta erro e o conteúdo alheio
  sobrevive.
- **Medido:** cinco suítes EXIT=0 — **97 passed / 0 failed**
  (provision_engine 46, provision_spec 19, docker_adapter 12,
  run_workspace 12, provision_e2e_sim 8). `git diff --check` limpo.
