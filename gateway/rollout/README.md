# Rollout A — gateway sidecar + rotas /32 (anime2)

Caminho intermediario ate o TPROXY dentro do hub (objetivo B). Aqui o hub nao muda:
um **sidecar gateway** divide o netns do `hub`, recebe o trafego dos VIPs via rotas
`/32` injetadas por um **route-init por alvo** e entrega ao backend real.

O que este diretorio entrega:

| Arquivo | Papel |
|---------|-------|
| `docker-compose.hub.yml` | overlay (nao autonomo) com `gateway` + um `route-init-<alvo>` por alvo |
| `targets.anime2.json` | fonte unica dos alvos: nome, IP, VIP, dport, porta/path de health |
| `rollout.sh` | funde overlay + compose real, cria backup/marker e aplica 1 alvo por vez com gate de health |
| `env.example` | variaveis de deploy (imagem, portas, timeouts) |
| `../../tests/rollback_anime2.sh` | prova sintetica completa (ANTES/DURANTE/DEPOIS + fail-closed) |

Nenhum arquivo de `/opt/stacks/anime2` e alterado por este repositorio; o rollout
escreve `<stack>/docker-compose.gateway.yml` + marker e sempre cria backup antes.

## Inventario dos alvos reais (somente leitura)

Coletado com `docker inspect`/`docker ps` em 2026-12-10, stack `anime2`,
rede `anime2_media_net` (`172.23.0.0/16`). Nada foi reiniciado ou alterado.

| Servico compose | Container | IP | Porta | Health |
|-----------------|-----------|----|-------|--------|
| `hub` | `anime2-hub` | `172.23.0.2` | `8095` | `GET /health` (healthcheck do container, 200) |
| `nginx` | `anime2-nginx` | `172.23.0.3` | `80` | `GET /` — **confirmar-com-operador**: nao ha healthcheck no container; status pode ser 200/301/302 conforme host |
| `translator` | `anime2-translator` | `172.23.0.6` | `8080` | `GET /health` (healthcheck do container, 200) |
| `transmission` | `anime2-transmission` | `172.23.0.8` | `9091` | `GET /` — 301 medido pelo operador (aceita 200/301); sem healthcheck no container |
| `anime-tracker` | `anime2-anime-tracker` | `172.23.0.9` | `8481` | `GET /health` (healthcheck do container, 200) |

VIPs propostos (fora da subnet do stack, para a rota `/32` ser o discriminador):
`10.99.0.100` nginx, `10.99.0.101` translator, `10.99.0.102` transmission,
`10.99.0.103` anime-tracker. O operador decide se amplia a lista.

As duas linhas marcadas **confirmar-com-operador** so podem ser verificadas
batendo no servico real; o rollout nao faz isso enquanto nao houver autorizacao
explicita. O teste sintetico usa `health_path`/`health_accept` do mesmo JSON.

## Gate de alvos confirmados

O campo `confirmed` do `targets.anime2.json` e o unico autorizador de execucao:
`--only <alvo>` e `--all` recusam qualquer alvo selecionado com `confirmed`
diferente de `true`, com `alvo nao confirmado: <nome>` antes de qualquer chamada
ao docker. `--only` em alvo confirmado segue permitido mesmo com outros nao
confirmados no mesmo arquivo. Apos a autorizacao do operador em 2026-12-10, os
quatro alvos estao confirmados e o rollout real e sequencial, um alvo por vez;
`--all` nao e usado no anime2.

## Contrato com a F1

O gateway consome `GATEWAY_TARGETS` como JSON:

```json
[{"vip":"10.99.0.100","dport":80,"backend_host":"172.23.0.3","backend_port":80}]
```

- `vip`/`dport` = destino que o cliente usa (regra TPROXY + `original_dst`).
- `backend_host`/`backend_port` = alvo real na rede do stack (DNAT do relay).
- Nada de dport fixo: a lista e a unica fonte. O rollout passa a lista ja
  filtrada por alvo para `ROUTES_<ALVO>` (`<vip>=<hub_ip>`) e mantem
  `VIP/HUB_IP/ROUTE_ENABLE` legados para o proxy de 1 alvo da `develop`.

O compose nao sobe os alvos: `rollout.sh` usa `up -d --no-deps gateway` e
`up -d --no-deps route-init-<alvo>`, entao nenhum container real e recriado.

## Span ingest: token e endpoint

O gateway posta o span no hub com o header `x-mesh-token`. O `rollout.sh`
resolve as duas variaveis antes de renderizar o compose:

- `MESH_TOKEN`: usa o valor do ambiente; se vazio, le
  `MESH_TOKEN_FILE` (default `/home/ravi/.config/event-hub/mesh-token`). Sem
  token o rollout falha fechado (`ROLLOUT_FAIL MESH_TOKEN`), porque o span
  tomaria 401 no hub real e o criterio de aceite do rollout depende dele.
- `GATEWAY_INGEST_URL`: default
  `http://172.23.0.2:8095/trace/spans/ingest` (ingest do hub do anime2).

O log do rollout mostra so `token_sha256=<hex>`; o valor nunca e impresso. O
compose renderizado tambem nao guarda o token: a linha volta para
`${MESH_TOKEN:-}` e o valor entra no `up` a partir do ambiente. O compose real do
stack ja leva o token em outros servicos (comando do hub e `NERVATURE_TOKEN`),
entao a garantia e do bloco `gateway`: ocorrencias alheias sao preservadas e o
rollout aborta apenas se o valor aparecer dentro do `gateway`.
O teste sintetico aponta `GATEWAY_INGEST_URL` para o sink local do proprio proxy
(`127.0.0.1:18082`) e nunca faz POST no ingest real.

## Uso

A cadeia real do anime2 tem 8 arquivos e cada `--base` e validado contra o
diretorio atual: use caminhos absolutos. `--base` e repetivel e a lista abaixo e
a do deploy real:

```bash
STACK=/opt/stacks/anime2
BASES="--base $STACK/docker-compose.yml \
  --base $STACK/docker-compose.headless.yml \
  --base $STACK/docker-compose.hub.yml \
  --base $STACK/docker-compose.anime.yml \
  --base $STACK/docker-compose.ffmpeg.yml \
  --base $STACK/docker-compose.translator.yml \
  --base $STACK/docker-compose.player.yml \
  --base $STACK/docker-compose.nginx-conf.yml"

# 1. inspecionar o plano, sem tocar em nada
gateway/rollout/rollout.sh --stack "$STACK" $BASES --only translator --dry-run

# 2. aplicar UM alvo e validar o health via VIP
gateway/rollout/rollout.sh --stack "$STACK" $BASES --only translator

# 3. ampliar (cada alvo validado antes do proximo; exige todos confirmed)
gateway/rollout/rollout.sh --stack "$STACK" $BASES --all

# 4. desfazer (URL direta: qualquer endpoint saudavel do stack; hub 200)
ROLLBACK_STACK_DIR=/opt/stacks/anime2 \
ROLLBACK_HEALTH_SERVICE=translator ROLLBACK_HEALTH_PORT=8080 \
ROLLBACK_HEALTH_PATH=/health \
ROLLBACK_DIRECT_URL=http://172.23.0.2:8095/health \
gateway/rollback.sh
```

Passar todos os `-f` do deploy real e obrigatorio: `translator` e `anime-tracker`
vivem em overrides, nao no `docker-compose.yml` base.

### O que o rollout grava

- `<stack>/docker-compose.gateway.yml` — compose fundido com valores resolvidos;
- `<stack>/docker-compose.gateway.yml.rollback-<ts>.bak` — estado **sem** gateway
  (o que o rollback restaura); reutilizado nas ampliacoes;
- `<stack>/.gateway-rollout.json` — marker com backup, projeto, rede, alvos e VIPs;
- `<stack>/gateway/` — copia de `hub-proxy.py`, `nftables.conf`, `route-init.sh`
  (backup `gateway.rollback-<ts>.bak` se o diretorio ja existia).

O marker guarda apenas o ultimo `applied_at`: cada ampliacao reescreve o arquivo e
sobrescreve o anterior, entao ele nao e historico por alvo. Ele lista os alvos
declarados, nao os efetivamente roteados — o `--only` limita a validacao, mas o
rollout grava a lista inteira; ao remover um alvo, o `--only` do rollback reduz o
marker e so exige health dos alvos que ainda tem rota medida.

## Gate de health (1 alvo antes de ampliar)

Com `--only <alvo>` o rollout instala a rota e valida
`http://<vip>:<health_port><health_path>` de dentro do netns do alvo. Com `--all`
a sequencia e a mesma alvo a alvo: o primeiro que falhar aborta com
`ROLLOUT_FAIL health ...` e os seguintes nem sobem. O gateway sobe antes, mas
nenhum alvo e dado como pronto sem health 200 (ou status aceito em
`health_accept`).

Nota de dependencia: o health 4/4 dos VIPs so fecha quando o proxy generalizado
da F1 estiver presente. Com o proxy de 1 alvo da `develop`, o teste sintetico
prova o gate: translator valida, o alvo seguinte falha e a ampliacao para.
`tests/rollback_anime2.sh` detecta `GATEWAY_TARGETS` no `hub-proxy.py` e passa a
exigir 4/4 automaticamente.

## Janela de medicao e regra de p99

Ampliacao real e sequencial, um alvo por vez. Entre alvos, publique
`ALVO <nome> CONCLUIDO, JANELA LIVRE` e nao meca latencia durante o `route-init`
de outro alvo: medicao concorrente inflou o p99 para 1.135ms no primeiro par do
translator, sem que o gateway tivesse esse custo. A janela livre e o que permite
a re-verificacao read-only independente sem contaminar a amostra.

Regra de aceite do p99 (ruling do operador em 2026-12-10): o p99 via VIP e
tolerado ate **direto atual + 0.5ms**, com 200 amostras e a leitura por request.
Meça o direto na mesma janela e com o mesmo cliente; um caminho que redireciona
conta **dois requests e dois hops** (`/` -> `/transmission/web/`, por exemplo), e
o delta dobra mesmo quando o custo por hop segue dentro da regra. Nesse caso,
reporte as duas leituras (caminho real com 1 request e caminho com redirect) em
vez de aceitar so a maior.

## Rollback e fail-closed

- O rollback atual e **global**: derruba o gateway e as rotas de todos os alvos e
  restaura o compose do backup. O rollback **por alvo** (`--only <nome>`) esta
  sendo implementado na frente F9 (branch `feat/gw-f9-rollback-only`, fora deste
  worktree); ate ela entrar, um gatilho em um alvo obriga o rollback global.
- Marker ausente: nada foi aplicado, sai com `ROLLBACK_OK skip=no-marker`.
- Marker presente e backup **ausente, vazio ou ilegivel**: `ROLLBACK_FAIL` antes
  de remover container, rota ou nft. Nao existe rollback pela metade.
- Sucesso: rota `/32` removida de cada netns (via sidecar; helper com NET_ADMIN
  se o sidecar ja nao existir), `ip rule iif eth0 to <vip>/32 lookup 100` e
  `ip route local <vip>/32 dev lo table 100` removidos do netns do hub (o hub
  NAO e recriado), tabela `ip hub_gateway` removida, gateway e route-init
  removidos, compose restaurado e sanitizado (sem `NET_ADMIN`, sem sidecars),
  health do servico e URL direta em 200, alvos e hub preservados. O estado do
  netns do hub e re-verificado depois da remocao dos containers (helper efemero)
  e qualquer `ip rule`/rota da tabela 100/tabela nft residual falha o rollback.

## Prova sintetica

`tests/rollback_anime2.sh` sobe uma copia da **forma** do stack (hub + 4 alvos)
em `gw-f2-*` (`172.31/172.32`), nunca em `anime2_*`. Cobre:

- ANTES: direto nos alvos, sem gateway, sem rota, sem NET_ADMIN, VIP inacessivel;
- M2: `--only` e `--all` recusam alvo `confirmed != true` nomeando o alvo e sem
  criar artefato; `--only` em alvo confirmado segue permitido;
- M3: sem token falha fechado antes de container; token do arquivo e do ambiente
  com `token_sha256` no log e valor ausente; `INGEST_URL` default do hub e da
  lane no gateway; compose gerado com placeholder, sem o token; POST no sink
  com token do hub -> 200 e com token errado -> 401;
- M9: compose gerado e backup nascem 0600 (sem bits de grupo/outros) e seguem
  validos no `docker compose config`; o compose original do stack mantem modo e
  hash; o rollback preserva o modo do compose que restaura;
- DURANTE (`--only translator`): rota so no alvo aplicado, health via VIP 200,
  alvos nao aplicados sem rota e sem sidecar, alvos/hub com o mesmo container id;
- gate: ampliacao sem health bloqueia antes do proximo alvo;
- DEPOIS: backup ausente/ilegivel falha fechado; rollback limpo remove rotas,
  containers e nft, mantem alvos com o mesmo id e remove o marker;
- residuos: nenhum container `gw-f2-*`, rede removida, `anime2-*` intacto.

Saida: `PASS n FAIL m` e exit code 0 so com `FAIL=0`. Medido em 2026-12-10:
`RESULT PASS=68 FAIL=0` EXIT=0 com o proxy do repo em duas execucoes limpas;
`RESULT PASS=66 FAIL=0` cross-lane com o proxy generalizado da F1 (o ramo da F1
prova 4/4 VIPs no lugar do gate bloqueado, por isso dois asserts a menos). O
fixture inclui um servico legado com o token literal: prova que o render preserva
ocorrencia alheia e so exige o bloco `gateway` limpo. Para o M9, o teste pina
modo `600` do compose gerado e do backup em DURANTE, e confere que o rollback
nao muda o modo do compose restaurado nem toca o compose original do stack.

## Ressalvas conhecidas

- **M9 — segredo em claro nos arquivos gerados.** O compose gerado preserva os
  tokens literais de servicos pre-existentes do stack (item M8) e o backup
  timestampado carrega o mesmo conteudo; ambos sao gravados com modo `0600`
  pelo rollout. O compose original do stack nao e tocado (modo e hash
  preservados) e o rollback restaura o conteudo mantendo o modo que o arquivo
  tinha; se o arquivo nao existir no restore, assume `0600`. Ainda assim, quem
  tiver leitura como root (ou dono) ve o token: rotacao pelo operador continua
  sendo a unica correcao definitiva para o compose real.
- **M1 — nomes fixos na lane.** Teste e debug usam `gw-f2-rollout`/`gw-f2-net`/
  `gw-f2-*`; duas execucoes simultaneas colidem. A lane e exclusiva: debug
  concorrente precisa de projeto/rede/prefixo proprios.
- **M4 — validacao do compose vem depois da mutacao.** O rollback restaura o
  compose, remove containers e rotas e so entao roda `docker compose config -q`.
  O fail-closed cobre backup ausente, vazio ou ilegivel, nao backup com conteudo
  invalido: se o backup estiver corrompido, o stack fica parado e exige
  restauracao manual do backup.

## Limites declarados

- Nada de push, merge, `/opt/stacks` ou rede/containers do anime2 nesta frente.
- Rollout real no anime2 depende de autorizacao do operador e da F1 mergeada.
- O proxy da `develop` e de 1 alvo; multi-VIP/multi-porta e a F1.

## Rollback por alvo (`rollback.sh --only`)

Quando apenas um alvo precisa sair, use o rollback parcial em vez do global:

```bash
ROLLBACK_STACK_DIR=/opt/stacks/anime2 \
ROLLBACK_HEALTH_SERVICE=translator ROLLBACK_HEALTH_PORT=8080 ROLLBACK_HEALTH_PATH=/health \
ROLLBACK_DIRECT_URL=http://172.23.0.2:8095/health \
ROLLBACK_TARGETS_FILE=gateway/rollout/targets.anime2.json \
gateway/rollback.sh --only translator
```

O que ele desfaz, so daquele alvo: a rota `/32` no netns do alvo, o container
`route-init-<alvo>`, a entrada do VIP em todas as linhas `GATEWAY_TARGETS` do
compose gerado, a entrada no marker (que ganha `updated_at`) e os artefatos
daquele VIP no netns do hub (`ip rule`, rota local da tabela 100). O gateway e
recriado (`--force-recreate`) para o conjunto restante; os outros alvos e o hub
nao sao recriados. Sem `--only`, o comportamento global continua identico.

Regras fail-closed:

- marker ausente: `ROLLBACK_OK skip=no-marker`, nada e tocado;
- backup ausente/vazio/ilegivel: `ROLLBACK_FAIL`, nada e tocado;
- alvo nao listado no marker: `skip=not-applied` (idempotente); com
  `ROLLBACK_TARGETS_FILE`, nome fora do JSON e `ROLLBACK_FAIL alvo desconhecido`;
- alvo declarado no marker mas sem rota `/32` medida (nunca aplicado):
  `skip=not-applied`, sem recriar gateway nem reescrever compose/marker;
- unico alvo com rota `/32` medida: recusa (`use o rollback global`), porque nao
  ha conjunto restante para o gateway servir. A decisao vem da rota medida, nao
  do marker — o rollout grava todos os alvos declarados no marker mesmo
  aplicando um so;
- medicao de rota com falha (rc=2): aborta antes de qualquer mutacao; rota ainda
  presente depois da limpeza tambem falha;
- com `ROLLBACK_TARGETS_FILE`, todo alvo restante com rota medida (aplicado)
  precisa responder health via VIP depois do restart; alvo apenas declarado,
  sem rota, e informado e nao bloqueia.

O marker lista os alvos **declarados** (o rollout grava a lista inteira mesmo
com `--only`), nao um historico por alvo; o `applied_at` original e preservado
e cada remocao grava `updated_at`.

Numeros medidos em 2026-12-10 na lane propria (`gw-f9b-*`, 172.35/172.36):
`RESULT PASS=105 FAIL=0` EXIT=0 em janela limpa; RED antes do fix da review
`PASS=99 FAIL=6` (so asserts novos: menor 1, menor 2 e blocker do ultimo alvo);
regressao da suite com o proxy legado de `a7d9f97` `PASS=68 FAIL=0`; suite com o
proxy generalizado sem a fase F9 `PASS=66 FAIL=0`. Repeticoes durante o rollout
real podem fechar `104/1` com o unico FAIL sendo o assert de evento externo
(`anime2-*` recriado por fora), que falha de proposito nesse caso.

## Modo hub (opcao B): hub Rust como gateway TPROXY

Quando o TPROXY roda no proprio hub (`--gateway-targets`/`--gateway-listen-port`,
schema do plano `docs/superpowers/plans/2026-12-11-hub-tproxy-integration.md`),
nao existe mais o servico sidecar `gateway`; os `route-init-<alvo>` continuam.
O rollback detecta o modo pelo campo `mode` do marker (`hub`; marker antigo sem
o campo continua `sidecar`), entao o mesmo `gateway/rollback.sh` serve aos dois
desenhos.

Marker do modo hub (obrigatorio antes de qualquer rollback B):

```json
{
  "mode": "hub",
  "compose": "docker-compose.hub.yml",
  "backup": "/opt/stacks/anime2/docker-compose.hub.yml.bak-<ts>",
  "project": "anime2",
  "network": "anime2_media_net",
  "hub_service": "hub",
  "hub_ip": "172.23.0.2",
  "targets": ["nginx", "translator", "transmission", "anime-tracker"],
  "vips": {
    "nginx": "10.99.0.100",
    "translator": "10.99.0.101",
    "transmission": "10.99.0.102",
    "anime-tracker": "10.99.0.103"
  }
}
```

O swap da Task 6 deve gravar esse marker em `<stack>/.gateway-rollout.json`
(ou no caminho de `ROLLBACK_MARKER`) junto com o backup; sem ele nao ha rollback
B. Se o marker sumir mas o compose do hub tiver `--gateway-targets` ou
`NET_ADMIN`, o rollback **falha fechado** com `ROLLBACK_WARN`/`ROLLBACK_FAIL`
em vez de anunciar `skip=no-marker`.

Procedimento de swap A -> B (somente com autorizacao expressa do operador):

1. dry-run e backup `docker-compose.hub.yml.bak-<ts>` (mais `.env`, se tocado),
   registrando hashes/modos; originais intocados ate o passo 2.
2. parar o sidecar `gateway` ANTES de recriar o hub (nunca os dois donos do
   listener), adicionar `cap_add: [NET_ADMIN]` e
   `--gateway-targets '<JSON atual>' --gateway-listen-port 18081` ao `hub`,
   remover o bloco do servico `gateway` e recriar somente `hub`.
3. gates: hub healthy com a linha `gateway TPROXY ouvindo` e o numero de alvos;
   health por VIP e direto de cada alvo; span `gateway.hop` com
   `original_dst`/`gateway.backend` por leg via `GET /trace/<id>/spans`; ingest
   com token certo 202 e errado 401; p99 por request dentro de direto +0,5 ms.
   Qualquer gate vermelho dispara o rollback de modo hub imediatamente.

Rollback global em modo hub (`gateway/rollback.sh`, sem `--only`):

- remove os containers `route-init-<alvo>` e restaura o compose timestampado do
  backup (hub sem `NET_ADMIN` e sem flags do gateway);
- recria somente o `hub` e depois recria os alvos (as rotas `/32` morrem com as
  netns dos alvos, sem depender de sidecar);
- valida health direto, ausencia de `NET_ADMIN`/`GATEWAY_TARGETS` no hub e zero
  residuo no netns do hub (`ip rule`, tabela 100, tabela `ip hub_gateway`);
- emite `ROLLBACK_OK mode=hub restored_compose=... targets=[...]`.

`--only <alvo>` em modo hub:

- mede a rota `/32` do alvo (tri-state: presente/ausente/medicao falhou);
  ausente = `skip=not-applied` sem mutar nada; medicao falhou aborta;
- remove a rota do netns do alvo, o `route-init-<alvo>` e a **entrada**
  (`vip` + `dport` do `targets` file; ou `backend_host` quando nao houver
  `dport`) das linhas `GATEWAY_TARGETS` do compose, mantendo irmaos no mesmo
  VIP; sem `ROLLBACK_TARGETS_FILE`, um VIP com mais de uma entrada aborta antes
  de mutar (`VIP compartilhado`);
- aceita as formas reais do compose: env em mapa e em lista
  (`- GATEWAY_TARGETS='[json]'`), `--gateway-targets '<json>'`,
  `--gateway-targets=<json>`, JSON sem aspas e a lista
  `"--gateway-targets", '[json]'` (inclusive JSON escapado), via
  `gateway/compose_targets.py`;
- monta e valida o compose novo (`docker compose config -q`) **antes** de
  remover rota/sidecar; se a escrita ou a validacao falhar, o compose volta ao
  original e nada de rede foi tocado;
- recria somente o hub (o conjunto de alvos mudou), espera
  `gateway TPROXY ouvindo`, confere que o VIP removido sumiu do hub e da netns
  (e que os VIPs restantes continuam la) e valida health via VIP dos alvos
  restantes quando `ROLLBACK_TARGETS_FILE` e' fornecido;
- segunda chamada no mesmo alvo sai `skip=not-applied` sem recriar o hub.

Recuperacao de reboot: o netns do hub nasce limpo; o hub reaplica `ip rule`,
tabela 100 e nft no boot a partir das flags. Se um servico for recriado fora de
um `up` do stack inteiro, o `route-init` correspondente precisa ser reexecutado
(mesma ressalva do modo A).

Fail-closed vale igual nos dois modos: marker ausente `skip=no-marker`; backup
ausente/vazio/ilegivel `ROLLBACK_FAIL` sem tocar em nada; alvo desconhecido com
`ROLLBACK_TARGETS_FILE` falha fechado.

O gate de listener no modo hub aceita apenas a linha do binario Rust
(`gateway TPROXY ouvindo`). A lane sintetica, que roda `hub-proxy.py` na netns
do hub, declara o proprio padrao via `ROLLBACK_HUB_READY_PATTERN`.

Prova sintetica: `RUN_HUB_MODE_ROLLBACK=1 bash tests/rollback_anime2.sh` monta a
lane em modo hub (hub com cap/flag e efeito de rede simulado na lane, dois
`route-init`) e cobre global, `--only` por env e por flag em lista, irmaos no
mesmo VIP, idempotencia, alvo desconhecido e backup ausente. O binario real do
hub e' exercitado em `tests/gateway_tproxy.sh`.

## Checklist G — swap A -> B e recuperacao (auditado)

Esta lista fecha o que a Task 6 exige antes de tocar o anime2. Cada item tem
comando/verificacao; gate vermelho interrompe o swap.

**G1. Blackhole dos VIPs enquanto o hub esta fora.** As rotas `/32` apontam
para o hub; sem gateway de pe, o trafego dos VIPs fica em **blackhole** (nao cai
no backend). Isso e' esperado e so sai com hub de volta ou rollback. Nao trate
timeout nos VIPs como "stack caiu": cheque `anime2-hub` e o rollback.

**G2. Parar o sidecar ANTES de recriar o hub** (nunca dois donos do listener):

```bash
cd /opt/stacks/anime2
docker compose -p anime2 stop gateway
docker inspect -f '{{.State.Running}}' anime2-gateway   # precisa imprimir false
```

O fileset real e' **multi-arquivo**: `docker-compose.hub.yml` sozinho nao resolve
(os `route-init` dependem de servicos do base e a rede `media_net` esta no base),
entao `cd` no stack dir + auto-discovery do `COMPOSE_FILE` do `.env` e' a forma
valida. O mesmo vale para o rollback: ele resolve o compose pelo `COMPOSE_FILE`
do `.env`; `ROLLBACK_COMPOSE_FILES` (lista separada por `:`) sobrescreve quando o
stack nao tiver `.env`.

**G3. Gates numerados (pare no primeiro vermelho).**

1. Hub healthy e log `gateway TPROXY ouvindo ... targets=4`:
   `docker exec anime2-hub curl -fsS http://127.0.0.1:8095/health` e
   `docker logs anime2-hub 2>&1 | grep -F 'gateway TPROXY ouvindo'`.
2. Health por VIP (4/4) e direto (4/4): nginx `GET /` (aceita 200/301/302),
   translator `GET /health`, transmission `GET /transmission/web/`,
   anime-tracker `GET /health`; e os mesmos paths direto no IP do backend.
3. Span 4/4 legs: request com `traceparent` por cada VIP e
   `GET /trace/<id>/spans` (header `x-mesh-token`) com `gateway.hop`,
   `service=nervature-hub-gateway`, `original_dst` e `gateway.backend` corretos.
4. Ingest: `POST /trace/spans/ingest` com token certo -> 202; token errado -> 401.
5. Regressao de legs: ao aplicar o alvo N, o span do alvo N-1 continua saindo.
6. p99 por request com 200 amostras dentro de direto + 0,5 ms.

**G4. Pos-reboot: subir o STACK COMPLETO**, nao so o hub:

```bash
cd /opt/stacks/anime2
docker compose -p anime2 up -d
```

Recriar so `hub` nao recria as rotas `/32` (elas vivem na netns dos alvos via
`route-init`). Sem o `up -d` completo, os VIPs ficam em blackhole (G1).

**G5. Re-run manual do route-init** quando um servico for recriado fora de um
`up` do stack inteiro (`route-init` compartilha a netns do alvo):

```bash
cd /opt/stacks/anime2
docker compose -p anime2 up -d --force-recreate route-init-<alvo>
docker exec <container route-init-<alvo>> ip route show <vip>/32
```

**G6. Marker lista so os alvos APLICADOS e VIPs casam com o JSON.** O campo
`targets` nao pode ter alvo que nunca recebeu rota, e `vips[alvo]` tem de ser
igual ao `vip` da entrada correspondente no `GATEWAY_TARGETS`:

```bash
python3 - <<'PY'
import json, re
marker = json.load(open('/opt/stacks/anime2/.gateway-rollout.json'))
compose = open('/opt/stacks/anime2/docker-compose.hub.yml').read()
# Aceita as duas formas do swap: flag --gateway-targets '[...]' ou env
# GATEWAY_TARGETS: '[...]'.
m = re.search(r"--gateway-targets[^[]*(\[.*?\])", compose) or \
    re.search(r"GATEWAY_TARGETS:[^[]*(\[.*?\])", compose)
if not m:
    raise SystemExit("GATEWAY_TARGETS nao encontrado (flag ou env) no compose")
items = json.loads(m.group(1).replace('\\"', '"'))
vips = {i['vip'] for i in items}
assert set(marker['vips'].values()) <= vips, (marker['vips'], vips)
print('marker ok:', marker['targets'], marker['vips'])
PY
```

**G7. Gate vermelho: registre o numero e o valor medido ANTES do rollback**
(ex.: `gate 6 p99=1,9ms direto=0,7ms`), anexe ao relatorio e so entao rode o
rollback de modo hub.

**G8. O rollback global em modo hub restaura o compose A (sidecar) mas NAO liga
o sidecar.** Para voltar ao desenho A de verdade, rode o rollout A de novo
(`gateway/rollout/rollout.sh --only <alvo>` por alvo, na ordem do
`targets.anime2.json`); sem isso, os VIPs seguem em blackhole (G1).

Se uma falha do `--only` acontecer **depois** de remover rota/route-init e
recriar o hub com o conjunto menor, restaurar compose+marker nao desfaz a rede:
reaplique o alvo (rollout A) ou rode o rollback global. Um rerun do `--only`
vera a rota ausente e saira `skip=not-applied`.

**G9. Exemplo de `--only` com `ROLLBACK_TARGETS_FILE`** (obrigatorio para cortar
a entrada certa quando um VIP tiver mais de um dport):

```bash
ROLLBACK_STACK_DIR=/opt/stacks/anime2 \
ROLLBACK_MARKER=/opt/stacks/anime2/.gateway-rollout.json \
ROLLBACK_PROJECT=anime2 \
ROLLBACK_NETWORK=anime2_media_net \
ROLLBACK_TARGETS_FILE=/home/ravi/projects/nervature/gateway/rollout/targets.anime2.json \
ROLLBACK_HEALTH_SERVICE=translator \
ROLLBACK_HEALTH_PORT=8080 \
ROLLBACK_HEALTH_PATH=/health \
ROLLBACK_DIRECT_URL=http://172.23.0.9:8481/health \
bash gateway/rollback.sh --only nginx
```

## Captura east-west por IP real (complete tracing, Task 2)

Alem dos VIPs, o gateway pode capturar legs east-west endereçadas ao **IP real** de
um peer. `PEER_ROUTES="<ip>=<hub_ip> ..."` no `route-init-<alvo>` injeta uma rota
`/32` para cada peer via hub, alem da rota propria do alvo; a validacao e' a mesma
de `ROUTES` e roda **antes** de qualquer `ip` (entrada malformada = `ROUTE reject`,
rc=1, nenhuma rota parcial). Re-run e' idempotente (`ip route replace`).

Allowlist inicial (decisao do operador, nunca 51413/midia):

| peer | ip | porta | papel |
|---|---|---|---|
| hub | 172.23.0.2 | 8095 | API/ingest do hub |
| nginx | 172.23.0.3 | 80 | ingress HTTP |
| translator | 172.23.0.6 | 8080 | traducao (app) |
| transmission | 172.23.0.8 | 9091 | RPC (app) |
| anime-tracker | 172.23.0.9 | 8481 | API (app) |

Blast radius: enquanto o hub estiver fora, legs capturados (somente as portas da
allowlist) ficam em blackhole ate o hub voltar ou o flag de captura ser desligado;
trafego direto e midia/P2P (51413) nao passam pelo hub e nao sao afetados. Toda
mudanca de allowlist exige a entrada correspondente no inventario
(`spec/23-complete-tracing-inventory.md`).

Executor: o entrypoint (`docker/hub-executor-ingest.py`) le `GATEWAY_PEER_ROUTES`
e faz `ip route replace <ip>/32 via <hub>` best-effort; sem `ip` ou sem
`NET_ADMIN` ele loga `setup warn reason=...` e a task segue (legs degradam, a task
nunca falha). O spawn do hub adiciona `NET_ADMIN` + `GATEWAY_PEER_ROUTES` somente
quando `GATEWAY_PEER_ROUTES` esta configurado no processo do hub (vazio = captura
off; a Task 1 pode alimentar o campo a partir de `--gateway-capture`).

Template: `gateway/rollout/docker-compose.hub.yml` passa `PEER_ROUTES` para os
quatro `route-init-<alvo>`; o compose de producao deve exportar a lista completa
dos peers da allowlist. SSE/streaming e transferencia de arquivos continuam fora
do escopo de captura.
