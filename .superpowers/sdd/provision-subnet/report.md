# Report — frente `provision-subnet` (subnet alocada por run + dirs do transmission)

Base `ebc415b`, branch `feat/provision-subnet`, worktree
`.worktrees/nervature-provision-subnet`. Um escritor, sem push/merge/
publish/deploy, sem tocar media-stack, `/opt/stacks` real, `.env` de produção
ou imagens `hub-executor:*`; sem subagents.

## Resultado medido

Cinco suítes focadas, um comando, EXIT=0 — **131 passed, 0 failed**:

| suite | passed | failed |
|---|---|---|
| `provision_engine` | 70 | 0 |
| `provision_spec` | 24 | 0 |
| `provision_e2e_sim` | 10 | 0 |
| `run_workspace` | 12 | 0 |
| `docker_adapter` | 15 | 0 |

Contagens da base para o mesmo conjunto: engine 66, spec 24, e2e 10,
run_workspace 12, docker_adapter 13 = 125. Delta: +4 no engine e +2 no
docker_adapter (os testes pedidos pelo contrato).

`git diff --check` EXIT=0.

## Contrato implementado

**Alocação de subnet por run (antes do plano, fail-closed).**
Em `src/docker_adapter.rs`: `CidrV4` (parse/normalização/overlap),
`allocate_media_subnet` (pool fixo `172.28.0.0/16`, carve sequencial de `/24`
pulando qualquer rede ocupada que sobreponha, exaustão com erro nomeado) e
`NetworkSubnetSource` + `DockerNetworkSubnets` (lista as redes via bollard
`list_networks`, coleta os `IPAM.Config[].Subnet` IPv4). Em
`src/provision_engine.rs`: `apply_media_net_subnet` grava o `/24` alocado em
`BuiltinCtx.media_net_subnet`; erro ao listar é erro nomeado fail-closed
(mesmo padrão de `apply_published_ports`). O seam `src/pipelines.rs` chama
`apply_media_net_subnet` com o socket do daemon antes de `execute_builtin`
(portanto antes do plano e de qualquer compose).

**Whitelist do transmission.** `derive_whitelist_for_subnet` monta
`127.0.0.1,::1,<prefixo da subnet alocada>[,<prefixo LAN /24>]`, onde o
prefixo alocado é `<octeto1>.<octeto2>.*` (`subnet_whitelist_prefix`), sem o
`172.*` genérico e sem alargar a LAN para `192.168.*`. Sem subnet alocada
(caminhos que não sobem rede), mantém `WHITELIST_FALLBACK`
(`127.0.0.1,::1,172.*`) e o comportamento histórico. `MEDIA_NET_SUBNET=<cidr>`
é escrito no `.env` gerado e chega às requisições compose (`config` e `up`)
pelo env derivado do `.env`.

**Dirs de download.** `ensure_bind_sources` cria, além de `DOWNLOAD_DIR`,
`<DOWNLOAD_DIR>/complete` e `<DOWNLOAD_DIR>/incomplete` como diretórios 0755
antes de `up`.

## Prova por item de aceite

- **Alocador escolhe /24 livre diante de lista fake com ocupadas.**
  `subnet_allocator_carves_free_slash_24_skipping_occupied` (ocupadas
  `172.28.0/24`, `172.28.1/24`, `192.168.48.0/20`, `172.28.4.0/23` →
  `172.28.2.0/24`; +`2`/`3` ocupadas pula o `/23` 4–5 e escolhe
  `172.28.6.0/24`; `/16` inteiro → erro `exhausted`).
  `cidr_parse_normalizes_and_overlap_is_bidirectional` cobre normalização e
  overlap bidirecional. `network_subnet_application_allocates_free_slash_24_from_fake_list`
  cobre o apply no engine.
- **Whitelist contém o prefixo alocado e não o genérico quando alocado.**
  `whitelist_with_allocated_subnet_replaces_generic_172`:
  `127.0.0.1,::1,172.28.*,192.168.1.*`, negativo para `,172.*` e para
  `192.168.*`; sem LAN `127.0.0.1,::1,172.28.*`; sem subnet mantém
  `127.0.0.1,::1,172.*,192.168.1.*`.
  `provision_with_allocated_subnet_exports_it_and_derives_whitelist` mede o
  `.env` (`MEDIA_NET_SUBNET=172.28.9.0/24`, `WHITELIST` sem `,172.*`),
  `settings.json` com a whitelist e `MEDIA_NET_SUBNET` nas duas requisições
  compose. No E2E simulado: `.env` e requisições com
  `MEDIA_NET_SUBNET=172.28.1.0/24` e whitelist `172.28.*` sem `,172.*`.
- **complete/incomplete existem no instante do `up` na simulação.**
  `UpSnapshot` do `provision_e2e_sim` agora mede
  `download_complete_is_dir` e `download_incomplete_is_dir` no interior do
  `run_compose` de `up` (positivo nos dois; `all_ready` falha se ausentes);
  o modo 0755 dos dois dirs é afirmado após o provision.
- **Falha de listagem de redes aborta nomeado antes de qualquer compose.**
  `network_subnet_failure_fails_closed_before_any_compose_call`: erro contém
  `network subnets` e `failing closed`, nenhuma requisição enviada,
  `media_net_subnet` permanece `None`.

## Grep final — caminho da whitelist com subnet alocada sem `172.*` fixo

```
$ awk '/pub fn subnet_whitelist_prefix/,/^}/' src/provision_engine.rs | grep -c '172\.\*'
0
$ awk '/fn whitelist_for/,/^}/' src/provision_engine.rs | grep -c '172\.\*'
0
$ awk '/Some\(subnet\) => \{/,/^        \}/' src/provision_engine.rs | grep -c '172\.\*'
0
$ grep -n "172\.\*" src/provision_engine.rs
100:pub const WHITELIST_FALLBACK: &str = "127.0.0.1,::1,172.*";
360:/// the generic `172.*`.
368:/// generic `172.*` and the final list is
370:/// documented fallback keeps the historical `172.*` entry.
401:            Some(lan) => format!("127.0.0.1,::1,172.*,{lan}"),
408:/// not bring a Docker network up): keeps the historical `172.*` entry.
```

As únicas ocorrências em runtime são o fallback nomeado
(`WHITELIST_FALLBACK`) e o ramo `None` de `derive_whitelist_for_subnet`
(legado sem subnet); o ramo alocado, `subnet_whitelist_prefix` e
`whitelist_for` não contêm `172.*`.

## Arquivos

- `src/docker_adapter.rs`, `src/provision_engine.rs`, `src/pipelines.rs`
  (wiring do seam com socket para a alocação fail-closed)
- `tests/docker_adapter.rs`, `tests/provision_engine.rs`,
  `tests/provision_e2e_sim.rs`
- `TODO.md`, `docs/superpowers/specs/2026-12-13-provision-subnet.md`, este
  report

## Pendências / concerns

- `src/pipelines.rs` não estava listado em Owner paths, mas é o único ponto
  com o socket do daemon; recebeu só o wiring (`media_net_subnet: None` no
  literal + chamada `apply_media_net_subnet` ao lado de
  `apply_published_ports`). Sem isso o alocador não rodaria em produção.
- A frente irmã no media-stack precisa consumir exatamente
  `MEDIA_NET_SUBNET` no IPAM do compose; até o merge dela, o valor é
  exportado mas o compose antigo ignora.
- Reviewer separado ainda não rodou (fora deste despacho).

## Fix round 2 (run real 33 — pool esgotado)

1. O pool fixo `172.28.0.0/16` estava inteiro tomado pela rede órfã `media-stack-15_media_net` (Docker atribui /16 por rede), então todo /24 candidato colidia e o run 33 falhou com "exhausted" antes de qualquer efeito. Redes órfãs removidas pelo gestor. Correção estrutural: alocar um `/16` livre dentro de `172.16.0.0/12` (segundo octeto 16..31, primeiro sem overlap), não /24s dentro de um único /16.

### Resolução da rodada 2 (medida)

- `MEDIA_NET_SUBNET_POOL` passou a `172.16.0.0/12` e `MEDIA_NET_SUBNET_PREFIX`
  a `16`; `allocate_media_subnet` itera o segundo octeto `16..=31`
  (`172.<n>.0.0/16`) e devolve o primeiro sem overlap com qualquer subnet
  existente. Todos os 16 tomados = erro nomeado
  `no free /16 subnet remains in the media network pool 172.16.0.0/12 (exhausted)`,
  sem fallback.
- `MEDIA_NET_SUBNET` agora carrega o `/16` alocado; o whitelist continua
  derivando `<octeto1>.<octeto2>.*` da subnet alocada (sem `172.*` genérico
  no caminho alocado).
- Testes atualizados/medidos: `subnet_allocator_carves_free_slash_16_skipping_occupied`
  (vizinhos `172.16/16` e `172.17/16` pulados → `172.18.0.0/16`; um único
  `172.18.5.0/24` bloqueia o `/16` inteiro → `172.19.0.0/16`; `172.32.0.0/16`
  fora do pool não bloqueia; só os 16 `/16` juntos esgotam, e com 15 ainda
  aloca o livre); `whitelist_with_allocated_subnet_replaces_generic_172` com
  `/16` `172.20.0.0/16` → `127.0.0.1,::1,172.20.*,192.168.1.*` (negativo
  para `,172.*` e `192.168.*`); `provision_with_allocated_subnet_exports_it_and_derives_whitelist`
  com `MEDIA_NET_SUBNET=172.21.0.0/16`; apply do engine com `/16` ocupado e
  `/24` parcial → `172.18.0.0/16`; sim E2E com `MEDIA_NET_SUBNET=172.19.0.0/16`
  e whitelist `172.19.*`.
- Cinco suítes focadas, um comando, EXIT=0 — **131 passed, 0 failed**
  (`provision_engine` 70/0, `provision_spec` 24/0, `provision_e2e_sim` 10/0,
  `run_workspace` 12/0, `docker_adapter` 15/0). `git diff --check` EXIT=0.
  Grep do ramo alocado (`subnet_whitelist_prefix`, `whitelist_for`, ramo
  `Some(subnet)`) continua com 0 ocorrências de `172.*`.
