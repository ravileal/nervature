# Spec — subnet alocada por run + dirs de download do transmission

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Base: `ebc415b` no nervature / `fc62f23` no media-stack (frente irmã). Falha real do run 32: rede do projeto caiu em `192.168.48.0/20` (sorteio do pool do Docker) e o RPC do transmission respondeu 403 porque o whitelist gerado só cobre `172.*` + prefixo da LAN física; o download nunca entrou e nada caiu em `MEDIA_DIR`.

## Contrato (nervature)

1. **Alocação de subnet por run:** antes do plano, listar as subnets das redes Docker existentes (bollard) e alocar uma `/24` livre do pool `172.28.0.0/16` (carve sequencial a partir de uma base fixa, pulando ocupadas); falha ao listar = erro nomeado fail-closed (mesmo padrão das portas publicadas). Exportar `MEDIA_NET_SUBNET=<cidr>` no `.env` gerado e na requisição do compose.
2. **Whitelist do transmission:** o padrão correspondente à subnet alocada (`<octeto1>.<octeto2>.*`) substitui/contém o genérico `172.*` — whitelist final = `127.0.0.1,::1,<prefixo da subnet alocada>,<prefixo LAN física>` (nada de `192.168.*` amplo). Sem subnet alocada (caminhos que não sobem rede), manter o fallback atual nomeado.
3. **Dirs de download:** `ensure_bind_sources` cria também `<DOWNLOAD_DIR>/complete` e `<DOWNLOAD_DIR>/incomplete` (dirs 0755) antes do up.
4. Testes: alocador escolhe `/24` livre diante de lista fake com ocupadas; whitelist contém o prefixo alocado e não o genérico quando alocado; complete/incomplete existem no instante do `up` na simulação; falha de listagem de redes aborta nomeado antes de qualquer compose.

## Owner paths

- `src/provision_engine.rs`, `src/docker_adapter.rs`
- `tests/provision_engine.rs`, `tests/provision_e2e_sim.rs`, `tests/docker_adapter.rs` (se o alocador morar lá)
- `TODO.md`, `.superpowers/sdd/provision-subnet/report.md`

## Ban-list

Sem push/merge/publish/deploy; sem tocar media-stack (frente irmã muda o compose), `/opt/stacks` real, `.env` de produção ou imagens `hub-executor:*`; sem despachar subagents.

## Aceite

Cinco suítes focadas verdes com contagens medidas; grep final sem `172.*` fixo no caminho de geração da whitelist quando há subnet alocada.
