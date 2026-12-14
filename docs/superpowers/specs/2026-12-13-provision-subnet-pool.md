# Spec — pool de subnets maior + reuso da subnet do run no seam

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Falha real do run 40: `sync-stack` morreu com `no free /16 subnet remains in the media network pool 172.16.0.0/12 (exhausted)` depois de o provision ter alocado a última `/16` livre (`172.31`). Duas causas: (1) o pool de dezesseis `/16` esgota com o histórico de redes Docker do host; (2) o seam realoca a cada stage, queimando uma segunda `/16` no sync em vez de reusar a do run.

## Contrato

1. **Reuso antes de alocar:** no seam (`apply_media_net_subnet`), se o `.env` já gerado na raiz do run contiver `MEDIA_NET_SUBNET`, reusá-lo sem listar redes nem alocar outra — sync/verify/teardown do mesmo run usam a subnet do provision. Ausente no `.env`, alocar como hoje.
2. **Pool expandido:** esgotadas as `/16` de `172.16.0.0/12`, alocar `/16` livres de `10.0.0.0/8` (segundo octeto 0..255, primeiro sem overlap com qualquer subnet existente — incluindo redes `/20`/`/24` já tomadas). Whitelist deriva o prefixo da subnet efetivamente alocada nos dois casos; erro nomeado só se nenhum candidato servir nos dois pools.
3. Testes: seam com `.env` prévio não chama o alocador e mantém a subnet; alocador pula `/16` ocupadas de `172.*` e cai para a primeira `/16` livre de `10.*`; overlap parcial (ex. `/24` existente dentro da candidata) conta como ocupada; exaustão total nomeada.

## Owner paths

- `src/provision_engine.rs`, `src/docker_adapter.rs`, `src/pipelines.rs` (só o ponto de reuso no seam)
- `tests/provision_engine.rs`, `tests/provision_e2e_sim.rs`, `tests/docker_adapter.rs`
- `TODO.md`, `.superpowers/sdd/provision-subnet-pool/report.md`

## Ban-list

Sem push/merge/publish/deploy; sem tocar media-stack (frente irmã), `/opt/stacks` real, imagens `hub-executor:*`; sem despachar subagents.
