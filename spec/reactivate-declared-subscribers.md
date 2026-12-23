# Spec — Reativar subscriber declarado no reconcile do hub

Worktree: `/home/ravi/projects/.worktrees/nervature-reactivate-declared` (branch `fix/reactivate-declared-subscribers`).

## Problema

O hub faz reconcile da secao `topics` do `events.json` no boot e no `POST /config/reload` via `provision::aplicar`. Quando um subscriber ja existe pelo nome, o reconcile so chama `update_subscriber` se `divergiu(...)` for verdadeiro; `update_subscriber` atualiza campos mas nunca altera `active`. Com `--config-prune`, um subscriber ausente do arquivo e aposentado (`active=0`), e depois, mesmo voltando a ser declarado no arquivo, ele permanece `active=0` para sempre. Isso deixou `anideck-watchdog`, `anideck-airing` e `anideck-api` mortos em producao.

## Requisitos

1. Um subscriber declarado no arquivo de configuracao que exista no banco com `active=0` deve voltar a `active=1` no reconcile, mesmo que nenhum outro campo tenha divergido.
2. A reativacao deve preservar `id`, historico de deliveries, `secret` e todos os campos existentes; nao pode criar linha duplicada.
3. `dry_run=true` deve relatar a mudanca em `Summary` (`subscribers_atualizados >= 1`) sem escrever no banco; o subscriber deve continuar `active=0`.
4. Reaplicar o mesmo arquivo depois da reativacao deve ser idempotente (segunda passada nao muda nada e nao conta atualizacao).
5. Se o subscriber estiver inativo E com campo divergente, a mesma passada deve atualizar os campos e reativar, contando como uma atualizacao.
6. Nao alterar o contrato de prune: subscriber ausente do arquivo com `prune=true` continua sendo aposentado; sem `prune`, nada e aposentado.

## Owner paths

- `src/db/subscribers.rs`
- `src/provision.rs`
- `tests/provision.rs`
- opcionalmente `tests/config_reload.rs` para provar que `POST /config/reload` reativa via `provision::aplicar` (se simples e coerente)
- `TODO.md` (adicionar plano com status)
- `spec/reactivate-declared-subscribers.md` (este spec, atualizar secao de resultado/provas ao final)

## Testes obrigatorios (ANTES / DURANTE / DEPOIS)

Criar testes em `tests/provision.rs` cobrindo:
- ANTES: criar subscriber declarado (`active=1`), rodar `aplicar` com `prune=true` e o subscriber removido do config -> `active=0` no banco.
- DURANTE: rodar `aplicar` com o config completo e `dry_run=true` -> `summary.subscribers_atualizados == 1`, sem escrita, subscriber continua `active=0`.
- DEPOIS: rodar `aplicar` real com o config completo -> `active=1`, mesmo `id`, nenhuma linha duplicada, `summary.subscribers_criados == 0`; segunda passada com mesmo config -> `!summary.mudou()`.
- Caminho combinado: subscriber inativo com campo divergente atualiza campo e `active=1` numa passada.
- Prova negativa: subscriber fora do config continua `active=0` com `prune=true` (regressao do prune).

Rodar `cargo test --test provision` (e se adicionar teste em `config_reload.rs`, `cargo test --test config_reload`). Nao deixar `target/` no repo principal; worktree pode ter target, mas remover/clean ao final se combinado na spec de origem — aqui apenas informe.

## Definicao de pronto

- Testes novos falham antes do fix e passam depois; anotar a prova.
- `cargo test --test provision` verde sem falhas.
- `git diff --check` limpo.
- Commit unico com caminhos explicitos (`git add <paths>`) na branch da worktree, mensagem convencional (ex.: `fix(provision): reactivate declared subscribers on reconcile`).
- Atualizar `TODO.md` com status `done` e provas; atualizar secao de resultado deste spec.
- NAO fazer push, merge nem deploy. Avisar o gestor ao terminar com arquivos alterados, comandos/testes e hash do commit.

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de comecar.


## Resultado

- `src/provision.rs`: `divergiu` inclui `atual.active != 1`; subscriber declarado no arquivo com `active=0` conta como divergencia e entra no mesmo `update_subscriber`, inclusive quando outro campo tambem divergiu (uma atualizacao so).
- `src/db/subscribers.rs`: `update_subscriber` grava `active = 1` no UPDATE da mesma linha; `id`, `secret`, deliveries e demais campos preservados (UPDATE, sem insert).
- Testes novos em `tests/provision.rs`: `subscriber_declarado_volta_a_ser_ativo_apos_prune` (ANTES aposentado com prune, DURANTE dry-run relata `subscribers_atualizados == 1` sem escrever, DEPOIS reativado com mesmo id/secret/delivery e sem duplicata, segunda passada `!mudou()`), `subscriber_inativo_com_campo_divergente_atualiza_e_reativa_numa_passada`, `subscriber_fora_do_config_continua_aposentado_com_prune`.
- Teste unitario em `src/provision.rs`: `subscriber_inativo_contra_file_e_divergencia`.
- Teste opcional em `tests/config_reload.rs`: `reload_reactivates_declared_inactive_subscriber` prova `POST /config/reload` reativando via `provision::aplicar`.
- RED antes do fix: `cargo test --test provision` -> `13 passed; 2 failed; 0 ignored` (falhas `subscriber_declarado_volta_a_ser_ativo_apos_prune` e `subscriber_inativo_com_campo_divergente_atualiza_e_reativa_numa_passada`); log `/tmp/opencode/reactivate-declared-red.log`.
- GREEN depois do fix: `cargo test --test provision` -> `15 passed; 0 failed; 0 ignored`; `cargo test --lib provision` -> `3 passed; 0 failed; 0 ignored`; `cargo test --test config_reload` -> `8 passed; 0 failed; 0 ignored`.
- `git diff --check` EXIT=0. Sem push/merge/deploy.
