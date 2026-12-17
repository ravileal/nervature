Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de comecar.

# 38 — First install/partial destination: rollback nao chama restore-up contra diretorio vazio nem usa projeto efemero

## Bug medido (maquina limpa, Directory=/home/myuser/Desktop, run 5)

```
stage 'sync-stack': hub did not become healthy within 120s (deadline hub-health); containers tried: media-stack-a8fac251-hub, media-stack-a8fac251-hub-1
production sync failed after writing /home/myuser/Desktop/media-stack-a8fac251; rollback restored every replaced file;
destination restore up failed: bringing up the destination stack in /home/myuser/Desktop/media-stack-a8fac251 (project media-stack-5) exited 1:
open /home/myuser/Desktop/media-stack-a8fac251/docker-compose.yml: no such file or directory
```

Causa raiz atual (`src/provision_engine.rs`):
- Em destino novo/parcial sem `.env`, `sync_production` usa `seed_destination` e grava a arvore inteira (inclusive `docker-compose.yml`/`.env`) com backup `None`.
- Se o `up`/health falha, `rollback_writes_and_restore` remove todos os criados; depois, como `up_attempted=true`, chama `restore_destination_up`.
- `restore_destination_up` parte dos `generated_values` (`.env` efemero da run, `COMPOSE_PROJECT_NAME=media-stack-<run_id>`) e so sobrescreve com o `.env` restaurado se ele existir. Em destino novo o `.env` criado foi removido no rollback, entao sobra `media-stack-5` e `restart_compose_files` aponta para `docker-compose.yml` inexistente; o compose falha em diretorio vazio.
- `tests/provision_engine.rs` (~:5770-5827) usa `RecordingTransport` que sucede mesmo sem arquivo e pina duas chamadas (incluindo o restore-up quebrado), mascarando o erro real.

## Comportamento esperado / contrato

1. **Restore-up so quando havia stack anterior restauravel.** Antes de qualquer escrita do sync de producao, decidir uma vez se o destino ja tinha stack restauravel (destino existente com `.env` regular antes do sync). Em rollback, `restore_destination_up` so roda se `up_attempted` **e** essa condicao for verdadeira **e** apos o rollback existirem no destino o `.env` restaurado e os arquivos compose requeridos (`restart_compose_files`). Em first install ou destino parcial sem `.env` anterior: rollback remove/restaura os arquivos e **nao** chama compose/transporte; registra nota nomeada no erro/diagnostico ("no previous destination stack to restore" ou equivalente) e preserva o erro original da falha (hub health/up/rebuild) sem mascara-lo com um restore-up falho.
2. **Nunca usar projeto efemero no restore-up.** O projeto do restore-up vem do `.env` restaurado (`COMPOSE_PROJECT_NAME`); fallback aceitavel apenas `ENVIRONMENT_PROJECT_NAME` quando o `.env` restaurado existe mas nao carrega a chave. Proibido cair em `ctx.project_name`/`generated_values` `media-stack-<run_id>` ou usar `COMPOSE_FILE` do `.env` gerado como caminho de destino vazio. Sem projeto restauravel ou sem arquivos compose existentes: nao invoca o transporte (skip nomeado).
3. **Update de destino existente preservado:** destino que ja tinha `.env` e compose antes do sync, falha apos `up_attempted`, continua fazendo rollback dos arquivos e restore-up una vez, com o projeto/arquivos do `.env` restaurado, como antes. Nenhuma regressao no rollback de update.
4. **Diagnostico:** o erro final do stage deve manter a causa original; se o restore-up foiaplicado e falhar, o erro dele continua anexado como hoje. Quando pulado por nao haver stack anterior, registrar a nota nomeada sem esconder a causa original.

## Owner paths

- `src/provision_engine.rs` (decisao de stack anterior em `sync_production`, `rollback_writes_and_restore`, `restore_destination_up`, fallback de projeto/compose)
- `tests/provision_engine.rs` (RED/GREEN e ajuste do teste que pina o comportamento errado)
- `TODO.md` (status/evidencias desta frente)
- `spec/38-first-install-rollback.md`

## Ban-list

- `/opt/stacks/anime2` e Docker daemon real/producao; push/merge/deploy sem ok do operador.
- `src/pipelines.rs`, CLI, API, schemas de manifesto/media-stack: intocados (se comprovadamente necessario, pare e reporte antes).
- Nao mascarar o erro original; nao usar `ctx.project_name`/projeto efemero no restore-up; nao remover backups/rollback existentes; nao relaxar garantias de binds.
- Disco: pre-check `df` antes de cargo; piso 11010048 KiB nunca cruzado; um cargo por vez; `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ravi/projects/nervature/target`; nunca podar `hub-executor:*`.

## Aceite (antes/durante/depois, positiva e negativa)

1. **RED primeiro:** novo teste de first install (destino inexistente, seed grava arvore, up/health falha) com transporte fake que **falha se `docker-compose.yml` nao existir** no momento da chamada: antes do fix o restore-up roda com projeto efemero `media-stack-<run_id>` contra diretorio vazio e falha por compose ausente (ou chamada indevida registrada); o teste atual de rollback de seed (~:5770) mostra 2 chamadas e `docker-compose.yml` ausente na 2a.
2. **GREEN first install:** depois do fix, exatamente 1 chamada de transporte (o up original que falhou), zero chamada de restore-up, arquivos criados removidos/rollback limpo, erro final preservado com a causa original (hub health/up) e nota nomeada de ausencia de stack anterior; asserção negativa de projeto `media-stack-<run_id>` em qualquer chamada de restore.
3. **GREEN destino parcial sem `.env`:** diretorio existente com arquivos previos (some previos restaurados, outros criados removidos), sem `.env` anterior -> rollback restaura bytes previos, zero restore-up, erro original preservado.
4. **Update de destino existente (positivo+negativo):** destino com `.env` e compose antes do sync, falha apos up -> rollback restaura arquivos e executa restore-up uma vez com o projeto do `.env` restaurado (nunca `media-stack-<run_id>`), comportamento antigo preservado; caso `.env` restaurado sem `COMPOSE_PROJECT_NAME` usa `ENVIRONMENT_PROJECT_NAME` (se presente), nunca o efemero.
5. Suite `provision_engine` completa verde medida nos bytes do commit (e demais suites tocadas se houver); `git diff --check` limpo; rustfmt limpo nos hunks; commit local convencional com paths explicitos na branch `fix/first-install-rollback`; relatorio com SHA/numeros/disco. Reviewer separado read-only e gate do gestor ficam fora do executor.

## TODO (processo)

- [pending] Step 1: RED nos fakes — first install com compose-missing detector + destino parcial sem `.env` + pin do update existente; medir falhas antes do fix.
- [pending] Step 2: implementacao minima em `src/provision_engine.rs` (flag de stack anterior restauravel, gate do restore-up, projeto/fallback sem efemero, nota nomeada, erro original preservado) + GREEN e suites focadas; commit.
- [pending] Reviewer separado read-only por item de aceite + correcoes; gate do gestor; merge/push/deploy so com ok do operador.
