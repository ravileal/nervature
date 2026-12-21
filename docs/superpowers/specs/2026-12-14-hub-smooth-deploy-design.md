# Hub smooth deploy — design

**Goal:** trocar binário/imagem do hub nas 3 instâncias (host systemd `host-hub` :8097, container plex `hub`, container anime2 `anime2-hub`) sem quebrar o que está rodando: drena o que dá, retoma o que é retomável, adia o que não dá, e volta sozinho se a troca falhar.

## O que quebra hoje (medido no estudo)

1. **Teto de parada curto demais.** A drenagem do shutdown pede 15s só no dispatcher (`src/main.rs:1075-1082`) e mais waits de 5s em cascata (pipeline, scheduler, proxy, gateway, mesh sync, group, journal — somáveis >45s), mas a unit do host tem `TimeoutStopUSec=10s` (default) e os containers não têm `stop_grace_period` (default 10s do Docker). O caminho elegante vira SIGKILL no meio: deliveries em `delivering` não passam pelo `recover_delivering` de fim de shutdown (`main.rs:1163`), spans em fila se perdem, e o processo morre antes de fechar o journal (que é write-only: quem reconecta ressincroniza por REST, e mensagem publicada durante a troca não é reentregue ao vivo).

2. **`/health` não prova prontidão** (`src/api.rs:833-835`): constante `{"ok":true,"version"}`, sem tocar em DB, disco Docker ou filas. O `pipeline-restart-hub.sh` já compensa comparando image-id, mas um hub que subiu com DB travado ou gateway morto responde 200 igual. O `/status` (`src/dashboard.rs:323`, handlers `src/api.rs:846`) sonda o pool e já monta deliveries/pipelines/activities — falta só expor isso como gate de prontidão.

3. **Activity em curso trava para sempre se o hub morrer entre claim e finish.** O scheduler reclama o slot com `next_run_at = NULL` (`src/db/activities.rs` `claim_due`), grava a run como `running` em `activity_runs` e só calcula o próximo slot no sucesso/erro (`src/scheduler.rs` `fire_one`/`store_next_run`, via `schedule::next_run`). Não há recovery de `activity_runs` no boot (só pipelines `running→interrupted` e deliveries `delivering→pending`, `src/main.rs:510-527`): um kill no meio deixa a activity ativa com `next_run_at` nulo e a run órfã em `running` — a activity nunca mais dispara.

4. **Pipeline em curso nunca retoma** (`src/db/pipelines.rs` `recover_running`: `running→interrupted`; segredos de run são voláteis e nunca persistidos). Só `queued` atravessa a troca. Isso é o gargalo real do deploy: trocar o hub com um pipeline `running` mata o run e deixa container executor órfão para o cleanup do boot.

5. **Rollback de binário/imagem não existe no caminho do hub.** O `pipeline-restart-hub.sh` (media-stack) agenda o recreate por container irmão detached e sai 1 se o health não voltar — com o hub novo (quebrado) no lugar. O `deploy.sh` genérico já faz health-gate com volta para a imagem anterior, mas não é usado para o hub. Não há snapshot pré-troca do banco com hash do lado do deploy (o backup periódico de 6h existe nos containers via `--backup-dir`, sem sha256; no host está desligado — `run.sh` não passa `--backup-dir`).

6. **Migração é forward-only sem version gate.** O boot roda `CREATE TABLE IF NOT EXISTS` + `migrate()` aditivo (`src/db/migration.rs`), incluindo rebuild destrutivo de `subscribers` (DROP+rename) e renames legados. Não há `user_version`. Um binário novo migra o DB no boot; voltar ao binário antigo sobre o DB novo depende das colunas novas terem default — nada valida isso. Consequência prática: rollback de binário **com o DB já migrado** não é garantido; o rollback seguro é binário anterior + banco restaurado do snapshot pré-troca (ou binário anterior tolerando o schema novo, quando as mudanças forem só aditivas).

## Desenho — drenagem + gates + rollback, troca no lugar por instância

Troca continua sendo recreate no lugar (uma instância por vez, ordem leader-last do mesh), mas com quatro camadas ao redor:

1. **Teto de parada cobre a drenagem.** `TimeoutStopUSec=90s` na unit systemd (o `nervature.service` vive fora do repo: o repo ganha o template `deploy/nervature.service` como fonte versionada e o passo de instalação; o vivo muda só no gate final, com backup) e `stop_grace_period: 90s` no serviço `hub` do `docker-compose.hub.yml` do media-stack. 90s cobre a cascata com folga sem transformar parada patológica em espera infinita.

2. **Gate de prontidão real.** Novo `GET /ready` (sem auth, como o `/health`): 200 só quando pool responde, journal aberto, scheduler armado e (quando habilitado) gateway/mesh prontos; 503 caso contrário. `/health` segue como liveness constante para healthcheck existente. O deploy usa `/ready` + comparação de image-id/binário como gate pós-troca, no lugar do health constante.

3. **Recovery de activity no boot.** Fecha runs `running` órfãs como `interrupted` com `detail='hub restart'` e devolve o slot à activity (`next_run_at` recalculado via o mesmo `schedule::next_run` do caminho quente, a partir do `scheduled_for` da run órfã), para activity ativa. Idempotente e na mesma transação/lock que os outros recoveries. Pipeline segue `running→interrupted` (sem resume: segredos voláteis), mas o deploy não troca com pipeline rodando (gate abaixo).

4. **Deploy suave como comando único versionado** (media-stack, `executor/scripts/hub-deploy.sh` + teste com fakes, no padrão do `pipeline-restart-hub.test.sh`):
   - **Gate ANTES:** via `/status` do hub alvo — zero pipeline runs `running`, zero activity runs `running` (janela de segundos; se houver, adia com código próprio e não troca), snapshot de drift (`StartedAt`, restarts, sha256 de compose/.env e do binário) conferido contra o esperado; divergiu → aborta e reporta (drift externo é regra existente).
   - **Snapshot:** backup do DB via `VACUUM INTO` one-shot no container/host + arquivo `.sha256` ao lado; binário anterior (host) ou tag de imagem anterior (containers) retidos e nomeados.
   - **Troca:** host = swap atômico do binário preservando os 18 argumentos do `run.sh` + `systemctl restart`; containers = pipeline existente (irmão detached + recreate) com `EXPECT_IMAGE`/`stop_grace_period` novos.
   - **Gate DEPOIS:** `/ready` 200 + image-id/binário conferem com o esperado + nenhum recovery inesperado no log do boot (deliveries/pipelines/activities recuperadas = 0 quando o gate ANTES passou).
   - **Rollback automático:** gate DEPOIS vermelho → restaura binário/imagem anterior + banco do snapshot (sha256 conferido) e sobe de novo; sai com código distinto do "adiado" e do "falhou sem rollback".
   - **Ordem da frota:** leader-last usando o `desired.version`/drift do mesh já existente (`src/api_mesh.rs`): publica a versão desejada, troca membros primeiro, líder por último; drift não explicado aborta antes de tocar qualquer um.

5. **Backup periódico ligado no host.** `run.sh` vivo ganha `--backup-dir` apontando para `$STATE/backups` e o loop existente de 6h passa a cobrir o host; `backup_uma_vez` grava `<arquivo>.sha256` ao lado de cada backup (containers ganham o hash sem mudar comando nenhum).

## Estados medidos (antes / durante / depois)

| Ponto | Antes (hoje) | Durante | Depois (contrato) |
|---|---|---|---|
| Pipeline `running` na troca | vira `interrupted`, executor órfão | gate adia a troca | troca só com zero `running`; `queued` drena |
| Activity claimada sem finish | `next_run_at` nulo para sempre | recovery no boot fecha a run e devolve o slot | activity dispara no próximo slot |
| Deliveries `delivering` | volta a `pending` no boot (at-least-once, duplicata possível) | dreno de 15s com teto de 90s | mesmo contrato, sem corte por SIGKILL |
| Chat WS proto2 | cai e reconecta com replay pelo `ack_id` persistido | presença zera e reconstrói | idem (já funciona) |
| Broadcast SSE ao vivo | perdido (journal write-only) | — | idem, aceito explicitamente (ressincroniza por REST) |
| Gateway TPROXY in-flight (anime2) | corta; VIP sem listener até route-inits rerodarem | parada cabe no teto de 90s | idem, aceito; gate confere captures/targets no `/ready` |
| Gate pós-troca falho | hub novo quebrado fica no ar | rollback restaura snapshot+anterior | hub anterior de pé, erro nomeado |

## Fora de escopo

- Blue/green quente: inviável com SQLite único por instância (dois escritores no mesmo arquivo) e exigiria handoff de conexões vivas (WS, relays, broadcast), que é memória do processo. Zero-downtime de socket vivo exigiria estado compartilhado — não é esta frente.
- Resume de pipeline `running` após restart: segredos de run são voláteis por desenho.
- Replay do journal de stream no boot: o desenho aceita a perda ao vivo e a ressincronização por REST.
- Migrações reversíveis: o rollback restaura o snapshot pré-troca; não há downgrade de schema.

## Arquivos

- nervature (neste repo): `src/db/activities.rs` (recovery), `src/main.rs` (chama no boot), `src/api.rs` (`/ready`), `src/backup.rs` (sha256 ao lado), `deploy/nervature.service` (template versionado com o teto), testes em `tests/`.
- media-stack: `docker-compose.hub.yml` (`stop_grace_period`), `executor/scripts/hub-deploy.sh` + `executor/tests/hub-deploy.test.sh` (deploy suave das 3 instâncias), `scripts/deploy-hub-host.sh` ou seção no script acima para o caminho systemd do host (swap atômico + restart + rollback), `TODO.md` com os itens e provas.
- Vivo (só no gate final, com ok do operador): unit do host + `run.sh` (`--backup-dir`), composes vivos via re-render do setup, binário/imagem novos.

## Critério de aceite

- Teste que falha antes e passa depois para: recovery de activity órfã (antes: `next_run_at` nulo; depois: slot devolvido e run `interrupted`), `/ready` (antes: rota inexistente; depois: 200 pronto / 503 não-pronto), backup com sha256 conferível.
- `hub-deploy` com fakes provando os três caminhos: adia com pipeline rodando, troca limpa (gates antes/depois verdes), rollback automático com snapshot conferido.
- Nenhuma troca executada em produção nesta frente: código + testes + reviewer; deploy só com ok explícito posterior.
