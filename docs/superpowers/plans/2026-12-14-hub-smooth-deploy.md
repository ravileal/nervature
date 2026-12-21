# Hub smooth deploy Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Trocar binário/imagem do hub nas 3 instâncias sem quebrar o que está rodando — drenagem cabe no teto de parada, activity órfã se recupera no boot, gate de prontidão real, e deploy com rollback automático.

**Architecture:** Quatro camadas sobre a troca existente (recreate no lugar): teto de parada de 90s (systemd/compose) cobrindo a cascata de shutdown já existente; recovery idempotente de `activity_runs` órfãs no boot; `GET /ready` como gate de prontidão; e um comando de deploy versionado (`hub-deploy`) que faz gate ANTES (idle + drift), snapshot com sha256, troca, gate DEPOIS (`/ready` + identidade) e rollback (binário/imagem anterior + snapshot) se o depois falhar. Ordem da frota: leader-last via mesh.

**Tech Stack:** Rust (nervature: axum, sqlx/SQLite), bash (media-stack: scripts de executor com testes de contrato com fakes), systemd, Docker Compose.

**Spec:** `docs/superpowers/specs/2026-12-14-hub-smooth-deploy-design.md`

## Global Constraints

- Sem merge para `develop`, sem push, sem deploy em produção nesta frente — código, testes e review apenas; deploy só com ok explícito posterior do operador.
- Worktrees: `~/projects/.worktrees/nervature-hub-smooth-deploy` (branch `feat/hub-smooth-deploy`) e `~/projects/.worktrees/media-stack-hub-smooth-deploy` (branch `feat/hub-smooth-deploy`). Um escritor por worktree.
- Commits locais convencionais com caminhos explícitos (`git add <paths>`, nunca `-A`); mensagens em inglês, tipo conventional (`feat(hub):`, `fix(hub):`, `feat(deploy):`, `test(hub):`, `docs:`).
- Nomes, rotas, flags e logs em inglês; conversa/relatório em português.
- Não tocar na imagem `hub-executor:trace-95538a3` nem em `hub-executor:local`.
- `TODO.md` de cada repo atualizado na mesma ação de cada task, com status e prova declarada.

## Review Focus

1. **Janela entre o gate ANTES e o claim:** uma activity pode ser reclamada (slot → `running`) entre a checagem de idle e o sinal de parada. Comportamento esperado: o recovery do boot devolve o slot de qualquer run órfã, então nada trava — o teste de recovery precisa cobrir exatamente esse estado terminal.
2. **Slot devolvido quando a schedule já esgotou** (`once_at` passado, `max_runs` atingido): `schedule::next_run` pode devolver `None` — a activity vira `finished`, não `active` com slot nulo. Esperado: exhausted nunca volta a `active`.
3. ** `/ready` durante o boot:** antes do pool/journal/scheduler estarem armados, `/ready` tem de ser 503 (ou a porta nem escutar); nunca um 200 cedo demais que o deploy interprete como pronto.
4. **Rollback sobre DB já migrado:** o binário anterior pode não tolerar colunas novas. Esperado: rollback restaura binário anterior **e** o snapshot pré-troca (sha256 conferido), nunca o binário anterior sobre o DB migrado.
5. **Drift externo no meio:** container recriado por outro ator entre o snapshot e a troca. Esperado: `StartedAt`/restart divergente aborta antes de tocar, sem aplicar por cima.

---

### Task 1: Recovery de activity órfã no boot (nervature)

**Files:**
- Modify: `src/db/activities.rs`
- Modify: `src/db/mod.rs` (re-export, se necessário pelo padrão do arquivo)
- Modify: `src/main.rs` (chamar no boot, junto aos outros recoveries ~:510-527)
- Test: `tests/hub_smooth_deploy_activity_recovery.rs` (novo) — ou o arquivo de teste de activities existente, se houver padrão mais próximo

**Interfaces:**
- Consumes: `activities` (`id, slug, status, next_run_at, schedule_*…, last_run_at, runs_count, max_runs`), `activity_runs` (`id, activity_id, scheduled_for, started_at, finished_at, status, detail`), `claim_due`/`insert_run`/`finish_run`/`bump_run` existentes, `schedule::next_run(&ActivityView, now) -> Option<DateTime<Utc>>` e `store_next_run` do scheduler.
- Produces: `pub async fn recover_orphaned_activity_runs(pool: &SqlitePool) -> Result<usize>` em `src/db/activities.rs`, re-exportada em `src/db/mod.rs`. Semântica:
  - Para cada `activity_runs.status = 'running'` cuja activity está `active`:
    - Fecha a run: `status='interrupted'`, `finished_at=now`, `detail='hub restart'`.
    - Devolve o slot: `next_run_at = schedule::next_run(view, now)` onde a view usa `runs_count` **sem** bump (a run órfã não contou como execução — mesmo contrato do caminho de erro do `fire_one`) e `last_run_at` inalterado; `None` → activity `finished` via `store_next_run`.
  - Activity não-`active`: só fecha a run órfã, não mexe no slot.
  - **Não** faz `bump_run` (a execução nunca foi confirmada).
  - Transação única; idempotente (segunda chamada retorna 0).
  - Corre **depois** de `recover_delivering` e junto de `recover_on_boot` de pipelines no boot (`main.rs`), com log `boot: N activity run(s) órfãs recuperadas`.
- Falha de escrita: segue o padrão de `recover_running` (log warn + retorna 0) para o boot nunca cair por recovery — mas o teste cobre o caminho feliz.

- [ ] **Step 1: Escrever o teste que falha**

Teste de integração com pool temporário (padrão dos testes atuais de activities): cria activity `active` com slot, simula o claim (`claim_due` + `insert_run` com `scheduled_for` passado, status `running`), chama `recover_orphaned_activity_runs`, asserções:
- retorna 1;
- run está `interrupted` com `finished_at` preenchido e `detail='hub restart'`;
- activity voltou a ter `next_run_at` não-nulo e futuro (ou `finished` se a schedule esgotou — segundo cenário: activity `once_at` no passado → vira `finished`, `next_run_at` nulo);
- `runs_count` inalterado;
- segunda chamada retorna 0 (idempotente);
- cenário negativo: activity `paused` com run `running` → run fecha órfã, slot continua nulo.

- [ ] **Step 2: Rodar e confirmar FAIL**

Run: `cargo test --test hub_smooth_deploy_activity_recovery`
Expected: FAIL (função não existe / run segue `running`).

- [ ] **Step 3: Implementar `recover_orphaned_activity_runs`**

Em `src/db/activities.rs`, reutilizando `schedule::next_run` e a semântica de `store_next_run` (extrair o mínimo necessário se `store_next_run` for privado do scheduler: preferir uma função `db::` pura que só faz o `set_next_run`, sem importar o scheduler inteiro). Chamar em `src/main.rs` após o recovery de pipelines.

- [ ] **Step 4: Rodar testes**

Run: `cargo test --test hub_smooth_deploy_activity_recovery` + suíte de activities existente
Expected: PASS nos dois.

- [ ] **Step 5: Registrar no TODO e commitar**

`TODO.md` (nervature): item com prova (teste + contagens). Commit: `feat(hub): recover orphaned activity runs on boot` com caminhos explícitos.

### Task 2: `GET /ready` — gate de prontidão real (nervature)

**Files:**
- Modify: `src/api.rs` (rota + handler, junto de `/health`)
- Modify: `src/main.rs` (somente se o estado de prontidão precisar de flag nova no `AppState`)
- Test: teste de API novo ou existente cobrindo `/ready`

**Interfaces:**
- Consumes: `AppState { pool, started, journal… }`, o `/status` de `src/dashboard.rs` como referência do que sondar.
- Produces: `GET /ready` → `200 {"ready":true,"version":…}` quando: `SELECT 1` no pool responde em <1s, o journal de stream está aberto (writer de pé), thread do scheduler foi spawnada. `503 {"ready":false,"reason":"…"}` caso contrário. Sem auth (mesmo regime do `/health`). `/health` **não muda**.

- [ ] **Step 1: Escrever o teste que falha**

`GET /ready` em hub com pool são → 200; hub com pool quebrado/fechado (pool de teste inválido) → 503 com `reason`. Pré-fix: rota inexistente (404) = FAIL.
- [ ] **Step 2: Rodar e confirmar FAIL** — `cargo test <teste>`
- [ ] **Step 3: Implementar o handler** em `src/api.rs` + rota no `router()`. Se prontidão de journal/gateway exigir estado novo no `AppState`, adicionar um `Arc<AtomicBool>`/`watch` mínimo alimentado no boot e no shutdown (shutdown derruba para `false` antes de drenar).
- [ ] **Step 4: Rodar testes** — PASS, mais a suíte existente de API.
- [ ] **Step 5: TODO + commit** — `feat(hub): add /ready readiness gate`

### Task 3: Backup com sha256 ao lado (nervature, hosts e containers)

**Files:**
- Modify: `src/backup.rs` (`backup_uma_vez` escreve `<path>.sha256`)
- Test: `tests/` existente de backup ou unit em `src/backup.rs`

**Interfaces:**
- Consumes: `backup_uma_vez(pool, dir, keep) -> Result<(PathBuf, usize)>`, `PREFIXO`, `rotacionar`.
- Produces: após `VACUUM INTO` e existência confirmada do arquivo, grava `<arquivo>.sha256` contendo apenas o hex sha256 do arquivo (formato `sha256sum`-compatível: `<hex>  <nome>`). Rotação apaga o `.sha256` junto do `.db` correspondente. Falha ao escrever o `.sha256` é erro do backup (retorna `Err`, o loop loga e segue — mesmo contrato atual).

- [ ] **Step 1: Teste que falha** — backup gera `.db` + `.sha256`; conteúdo confere com sha256 do arquivo recalculado; rotação remove o par.
- [ ] **Step 2: FAIL confirmado.**
- [ ] **Step 3: Implementar** (usar o crate de hash já presente no workspace; se não houver, std-only não basta — seguir o padrão de outras partes do repo).
- [ ] **Step 4: PASS** + testes de backup existentes.
- [ ] **Step 5: TODO + commit** — `feat(hub): write sha256 sidecar for backups`

### Task 4: Teto de parada 90s — compose hub + template systemd (media-stack + nervature)

**Files:**
- Modify (media-stack): `docker-compose.hub.yml` — serviço `hub`: `stop_grace_period: 90s`
- Create (nervature): `deploy/nervature.service` — template versionado da unit do host com `TimeoutStopUSec=90s` e os mesmos campos do vivo (`ExecStart=…/run.sh`, `Restart=on-failure`, `RestartSec=5`, logs)
- Modify (media-stack): teste `scripts/tests/nginx-port80-routes.test.sh` não se aplica — criar/verificar teste do compose no padrão existente de testes de contrato do media-stack (ex.: `executor/tests/` ou `scripts/tests/`), se houver; senão, asserção no teste do Task 6.

**Interfaces:**
- Consumes: template vivo atual (`/home/ravi/.config/systemd/user/nervature.service` — leitura apenas, nunca edição nesta task).
- Produces: contrato textual — unit template contém `TimeoutStopUSec=90s`; compose contém `stop_grace_period: 90s` no serviço `hub`. Nenhuma aplicação no vivo.

- [ ] **Step 1: Teste/as serção que falha** antes das edições (grep do contrato sobre os dois arquivos = ausente).
- [ ] **Step 2: FAIL confirmado.**
- [ ] **Step 3: Editar** compose + criar template.
- [ ] **Step 4: PASS** (grep + validação YAML do compose).
- [ ] **Step 5: TODOs + commits** — media-stack `feat(compose): give the hub a 90s stop grace period`; nervature `docs(deploy): version the host systemd unit template`.

### Task 5: `hub-deploy` — gate ANTES + snapshot (media-stack)

**Files:**
- Create: `executor/scripts/hub-deploy.sh` (núcleo, reutilizável pelas 3 instâncias)
- Create: `executor/tests/hub-deploy.test.sh` (fakes no padrão de `pipeline-restart-hub.test.sh`)

**Interfaces:**
- Consumes: `GET /status` do hub alvo (chaves de `deliveries`/`pipelines`/`activities` do dashboard), `pipeline-restart-hub.sh` (recreate de container), `docker`/`curl` via env (`PIPELINE_DOCKER`, `PIPELINE_CURL` espelhando o restart-hub), `sha256sum` do host.
- Produces: `hub-deploy.sh` com fases e exit codes estáveis:
  - `gate`: lê `/status`; pipeline run `running` > 0 **ou** activity run `running` > 0 → exit **10** (adiado, nada tocado). Drift: `StartedAt`/restarts do container (ou mtime/hash do binário no host) divergentes do snapshot esperado (arg) → exit **11**.
  - `snapshot`: backup one-shot — containers: `VACUUM INTO` via `docker exec` para o dir de backups do hub + `.sha256`; host: mesmo via API? Não — via `sqlite3 "$DB" ".backup …"` no host + `.sha256`. Retém referência anterior (tag de imagem corrente / caminho do binário) em arquivo de estado do deploy.
  - Exit codes documentados no cabeçalho do script.

- [ ] **Step 1: Escrever testes que falham** (fakes): (a) pipeline `running` no `/status` fake → exit 10 e nenhum `docker`/swap registrado; (b) drift divergente → exit 11; (c) idle → gate passa e snapshot gera arquivo + `.sha256` conferível.
- [ ] **Step 2: FAIL confirmado** (script inexistente).
- [ ] **Step 3: Implementar** snapshot/gate reusando padrões de `pipeline-restart-hub.sh` (env, PATH fixo, progress helper se couber) e `deploy.sh` (health-gate/rollback de imagem como referência, sem misturar os caminhos).
- [ ] **Step 4: PASS.**
- [ ] **Step 5: TODO (media-stack) + commit** — `feat(deploy): hub-deploy gate and snapshot phases`

### Task 6: `hub-deploy` — troca + gate DEPOIS + rollback; instância host (media-stack)

**Files:**
- Modify: `executor/scripts/hub-deploy.sh`
- Test: `executor/tests/hub-deploy.test.sh` (estender)

**Interfaces:**
- Consumes: output das fases do Task 5; `GET /ready` (Task 2); no host: binário novo (arg/path), `systemctl --user`, swap atômico (`cp` para tmp no mesmo fs + `mv`), preservação dos 18 argumentos do `run.sh` (nunca regeradosTemplates de argv).
- Produces:
  - `apply <instance>`: executa gate → snapshot → troca → gate DEPOIS (`/ready` 200 + identidade: image-id do container == esperado / hash do binário == esperado; log do boot sem recovery inesperado quando o gate ANTES passou).
  - Rollback: gate DEPOIS vermelho → restaura referência anterior + snapshot (sha256 conferido antes de subir) → exit **12**; rollback também falho → exit **13** com relatório.
  - Instâncias: `host` (systemd), `plex`, `anime2` (containers via pipeline-restart-hub quando chamado de dentro de pipeline; via docker direto quando chamado do host — um caminho por fluxo, declarado no cabeçalho).

- [ ] **Step 1: Testes que falham** com fakes: (a) troca limpa → exit 0, sequência gate→snapshot→troca→`/ready` registrada; (b) `/ready` nunca 200 → rollback restaura e exit 12; (c) snapshot com sha256 divergente na restauração → exit 13; (d) host: swap preserva argv (12 argumentos antes/depois iguais nos fakes de `run.sh`).
- [ ] **Step 2: FAIL confirmado.**
- [ ] **Step 3: Implementar.**
- [ ] **Step 4: PASS** (suíte completa do `hub-deploy.test.sh`).
- [ ] **Step 5: TODO + commit** — `feat(deploy): hub-deploy apply with rollback for all instances`

### Task 7: Ordem da frota leader-last + fechamento (nervature + media-stack)

**Files:**
- Modify: docs dos dois repos (skill/runbook de deploy no nervature `skills/nervature-hub-context/SKILL.md` se aplicável; TODOs)
- Modify: `executor/scripts/hub-deploy.sh` (modo `fleet`: ordem via mesh)

**Interfaces:**
- Consumes: `desired.version`/drift do mesh (`src/api_mesh.rs`), fases das Tasks 5–6.
- Produces: `hub-deploy.sh fleet` publica a versão desejada, aplica membros antes do líder, líder por último; drift não explicado em qualquer nó aborta a frota inteira antes da primeira troca. Exit codes herdados.

- [ ] **Step 1: Teste que falha** — `/status` do mesh fake com líder+membro: ordem registrada membro→líder; drift num nó → exit 11 sem nenhuma troca.
- [ ] **Step 2: FAIL confirmado.**
- [ ] **Step 3: Implementar** + documentar o runbook (passo a passo das 3 instâncias, ordem, códigos) no `SKILL.md`/TODO.
- [ ] **Step 4: PASS** + revisão final: suítes dos dois repos rodadas pelo gestor (fora das worktrees dos executores).
- [ ] **Step 5: Commits** — media-stack `feat(deploy): fleet order leader-last for hub deploys`; nervature `docs(deploy): document the smooth hub deploy runbook`. **Sem merge, sem push, sem deploy.**

## Self-review notes

- Cobertura da spec: teto 90s (T4), `/ready` (T2), recovery de activity (T1), backup sha256 + host ligado (T3 + runbook T7 — o vivo só muda no gate final), deploy com gates/rollback/fleet (T5–T7). `pipeline-restart-hub.sh` ganha `stop_grace_period` via compose (T4), não é reescrito.
- Fora do plano (decisão do spec): resume de pipeline, replay de journal, dual-writer — nenhum task toca.
- Tipos/assinaturas conferidos contra o código lido: `recover_orphaned_activity_runs(&SqlitePool) -> Result<usize>`, `/ready` 200/503, sidecar `<arquivo>.sha256`, exit codes 10/11/12/13 do `hub-deploy`.
