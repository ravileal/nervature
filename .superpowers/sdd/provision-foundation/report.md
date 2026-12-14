# Report — frente `provision-foundation` (Tasks 1–2)

Base `93213da`, branch `feat/provision-foundation`, worktree
`/home/ravi/projects/.worktrees/nervature-provision-foundation`.

## Estado

**Não verificado — aguardando liberação de CPU.**

Por ordem do operador nesta rodada: nada foi compilado nem testado. Não
rodei `cargo`, `rustc`, `docker` nem suíte alguma. A única verificação
executada foi `git diff --check` (resultado no fechamento do `TODO.md`).
Nenhum verde é alegado: código e testes foram escritos completos e
conferidos por leitura contra o plano, o desenho e o padrão existente
(`src/repo_config.rs`), mas erro de tipo só aparece na primeira compilação.

## Arquivos

Criados:

- `src/provision_spec.rs` — Task 1: `Product` (sem `headless`, default
  `anideck`), `ProvisionSpec` com `deny_unknown_fields` em todos os structs
  aninhados, `parse` (parse + `validate`), validação semântica (perfil do
  produto default, catálogo fechado de ações, timeouts positivos,
  estágios/environments únicos e íntegros, isolamento `per-run`),
  `ResolvedInputs`, `SecretValue` com `Debug`/`Serialize` apenas
  `[redacted]`, e `resolve_inputs` (defaults `MEDIA_DIR=$cwd` e
  `product=anideck`, `LAN_DOMAIN` vazio vira `None`, `plex_claim` exigido
  só para `plex` e rejeitado explicitamente para os demais produtos).
- `src/run_workspace.rs` — Task 2: `local_project_name`,
  `project_name_for`, `RunWorkspace::prepare` (cópia recursiva `std::fs`
  para `base_dir/runs/<project_name>`; destino inexistente ou vazio;
  não-vazio é erro; nunca escreve na fonte; `container_root=/work`),
  `PathKind`/`classify_path`, `translate_for_bind` (rejeita path de
  container como bind source, resolve relativo à raiz do run, rejeita
  `..` e path vazio) e `assert_destination_allowed` (produção só com o
  `stack_dir` do environment selecionado).
- `tests/provision_spec.rs` — 16 testes: YAML mínimo válido, campo
  desconhecido (topo e aninhado), ação desconhecida, `headless` (chave de
  perfil, opção e input), `plex_claim` só para `plex`, claim para
  não-`plex` rejeitado, `LAN_DOMAIN` vazio, defaults, precedência do
  input, segredo fora do snapshot serializado e do `Debug`, perfil do
  produto escolhido, timeout zero, estágio duplicado, isolamento não
  `per-run`.
- `tests/run_workspace.rs` — 9 testes: naming local/environment, isolamento
  same-SHA com ANTES/DURANTE/DEPOIS e asserções negativas (`.env` e
  `.provision-failure.json` do run 7 invisíveis no run 8 e na fonte),
  destino não-vazio rejeitado e vazio permitido, traversal de
  `project_name`, fonte ausente, `translate_for_bind` rejeitando
  `/work/executor/scripts`, política anti-produção e o accessor de
  `source_root` do bootstrap.
- `.superpowers/sdd/provision-foundation/report.md` — este arquivo.

Alterados:

- `src/lib.rs` — só as declarações `pub mod provision_spec;` e
  `pub mod run_workspace;`.
- `src/executor_bootstrap.rs` — só o accessor
  `BootstrapOutcome::source_root()` (expõe a raiz do clone imutável para o
  copy-out). Comportamento de cache de `ensure_executor_scripts` intacto:
  nenhum outro trecho tocado.
- `TODO.md` — seção `PF1` atualizada no mesmo instante de cada mudança de
  status; verificação de compilação/teste marcada como pendente desta
  rodada por ordem do operador.

Fora do commit (pré-existentes na worktree, trabalho do manager):
`docs/superpowers/specs/2026-12-13-provision-foundation.md` (untracked) e o
seed inicial da seção `PF1` no `TODO.md`.

## Decisões dentro das lacunas do plano (para o reviewer/consumidores)

O plano fixa as assinaturas públicas, mas não os nomes dos campos YAML
aninhados. Escolhas feitas, todas documentadas no código:

- Catálogo builtin = `provision`, `sync-stack`, `verify` (os nomes de
  stage já usados nos manifestos atuais); a Task 4 mapeia o enum a partir
  deles. Qualquer outro nome falha na validação.
- `inputs` são quatro blocos (`media_dir`, `product`, `lan_domain`,
  `plex_claim`) com `required`/`default`/`secret`/`options`;
  `execution` é plano (`isolation`, `project_name`,
  `http_port_preference`, `alt_port_preference`, `teardown`);
  `Profile` tem `compose_files`/`services`; `EnvironmentSpec` tem
  `project_name`/`stack_dir` opcionais. A frente do media-stack (Task 5)
  deve declarar o `provision.yaml` exatamente neste formato — exemplo
  completo está no fixture de `tests/provision_spec.rs`.
- `resolve_inputs` aceita as chaves minúsculas do manifesto e as maiúsculas
  de ambiente (`MEDIA_DIR`, `PRODUCT`, `LAN_DOMAIN`, `PLEX_CLAIM`); a
  minúscula vence quando ambas vêm.
- `plex_claim` fornecido para produto não-`plex` é rejeitado (transição
  proibida explícita), nunca apenas ignorado/guarded no plano.
- `translate_for_bind`: path `/work/...` é erro; relativo resolve sob a
  raiz do run; absoluto de host passa inalterado.
- `assert_destination_allowed(target, environment_stack_dir)`: o segundo
  argumento é o `stack_dir` que o environment selecionado fornece
  (`None` = run local). O path de produção só passa quando esse valor é
  exatamente o `stack_dir` de produção.
- `prepare(..., run_id, project_name)`: o `run_id` é recebido pela simetria
  com `project_name_for`, mas quem chama já o dobrou em `project_name`;
  o parâmetro é intencionalmente não usado no corpo.
- Unicidade de nomes de environment: chaves de `BTreeMap` já são únicas
  após o parse; a validação cobre nome vazio/com espaços e valores
  inválidos. Duplicata literal no YAML depende do comportamento do
  `serde_yaml` e só será confirmada na compilação.

## Comandos que faltam rodar quando a CPU for liberada

1. `/home/ravi/.cargo/bin/cargo test --test provision_spec`
2. `/home/ravi/.cargo/bin/cargo test --test run_workspace`
3. `/home/ravi/.cargo/bin/cargo test --lib` (vizinhança: `executor_bootstrap`
   e o crate inteiro precisa continuar compilando com os dois módulos novos)
4. Suíte completa do manager (`cargo test --no-fail-fast`) e
   `rustfmt --edition 2021 --check` nos arquivos tocados — não executados
   nesta rodada por ordem expressa do operador (só `git diff --check`).

## Ban-list respeitada

Sem compilar/testar/docker; sem push/merge/deploy; sem tocar media-stack,
`/opt/stacks`, `.env`, manifests de produção ou imagens `hub-executor:*`;
paths explícitos no commit (nada de `git add -A`); um escritor nesta
worktree; nenhum subagent despachado.

## Fix round 1 (review, somente leitura — sem compilar/testar)

1. Critical: `assert_destination_allowed` (`src/run_workspace.rs:211-229`) só compara o path exato de produção; descendentes (ex. `/opt/stacks/anime2/.env`) passam sem environment. Rejeitar produção e descendentes, com testes.
2. Important: schema Rust incompatível com o `provision.yaml` irmão aprovado (inputs com `type`/`when`, perfis `media_server`/`anime`/`requires_secret`, `execution.ports` aninhado e `teardown` objeto, ações `provision_stack`/`sync_stack`/`verify_stack`). O manifesto do media-stack é o contrato canônico; ajustar structs/validação do parser para parseá-lo exatamente.
3. Important: `translate_for_bind` (`src/run_workspace.rs:178-204`) não barra traversal absoluto com `..` dentro de `host_root`.
4. Important: cópia preserva symlinks (`src/run_workspace.rs:140-148`) que podem apontar para fora; falhar fechado ou só preservar link resolvido dentro da fonte.
5. Minor: `TODO.md` próximo a 1217 com texto histórico truncado/fragmento deslocado; restaurar da base `93213da` e reapendar a seção da frente.
6. Minor: validar `schema` exatamente como `provision/v1`.

## Fix round 1 (executor — somente escrita, sem compilar/testar)

**Não verificado — aguardando liberação de CPU.** Nada foi compilado nem
testado nesta rodada (sem `cargo`/`rustc`/`docker`/suíte); o que segue foi
**escrito** e conferido por leitura. Única verificação executada:
`git diff --check`.

Correções escritas, uma por finding:

1. **Produção/descendentes:** `assert_destination_allowed` normaliza
   lexicalmente o alvo (`normalize_lexical`, componentes, sem FS) e
   rejeita o `stack_dir` de produção **e qualquer descendente** salvo
   quando o environment fornece exatamente esse `stack_dir`. Testes:
   `/opt/stacks/anime2/.env` sem environment falha, com o environment de
   produção passa, com outro environment falha; truque com `..`
   normalizado também é barrado; irmão `anime2-other` continua permitido.
2. **Schema canônico:** `src/provision_spec.rs` reescrito para parsear o
   `provision.yaml` irmão aprovado exatamente — inputs com
   `type`/`when` (catálogo `text|select|secret`, `when` validado como
   `product=<produto>`), perfis `media_server`/`anime`/`requires_secret`
   (o segredo nomeado precisa ser um input secreto declarado; a exigência
   em `resolve_inputs` passou a vir do `requires_secret` do perfil),
   `execution.ports.{http,alt}.{preferred,fallback}` (`next-free` único
   fallback aceito) e `teardown.{enabled,scope}`, ações
   `provision_stack`/`sync_stack`/`verify_stack`. `deny_unknown_fields`
   mantido em todos os structs. O fixture de `tests/provision_spec.rs` é
   o conteúdo do manifesto irmão copiado fielmente como constante inline
   (não depende do outro worktree em CI), com testes de parse exato do
   formato aprovado, tipo de input desconhecido, fallback inválido e
   `requires_secret` desconhecido.
3. **Traversal absoluto:** `translate_for_bind` normaliza lexicalmente;
   path absoluto sob `host_root` cuja normalização escapa da raiz é
   rejeitado, e o retorno passa a ser o path normalizado. Testes:
   `host_root/../escape` e `sub/../../escape` rejeitados;
   `sub/../executor/scripts` resolve limpo dentro da raiz.
4. **Symlinks:** a cópia agora recebe a raiz da fonte e só preserva symlink
   cuja resolução lexical **e** canônica (cadeia completa, quando o alvo
   existe) fique dentro da fonte; fora dela, falha fechado antes de criar
   o link no destino. Testes: link absoluto para arquivo fora da fonte e
   link relativo `../` são rejeitados sem serem copiados; link interno é
   preservado e legível no workspace.
5. **TODO.md:** restaurado integralmente de `git show 93213da:TODO.md`
   (sem derivar texto de truncamento) e só a seção
   `# Frente provision-foundation ...` foi reapendada. Prova por leitura
   de diff: `git diff 93213da --numstat -- TODO.md` = 10 inserções,
   0 deleções — só a seção nova.
6. **Schema exato:** `validate` exige `schema == "provision/v1"` literal
   (constante `EXPECTED_SCHEMA`), sem trim. Teste cobre `provision/v2` e
   schema vazio nomeando o valor esperado.

Continua **não verificado**: compilação dos dois módulos e dos testes,
comportamento real do `serde_yaml` sobre o fixture, `cargo test --lib`
(vizinhança) e suíte completa. Comandos pendentes para quando a CPU for
liberada (os mesmos da seção anterior): `cargo test --test provision_spec`,
`cargo test --test run_workspace`, `cargo test --lib`, suíte completa e
`rustfmt --check` nos tocados, pelo manager.

## Fix round 2 (executor — somente escrita, sem compilar/testar)

**Não verificado — aguardando liberação de CPU.** Nada foi compilado nem
testado nesta rodada; única verificação executada: `git diff --check`.

Finding corrigido por escrito: em `checked_symlink_target`
(`src/run_workspace.rs`), o `if let (Ok, Ok)` sobre os dois
`canonicalize` ignorava o erro e a cópia recriava o symlink mesmo sem
prova de resolução. Agora a prova é obrigatória e fail-closed:
`canonicalize` do link e da raiz da fonte são propagados com contexto
nomeando o link (dangling/alvo inexistente → `prepare` retorna erro e o
link nunca é criado no destino), a checagem lexical prévia continua
barrando resolução fora da fonte, e a cadeia canônica completa precisa
ficar sob a raiz canônica. Varredura do caminho da cópia: era o único
`canonicalize` do módulo; o único fallback restante no mesmo caminho
(`link.parent().unwrap_or_else(...)`) virou erro explícito — nenhum
`let _ =`/`unwrap_or` ignorando falha restou em `copy_tree`/
`checked_symlink_target`.

Teste acrescentado: `prepare_rejects_dangling_symlink_fail_closed`
(link para alvo inexistente faz `prepare` falhar nomeando o link, e o
destino não ganha o link — conferido via `symlink_metadata().is_err()`).
O teste preexistente `prepare_preserves_symlink_staying_inside_the_source`
segue cobrindo o symlink interno válido, que continua copiado.

Continua **não verificado**: compilação e execução dos testes (se o link
dangling falha fechado como descrito e se o link interno válido continua
sendo copiado) —
comandos pendentes os mesmos das seções anteriores, quando a CPU for
liberada.

## Fix round 2 (re-review) — finding em aberto

1. Important: symlink — `canonicalize` falhando é ignorado e a função ainda retorna o link (`src/run_workspace.rs:181-190`); sem resolução comprovada deve falhar fechado. Demais findings endereçados.

## Whole-branch review (reviewer fresco, somente leitura — sem compilar/testar)

### Critical
1. `nerv.json` declara `action`, mas `StageConfig` exige `command` (`routes.rs`): pipeline falha ao carregar. Adotar campo `action` explícito (dívida da Task 7 antecipada) com compatibilidade por nome em `command`.
2. Inputs do run descartados na costura: `stage_env` monta `EVENT_HUB_INPUT_*`, mas o `BuiltinCtx` recebe `env_overrides`; `STACK=plex`/`MEDIA_DIR` não chegam ao motor.
3. Workspace: `prepare` por tentativa recusa raiz não vazia — sync/retry do mesmo run inviáveis. `prepare` deve ser idempotente para o mesmo run/projeto (marcador), distinto entre runs.
4. Primeiro run não sobe o stack: `ProvisionStack` só `config --quiet` (sem `up -d`); `SyncStack` só valida; `.env` sem `DOWNLOAD_DIR` garantido e `MEDIA_DIR` condicional.

### Important
5. Portas/healthcheck no namespace errado (hub em container sonda a si mesmo, não o host): alocador deve considerar portas publicadas via Docker e verify deve checar o stack real (containers do projeto/porta publicada), não `127.0.0.1` do hub.
6. Costura ignora environment selecionado e preferências do manifesto: sempre `project_name_for(None, run_id)` e portas 80/32560 fixas.
7. Token Git com escopo global no clone (`http.extraHeader` sem host): limitar ao host/repo esperado.
8. `teardown.enabled` declarado e não executado: executar down do projeto ao fim (sucesso conforme manifesto; falha conforme política containers_only).

### Testes faltantes
Plano somente leitura, timeout com task rodando, falha de clone propagada ao summary no fluxo completo, falha de sync exercitada, retry do mesmo run.

## Whole-branch fix (executor — somente escrita, sem compilar/testar)

**Não verificado — aguardando liberação de CPU.** Nada compilado/testado
nesta rodada; única verificação executada: `git diff --check`. Owners
expandidos só para `src/routes.rs` (+ literais `action: None` em
`src/mesh.rs`, indispensáveis para compilar com o campo novo);
`src/api.rs` inspecionado e **não** tocado (sem template de stage lá).

Correções **escritas**, uma por finding:

1. **Campo `action`:** `StageConfig` ganhou `action: Option<String>`
   (serde default) e `command` virou default `""`; a validação de stages
   exige exatamente um dos dois (ambos/nenhum = erro nomeado em inglês do
   arquivo, com testes em `routes.rs` para os três estados + fallback
   legado). Dispatch em `builtin_action_for_stage`: `action` explícito
   vence (desconhecido = erro nomeado, nunca legado silencioso), nome
   exato em `command` segue como compatibilidade.
2. **Inputs ao motor:** a costura monta `BuiltinCtx.env` do mesmo
   `stage_env` do legado (`EVENT_HUB_INPUT_*` montados, inputs por
   último) sobreposto pelos valores resolvidos do manifesto
   (`MEDIA_DIR`, `PRODUCT`, `LAN_DOMAIN`) — não mais só `env_overrides`.
   `STACK` (nome legado) resolve para o produto no plano da costura e no
   `requested_product` do engine. Testes: `STACK=plex` bate no gate;
   `MEDIA_DIR` de input consta do `.env` gerado.
3. **Workspace idempotente:** `prepare` grava `.run-workspace.json`
   (run_id+project_name); re-preparar o mesmo run/projeto reusa a raiz
   preservando `.env`/artefatos (stages e retries do mesmo run), marcador
   divergente ou destino não-vazio sem marcador continuam recusados.
   Testes atualizados/novos cobrem os três casos.
4. **Primeiro run sobe:** `act` do `ProvisionStack` roda `config --quiet`
   e depois `up -d` pelo transporte; `.env` sempre grava `MEDIA_DIR`
   resolvido e `DOWNLOAD_DIR=<media>/downloads` (fallback do engine:
   `<run_root>/media` quando o chamador não fornece nenhum). `SyncStack`
   valida `.env`/chaves geradas, grava `.provision-synced.json` e valida
   o fileset gerado; destino de produção segue recusado (sync para
   produção nomeadamente pendente do rollout gated). Testes: sequência
   config→up capturada; ambas as chaves presentes sem input opcional.
5. **Namespace Docker:** `PortAllocator::allocate_with_published` soma as
   portas publicadas segundo o daemon (`DockerPublishedPorts` via
   bollard, trait injetável) às sondagens locais — a costura busca as
   publicadas dentro do bloco bloqueante e o plano as semeia no
   alocador. `VerifyStack` com inspector injeta-do usa
   `verify_stack_with_inspector` (container do projeto running com a
   porta publicada alocada, via bollard); prober TCP segue como fallback
   e para testes. Fakes dos dois lados testados (alocador, extração de
   bindings, matcher puro, verify via inspector fake).
6. **Environment/manifesto na costura:** `load_seam_plan`/
   `resolve_seam_plan` leem o `provision.yaml` da raiz do clone e resolvem
   projeto (`project_name_for` com o environment selecionado do run),
   preferências de porta do manifesto e teardown — substituindo
   `None` + 80/32560 fixos. Teste: environment com nome próprio e prefs
   18080/18090 respeitados; sem environment, nome local + prefs do manifesto.
7. **Token com escopo:** extraheader só para `github.com`, na chave
   `http.<scheme>://github.com.extraheader`; host diverso clona sem
   credencial (decisão registrada; o token continua nas redações locais).
   Testes: github https/scp recebem a chave escopada, host estranho não
   recebe nada.
8. **Teardown executado:** `execute_builtin` envolve o fluxo interno e,
   conforme `execution.teardown` (campo novo no contexto via seam),
   roda `down --remove-orphans`: sucesso quando `enabled`; falha só com
   escopo `containers_only` (validade do escopo aceita no parser). O
   resultado entra no output (sucesso) ou em `warn` (erro) sem mascarar
   o erro primário. Testes: verify verde via inspector dispara down;
   falha com `containers_only` dispara down e preserva o erro primário.
   **Gaps de teste do review, escritos:** plano read-only não escreve
   nada; timeout com task rodando (`run_timed_blocking` nomeando
   ação/projeto); falha de clone no fluxo completo persiste summary;
   falha de sync exercitada persiste summary; retry/idempotência do
   mesmo run (item 3).

Continua **não verificado**: compilação de tudo (incl. literais com o
campo novo fora dos arquivos tocados — varredura por leitura achou só
`routes.rs`/`mesh.rs`/`pipelines.rs` via serde) e execução dos testes
novos e preexistentes. Comandos pendentes quando a CPU for liberada:
`cargo test --test provision_spec --test run_workspace --test
docker_adapter --test provision_engine`, `cargo test --lib` (routes/
pipelines/mesh) e suíte completa do manager.

## Whole-branch fix round 2 (re-review, somente leitura — sem compilar/testar)

1. Important: workspace usa só `project_name` na raiz (`src/run_workspace.rs:99`); environment com nome fixo colide entre runs e o marcador rejeita run novo. Raiz deve incorporar run_id além do projeto.
2. Important: falha ao listar portas publicadas é ignorada (`unwrap_or_default()` em `src/pipelines.rs:1120-1125`); alocação deve falhar fechada sem a fonte Docker.
3. Important: teardown roda ao fim de cada ação (`src/provision_engine.rs:1144-1149`); `ProvisionStack` derruba o stack antes de sync/verify. Down só após verify com sucesso ou em falha conforme política.
4. Important (novo): sync grava `.provision-synced.json` antes de validar o Compose (`src/provision_engine.rs:907-935`); marcador só após validação.
5. Teste: falha de sync hoje só cobre `.env` ausente; exercitar falha de transporte/validação do Compose.

## Whole-branch fix round 2 (executor — somente escrita, sem compilar/testar)

**Não verificado — aguardando liberação de CPU.** Nada compilado/testado
nesta rodada; única verificação executada: `git diff --check`.

Correções **escritas**, uma por finding:

1. **Workspace por run de verdade:** a raiz do run passou a ser
   `runs/<run_id>-<project_name>` (forma escolhida e documentada em
   `RunWorkspace::prepare`). Dois runs com o mesmo `project_name` fixo de
   environment ganham raízes distintas e isoladas; stages/retries do
   mesmo run reusam a mesma raiz via marcador; marcador divergente
   continua erro nomeado, e destino não-vazio sem marcador continua
   recusado. Testes de workspace atualizados (fórmula nova, mesmo run
   idempotente, mesmo nome em runs distintos isolados, marcador
   adulterado recusado, sem marcador recusado).
2. **Portas fail-closed:** a costura não usa mais `unwrap_or_default()`
   sobre as portas publicadas. Novo `apply_published_ports` no engine
   (fonte `PublishedPortSource` injetável) propaga erro nomeado
   (“failing closed, refusing to allocate without the daemon view”)
   antes de alocar qualquer porta ou chamar o transporte; a costura
   aplica a helper sobre o contexto montado dentro do bloco bloqueante.
   Teste com fonte fake em `Err`: ação falha nomeadamente com zero
   requests de compose e conjunto vazio não instalado.
3. **Teardown no lugar certo:** `teardown_should_run` passou a receber a
   ação — sucesso só derruba no `VerifyStack` (uma vez, quando
   `enabled`); `ProvisionStack`/`SyncStack` com sucesso nunca derrubam;
   qualquer falha derruba uma vez só com escopo `containers_only`,
   preservando o erro primário (o summary continua o da falha original).
   Testes: provision+sync com sucesso sem down (sequências exatas de
   argv capturadas); verify verde com exatamente um down (preexistente,
   segue válido); falha no provision com `containers_only` exatamente
   um down e erro primário preservado (preexistente, segue válido).
4. **Marcador de sync após a validação:** `sync_act` passou a gravar
   `.provision-synced.json` somente depois que `config` do transporte
   passa (exit 0); falha de validação/transporte não deixa marcador.
   Teste novo: transporte que falha na validação → sem marcador, com
   summary persistido da falha de sync (cobre o gap do finding 5, além
   do caso `.env` ausente preexistente).

Continua **não verificado**: compilação e execução de tudo (incl. o novo
caminho de alocação dentro do closure da costura e os testes de
sequência de argv). Comandos pendentes quando a CPU for liberada: os
mesmos da seção anterior.

## First compile (CPU liberada pelo operador, teto de 2 núcleos via systemd-run)

`cargo check --tests` com `CPUQuota=200%` + `CARGO_BUILD_JOBS=2`: RC 101, 7 erros —
`bollard::container::Config` sem generics (docker_adapter.rs:355,456); `mismatched types`
(provision_engine.rs:1363); campo `ports` inexistente em ContainerSummaryNetworkSettings
(docker_adapter.rs:156,215); `as_deref` em ContainerSummaryStateEnum (docker_adapter.rs:206);
closure `FnOnce` não-Send (docker_adapter.rs:263). Warnings de depreciação do Config também presentes.

## First compile — resultado (executor, somente `cargo check`, sem rodar testes)

Comando executado na raiz da worktree, exatamente o capado do operador
(`systemd-run --user --scope -p CPUQuota=200% --setenv=CARGO_BUILD_JOBS=2
--setenv=HOME=/home/ravi /home/ravi/.cargo/bin/cargo check --tests`),
três iterações até zerar:

1. **7 erros** (reproduzido o estado appendado acima).
2. **1 erro** — bound `'static` faltando no closure de `block_on_in_thread`.
3. **0 erros — `cargo check --tests` EXIT=0** (Finished em 32,2s na última iteração incremental);

Correções, uma por classe de erro (API real do bollard 0.19.4 lida no
registry local):

- `bollard::container::Config` (genérico/deprecado) → `bollard::models::ContainerCreateBody`
  em `build_sibling_config`/`run_sibling`. Junto, as options migraram para
  `bollard::query_parameters::*` (tipos novos e builders
  `ListContainersOptionsBuilder`/`LogsOptionsBuilder`/`RemoveContainerOptionsBuilder`),
  eliminando todos os warnings de depreciação do módulo novo.
- Portas publicadas e estado do container vêm do campo próprio do
  summary: `ContainerSummary.ports[].public_port` e
  `ContainerSummaryStateEnum::RUNNING` (sem `network_settings.ports`, sem
  `as_deref` sobre o enum).
- `block_on_in_thread`: bounds `FnOnce() -> Fut + Send + 'static`.
- `run_timed_blocking`: o `Ok(joined)` envolvia `Result<Result<…>>` —
  flatten com `?` no `map_err` do `JoinHandle`.

Warnings restantes no check final: **20 linhas de warning, todas
pré-existentes de outros módulos** (imports não usados em
`ephemeral`/`mesh_sync`, variáveis em testes legados, warning de manifest
de binário duplicado) — **nenhum warning referencia
`docker_adapter`/`provision_engine`/`provision_spec`/`run_workspace`**.

Não rodado (por instrução desta rodada): suíte de testes — o gestor a
roda em seguida, também capada. Nada de docker foi executado; nenhum
teste foi rodado pelo executor.

## Test run 1 (CPU cheia liberada)

`cargo check --tests` limpo (commit 46135a2). Suítes focadas:
- docker_adapter 12/0, provision_spec 19/0, run_workspace 12/0.
- provision_engine 35 passed / 3 failed:
  - `default_scaffolding_contains_plan_for_every_action` (tests/provision_engine.rs:328): unwrap em Err "sync_stack requires the generated .env ... run provision_stack first".
  - `plan_is_read_only` (:1175): esperado último compose `docker-compose.nginx-conf.yml`, obtido `docker-compose.yml`.
  - `pipeline_input_product_wins_over_generic_product` (:762): left 2 != right 1.

## Test run 1 — fix dos 3 failures (executor, CPU cheia)

Reprodução individual das três falhas antes de corrigir (mesmos erros do
gestor). Diagnóstico: **os três eram defeito de fixture dos testes, não
do código** — nenhuma asserção de contrato foi enfraquecida:

1. `default_scaffolding_contains_plan_for_every_action`: o teste rodava
   `SyncStack`/`VerifyStack` num workspace vazio, mas sync/verify exigem
   legitimamente os artefatos do provision do mesmo run (`.env` gerado —
   comportamento correto introduzido no whole-branch fix). Fixture agora
   semeia esse estado (`.env` gerado + inspector fake verde para o
   verify); as asserções de scaffolding `1/4…4/4` com `plan` nas três
   ações ficam intactas e passam.
2. `plan_is_read_only`: o `make_ctx` genérico pré-seta
   `compose_files=[docker-compose.yml]` (override explícito do chamador,
   honrado pelo plano por desenho — a costura real passa vazio). O teste
   agora limpa o preset, como a costura faz, e assere a lista completa
   do fileset do perfil terminando em `docker-compose.nginx-conf.yml`;
   a propriedade read-only (nada escrito) segue assertada.
3. `pipeline_input_product_wins_over_generic_product`: a asserção de
   contagem (`len == 1`) era anterior à sequência `config`→`up` do act
   do provision; o sucesso correto hoje são 2 requests. Asserção agora
   pinada mais forte: exatamente `[config --quiet, up -d]`, mantendo as
   provas de precedência (recusa `plex` com zero calls no primeiro caso;
   execução no inverso).

Resultado medido após o fix (CPU cheia, sem teto):

`/home/ravi/.cargo/bin/cargo test --test provision_spec --test run_workspace --test docker_adapter --test provision_engine`
→ **EXIT=0**: provision_engine **38/0**, provision_spec **19/0**,
docker_adapter **12/0**, run_workspace **12/0** (total 81 passed,
0 failed). Reprodução pré-fix das três: 0 passed / 3 failed (mesmos
panics do run do gestor).

## rustfmt dos módulos novos do engine (executor)

`rustfmt --edition 2021` aplicado **somente** aos 9 arquivos novos do
engine (`src/provision_{spec,engine}.rs`, `src/run_workspace.rs`,
`src/docker_adapter.rs` e os 5 arquivos de teste provision_*; arquivos
legados tocados — routes/pipelines/command/mesh/bootstrap/lib — ficaram
fora, com o drift pré-existente deles intacto). Diferença total da
formatação: 645 inserções / 234 deleções nos 9 arquivos (reflow puro).

Resultado medido logo após formatar, com o comando das cinco suítes
focadas (`--test provision_spec --test run_workspace --test
docker_adapter --test provision_engine --test provision_e2e_sim`):
**EXIT=0 — 83 passed, 0 failed** (provision_engine 38,
provision_spec 19, docker_adapter 12, run_workspace 12,
provision_e2e_sim 2). Nenhuma mudança de comportamento: só formatação.

## Rollout run real — bloqueio 1 (apply do manifesto)

`nrv pipeline run setup-apply` no hub novo: HTTP 400 `invalid_manifest — missing field 'command' at line 63`. Causa: `StageConfig.command` continua `String` sem `#[serde(default)]` (`src/routes.rs:1265`); stage só com `action` não desserializa, então a validação exactly-one nunca roda. Fix mínimo: `#[serde(default)]` no campo (ausente vira "" e a validação existente rejeita nomeia ambos/nenhum) + teste de desserialização JSON dos três modos.

### Bloqueio 1 — fix medido (executor)

Checagem no código desta worktree: `StageConfig.command` **já** tem
`#[serde(default)]` desde o commit `77c2884` (whole-branch fix, que
adicionou o campo `action`) — conferido em `HEAD:src/routes.rs` e no
histórico (`git log -S`). Ou seja: o binário publicado no hub é anterior
a esse commit; o fonte atual já desserializa stage só-`action`. O que
faltava é a prova pinada pela via real (JSON → `EventsConfig` →
validação), que os testes anteriores não cobriam (construíam o struct
direto em Rust):

- Novo teste `routes::tests::stage_json_action_only_deserializes_missing_command`:
  desserializa `EventsConfig` de JSON com stage só-`action` (asserindo
  `command == ""` e validação ok), só-`command` (ok), ambos (erro
  nomeado `both 'command' and 'action'`) e nenhum (erro nomeado
  `neither`). Nenhuma mudança de produção foi necessária além do teste
  (o default já existia); `db/pipelines.rs`/`api.rs` intocados — a
  compilação não exigiu.
- Medido: `cargo test --lib -- routes pipelines` → **EXIT=0, 41 passed /
  0 failed**; cinco suítes do engine → **EXIT=0, 83 passed / 0 failed**
  (38/19/12/12/2). `git diff --check` limpo.
- **Ação para o gestor:** republicar o hub a partir do HEAD atual
  (≥ `77c2884`, com este commit de regressão) — o binário anterior ao
  whole-branch fix é o que rejeitou o manifesto com HTTP 400. Nenhum
  outro bloqueio de desserialização é conhecido nesta via
  (`RepoConfigFile → PipelineConfig → StageConfig`, mesmo tipo).

### Bloqueio 1 — eliminação da ambiguidade (medido)

Diagnóstico do gestor: o binário publicado contém o código novo, mas a
camada `COPY src` em cache de árvore anterior no build do pipeline
serviu o `routes.rs` velho. Por instrução, a ambiguidade foi morta no
tipo (além de forçar rebuild da camada):

- `StageConfig.command: String` → `Option<String>` com
  `#[serde(default, skip_serializing_if = "Option::is_none")]`.
  Ausente desserializa `None`; serialização omite o campo. A validação
  exactly-one existente decide os três modos (só-action ok, só-command
  ok, ambos/nenhum = erro nomeado) — semântica inalterada.
- Usos adaptados tratando `None` como vazio: validação em `routes.rs`,
  `normalize_stages` e bind do step em `src/db/pipelines.rs` (com trim
  também no `action`), dispatch e lista de comandos do bootstrap e
  chamada legada em `src/pipelines.rs`. `destinations/command.rs`,
  `provision_engine.rs`, `api.rs` e `api_pipelines.rs` **não precisaram**
  de mudança (os usos ali são de outros structs — subscriber/run/step —
  provado pela compilação do workspace inteiro).
- Literais de teste adaptados: `src/routes.rs` (2), `src/mesh.rs` (1),
  `tests/nerv_setup_manifest.rs` (4 asserções), `tests/pipelines_config.rs`
  (4). O teste JSON de regressão agora assere `command == None` no modo
  só-`action`.
- Medido: `cargo check --tests` **EXIT=0** (workspace inteiro);
  `cargo test --lib -- routes pipelines` **41/0 EXIT=0**;
  `nerv_setup_manifest` **8/0** + `pipelines_config` **13/0**;
  cinco suítes do engine **83/0 EXIT=0**. `git diff --check` limpo.
- Republicar a partir deste commit força a camada `COPY src` nova
  (hash do arquivo mudou junto do tipo) e elimina o modo de falha.

## Rollout run real — bloqueio 1 (diagnóstico do gestor)

O binário publicado (43d76290, hash conferido igual ao do hub local) contém o código novo (`provision_stack`, validação exactly-one), mas o hub rejeita stage só com `action` com `missing field 'command'` na linha 63 — perfil compatível com camada `COPY src` em cache de árvore anterior no build do pipeline. Correção: `StageConfig.command` vira `Option<String>` (default + skip_serializing_if none), o que muda o hash da camada e garante a semântica; republicar a partir da branch.

## Rollout run real 21 — falha de bind do sibling (contido)

Run 21 (hub local 8097, projeto media-stack-21) travou no provision: containers em restart loop; hub do stack com `lendo /data/events.json: Is a directory`, AniDeck com DB readonly. Causa: o irmão compose monta a raiz do run em `/work` dentro do sibling; binds relativos do compose são resolvidos pelo CLI como `/work/...` e repassados ao daemon do host, onde não existem (o daemon cria dirs vazios no host). O setup shell evitava isso com bind identidade (mesmo path nos dois lados). Contenção: run interrompido via restart do serviço do hub, containers media-stack-21-* removidos, hub healthy; dirs vazios antigos do incidente de 14:50 removidos em /work. Fix: sibling com bind identidade host_root:host_root + workdir na mesma raiz.

## Fix run real 21 — bind identidade no sibling compose (medido)

Correção em `src/docker_adapter.rs` (`build_sibling_config`): a raiz do run é montada no sibling em identidade (`<host_root>:<host_root>`, nunca `<host_root>:/work`), o working dir do sibling é o próprio `host_root` e o argv passa `--project-directory <host_root>` (era `/work`), com os `-f` reescritos para o mesmo path absoluto no host (`sibling_file_arg` substitui `container_file_arg`). Proteções mantidas: `/work/...` (e qualquer path só-de-container) continua rejeitado como fonte de bind pela tradução da Task 2 (`translate_for_bind` em `workspace_for` e nos arquivos), socket do daemon montado, argv tipado sem shell. O `container_root=/work` do `RunWorkspace` segue apenas como prefixo rejeitado nessa tradução — nada mais o usa como alvo/workdir no sibling.

Regressão pinada em `tests/docker_adapter.rs`: RED antes do fix (2 falhas — `sibling_spec_binds_only_host_paths_and_runs_argv` e `fake_transport_records_typed_request_without_shell` com workdir `/work` em vez do host root), GREEN depois. Asserções novas: bind source == target == host_root, workdir == host_root, `--project-directory` == host_root, `-f` no path absoluto do host, nenhum bind com alvo `/work` e fonte divergente, nenhum argv `/work...`. O fake transport (gravação da requisição) constrói o spec a partir da captura e asserta a forma identidade.

Medido (cinco suítes focadas do engine, exit 0): `provision_spec` **19/0**, `run_workspace` **12/0**, `docker_adapter` **12/0**, `provision_engine` **38/0**, `provision_e2e_sim` **2/0** — total **83/0**. O E2E simulado não precisou de ajuste (o fake não monta o spec do sibling; as requisições tipadas não mudaram) e segue verde sem enfraquecer asserções de ordem. `rustfmt --check` limpo nos dois arquivos tocados. Sem push (gestor republica); sem merge/publish/deploy; media-stack intocado.

## Rollout run real 22 — artefatos pré-up faltantes (contido aos 4 min)

Com bind identidade o sibling já acerta os paths, mas o stack entra em restart loop: o workspace clonado não tem `events.json` (render do setup shell), `proxy.json` nem as pastas `hub-data`/`anime-data` — o daemon cria diretórios vazios nesses paths e o hub lê `/data/events.json` como diretório, AniDeck não abre o DB. Bônus: gluetun sem registro WARP (`endpoint IP is not set`) porque o engine não roda o equivalente a `scripts/warp-register.py`. Run contido (hub reiniciado, run interrompido, containers removidos, hub healthy). Fix: antes do `up`, renderizar `events.json` via argv tipado (`python3 scripts/events-render.py ...`), criar bind-sources (arquivo `{}` p/ `.json`, diretórios p/ demais), e garantir `vpn/warp.conf` (registro via `scripts/warp-register.py` ou cópia de `VPN_CONF` customizado), tudo atrás de runner injetável testável.

## Regra de monitoramento do próximo run real (operador, 2026-12-14)

Checks de 1 em 1 minuto durante qualquer run real: estado do stage + containers do projeto + logs dos que estiverem em restart. Qualquer loop/erro novo é inspecionado no primeiro minuto em que aparece; nada corre até timeout de 30 min.

## Run 22 fix (executor, CPU cheia)

Pré-`up` implementado no `ProvisionStack` (`src/provision_engine.rs`), antes de `config --quiet` e de `up -d`, atrás do seam generalizado do clone: novo trait `ArgvRunner` (`run(program, args, cwd, env)`, argv sem shell) + produção `SystemArgvRunner`; `BuiltinCtx.argv_runner: Option<_>` (`None` = produção, costura em `src/pipelines.rs:1140` segue `None`). O `GitAniDeckCloner` mantém a especialização de credencial no mesmo padrão trait+produção.

Ordem e conteúdo, uma função por artefato:

1. **Render (`ensure_events_rendered`):** pré-check `python3 --version` nomeado; diretório vazio stale em `events.json` removido (não-vazio = erro nomeado); argv `python3 scripts/events-render.py scripts/events.json ./events.json --stack headless <extra>` com cwd na raiz do run. `<extra>` espelha `setup.sh:833-855` lido no media-stack: `PTBR_SUBS=1` → `--with translator`; bloco ANIME=1 (sempre no perfil — o `.env` gerado grava `ANIME=1`) → `--with anideck --anime --without sonarr`; `DEPLOY_AUTO=1` → `--deploy --pipelines <PIPELINE_FLAVORS|default>`. Pós-condição: `events.json` arquivo regular, senão erro nomeado.
2. **Bind-sources (`ensure_bind_sources`):** lista explícita mínima do fileset atual, documentada em `BIND_SOURCE_DIRS`/`BIND_SOURCE_JSON_FILES` (a interpolação `${VAR:-./dir}` torna a varredura textual dos `volumes` não-confiável): `hub-data`/`anime-data`/`vpn` criados 0755 se ausentes; `proxy.json` criado com `{}` se ausente (arquivo existente preservado; diretório vazio removido; tipo errado = erro nomeado).
3. **VPN (`ensure_vpn_warp_conf`, só com gluetun ligado):** `vpn/warp.conf` existente nunca é sobrescrito. Default → `python3 scripts/warp-register.py --out vpn/warp.conf` pelo runner, falha ou ausência do arquivo = erro nomeado. `VPN_CONF` customizado (≠ default, comparação por componentes) → arquivo exigido (absoluto ou relativo à raiz do run; ausente = erro nomeado) e copiado para `vpn/warp.conf` (0600) sem o conteúdo aparecer em argv, requests, `.env` ou output.
4. Falha em qualquer passo aborta o `provision_act` antes de qualquer chamada compose; o scaffolding persiste o summary nomeado (seção `act`).

Testes (regressão pinada junto do fix):

- `tests/provision_e2e_sim.rs`: `SimArgvRunner` cria `events.json`/`warp.conf` stub ao ser invocado; `SimTransport` tira snapshot no instante do `up` — caminho feliz assere os cinco artefatos prontos nesse instante, argv do render (`--stack headless --anime`, cwd na raiz), registro WARP e modo 0755. Novos: falha de render → zero chamadas compose + summary nomeado; `VPN_CONF` customizado copiado sem vazar o conteúdo (destino é o único arquivo do run com o marcador; requests/output/`.env` limpos; registro não roda); conf existente preservado; conf customizado ausente → erro nomeado sem compose.
- `tests/provision_engine.rs`: `FakeArgvRunner` no `make_ctx`; novos casos de falha de render (zero compose + summary) e de diretório vazio stale substituído; a asserção antiga "nenhum arquivo de credencial é fabricado" foi invertida para o contrato novo (warp registrado antes do `up`).

Medido (pós-rustfmt dos arquivos do engine; `rustfmt --check` limpo, `git diff --check` limpo):

`/home/ravi/.cargo/bin/cargo test --test provision_spec --test run_workspace --test docker_adapter --test provision_engine --test provision_e2e_sim` → **EXIT=0 — 89 passed / 0 failed** (`docker_adapter` 12, `provision_e2e_sim` 6, `provision_engine` 40, `provision_spec` 19, `run_workspace` 12). Baseline pré-fix das cinco suítes: 83/0 (a falha nova de RED foi a asserção do contrato antigo no `provision_engine`, invertida junto do comportamento).

Concerns para o gestor:

- Fora do diagnóstico do run 22: `nginx/nginx.generated.conf` também é bind-source de arquivo do fileset (`docker-compose.nginx-conf.yml`, gerado pelo passo 5b do setup) e continua não garantido pelo engine — se o run 23 tropeçar nele, é o mesmo padrão de fix.
- Conf customizado com destino já existente: o engine preserva o existente em silêncio (nunca sobrescreve); o `setup.sh` aborta quando o conteúdo diverge. Escolha deliberada, registrada aqui para o reviewer.
- Sem push/merge/publish/deploy; media-stack intocado (leitura apenas).

## Rollout run real 23 — deadlock do forwarder (contido)

Stack subiu saudável (todos os containers healthy aos 4 min, artefatos corretos), mas o stage `provision` nunca fechou: a costura clona `live_tx` para o ctx (`pipelines.rs:1076`) e mantém o original vivo no escopo de `attempt_stage`; depois do `execute_builtin` retornar, `forwarder.await` espera o canal fechar para sempre (o caminho legado MOVE o sender, por isso não trava). Threads do hub todas parked, nenhum work em andamento. Contenção: restart do serviço do hub (run 23 interrupted, hub healthy); containers media-stack-23-* seguem de pé para inspeção/teardown posterior. Fix: mover (não clonar) o sender no braço builtin.

### Deadlock do forwarder — fix medido (executor)

- **Causa no seam:** o braço builtin fazia `live_tx.clone()` para o ctx e
  o sender original ficava vivo no escopo de `attempt_stage` até depois
  do `forwarder.await` — o canal nunca fechava e o stage travava com o
  executor já terminado (o legado move o sender, por isso não travava).
- **Correção (`src/pipelines.rs`):** novo `LiveSinkSlot` — dono único do
  sender da tentativa, tomado exatamente uma vez pelo ramo que executa:
  builtin move para o `BuiltinCtx` (sem clone; os sub-caminhos de erro
  sem ctx dropam a variável local ao fim do ramo), legado move para
  `execute_with_access_redacted`, e o ramo de erro de dispatch também
  toma/dropa o sender. Defesa adicional: o closure do `spawn_blocking`
  faz `drop(builtin_ctx)` explícito após `execute_builtin`, liberando
  qualquer clone interno do sender (ex.: o do contexto clonado no engine)
  antes de a task terminar — quando o engine termina, todos os senders
  morreram e o forwarder termina.
- **Regressão (sem DB/Docker):**
  `pipelines::tests::live_slot_builtin_path_closes_channel_after_engine_finishes`
  exercita o mesmo slot/tomada do seam: mensagem entregue antes do fim e
  canal fechando (`recv() == None`) em timeout curto depois que o holder
  do engine morre; sender só pode ser tomado uma vez.
- **Medido:** `cargo test --lib -- pipelines` **22 passed / 0 failed**;
  cinco suítes do engine **97 passed / 0 failed** (46/19/12/12/8);
  ambos EXIT=0. `git diff --check` limpo. Republicar a partir deste
  commit destrava o retry do run 23 (os containers `media-stack-23-*`
  seguem para teardown pelo fluxo normal).
