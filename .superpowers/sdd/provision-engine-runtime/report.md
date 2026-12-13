# Report — frente `provision-engine-runtime` (Tasks 3–4)

Continuação da frente `provision-foundation` (mesma worktree/branch
`feat/provision-foundation`, sobre as Tasks 1–2 + fixes aprovados em
leitura).

## Estado

**Não verificado — aguardando liberação de CPU.**

Por ordem do operador: nada foi compilado nem testado nesta rodada (sem
`cargo`, `rustc`, `docker` nem suíte). A única verificação executada foi
`git diff --check`. Código e testes foram escritos completos e conferidos
por leitura contra o plano e contra os padrões existentes do repo
(conexão bollard de `src/main.rs`, lifecycle de `destinations/command.rs`,
sink vivo de `src/pipelines.rs`), mas erro de tipo só aparece na primeira
compilação. Nenhum verde é alegado.

## Arquivos

Criados:

- `src/docker_adapter.rs` (Task 3) — `PortAllocator{taken}` (preferência
  livre → ela; ocupada → próxima livre distinta < 65535; esgotamento e
  preferência zero são erros nomeados), `host_port_free` via probe de
  bind, `ComposeRequest`/`ComposeOutput` tipados (argv apenas; `Debug`
  manual imprime só as chaves de `env`), trait `ComposeTransport`,
  `build_sibling_config` puro (valida via `translate_for_bind` da Task 2:
  workspace em path de host, arquivos de compose traduzidos para
  `/work/...`, nenhum bind source `/work`, argv
  `docker compose --project-directory /work -p <project> -f … <args>`)
  e `DockerComposeTransport` via bollard (irmão `docker:27-cli`, binds
  workspace→`/work` e socket do daemon, working dir `/work`,
  create→start→wait→logs→remove). A trait é síncrona por contrato do
  plano; o transporte real roda o lifecycle async em thread dedicada com
  runtime próprio.
- `src/provision_engine.rs` (Task 4) — `BuiltinAction::{ProvisionStack,
  SyncStack, VerifyStack}` parseado do catálogo canônico de
  `provision_spec` (dono único do catálogo), `FailureSummary`
  (run/seção/ação/projeto/portas + cauda de 40 linhas redigida via
  `redact_tail`, persistido em `<run_root>/.provision-failure.json`),
  `execute_builtin(action, &BuiltinCtx)` com scaffolding
  preflight→plan→act→verify emitindo `PROGRESS n/total` pelo
  `LiveSink` existente (try_send best-effort) e `act` tipado chamando o
  `ComposeTransport` (`config --quiet`); em falha (exit ≠ 0 ou erro de
  transporte) o resumo é gravado antes de propagar, e o erro do
  transporte volta já redigido. `execute_for_command` é a decisão de
  dispatch testável: nome builtin exato executa, nome builtin-like
  desconhecido (`provision_*`/`sync_*`/`verify_*` fora do catálogo) é
  erro antes de qualquer chamada ao transporte, resto é legado (`None`).
- `tests/docker_adapter.rs` — matriz do alocador (preferência livre,
  próxima livre, duas alocações distintas, esgotamento, zero,
  probe livre/ocupado antes/depois), transporte fake gravador e spec do
  irmão sem bind source `/work` e sem shell (argv puro, binds só de host,
  env fora do argv), rejeições de paths de container, `Debug` do request
  sem valores de env.
- `tests/provision_engine.rs` — `ProvisionStack` emite `PROGRESS 1/3…
  3/3` ordenado sem escrever resumo no sucesso; falha injetada grava o
  resumo com seção/ação/projeto/portas e cauda redigida (`***`, sem o
  segredo no arquivo nem no erro); exit ≠ 0 retorna outcome com o resumo;
  ação desconhecida erra com zero chamadas ao transporte; comando legado
  não entra no engine; catálogo canônico exato; cauda de 40 linhas.

Alterados (costura mínima):

- `src/pipelines.rs` — só o bloco da chamada em `attempt_stage`: nome
  builtin exato constrói o `BuiltinCtx` (run id, workspace do clone
  gravável, projeto via `project_name_for`, portas alocadas 80/32560,
  redações, sink vivo.clone()) e executa em `spawn_blocking`, mapeando o
  outcome para o mesmo `ExecRun` que o legado produz; sem workspace
  gravável ou sem porta livre vira erro de evidência explícito antes do
  transporte. O ramo legado (`Ok(None)`) preserva a chamada histórica
  verbatim.
- `src/destinations/command.rs` — só uma guarda no topo de
  `execute_with_access_redacted`: nome builtin-like desconhecido retorna
  `ExecRun` de erro antes de spawnar qualquer coisa. Todo o resto do
  arquivo intocado.
- `src/lib.rs` — só `pub mod docker_adapter;` e `pub mod provision_engine;`.
- `TODO.md` — seção PER1 atualizada no mesmo instante de cada status.

## Decisões dentro das lacunas (para o reviewer)

- **Veículo do dispatch:** `StageConfig` (em `src/routes.rs`, fora dos
  owner paths desta rodada) não tem campo `action`; a declaração builtin
  é o próprio `command` do stage ser exatamente o nome da ação
  (`provision_stack` etc.). Quando a frente de rollout ligar o
  media-stack, ou o manifesto usa esses nomes como comando, ou um campo
  `action` dedicado entra via `routes.rs` em frente própria — a decisão
  (`builtin_action_for_command`, dono único em `provision_engine`)
  não muda.
- **Onde a execução mora:** o plano nomeia `destinations/command.rs`,
  mas o contexto necessário (run id, workspace gravável, sink, redações)
  só existe em `attempt_stage` (`src/pipelines.rs`). Desenho adotado:
  execução em `pipelines.rs`, guarda de desconhecidos no entrypoint
  legado em `command.rs`. Comportamento observável é o do contrato:
  builtin não chama o legado, legado intocado.
- **Esqueleto:** `act` = validação `docker compose config --quiet` via
  transporte para as três ações; semântica AniDeck é a Task 6. Portas do
  seam usam as preferências canônicas 80/32560 do alocador (o manifesto
  continua dono das preferências declaradas; a leitura delas pelo seam é
  da Task 6).
- **Semântica de falha:** exit ≠ 0 → `Ok(ActionOutcome)` com código e
  `summary_path` (o chamador converte em erro de evidência); erro de
  transporte → resumo gravado e `Err` redigido.

## Comandos que faltam rodar quando a CPU for liberada

1. `/home/ravi/.cargo/bin/cargo test --test docker_adapter`
2. `/home/ravi/.cargo/bin/cargo test --test provision_engine`
3. `/home/ravi/.cargo/bin/cargo test --lib pipelines`
4. Suíte completa do manager (`cargo test --no-fail-fast`) e
   `rustfmt --edition 2021 --check` nos arquivos tocados.

Riscos conhecidos de primeira compilação (conferidos por leitura, não
medidos): campo `working_dir`/`cmd`/`env` de `bollard::container::Config`
e igualdade de `MountTypeEnum` (espelhados do uso em `command.rs`), e
`Send`abilidade do `BuiltinCtx` no `spawn_blocking`.

## Ban-list respeitada

Sem compilar/testar/docker; sem push/merge/deploy; sem tocar media-stack,
`/opt/stacks`, `.env`, manifests de produção ou imagens `hub-executor:*`;
nenhum `Command::new("sh")` nem string de shell nos módulos novos
(verificado por busca); paths explícitos no commit (nada de `git add -A`);
um escritor nesta worktree; nenhum subagent despachado.
