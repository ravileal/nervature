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
