# `nrv pipeline run` com prompt interativo — design aprovado

Status: aprovado pelo operador em 2026-12-11. Implementação pendente.

## Intenção

O `nrv pipeline run` já lê `./nerv.json`/`--from`, aplica o manifesto e dispara a pipeline. O operador quer **prompt interativo real**, com os campos declarados no próprio manifesto versionado, em vez de exigir que o usuário monte um JSON de input na mão. A CLI usará `dialoguer` para Input/Select/Confirm/Password; o script/manifesto continua dono da declaração dos campos.

## Goals

- `PipelineConfig` ganha bloco `inputs` opcional com campos tipados.
- `nrv pipeline run <slug>` em TTY pergunta os campos declarados, valida e envia os valores no corpo da run.
- Sem TTY ou com `--input nome=valor`/`--values arquivo.json`, o fluxo segue não interativo.
- Campos `secret` usam prompt sem eco e nunca aparecem em log/stdout/URL; valores via `EVENT_HUB_INPUT_*`.
- Contrato do hub e allowlist de comandos permanecem; nenhum shell arbitrário vem do JSON.

## Non-goals

- Não transformar o `setup.sh` em pipeline interativa via executor.
- Não implementar formulário no painel web.
- Não mudar o `pipeline run` existente sem `inputs` ( continua igual).
- Não criar escopos/roles; secret único do mesh permanece, com fail-closed nas rotas `/nerv/*`.

## Constraints medidas

- `PipelineConfig` em `src/routes.rs:853-863` tem `slug`, `name`, `description`, `stages`, `environments`; validação em `:887-953`.
- Input da run já é JSON arbitrário em `src/api_pipelines.rs:266-280` e vira `EVENT_HUB_EVENT` em `src/pipelines.rs:821-823`; o JSON completo é gravado em `pipeline_runs.input` e filtrado em testes (`tests/pipelines_trigger.rs:394-401`).
- `environments` já é `BTreeMap<String, BTreeMap<String,String>>` e `input.environment` seleciona o conjunto (`src/pipelines.rs:489-499`).
- CLI: `Command::Pipeline/PipelineCommand::Run` em `src/bin/nervature-cli.rs`; `request_json` `:119-156`; stdin só em `chat --ack` `:1255-1256`; `nerv_run_body` e `fetch_manifest` no próprio bin.
- `Cargo.toml` não tem `dialoguer`/`inquire`/`rpassword`; `Cargo.lock` sem essas crates.
- Rust edition 2021 (`Cargo.toml:4`); `std::io::IsTerminal` disponível na toolchain desde 1.70.

## Abordagens

1. **`dialoguer` + trait `Prompter` (escolhida):** manifesto declara campos; CLI pergunta com `dialoguer`; trait permite fake nos testes. Custo: 2 dependências (`dialoguer`, `console` transitiva) e Cargo.lock.
2. **Stdin puro com `std::io`:** sem dependência, mas senha ecoa e Select/Confirm manuais. Descartado por secret.
3. **`inquire`:** mais validação pronta, porém maior e sobrepõe ao `clap`; descartado.
4. **Formulário no hub/front:** mais trabalho e muda o dashboard; fora do escopo.

## Partes decididas

- **Schema:** `PipelineConfig.inputs: Vec<InputField>` com `#[serde(default)]`; `InputField { name, label, kind, required, default, options, help }`. `kind` ∈ `text|select|confirm|secret`. `name` usa regex de env `[A-Z0-9_]+` (caixa alta), 1..64; `label` 1..120; `options` obrigatório e não vazio para `select`; `default` deve pertencer a `options` quando `select`; `secret` nunca tem `default` literal.
- **Prompt:** `Prompter` trait com `text/select/confirm/secret`; impl real usa `dialoguer` (`Input`, `Select`, `Confirm`, `Password`); impl fake devolve respostas sequenciais para teste determinístico. `TTY` detectado por `std::io::IsTerminal`; sem TTY e sem valores suficientes → erro 3.
- **Precedência:** `--input nome=valor` > `--values arquivo.json` > `NERVATURE_INPUT_<NAME>` > prompt (se TTY) > `default` do manifesto > erro 3 para obrigatório.
- **Corpo da run:** os valores não secretos viram `{"inputs": {NOME: valor, ...}}` no JSON enviado ao hub, junto com `{namespace, config, pipeline}`; o hub repassa para `pipeline_runs.input` e injeta `EVENT_HUB_INPUT_<NOME>` no env do stage, mantendo `EVENT_HUB_EVENT` intacto. Decisão do controller: não criar campo novo no request — reaproveitar `input` de `NervRunRequest`, com o objeto `inputs` dentro dele.
- **Segredo:** decisão aprovada pelo operador = **memória volátil por `run_id`**. O valor real nunca entra em `pipeline_runs.input`: o hub guarda `{run_id -> {NOME: valor}}` em mapa temporário no `PipelineWorker`, injeta `EVENT_HUB_INPUT_<NOME>` no env do stage e remove após uso; em `pipeline_runs.input` o nome aparece com `"***"`. Se o hub reiniciar antes do stage, a run falha com `secret_unavailable` — sem segredo persistido. A CLI nunca imprime o valor; sem TTY, segredo obrigatório vem de `NERVATURE_INPUT_<NAME>`, e `--input`/`--values` para campo secret são rejeitados com erro 3 (ratificado: segredo só por env/prompt; custo: nenhum canal em lote para secret).
- **Validação:** tipo, `required`, `options` e padrão são checados na CLI antes do POST; o hub revalida contra o **config do próprio `/nerv/run`**, sem coluna nova no DB, e rejeita campo desconhecido com 400 `unknown_input`. POSTs diretos em `/pipelines/{slug}/run` continuam com input arbitrário, mas exigem token fail-closed; não ganham revalidação de `inputs` nesta frente.
- **Metadados e injeção (T5):** o `/nerv/run` grava `input.__nrv_inputs = {declared:[...], secret:[...]}` depois da validação; o worker injeta apenas a interseção declarada e resolve a máscara só para os nomes marcados como `secret`. Assim um valor de texto literal `"***"` não vira segredo, a máscara não colide e um POST direto em `/pipelines/{slug}/run` (sem os metadados) não injeta `EVENT_HUB_INPUT_*`; a chave interna é removida de `EVENT_HUB_EVENT`. Stdout/stderr, `pipeline_step_attempts`, `pipeline_steps`, `pipeline_runs.error` e payloads publicados passam por `redact_secrets` antes de qualquer persistência/publicação.
- **Fronteira do POST direto:** `/pipelines/{slug}/run` continua sem revalidar `inputs` contra o manifesto e exige o token fail-closed; por não carregar `__nrv_inputs`, não ganha injeção de env nesta frente.
- **Compatibilidade:** pipeline sem `inputs` segue com o corpo atual; `--input` em pipeline sem declaração é erro 3, não silêncio.
- **Testes:** unit do schema/validação, fake `Prompter` com RED/GREEN, teste de `--input`/`--values`, teste de vazamento de secret, contrato da CLI e integração com hub fake.

## Decisões do controller

- Env injetado: `EVENT_HUB_INPUT_<NAME>`; segredo em memória volátil por `run_id`, `"***"` no DB (aprovado pelo operador).
- `--values`: JSON plano `{NOME: valor}`; a CLI normaliza para `{inputs:{...}}` no corpo.
- `dialoguer` entra como dependência normal (o bin `nrv` é o mesmo package).
- Revalidação no hub contra o config do corpo do `/nerv/run`; sem migration.
- Valores reaproveitam `input` de `NervRunRequest`; sem novo campo top-level.
