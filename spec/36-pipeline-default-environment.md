Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 36 — `default_environment` no manifesto (genérico) + CLI usa sem prompt/flag

## Pedido (operador, 2026-12-17)
Manifesto genérico declarar o ambiente padrão do pipeline; `nrv pipeline run` sem `--environment` e sem TTY roda o default (ou falha se não declarado). `media-server-stack` declara os ambientes completos + default no `nerv.json` dele; `nervature` continua genérico.

## Estado atual
- `nerv.json` do media-stack só declara nomes vazios (`"teste": {}`); `provision.yaml` carrega destino/nome.
- CLI: flag vence; sem flag + TTY → prompt com default hardcoded `"local"` se existir, senão primeiro; sem flag + sem TTY → `None` (body byte-identico antigo). `default_environment` não existe no schema.

## Comportamento esperado
1. Schema (`PipelineConfig`): novo campo opcional `default_environment: Option<String>` (skip serializing if None).
2. Validação: se presente, deve ser uma chave existente em `environments` (fail nomeado).
3. CLI `resolve_pipeline_environment`:
   - Flag continua vencendo.
   - Sem flag + TTY: prompt usa o `default_environment` do manifesto como pré-seleção (em vez de "local"/primeiro).
   - Sem flag + **sem TTY** (ou pipe): se `default_environment` presente → resolve para ele (sem prompt, sem `None`); ausente → `None` (comportamento antigo).
   - Validação: default resolvido deve estar em `environments` (já coberto pelo item 2).
4. Nenhuma mudança no engine/hub: o nome selecionado já viaja como `input.environment`; destino segue resolvido pelo provision.
5. `media-server-stack` (fora deste item): declara `environments` completos + `default_environment: "teste"` no `nerv.json` dele.

## Owner paths
- `src/routes.rs` (schema `PipelineConfig` + validação)
- `src/bin/nervature-cli.rs` (`resolve_pipeline_environment`)
- Testes unitários do CLI (novo default sem TTY + prompt usa default)
- `spec/36-pipeline-default-environment.md`, `TODO.md` (item DEFAULT-ENV-1)

## Ban-list
- Sem mexer no provision engine, no hub, no `provision.yaml`, no `events.json`.
- Sem hardcode de nomes de ambiente (`local`, `teste`, `anime2`): apenas o schema genérico.

## Aceite (antes/durante/depois)
1. RED: sem `default_environment`, sem flag, sem TTY → `None` (hoje); com `default_environment` + sem TTY → falha antes e passa depois.
2. GREEN: CLI tests dirigidos cobrindo (a) prompt usa default do manifesto, (b) sem TTY resolve default, (c) validação falha se default não declarado.
3. Schema validation: `default_environment` não declarado em `environments` → erro nomeado no parse/validação.
4. `git diff --check` limpo, rustfmt limpo nos hunks.
5. Commit local, caminhos explícitos, sem push/merge; reviewer + gate do gestor.

## TODO (processo)
- [in progress] Step 1: schema `default_environment` + validação + CLI resolver (prompt + auto no TTY/pipe).
- [pending] Step 2: testes dirigidos + suite `nervature-cli`, fmt/diff-check, commit explícito.
- [pending] Step 3: reviewer + gate; media-stack segue em item separado.