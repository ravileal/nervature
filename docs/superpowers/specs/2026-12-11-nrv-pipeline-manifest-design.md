# `nrv pipeline run/update` — design para aprovação

Status: desenho aprovado pelo operador em 2026-12-11. Implementação pendente.

## Intenção

Hoje o hub já executa pipelines declaradas em `.event-hub.json` via `POST /pipelines/{slug}/run`, mas não existe CLI para disparar, nem forma de apontar para um manifesto externo e atualizá-lo depois. O operador quer:
- `nrv pipeline run` por padrão lê `./nerv.json` do diretório executado;
- aceitar uma URL externa ou link de repo Git como fonte do manifesto;
- salvar a fonte para permitir `nrv update anime2` (rebuscar, validar e aplicar).
- Generalizar o plugin Docker de forma que o nerv interprete e execute scripts declarados como pipelines.

## Goals

- CLI `nrv pipeline run [slug] [--from <fonte>] [--name <nome>]` e `nrv update <nome>`.
- `nerv.json` é um manifesto declarativo (stages/allowlist), nunca shell arbitrário.
- Fonte externa: URL HTTPS ou repo Git com ref pinado; salva como `nome -> repo/ref/caminho/hash`.
- Reutilizar o motor de pipelines existente (`RepoConfigFile.pipelines`, `/pipelines/{slug}/run`, stages, executor Docker).
- Token obrigatório e fail-closed em todas as rotas novas, antes de expor a CLI.

## Non-goals

- Não executar `setup.sh` inteiro pelo nerv (interativo, segredos no `.env`, force-recreate do próprio hub, `sudo/ufw`).
- Não aceitar comando shell arbitrário vindo de JSON; regex atual `^[a-z0-9][a-z0-9._-]*$` permanece.
- Não suportar forges além de GitHub nesta frente (raw URL determinística).
- Não criar escopos/roles — documentar o risco do secret único.
- Não dar fetch irrestrito: allowlist de repos, ref pinado e hash obrigatórios.

## Constraints medidas

- `PipelineConfig`/`StageConfig` em `src/routes.rs:420-466`; validação em `:887-953`; regex de comando `:608-615`.
- `POST /pipelines/{slug}/run` em `src/api_pipelines.rs:322-375`; corpo JSON arbitrário, resposta `202 {"run_id"}`; rota **sem auth** hoje (`src/api.rs:162`).
- Executor: allowlist de nomes de arquivo em `executor/runner.py:37-76`; montagem `/scripts` RO em `src/destinations/command.rs:248-267`; `docker:true` dá socket RW + `/stack` RO + `/data` RW (`:281-324`).
- `setup.sh` é provisionador de host: 12 etapas, `.env` reescrito (`1338-1449`), `events.json`/`proxy.json`/nginx gerados, force-recreates (`1960/2029/2216`), `sudo ufw` (`1731-1744`).
- Padrão seguro: `pipeline-sync-stack.sh:95-125` copia/rendereiza configs no `STACK_DIR` e delega restart a `pipeline-restart-hub.sh:52-55`.
- `RepoConfigFile` usa `deny_unknown_fields` + 512 KiB (`src/repo_config.rs:9-31,43`); `apply_text` reconcilia SQLite (`:179-198`).
- CLI: `Command` em `src/bin/nervature-cli.rs:533-565`; `request_json` `:119-156`; `print_json` `:364-366`.

## Abordagens

1. **Pipeline declarativa com manifesto versionado (escolhida):** `nerv.json` contém blocos `version/namespace/pipelines` no formato `RepoConfigFile`; CLI lê local ou busca fonte, valida, envia ao hub; hub aplica config e dispara run; fonte é salva para `update`. Reusa motor e allowlist. Custo: nova rota no hub + tabela de fontes + auth + CLI.
2. **Runner genérico de scripts:** `nrv script run <arquivo>` com plugin Docker executando qualquer path. Mais flexível, mas código arbitrário; exigiria escopos fortes e validação de paths. Descartado por risco.
3. **Executar `setup.sh` direto pelo executor:** descartado — interativo, segredos, self-recreate, host-only.

## Partes decididas

- **Manifesto**: `nerv.json` usa o schema `RepoConfigFile` (JSON), com `pipelines` declaradas. Nenhum campo novo de comando arbitrário.
- **Fonte local (default)**: CLI lê `./nerv.json`; se ausente, erro 3 com mensagem clara. `--from` aceita:
  - `https://.../nerv.json` (URL HTTPS absoluta);
  - `https://github.com/<owner>/<repo>@<ref>[:<path>]` (ref pinado; path default `nerv.json`).
- **Allowlist**: hub mantém block `nerv_sources.allowlist` na config versionada; só domínios/repos listados são aceitos. Ref pinado e hash SHA256 do manifesto são gravados; `update` rejeita mudança de hash sem confirmação explícita (`--force`).
- **Persistência**: tabela `nerv_sources(name, kind, source, ref, manifest_path, hash, updated_at)` PK `(name)`, criada idempotentemente em `src/db/migration.rs`.
- **API**: `POST /nerv/run` com `{namespace, config, name?, source?}` — valida, `apply_text` (dry_run=false), salva fonte e dispara `POST /pipelines/{slug}/run`; `GET /nerv/source?name=`; `POST /nerv/update` re-busca a fonte salva. Token obrigatório e fail closed em todas.
- **Auth**: todas as rotas `/nerv/*` e `/pipelines/*/run` passam a exigir `x-mesh-token` configurado; sem token, 401. Essa é uma mudança de compatibilidade consentida pelo operador.
- **CLI**: `nrv pipeline run [slug] --from <source> --name <nome> --json` e `nrv update <nome> [--force] [--json]`; exit codes 0/3/4/1 como `config`.
- **Script de setup**: o manifesto declara uma pipeline `setup-apply` com stages versionados no padrão `pipeline-sync-stack.sh` (copiar/renderizar configs) e restart via `pipeline-restart-hub.sh`. Nunca `setup.sh` direto.
- **Rollback**: `apply_text` já tem `/config/rollback`; `update` registra hash anterior e permite rollback pelo nome.

## Chamadas deixadas ao builder

- Nome exato do bloco de allowlist (`nerv_sources` vs `sources`) e formato do repo GitHub (`owner/repo@ref:path`).
- Como o hub faz o fetch (reqwest direto vs CLI faz fetch e envia conteúdo) — preferência: CLI busca e envia conteúdo, hub valida hash; `update` hub busca para ser reproduzível.
- Estrutura de testes: unit do manifesto/allowlist, fake HTTP de fonte, API com token, CLI e integração com pipeline fake.
