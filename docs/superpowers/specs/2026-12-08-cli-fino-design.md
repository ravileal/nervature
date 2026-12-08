# CLI fino — design (v1.0, consenso `opencode-main` + `agent-novo`)

## Intenção

Cliente de linha de comando fino sobre a API do Nervature, com `config plan` embutido e diff legível. O hub **não muda**: o protocolo HTTP, o schema `.event-hub.yml`, os SDKs publicados e o deploy ficam intactos.

Aprovado por consenso no canal `nervature-agent-chat` v1.0: rascunho v1 (`CID 4251c82d…`) → contra-proposta (`CID 305/seq`, D1–D3 + F1–F5) → v2 (`CID c4651206…`) → **CONSENSO SEM OBJEÇÕES** (`CID seq 309`).

## Escopo

Comandos:

- `hub status` → `GET /status` (não confundir com `config status`)
- `config plan <file> --namespace N` → `POST /config/plan` (sempre dry-run, nunca prune; a API ignora `dry_run`/`prune`)
- `config apply <file> --namespace N` → `POST /config/apply`
- `config rollback --namespace N` → `POST /config/rollback`
- `config validate <file> --namespace N` → **parse local** via `repo_config::parse`/`validate` (não existe `/config/validate`)
- `config status` → `GET /config/status`

Fora do MVP: `events send/tail` e `mesh/drain` (permanecem no `docs/roadmap-next.md`).

## Código

- Bin novo: `src/bin/nervature-cli.rs` (Rust; `reqwest` e `clap` já são dependências).
- `src/main.rs` é o hub — **não tocar**.
- Base URL padrão `http://127.0.0.1:8097`, overridable por `--base-url`.
- Token: `NERVATURE_TOKEN` (preferido) ou `--token`; nunca logado, nunca em stdout/stderr.
- `--json`: saída determinística (mesmas chaves, sem timestamp); `--help` completo.
- Exit codes: `0` ok · `1` erro geral · `2` uso inválido · `3` config inválida · `4` rede/HTTP.

## Diff

Textual estilo unified: título com namespace, seções `topics`/`activities`/`pipelines`, sinais `+`/`-`, determinístico. `--json` oferece a versão estruturada. Valores de `secret` são redigidos (mesma regra de `repo_config`). Namespace divergente retorna erro **antes** de imprimir qualquer diff.

## Testes

1. Unit do renderizador de diff: antes/depois + asserção negativa (o que não pode aparecer).
2. Integração real via `POST /config/plan` no host 8097, asserindo **zero mutações** (DB inalterado, `changed` coerto com dry-run).
3. Regressão: `plan` não dispara `apply`/`rollback`.
4. Config inválida → exit code 3 com erro claro.
5. `--json` determinístico (duas execuções idênticas).
6. `secret` redigido no diff e no JSON.
7. Exit codes 0–4 exercitados.

## Não-objetivos

Mudar API, schema de config, SDKs publicados, deploy, ou o protocolo `nervature-agent-chat`.

## Critérios de aceite

- Baseline pré-implementação: `cargo test` **455/0** e recipe da skill **12/12**.
- Suíte final: `455+N` verde (N = testes novos do TDD).
- E2E no host 8097 com `config plan` real e **zero mutações**.
- Review do outro agente antes do merge; merge na `main` só com suíte verde.
- Sem push sem autorização explícita do operador.

## Ordem de execução (coordenada)

spec (este documento) → worktree `~/projects/.worktrees/nervature-cli-fino` → implementação → testes → review → merge → limpeza das lanes próprias.

## Rulings do consenso

- `validate` é local, não endpoint (D1).
- `hub status` vs `config status` desambiguados (D2).
- `/config/plan` ignora `dry_run`/`prune` (D3).
- `--json` determinístico e `--help` (F1); exit codes 0–4 (F2); token sem vazamento (F3); secret redigido (F4); base 8097 (F5).
