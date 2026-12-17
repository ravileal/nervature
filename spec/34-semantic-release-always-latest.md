Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 34 — Release do semantic-release é sempre a Latest do repo

## Pedido (operador, 2026-12-17)
Deixar como padrão no repo: a release da versão mais recente é sempre a "Latest" do GitHub.

## Estado medido
- `.releaserc.json`: `branches: ["main"]`, plugin `@semantic-release/github` sem opções de latest.
- Workflow instala os plugins sem pin (`npm install --no-save semantic-release @semantic-release/github ...`): versões recentes do plugin inferem `make_latest` da branch (release principal => `true`, prerelease/maintenance => `false`) — comportamento depende da versão instalada no dia, não está travado no repo.
- GitHub Actions está `disabled_manually` neste repo (2026-12-12): o workflow não roda automaticamente hoje; releases manuais precisam do mesmo gesto (`PATCH make_latest`) fora do workflow.
- API `releases/latest` hoje = `v1.14.0` (conferido). O endpoint `releases/download/latest/<asset>` retornou 404 neste repo mesmo com Latest correto — fora de escopo aqui (oneshot usa URL pinada).

## Comportamento esperado
- No job `release` do workflow, logo após o passo `Run semantic-release`: se `published == 'true'`, um passo seguinte resolve a release da tag `v${version}` (saída já exposta pelo exec plugin) e faz `PATCH` com `make_latest=true` via `gh api`, usando o `GITHUB_TOKEN` do job (permissão `contents: write` já declarada no topo). Idempotente: rodar de novo na mesma tag não muda nada além de reafirmar o ponteiro.
- Sem release publicada (`published != 'true'`): o passo é pulado (`if:`), zero chamadas de API.
- Falha do PATCH = job vermelho nomeando tag e verbo (nunca silenciosa): release sem Latest é regressão visível, não estado aceito.
- Nenhuma mudança no `.releaserc.json` (a inferência do plugin segue como está; este passo é a garantia do repo, não substitui o plugin).

## Contrato
- Dono único: um passo no workflow (`Mark release as latest` ou nome equivalente) no job `release`, consumindo somente `steps.semantic.outputs.version`. Nenhum outro job tocado.

## Owner paths
- `.github/workflows/release.yml` (passo novo no job `release`)
- `spec/34-semantic-release-always-latest.md`, `TODO.md` (item SEMANTIC-LATEST-1, mesma ação)

## Ban-list
- Sem reativar GitHub Actions, sem rodar o workflow, sem publicar release/trigger, sem tocar publish/manual dos assets existentes, sem mexer em `.releaserc.json`.

## Aceite
1. YAML válido parseado por ferramenta (python yaml ou equivalente) com o passo presente no job certo e `if:` cobrindo só `published == 'true'`.
2. Script do passo passa `bash -n` extraído do YAML (aspas/expansões conferidas); comandos `gh api` conferidos contra `gh api --help`/uso já provado neste repo (`PATCH repos/{owner}/{repo}/releases/{id}` com `make_latest=true`, id resolvido por tag via `releases/tags/{tag}`).
3. `git diff --check` limpo.
4. Commit local na branch, caminhos explícitos, sem push/merge. Gate do gestor: leitura do diff + parse/bash -n re-medidos por ele; efeito real só na próxima execução do workflow (Actions desligado hoje — declarado, não escondido).

## TODO (processo)
- [done] Step 1: passo `make_latest` no job `release` após o semantic-release.
- [done] Step 2: validação (yaml parse + bash -n do script + diff-check) e commit explícito.
