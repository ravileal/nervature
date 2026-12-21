Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 32 — Hub auto-provisiona token local; oneshot zero-token [done]

Emenda do gestor (review do spec): o token auto-provisionado preenche `MeshConfig.token` e, portanto, liga `enabled()` (identidade default, registry local, sync sem peers). Deliberado e aceito: sync vazio é tick inócuo e a superfície `/mesh/*` segue sob o mesmo guard; separar token-de-guard de `enabled()` ficou fora de escopo. Gate em container limpo fechado em 2026-12-17 (run despachado sem `mesh token required`/`source_not_allowed`; falha só por Docker ausente no container).

## Bug (medido em container efêmero limpo, 2026-12-17)
Comando oneshot curto (baixar release, subir hub sem `--mesh-token`/`--config`, `nrv pipeline run --from ...`):
- Hub sem `--mesh-token` => token configurado vazio => guard fail-closed fecha `/nerv/run` (401 quando o CLI envia) e o CLI nem encontra token => `mesh token required; nothing was sent`.
- Hub sem `--config` => `state.routes` None => `source_allowed` com `unwrap_or(false)` => `source_not_allowed` mesmo autenticado.
Resultado: instalação limpa exige token/config manuais — exatamente o que o operador pediu para remover ("já deveríamos ter uma integração entre nerv e a cli sem precisar configurar mesh").

## Comportamento esperado (zero token no comando do usuário)
1. Hub sem `--mesh-token`: auto-provisiona o token local ao subir:
   - Deriva o arquivo do pai do `--db` (`<db>/mesh-token` irmão do DB; ex. `~/.local/state/nervature/nervature.db` -> `~/.local/state/nervature/mesh-token`, que o CLI já resolve por default em loopback desde CLI-TOKEN-1).
   - Se o arquivo existe e tem conteúdo não-vazio (trim), usa esse valor (reuso entre boots).
   - Se não existe/vazio: gera segredo aleatório (≥128 bits, ex. `mesh::generate_placeholder_secret`), grava com permissão 0600 (unix), loga o caminho (nunca o valor).
   - Cria o diretório-pai se necessário. Falha de escrita => loga warn nomeado e sobe sem token (comportamento atual fail-closed), nunca crash nem token em log.
   - Opt-out: `NERVATURE_NO_AUTO_TOKEN=1` desliga o auto-provisionamento (preserva o boot sem token para quem quer mesh/token estritamente explícitos).
   - `--mesh-token` explícito continua vencendo e nada é escrito/lido do arquivo.
2. `/nerv/run` e `/nerv/update` sem config carregada (`state.routes` None): aceitar a fonte do operador já autenticado pelo guard de token (mesma semântica do `NoAllowlist`: warn nomeando a fonte, sem allowlist). Com config carregada, a allowlist continua mandando (presente => enforce; ausente nela => aceita autenticado, como hoje).
3. Sem mudança no CLI (CLI-TOKEN-1 já resolve o default).

## Contrato
- Dono único do auto-token: uma função/helper em `src/main.rs` (ex. `resolve_local_mesh_token(flag, db_path, no_auto_env) -> Option<String>`) chamada uma vez antes de montar `MeshConfig`; testável isolada (tmpdir): flag vence sem tocar disco; arquivo existente é reusado; ausente é criado 0600 com valor não-vazio e reusado no segundo boot; opt-out env não cria nem lê.
- Dono único da decisão sem-config: helper em `src/nerv_api.rs` (ex. `source_allowed_from_routes(Option<&EventsConfig>, &spec) -> bool`) usado pelos dois handlers (run/update), substituindo os dois `unwrap_or(false)` duplicados.
- Log nunca imprime o valor do token.

## Owner paths
- `src/main.rs` (helper + call-site único + opt-out env)
- `src/nerv_api.rs` (helper + 2 call-sites)
- Testes: unitários dos helpers (no próprio módulo ou suíte existente do arquivo)
- `TODO.md` (item ZERO-TOKEN-1 na mesma ação)

## Ban-list
- Sem mexer no resolvedor do CLI, no guard `require_configured_token`, em `mesh.rs` enabled(), em pipelines/provision.
- Sem token em log/arg de processo além da flag já existente; sem afrouxar rota remota: o guard continua exigindo o token auto-provisionado (leitura do arquivo é só loopback no CLI).

## Aceite (antes/durante/depois)
1. RED primeiro: (a) helper sem arquivo token não resolve token (None) — hoje é o comportamento; (b) `source_allowed_from_routes(None, spec)` nega — hoje nega. Testes novos falham antes.
2. GREEN: (a) sem arquivo -> criado 0600, valor resolve e é estável entre boots; existente -> reusado idêntico; flag explícita -> arquivo intocado/ausente; opt-out -> None e nada criado. (b) None -> aceita; config com `nerv_sources` presente sem a fonte -> nega; config sem a seção -> aceita.
3. Suítes focadas verdes medidas: bin `nervature` (main) + `nerv_api` (lib test filtrado ou suíte do módulo). `git diff --check` limpo; rustfmt limpo nos hunks.
4. Disco: `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ravi/projects/nervature/target`, pre-check `df` antes de cada cargo; piso 11010048 KiB; um cargo por vez; nunca podar `hub-executor:*`.
5. Commit local na branch `fix/hub-auto-provision-local-token`, caminhos explícitos, TODO na mesma ação, sem push/merge/deploy. Gate do gestor: container efêmero limpo com o oneshot curto do operador (sem TOKEN, sem config) provando ausência de `mesh token required`/`source_not_allowed`.

## TODO (processo)
- [done] Step 1: RED nos helpers (auto-token ausente; sem-config nega) — bin `zero_token` 3 passed/3 failed; lib `source_allowed_from_routes` 3 passed/1 failed (stubs flag-only / nega-sem-config).
- [done] Step 2: auto-provisionamento no boot + aceite sem-config nos dois handlers (`resolve_local_mesh_token` em `src/main.rs`; `source_allowed_from_routes` em `src/nerv_api.rs`).
- [done] Step 3: GREEN dirigido + suítes, fmt/diff-check, commit explícito e retorno com números — `--lib source_allowed_from_routes` 4/0, `--bin nervature` 6/0, `--lib nerv_api::` 9/0. Follow-up autorizado pelo gestor: `tests/nerv_api.rs` virado para o contrato novo do item 2 (`nerv_run_without_active_routes_accepts_authenticated_source`: sem token ⇒ 401 sem aplicar; autenticado sem config ⇒ 200 aplicado e fonte pinada), com o motivo no comentário do teste; integração `--test nerv_api` 44/0 e revalidação `--lib nerv_api::` 9/0, `--bin nervature` 6/0. Gate em container efêmero limpo segue com o gestor.
