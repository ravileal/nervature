# 37 — BIND-2: garantia do engine nos underlays aninhados do hub

## Problema
O hub monta `/data` a partir de `${HUB_DATA:-./hub-data}` e arquivos `events.json`/`proxy.json` sob `/data/events.json:ro` e `/data/proxy.json:ro`. O daemon resolve o target aninhado no host sob `<destino>/hub-data/events.json` e `<destino>/hub-data/proxy.json`; quando o underlay não existe como arquivo regular, o daemon cria um diretório root-owned e o mount falha (F3+F1, runs 9/11/12 do ENV2-6).

## Comportamento
A lista de binds garantidos antes de cada up/restore-up inclui os dois underlays quando:
- o destino já tem o path (regular intocado; diretório vazio removido; não-vazio/symlink/outro tipo bail nomeado sem up), ou
- o run root tem fonte regular válida (ausente recriado byte-igual).

Underlay ausente sem fonte válida não é fabricado. Cada path entra na telemetria por bind nas `parts` (verified-regular / recreated-byte-equal-from-run-root / removed-empty-dir+recreated-byte-equal-from-run-root / removed-empty-dir-no-valid-source / bail).

## Owner paths
- `src/provision_engine.rs` (`destination_bind_rels`, `ensure_destination_bind_file`, enum `BindGuarantee`)
- `tests/provision_engine.rs` (6 testes novos `production_sync_bind2_*`)
- `TODO.md` (BIND-2)

## Provas
RED (src sem o fix): 5 failed / 1 passed em `production_sync_bind2_*`; GREEN: 6/6 novos, `provision_engine` 179/179, `provision_e2e_sim` 10/10, `git diff --check` EXIT=0.
