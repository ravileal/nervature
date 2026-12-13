# Replicação de mDNS pela mesh — design

Status: proposto em 2026-12-13, aguardando aprovação do operador.

## Intenção

O operador quer que o nerv do host seja o dono da config de mDNS global e que os demais hubs recebam esse bloco pela mesh, sem editar `events.json` local nem reiniciar. Hoje `ConfigManifest` não contém `mdns` e o apply remoto zera o bloco.

## Goals

- `mdns` viaja na revisão do namespace da mesh, junto com topics/activities/pipelines/ephemeral.
- Hub que recebe a revisão valida e guarda a config sem publicar A records (evita duplicata).
- Hub originsário da revisão (dono) aplica e publica, usando o `apply_mdns` existente.
- Sem restart do hub; sem mudança de `/etc/hosts`, nginx ou token.
- Compatível com revisões já publicadas: bloco ausente não altera o hash canônico.

## Non-goals

- Não criar endpoint `/mesh/mdns` nem proxy de `/config/reload`.
- Não fazer todos os hubs publicarem os mesmos nomes.
- Não mudar a origem da publicação: o host continua sendo o único publishers.
- Não alterar `nrv config reload` local.

## Constraints medidas

- `ConfigManifest` (`src/mesh.rs:155-174`): `namespace, schema_version, producers, default_topic, topics, activities, pipelines, ephemeral_services` — sem `mdns`. Serialização canônica em `:176-179`, hash em `:245-248`, `validate_manifest` força `mdns: Default` em `:191`.
- `manifest_from_routes` (`src/api_mesh.rs:246-257`) copia exatamente esses campos. Publicação via `POST /mesh/namespaces/{ns}/propose` (`:1161-1229`), head em `:1208`, fanout para peers `trusted` (`:1272-1288`; `mesh_sync.rs:793-869`).
- Apply remoto: `apply_revision_if_allowed` (`api_mesh.rs:318-386`) usa `manifest_to_events_config` (`:298-312`) que zera `mdns` e chama só `provision::aplicar`. Mesmo padrão em `mesh_sync.rs:353-367,491-543`.
- Estado: `AppState.mdns: Arc<RwLock<Option<Arc<MdnsManager>>>>` e `mdns_config: Arc<RwLock<MdnsConfig>>` (`api.rs:119-123`); init/anúncio no boot (`main.rs:321-325,828-830,918-933`).
- `reconcile_addresses` (`mdns.rs:678-693`) valida, exige `enabled`, rejeita `Failed`, delega diff por nome em `apply_addresses:696+`.
- `apply_mdns` (`config_reload.rs:252-337`) já troca/retira manager sem restart; `reload_with` (`:66-68`) é seam injetável.
- Testes-base: `tests/config_reload_mdns.rs`, `tests/config_reload_state.rs`, `tests/api_mesh.rs`, `tests/mesh_group.rs`.

## Abordagens

1. **Estender `ConfigManifest` + apply no consumer (escolhida):** reaproveita propose/fanout/revisão; custo: schema da mesh, dois pontos de apply e testes.
2. **Endpoint `/mesh/mdns` (descartado):** isola, mas duplica revisão/fanout e aumenta superfície.
3. **Proxy do `/config/reload` (descartado):** sem schema novo, mas acopla reload a proxy com token do peer.

## Partes decididas

- **Schema:** `ConfigManifest.mdns: Option<MdnsConfig>` com `#[serde(default, skip_serializing_if = "Option::is_none")]`. Preenchido em `manifest_from_routes` somente quando `config.mdns.enabled` — bloco ausente mantém o hash das revisões anteriores.
- **Validação:** `validate_manifest` valida o bloco quando presente; inválido rejeita a revisão antes de qualquer mutação (DB e mDNS intactos).
- **Consumer:** `manifest_to_events_config` preserva `mdns` quando `Some`. No apply remoto, se a revisão **não** é do namespace local, atualizar apenas `AppState.mdns_config` (guardar) e não chamar `announce_addresses` — nenhum publisher novo.
- **Dono:** se a revisão é do namespace local (origem), chamar `apply_mdns` de `config_reload.rs` (torná-lo `pub(crate)`), com os mesmos gates de aceite/fail-closed do reload local.
- **Ordem:** validar → `provision::aplicar` → guardar/aplicar mDNS → promover head (hoje o head vira ativo antes do fanout; ajustar para não anunciar config ainda não aplicada).
- **Testes:** serialização/hash com e sem `mdns`; revisão com bloco inválido não muta nada; consumer recebe e guarda sem `spawn_count` subir; dono recebe e publica; RED/GREEN por frente.

## Deixado ao builder

- Nome da função de guarda no consumer (`store_remote_mdns` preferido) e como identificar a origem da revisão (comparar `manifest.namespace` com o namespace do nó).
- Se o consumer deve limpar o bloco quando uma revisão futura vier sem `mdns` (preferência: manter o último válido, fail-closed).
- Mensagens de log/erro; nenhuma delas deve conter token.
