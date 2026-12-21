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

## Decisões do gestor (builder check, 2026-12-13)

1. **Rollout lockstep:** revisões com `mdns` só são publicadas depois que host, anime2 e Plex rodam a versão nova. Não subir `MESH_SCHEMA_VERSION`; `skip_serializing_if` preserva o hash das revisões antigas. Custo: ordem de deploy rígida — um nó antigo rejeitaria a revisão nova como `BadHash`.
2. **Consumer não guarda o bloco:** o `mdns` vazio/zeroado continua na cópia local do consumer (como hoje). Guardar o `address`/`names` do dono em `AppState.mdns_config` envenenaria o `previous` do próximo reload local e não seria observável. Custo: a config é transportada na revisão, mas não aplicada fora do dono — se o host cair, ninguém assume a publicação.
3. **Gate por autor, não por namespace:** aplicar mDNS somente quando `author_node_id == node_id` do próprio nó. Comparar só `manifest.namespace` permitiria que um peer de terceiro com subscription `apply` reescrevesse os nomes publicados pelo host. Custo: testes adicionais de revisão de terceiro no namespace local.
   **Limite explícito (revisão final, 2026-12-13):** o token mesh é compartilhado por host, anime2 e Plex, então `author_node_id` é uma alegação auto-declarada e o HMAC só prova que o remetente tem o token. O gate é **convenção operacional, não fronteira de segurança**: um peer com o token pode alegar o autor local e ter o bloco aplicado — sem privilégio novo, porque o mesmo token já autoriza escrever a revisão. Assinatura por nó fica fora desta frente; o teste `shared_token_lets_a_peer_claim_the_author_and_publish_mdns` mede a limitação.
4. **Falha no apply do dono:** `propose` devolve erro e **não promove o head**; o DB já provisionado permanece (idempotente, best-effort). Custo: estado parcial no DB local, mas sem anunciar config não aplicada.
5. **Gatilho do propose:** manual (MCP/CLI) nesta frente; sem job automático ligando `nrv config reload` a `propose`. Custo: mudar `mdns` no dono ainda exige um propose explícito para replicar.
6. **Reordenação do head restrita a mDNS:** apenas revisões com bloco `mdns` promovem o head depois do apply; revisões sem bloco mantêm o caminho atual (head antes do fanout). Custo: dois caminhos no mesmo handler e testes separados.
7. **Pull não aplica mDNS (revisão final, 2026-12-13):** o caminho de sync (`mesh_sync.rs`) só registra o gate, provisiona e promove o head; o dono aplica em `propose`/ingest HTTP. Pull **não** é via de recuperação/aplicação do dono — um hub que receba a revisão só por pull provisiona a topologia e segue sem publisher. Custo: se o dono cair, ninguém assume a publicação; o teste `pull_finalize_provisions_the_topology_but_never_publishes_the_mdns_block` mede isso.
8. **`enabled:false` no manifesto replicado é ausência (revisão final, 2026-12-13):** um bloco desabilitado é transportado, mas nunca aplicado e nunca retira o publisher do dono. Desabilitar mDNS é ação local no dono (reload). Custo: o bloco artesanal desabilitado não desliga nada remotamente; testes em `mesh_mdns_owner`/`mesh_mdns_apply` fixam a regra.

## Deixado ao builder

- Nome da função de guarda no consumer (`store_remote_mdns` preferido) e forma de identificar o autor da revisão.
- Formato da mensagem de erro quando o apply do dono falha; nenhuma mensagem deve conter token.

