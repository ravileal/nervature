# Reload online da config do hub — design

Status: proposto em 2026-12-12, aguardando aprovação do operador.

## Intenção

O operador quer trocar declarações do hub — em especial nomes/IPs mDNS — sem reiniciar o processo. Hoje o `events.json` apontado por `--config` é lido uma vez no boot (`src/main.rs:280-288`) e não há watcher nem SIGHUP (`main.rs:1104-1111` só trata SIGTERM/SIGINT). A dor concreta é o restart para mudança de mDNS; a decisão aprovada na conversa foi fazer um comando único que reaplique **todas as seções aplicáveis**, com relatório do que ainda exige restart.

## Goals

- `nrv config reload` diga ao hub para reler o arquivo `--config` e aplicar, sem restart, tudo o que for aplicável em runtime.
- Resposta explícita: `applied`, `unchanged`, `failed`, `requires_restart` — por seção.
- Fail-closed: config inválida não muta nada; token mesh obrigatório; token nunca em query/log/stdout.
- Trocar allowlist `nerv_sources` sem restart (hoje `AppState.routes` é `Option<Arc<EventsConfig>>`, imutável).
- Reconciliar mDNS sem derrubar publishers inalterados.

## Non-goals

- Não trocar mesh/token/flags de CLI sem restart (vêm de argv em `run.sh`).
- Não recarregar dashboard embedado (está no binário por `include_str!`).
- Não recriar o `Router` do axum: as rotas são estáticas (`api.rs:125-233`) e não dependem da config.
- Não introduzir watcher de arquivo nem SIGHUP nesta frente.

## Constraints medidas

- `main.rs:136-137`: `--config` é o flag (campo interno `routes`); `main.rs:284` chama `EventsConfig::load`; `:286` valida.
- `api.rs:75-116`: `AppState.routes: Option<Arc<EventsConfig>>`; leituras em `api.rs` e `nerv_api.rs` (allowlist em `nerv_api.rs:186-190`).
- `provision.rs:314-672`: `aplicar` reconcilia topics, subscribers, activities, pipelines e ephemeral no SQLite.
- `main.rs:501`: `watch<u64>` já sinaliza recarga de cache de subscribers (`dispatcher.rs:123-129`); `/config/apply` não sinaliza (`api.rs:968,1021` são os únicos call sites).
- `mdns.rs:508+`: `MdnsManager` com `announce_addresses(&MdnsConfig)`, `withdraw()`, `state()`, `spawn_count()`; substituição de publisher por nome já existe dentro do processo.
- `nginx_plugin.rs`: `apply` = backup → render → write → `nginx -t` → recreate → sonda → rollback.
- `nerv_api.rs:417-575` (`/nerv/run`) e `:146-230` (`/nerv/update`) aplicam ao DB, não ao arquivo nem ao `routes`.

## Abordagens consideradas

1. **Endpoint + CLI de reload geral (escolhida):** `POST /config/reload` relê `--config`, valida e aplica por seção; `nrv config reload` chama a rota. Um comando para tudo; custo de tocar `AppState.routes` e de serializar reloads.
2. **Watcher do arquivo:** `inotify` com debounce sobre `--config`. Sem comando, mas aplica escrita parcial/atomic rename e aceita config inválida silenciosamente — risco maior pelo mesmo resultado. Descartado.
3. **CRUD de mDNS no DB:** alinha com topics/pipelines vivos, mas exige migration, rota, CLI e reescrita do publisher — muito maior que a dor atual. Descartado por enquanto.
4. **SIGHUP:** fora do modelo HTTP do nerv e ruim em container (sinal no PID 1). Descartado.

## Partes decididas

- **Comando:** `nrv config reload [--base-url] [--token]`, token por `NERVATURE_TOKEN` ou flag, nunca em query.
- **Rota:** `POST /config/reload`, `require_mesh_token`, corpo vazio; 400 `invalid_config` se o arquivo não parseia/valida; 401 sem token.
- **Fonte:** o mesmo path passado por `--config`, guardado no `AppState` no boot (novo campo `config_path: PathBuf`, vazio em testes).
- **Ordem de aplicação:** (1) validar; (2) `provision::aplicar` no SQLite com `prune=false` + sinalizar `recarga` para o cache; (3) mDNS `reconcile_addresses`; (4) nginx `apply` por instância; (5) trocar `AppState.routes` e o `mdns_config`. Falha em uma seção é reportada em `failed`, sem desfazer as anteriores — o mesmo contrato de `apply_text` atual.
- **Concorrência:** `Mutex<()>` no `AppState` serializa reloads; `routes` passa a `Arc<RwLock<Option<Arc<EventsConfig>>>>` (std, sem dependência nova) e `mdns_config` via `RwLock<MdnsConfig>`.
- **mDNS:** novo `MdnsManager::reconcile_addresses(&MdnsConfig)` — compara nome+domínio+endereço, substitui só o que divergiu e retira os que saíram; `withdraw` completo só quando `enabled` mudar para false.
- **Relatório:** `{"applied":[...],"unchanged":[...],"failed":[...],"requires_restart":["mesh","token","dashboard"]}`.
- **Testes:** RED antes de cada mudança; unit de validação/ordem/reconciliação; integração com hub fake; teste de troca de nome mDNS sem restart (contagem de `spawn_count`), troca de allowlist sem restart, config inválida sem mutação; suíte completa.

## Deixado ao builder

- Nome exato do método de reconciliação e se o lock de `routes` é `RwLock` ou `ArcSwap` (preferência: `RwLock`, sem dependência nova).
- Se a troca de `mdns_config` usa o mesmo `RwLock` de `routes` ou campo próprio.
- Formato literal do `unchanged`/`failed` por seção; preferência: nomes curtos (`db`, `mdns`, `nginx`, `routes`).
