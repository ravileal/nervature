# Nginx como plugin do nerv — design para aprovação

Status: proposto em 2026-12-11. Nenhuma implementação iniciada.

## Intenção

Hoje o `nginx.generated.conf` é gerado pelo `setup.sh` no host, montado `ro` e aplicado por recriação do container. O usuário quer um **plugin Nginx do nerv**, com três modos de dono, prioridade para o nerv do host gerenciar o Nginx via Docker — o mesmo formato mental do mDNS gerenciado (config versionada, validação, plan/apply, CLI, owner único).

## Goals

- Três modos selecionáveis por config: `host-docker` (prioridade), `container` (estado atual), `remote-nerv` (outro nerv na mesh).
- Um plugin Docker separado no nerv do host: descobrir container, escrever arquivo bindado, recriar serviço, checar health, backup/rollback por hash.
- Config versionada (`.event-hub.json`/`.yml`), validada, com `plan/apply/status` via API e `nrv nginx ...`.
- Modo `remote-nerv` mira qualquer instância na mesh, endereçada por nome lógico (resolvido em `GET /mesh/peers`) ou `base_url` explícito.
- `setup.sh` deixa de ser dono no modo `host-docker`; nos outros modos, permanece ou valida drift.

## Non-goals

- Não aposentar o `container` mode; ele é a compatibilidade com o deploy atual.
- Não mexer em mDNS, chat, pipelines, gateway/nftables nem no Nginx do host 8097 (fora do escopo, salvo declaração explícita).
- Não dar ao hub dentro do container poder de escrever no host.
- Não criar escopos/roles de autorização nesta frente — documentar o risco do secret único.

## Constraints medidas

- `setup.sh:1476-1519` gera `nginx.generated.conf`; `docker-compose.nginx-conf.yml:12` monta `ro`; reload é `up -d --force-recreate nginx`, não `nginx -s reload`.
- O nerv do host roda em `/home/ravi/.local/state/nervature/run.sh`, `--port 8097`, **sem** `--docker-socket`; `ravi` está no grupo `docker` (`id ravi` → 954(docker)), `docker ps` funciona.
- `anime2-hub` roda dentro do container com `--docker-socket /var/run/docker.sock` (compose), mas não tem acesso de escrita ao diretório `/opt/stacks/anime2/nginx`.
- `RepoConfigFile` tem `deny_unknown_fields` e `EventsConfig` já transporta `mdns` (`src/repo_config.rs:9-31`, `src/routes.rs:11-41`).
- `/config/apply|plan` só reconcilia SQLite (`src/api.rs:171-271`); não escreve arquivos.
- `GET /mesh/peers` (`src/api_mesh.rs:144`) expõe `name`, `base_url`, `namespace`, sem auth; não há rota por nome, nem proxy para `/config/*` (`api_mesh.rs:1893-1924`).
- Um único `x-mesh-token` compartilhado; sem escopos; rotas abertas se o token não estiver configurado.
- `bollard` já é dependência do hub (usado por serviços efêmeros), apto para Docker API.

## Approaches

1. **Plugin interno + Docker no host (escolhido, prioridade):** módulo `nginx_plugin` no nerv do host; `docker_plugin` separado para lifecycle; config versionada; `plan/apply/status`; escrita do conf no stack e recreate do nginx. Dono único, sem mount RW dentro de container. Custo: host nerv precisa de `--docker-socket` e de ser reconstruído/reiniciado com args preservados.
2. **Modo `container`:** `setup.sh` continua gerando/aplicando; o nerv só valida e reporta drift. Compatibilidade, sem poder de escrita. Custo: dois donos potenciais se o usuário editar à mão.
3. **Modo `remote-nerv`:** nerv local envia `plan/apply/status` para outro nerv da mesh via `/nginx/*`, com `x-mesh-token`; peer resolvido por nome em `GET /mesh/peers` ou `base_url` explícito. Custo: secret único sem escopos; endpoints de leitura da mesh são públicos; sem proxy genérico para essas rotas.

## Partes decididas

- **Schema:** bloco `nginx` em `RepoConfigFile` e `EventsConfig`, `#[serde(default)]`, com `mode` (`host-docker|container|remote-nerv`), `instances` (nome lógico, `compose_project`, `service`, `config_path`, `namespace`), `render` (`stack`, `player`, `lan_domain`, `vpn_domain`, `netns`, `name_prefix`, `headless`) e `remote` (`peer_name` ou `base_url`). Validação: modo conhecido, paths absolutos sob diretórios permitidos, nomes `[a-z0-9._-]`, sem segredos inline (usa `scan_for_secrets` existente). Decisão do controller: os inputs do render entram no schema — o nerv não lê `.env` do stack implicitamente.
- **API:** `GET /nginx/status`, `POST /nginx/plan`, `POST /nginx/apply`, todas com `x-mesh-token`. `plan` = diff entre config versionada e conf gerado; `apply` = render + write + recreate via Docker plugin; `status` = hash/health/último apply. Nada em query/stdout/log. Decisão aprovada pelo operador: **token obrigatório e fail closed** em `/nginx/apply`, `/nginx/plan` e no proxy `remote-nerv` — sem `--mesh-token` configurado, as rotas fecham com erro claro (`401`), em vez de ficarem abertas como o legado. `/nginx/status` também exige token.
- **Plugin Docker:** módulo separado `docker_plugin` com operações `inspect`, `write_bind_file`, `recreate`, `health`, `backup`. **Gate explícito**: flag `--nginx-host-mode` no nerv do host (ausente no `run.sh` do `anime2-hub`), além de `--docker-socket`; o container nunca ativa escrita/recreate. Nunca escrito dentro do container do hub. Decisão do controller: `bollard` já é dependência, usar Docker API direto; não chamar `docker compose` por subprocess.
- **Render:** determinístico, herdando a cadeia atual do `setup.sh` (template → player → lan-domain → headless). No modo `host-docker`, o nerv chama os mesmos scripts do repo com os valores de `render` do schema, nunca com `.env` implícito. Decisão do controller: a config versionada para o modo host mora no `--config` do nerv do host (`~/.local/state/nervature/events.json`), alimentada pelo render/cópia do `scripts/events.json` do media-stack — não é reescrita pelo plugin.
- **CLI:** `nrv nginx plan|apply|status [--peer <nome|url>] [--json]`, mesma família de exit codes de `config`/`mdns`: 0 ok, 3 config, 4 rede, 1 protocolo. No modo remoto, o CLI fala com o nerv local, que repassa ao peer.
- **Rollback:** antes de `apply`, backup do conf atual e hash; se health falhar após recreate, restaurar backup e recreate novamente. `status` expõe o último rollback. Decisão do controller: health = `nginx -t` via `docker exec` **e** sonda HTTP no `health_url` declarado em `instances`; sem healthcheck no compose, não depender de `State.Health`.
- **Setup e bootstrap:** no modo `host-docker`, `setup.sh` gera o primeiro conf **normalmente** (fallback) e só passa a checar `nrv nginx status` quando o nerv do host estiver ativo com o plugin; se o nerv ainda não estiver configurado, o setup não falha. Nos modos `container`/`remote-nerv`, segue dono/validador conforme aplicável.
- **Peers remotos válidos:** qualquer peer da mesh pode ser alvo, mas o peer **deve** responder `/nginx/status` com `mode=host-docker` e `host_mode=true`; se responder `container`/`remote-nerv` ou não tiver o plugin, o nerv local falha fechado com erro claro. Isso honra "qualquer instância na mesh" sem confundir capabilities.

## Chamadas deixadas ao builder

- Nome exato do enum/struct do bloco `nginx` e se `instances` é lista ou mapa por nome.
- Como o Docker plugin descobre o container: por `compose_project`+`service` via Docker API, ou por `docker compose` no `stack_dir`.
- Se o modo `remote-nerv` é implementado como proxy transparent em `/nginx/*` ou como comando `nrv nginx --peer` que chama diretamente o peer — a preferência acima é proxy no nerv local.
- Estrutura de testes: unit do schema/render, fake Docker plugin, E2E controlada com nginx de teste, contrato da CLI e do proxy mesh.
