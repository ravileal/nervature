# mDNS gerenciado pelo hub — design aprovado (opção 1)

Status: desenho aprovado pelo operador em 2026-12-11. Implementação pendente.

## Intenção e por quê

Hoje os nomes `.local` do stack são publicados por **dois containers** (`mdns` e
`dt-ab-mdns`, imagem `media-stack-mdns:local`) em `network_mode: host`, via
`avahi-publish -a -R <nome>.<domínio> <ip>` usando o D-Bus do `avahi-daemon` do host.
O submódulo `mdns` do nervature (merge `35c66a1`) publica apenas um serviço
`_http._tcp` com nome+porta — não substitui os registros A. O operador quer um único
dono: o hub, com config versionada por projeto e sem containers auxiliares.

## Goals

- Hub nervature publica os registros A dos nomes configurados, no lugar dos containers.
- Config versionada no deploy (`.event-hub.json`/`.yml`): `names`, `domain`, `refresh`, IP alvo.
- Watchdog de.refresh (padrão 15 s) republica se o IP mudar ou o publisher morrer.
- CLI `nrv mdns address <nome>` devolve o endereço completo (FQDN/IP) resolvido no domínio da máquina.
- Deploy no `anime2`: desligar `mdns`/`dt-ab-mdns`, montar D-Bus no `anime2-hub`, imagem com `avahi-tools`.

## Non-goals

- Não mexer no host (sysctl/avahi-daemon do host continua dono da 5353).
- Não mexer no stack `plex` nem no host 8097.
- Não trocar transporte de chat, não aposentar `wait`.
- Não publicar novos nomes além dos configurados; `to` do chat não vira roteamento.

## Constraints (medidas)

- `avahi-daemon` ativo no host, `ravipc-cachy.local`, dono da 5353.
- IP LAN do host: `192.168.1.12` (`ip -4 route get 1.1.1.1`); `hostname -i` dentro do hub devolve `172.23.0.2` (bridge) — por isso o IP precisa ser injetado pela config.
- 16 nomes hoje (13 no `mdns`, 3 no `dt-ab-mdns`), domínio `ravipc-cachy.local`.
- `anime2/.env` hoje: `MDNS=0`, `MDNS_NAMES=`; compose ativo usa backups pré-gateway.
- `src/mdns.rs`: `Backend` com `announce(name,port)`, `withdraw`, `cleanup`; `ProcessBackend` roda `avahi-publish -s _http._tcp <name> <port>` / `dns-sd -R ...`.
- `src/repo_config.rs`: `RepoConfigFile` com `deny_unknown_fields`, campos opcionais; `to_events_config` não transporta bloco novo.
- `src/main.rs`: flags `--mdns-backend`/`--mdns-name`, manager criado no boot; `withdraw()` só no shutdown.
- Não existe rota mDNS na API nem comando `mdns` na CLI.
- Imagem `nervature:local` não tem `avahi-tools` nem `ip`; hub não monta D-Bus.

## Abordagens consideradas

1. **Hub publica (escolhida):** bloco `mdns` na config versionada; hub usa `avahi-publish -a -R` via D-Bus do host com IP injetado; watchdog; CLI de resolução. Um dono, sem containers extras. Custo: rebuild da imagem, mount de D-Bus, dependência do hub para mDNS.
2. **Config no hub, publicação em processo no host:** evita mexer na imagem, mas mexe no sistema do host — fora do escopo aprovado.
3. **Publicar só SRV `_http._tcp`:** é o estado atual; não substitui registros A — descartado.

## Partes decididas (autor: operário + operador)

- **Config**: bloco `mdns` em `RepoConfigFile` com `names` (array), `domain`, `refresh`, `address` (IP a publicar), `enabled` (default false). **Ruling do controller**: com `enabled: true`, o bloco é dono único — as flags legadas `--mdns-backend`/`--mdns-name` são ignoradas, com `warn!` se vierem juntas; nunca os dois backends em paralelo. Sem bloco ativo, o comportamento v1 com flags permanece.
- **Runtime**: novo backend `AddressBackend` em `src/mdns.rs` roda `avahi-publish -a -R <name>.<domain> <address>` para cada nome, com watchdog `refresh` e republicação se `pgrep`/resolução falhar; `withdraw`/`cleanup` matam os publicadores. Backend `none` continua default.
- **Boot**: `RepoConfigFile.mdns` precisa chegar ao `MdnsManager` no boot. Caminho escolhido: estender `EventsConfig` com o bloco `mdns` em `to_events_config`, ler `--config /data/events.json` no boot e construir o manager a partir dele. Flags legadas só alimentam o manager quando o bloco está ausente/desligado.
- **API**: endpoint `GET /mdns/address?name=<nome>` no hub, com `x-mesh-token`, devolvendo `{name, fqdn, address, domain}`; usa `avahi-resolve` no host via D-Bus se disponível, ou resolve localmente pelo IP configurado quando o hub não tem a ferramenta. Erro `not_found` → 404.
- **CLI**: `nrv mdns address <nome> [--json]` chama o endpoint com token do env/flag; exit codes 0/3/4/1 como `chat`.
- **Deploy anime2**: imagem com `avahi-tools` e `iproute2`; compose do hub monta `/var/run/dbus/system_bus_socket:rw`; `.event-hub.json` do media-stack ganha bloco `mdns` com os 16 nomes, domínio e IP `192.168.1.12`; `MDNS=0` continua (os containers antigos não sobem); parar/remover `mdns`/`dt-ab-mdns`; recriar `anime2-hub`; validar `avahi-resolve -4 -n <fqdn>` e `nrv mdns address`.
- **Rollback**: retag da imagem anterior `sha256:216933d1…` e restart dos containers antigos se a validação falhar; config revertida no git.

## Chamadas deixadas ao builder

- Nome exato do campo de IP (`address` vs `publish_ip`) e se o watchdog atualiza o IP por re-leitura de arquivo.
- Formato da resposta da API e se a CLI imprime FQDN ou IP por padrão.
- Estrutura de testes: unitário do backend com fake, integração com D-Bus real no anime2, contrato da CLI.
- Se o bloco `mdns` entra em `EventsConfig` ou se o hub lê o `.event-hub.json` diretamente no boot — a decisão acima é a preferida, mas o builder pode propor caminho menor se provar que funciona.
