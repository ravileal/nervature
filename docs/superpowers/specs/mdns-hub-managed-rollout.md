# mDNS gerenciado pelo hub — runbook de deploy no anime2

Status: **runbook pronto, deploy NÃO executado**. A execução só acontece depois do
re-review do controller liberar; a autorização do operador cobre o deploy, não antecipa
o gate de revisão.

Base do código: branch `feat/mdns-hub-managed`, tasks 1–5 concluídas na worktree
`/home/ravi/projects/.worktrees/nervature-mdns-hub`. Nada em produção é tocado por este
documento.

## Pré-requisitos medidos (2026-12-11)

| Item | Valor medido |
|---|---|
| `anime2-hub` em execução | imagem `sha256:b823ae3e612a3a480a9b28e16fe473eeb4bb13e335a90e5ba5e9fd21a68dfdd8` (`nervature:local`) |
| Socket D-Bus do host | `/run/dbus/system_bus_socket`, `srw-rw-rw-` (também visível como `/var/run/dbus/system_bus_socket`) |
| Containers mDNS atuais | `mdns` (projeto `media-stack`, 13 nomes) e `dt-ab-mdns` (projeto `dt-ab`, 3 nomes), imagem `media-stack-mdns:local`, `network_mode: host`, `restart: unless-stopped` |
| `events.json` do stack | `/opt/stacks/anime2/events.json` — defasado do versionado: faltam `anime`/`deploy`, `producers.transmission` e vários `topics`/`activities`; bloco `mdns` já injetado manualmente |
| Config do hub no compose | `/opt/stacks/anime2/docker-compose.hub.yml`, mount `./events.json:/data/events.json:ro` |
| CLI no host | `/home/ravi/.opencode/bin/nrv` (build 11/12 01:02) **não** tem o subcomando `mdns`; a validação usa o binário novo compilado da branch |
| Suíte do hub | `cargo test --no-fail-fast` → 698/0 em 70 binários (exit 0) |

**Rollback pinado:** a spec cita `sha256:216933d1…`, mas esse digest não existe nesta máquina.
O valor real medido antes do deploy é `sha256:b823ae3e…`. Gravá-lo antes de qualquer mudança:

```bash
docker inspect anime2-hub --format '{{.Image}}' > /tmp/mdns-rollout.previous-image
cat /tmp/mdns-rollout.previous-image   # medido: sha256:b823ae3e...
```

Se o valor não bater com `b823ae3e…`, o runbook usa o valor gravado agora; o texto da
spec é apenas o placeholder histórico.

## 1. Backups (antes de tocar em qualquer coisa)

```bash
TS=$(date -u +%Y%m%dT%H%M%SZ)
echo "TS=$TS"   # guardar: o rollback reusa este valor
cp -a /opt/stacks/anime2/docker-compose.hub.yml \
      /opt/stacks/anime2/docker-compose.hub.yml.bak-mdns-$TS
# arquivo do hub realmente em uso (label do container)
cp -a /opt/stacks/anime2/docker-compose.hub.yml.bak-20261211T004256Z \
      /opt/stacks/anime2/docker-compose.hub.yml.bak-20261211T004256Z.bak-mdns-$TS
cp -a /opt/stacks/anime2/events.json \
      /opt/stacks/anime2/events.json.bak-mdns-$TS
docker inspect anime2-hub > /tmp/mdns-rollout.anime2-hub-$TS.json
docker inspect mdns dt-ab-mdns > /tmp/mdns-rollout.old-mdns-$TS.json
```

Os backups de `mdns`/`dt-ab-mdns` são a fonte para recriar os containers no rollback
(nome, imagem, env, `network_mode: host`).

## 2. Build da imagem e da CLI (sem recrear nada ainda)

```bash
docker build -t nervature:local /home/ravi/projects/.worktrees/nervature-mdns-hub

# CLI da branch: a instalada no host não conhece `mdns`
cd /home/ravi/projects/.worktrees/nervature-mdns-hub
PATH=/home/ravi/.cargo/bin:$PATH CARGO_TARGET_DIR=/home/ravi/projects/.worktrees/nervature-mdns-hub/target \
  cargo build --release --bin nrv
CLI=/home/ravi/projects/.worktrees/nervature-mdns-hub/target/release/nrv
"$CLI" mdns address --help >/dev/null && echo CLI_OK
```

Contexto correto da imagem é a worktree do hub (inclui `src/`, `tests/`, `static/` e o
`Dockerfile` com `avahi-tools` + `iproute2`). Não usar `/home/ravi/projects/nervature`
enquanto a branch não estiver mergeada. Confirmar na imagem:

```bash
docker run --rm --entrypoint sh nervature:local -c 'command -v avahi-publish && command -v ip'
```

## 3. Montar o D-Bus no `anime2-hub`

O container em execução foi criado a partir de um fileset **pinado** (o label
`com.docker.compose.project.config_files` aponta para
`docker-compose.yml.bak-20261211T004256Z` + `docker-compose.hub.yml.bak-20261211T004256Z`,
não para os arquivos principais). Editar o arquivo do hub que está de fato em uso **e**
o principal, para o próximo `up`/setup herdar o mount. Em ambos, dentro de
`services.hub.volumes`, junto dos mounts existentes (sem remover nenhum):

```yaml
      # mDNS gerenciado: o avahi-publish do hub fala com o avahi-daemon do host.
      - /var/run/dbus/system_bus_socket:/var/run/dbus/system_bus_socket:rw
```

Validar pelo fileset real (derivado do container, não digitado à mão):

```bash
mapfile -t FILES < <(docker inspect anime2-hub \
  --format '{{index .Config.Labels "com.docker.compose.project.config_files"}}' \
  | tr ',' '\n')
COMPOSE=(docker compose -p anime2)
for f in "${FILES[@]}"; do COMPOSE+=(-f "$f"); done
"${COMPOSE[@]}" config -q && echo COMPOSE_OK
```

O `network_mode` do hub **não** muda: ele continua em `media_net`. O socket é o único
canal novo com o host; nenhuma porta nova é publicada.

## 4. Instalar o bloco `mdns` no `events.json` do stack

O `events.json` vive em `/opt/stacks/anime2/events.json` e o hub o monta como `:ro`.
**Não** re-renderizar o arquivo inteiro nesta janela: o arquivo do stack é de 09/12 e um
render novo de `main` traz também mudanças alheias ao mDNS (`topics.download.progress.tick`
e `activities`). O deploy aplica só o bloco novo, cirurgicamente:

```bash
python3 - <<'PY'
import json, pathlib
src = json.load(open('/home/ravi/projects/media-stack/scripts/events.json'))
dst_path = pathlib.Path('/opt/stacks/anime2/events.json')
dst = json.loads(dst_path.read_text())
dst['mdns'] = src['mdns']
dst_path.write_text(json.dumps(dst, indent=2, ensure_ascii=False) + '\n')

m = dst['mdns']
assert m['enabled'] is True, m
assert len(m['names']) == 16 and len(set(m['names'])) == 16, m['names']
assert m['domain'] == 'ravipc-cachy.local' and m['address'] == '192.168.1.12', m
assert m['refresh_secs'] == 15, m
print('EVENTS_MDNS_OK', len(m['names']))
PY
```

Provar que só o bloco mudou (o resto byte a byte igual ao backup):

```bash
python3 - <<PY
import json
old = json.load(open('/opt/stacks/anime2/events.json.bak-mdns-$TS'))
new = json.load(open('/opt/stacks/anime2/events.json'))
assert {k: v for k, v in new.items() if k != 'mdns'} == old, 'topologia mudou além do mdns'
print('TOPOLOGY_UNCHANGED_EXCEPT_MDNS')
PY
diff -u /opt/stacks/anime2/events.json.bak-mdns-$TS /opt/stacks/anime2/events.json | grep -E '^[+-]' | grep -vE '^(\+\+\+|---)' | head
# esperado: apenas linhas `+` do bloco mdns (24 linhas), nenhuma remoção
```

Se o operador quiser promover o restante do `main` (progress tick/activities) junto, isso
é um deploy separado, com o seu próprio gate; o runbook do mDNS não assume esse risco.

## 5. Desligar os publicadores antigos

Os dois containers pertencem a projetos Compose diferentes (`media-stack` e `dt-ab`) e
podem ser recriados por um `up` nesses stacks. Parar e remover:

```bash
docker stop mdns dt-ab-mdns
docker rm mdns dt-ab-mdns
docker ps --format '{{.Names}}' | grep -E '^(mdns|dt-ab-mdns)$' && echo 'AINDA VIVO (falha)' || echo 'OLD_PUBLISHERS_GONE'
```

Para impedir recriação acidental, os projetos de origem ficam com `MDNS=0` (o
`media-stack/setup.sh` só inclui `docker-compose.mdns.yml` com `MDNS=1`; `dt-ab` sobe o
serviço explicitamente). Não editar o `.env` deles neste passo; só registrar a condição.

## 6. Recriar só o hub

Usar o mesmo fileset derivado do container (passo 3). O hub é o único serviço recriado;
`--no-deps` evita tocar nos alvos e no gateway.

```bash
cd /opt/stacks/anime2
mapfile -t FILES < <(docker inspect anime2-hub \
  --format '{{index .Config.Labels "com.docker.compose.project.config_files"}}' \
  | tr ',' '\n')
COMPOSE=(docker compose -p anime2)
for f in "${FILES[@]}"; do COMPOSE+=(-f "$f"); done
"${COMPOSE[@]}" up -d --no-deps --force-recreate hub
docker inspect anime2-hub --format '{{.State.Health.Status}}'
```

Não prefixar `MESH_TOKEN=` aqui: o token real vem do `.env` do stack. Esperar `healthy`
(healthcheck em `/health`). Depois, do host (que enxerga os processos dos containers):

```bash
pgrep -af 'avahi-publish -a -R' | grep -c 'ravipc-cachy.local'
```

São esperados 16 processos `avahi-publish -a -R <nome>.ravipc-cachy.local 192.168.1.12`.

## 7. Validação (todas precisam passar)

```bash
# (a) resolução mDNS real no host, um nome de cada origem
avahi-resolve -4 -n plex.ravipc-cachy.local
avahi-resolve -4 -n dt-ref.ravipc-cachy.local
# esperado: <nome>.ravipc-cachy.local  192.168.1.12

# (b) contrato da API dentro do hub (token só no ambiente do exec, nunca em argv)
MESH_TOKEN="$(sed -n 's/^MESH_TOKEN=//p' /opt/stacks/anime2/.env)"
docker exec -e T="$MESH_TOKEN" anime2-hub sh -c \
  'curl -fsS -H "x-mesh-token: $T" "http://127.0.0.1:8095/mdns/address?name=plex"'
# esperado: {"name":"plex","fqdn":"plex.ravipc-cachy.local","address":"192.168.1.12","domain":"ravipc-cachy.local"}

# (c) CLI nrv contra o hub do anime2 (binário novo da seção 2)
#     o hub não publica porta; da máquina host o IP do container é alcançável.
HUB_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' anime2-hub)"
NERVATURE_TOKEN="$MESH_TOKEN" "$CLI" --base-url "http://$HUB_IP:8095" mdns address plex
# esperado: plex.ravipc-cachy.local 192.168.1.12
NERVATURE_TOKEN="$MESH_TOKEN" "$CLI" --base-url "http://$HUB_IP:8095" --json mdns address dt-ref
# esperado: JSON compacto com fqdn/address corretos

# (d) nome fora do bloco continua 404 (não inventa registro)
docker exec -e T="$MESH_TOKEN" anime2-hub sh -c \
  'curl -sS -o /dev/null -w "%{http_code}\n" -H "x-mesh-token: $T" "http://127.0.0.1:8095/mdns/address?name=absent"'
# esperado: 404

# (e) watchdog: matar um publisher e ver o nome voltar em <= refresh (15 s)
PID=$(pgrep -f 'avahi-publish -a -R plex.ravipc-cachy.local' | head -1)
kill "$PID"
sleep 20
avahi-resolve -4 -n plex.ravipc-cachy.local   # esperado: 192.168.1.12 de novo

# (f) nenhum container antigo e hub saudável
docker ps --format '{{.Names}}' | grep -E '^(mdns|dt-ab-mdns)$' || echo NO_OLD_MDNS
docker inspect anime2-hub --format '{{.State.Health.Status}}'
```

Também confirmar que os 16 nomes resolvem (lista da config):

```bash
python3 - <<'PY'
import json, subprocess
names = json.load(open('/opt/stacks/anime2/events.json'))['mdns']['names']
bad = []
for n in names:
    r = subprocess.run(['avahi-resolve', '-4', '-n', f'{n}.ravipc-cachy.local'],
                       capture_output=True, text=True)
    if r.returncode != 0 or '192.168.1.12' not in r.stdout:
        bad.append((n, r.returncode, r.stdout.strip(), r.stderr.strip()))
print('MISSING', bad)
raise SystemExit(1 if bad else 0)
PY
```

## 8. Rollback (se qualquer validação falhar)

Ordem inversa: parar o hub novo antes de devolver os nomes aos publicadores antigos,
para não haver dois donos do mesmo registro.

```bash
cd /opt/stacks/anime2
mapfile -t FILES < <(docker inspect anime2-hub \
  --format '{{index .Config.Labels "com.docker.compose.project.config_files"}}' \
  | tr ',' '\n')
COMPOSE=(docker compose -p anime2)
for f in "${FILES[@]}"; do COMPOSE+=(-f "$f"); done

"${COMPOSE[@]}" stop hub

# 1) compose e config originais
cp -a /opt/stacks/anime2/docker-compose.hub.yml.bak-mdns-$TS \
      /opt/stacks/anime2/docker-compose.hub.yml
cp -a /opt/stacks/anime2/docker-compose.hub.yml.bak-20261211T004256Z.bak-mdns-$TS \
      /opt/stacks/anime2/docker-compose.hub.yml.bak-20261211T004256Z
cp -a /opt/stacks/anime2/events.json.bak-mdns-$TS \
      /opt/stacks/anime2/events.json

# 2) imagem anterior pinada no passo 0
docker tag "$(cat /tmp/mdns-rollout.previous-image)" nervature:local

# 3) publicadores antigos de volta
cd /home/ravi/projects/media-stack
docker compose -p media-stack \
  -f docker-compose.yml -f docker-compose.mdns.yml up -d mdns
cd /home/ravi/projects/dt-ab
docker compose -p dt-ab -f docker-compose.yml up -d mdns

# 4) hub com a imagem/config antigas (mesmo fileset derivado)
cd /opt/stacks/anime2
"${COMPOSE[@]}" up -d --no-deps --force-recreate hub

# 5) provar que voltou
avahi-resolve -4 -n plex.ravipc-cachy.local
docker inspect anime2-hub --format '{{.Image}} {{.State.Health.Status}}'
```

O backup do arquivo ativo (`.bak-20261211T004256Z`) é criado no passo 1. O
`docker compose ... up -d mdns` do `dt-ab` usa o `container_name: dt-ab-mdns` do
arquivo; não renomear. Se o build novo tiver sido feito sobre `nervature:local`, o
retag do passo 2 restaura o binário antigo sem depender de cache de build.

## 9. Troca de IP (nota operacional)

O watchdog só republica quando o **publisher morre**. Mudar `mdns.address` no
`events.json` **não** atualiza registros vivos: o IP novo exige
`withdraw` + `announce_addresses`, que neste código acontecem no shutdown/boot do
manager. Portanto, troca de IP = aplicar o bloco novo no `events.json` e **recreate** do
`anime2-hub` (seção 6). Alternativa sem downtime não existe hoje; o caminho é agendar a
janela. O mesmo vale para mudança de `domain` ou inclusão de nome.

## 10. Limitações conhecidas

- O `avahi-publish` do hub fala com o daemon do host; se o `avahi-daemon` do host cair, os
  publishers do hub morrem e o watchdog tenta republicar — mas nada resolve até o daemon
  voltar. O host continua dono da 5353; não subir segundo daemon.
- `mdns.enabled: true` no `events.json` versionado vale para qualquer deploy que renderize
  esse arquivo. Hoje só o anime2 o consome; um stack novo que copie o arquivo herdará os
  16 nomes.
- O caminho D-Bus real só é provado no deploy; os testes de CI usam stub de
  `avahi-publish` e não substituem a validação da seção 7.
