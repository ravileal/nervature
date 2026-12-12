# Launcher de scripts na bandeja — design

Status: proposto em 2026-12-12, aguardando aprovação do operador.

## Intenção

O operador quer um app pequeno na bandeja do sistema (Windows, Linux e macOS) que mostre uma lista de scripts do nerv com **rótulos definidos no próprio nerv** e execute um deles ao clicar. Hoje a descoberta de comandos é local ao host (`--executor-scripts`/`runner.py --list`), o que impede um cliente remoto; e `nrv` não tem comando avulso — o disparo é `POST /run`.

## Goals

- App `QSystemTrayIcon` (PySide6) com menu de scripts; clique executa e notifica `exit_code` + trecho da saída.
- Rótulos e nomes de comando declarados na config do nerv (`events.json`, bloco `tray`), não embutidos no app.
- Cliente funciona em Windows, Linux e macOS, com hub remoto via `--base-url`/config por plataforma.
- Token mesh nunca em argv/URL/log; lido de env (`NERVATURE_TOKEN`) ou arquivo de config com permissão restrita.
- Sem mudança de comportamento no hub fora da nova rota de leitura.

## Non-goals

- Não é um painel de status completo (o dashboard web continua como está).
- Não cria novos comandos: o menu só referencia scripts já registrados no executor.
- Não substitui `nrv pipeline run` nem dispara pipelines.
- Não armazena segredo no repositório do app.

## Constraints medidas

- `POST /run`: corpo `{command, event, timeout_ms}` (`src/api.rs:1243-1250`); `command` 1..64 `^[a-z0-9][a-z0-9._-]*$`; `event` objeto obrigatório; resposta `{ok,command,exit_code,timed_out,ms,stdout,stderr,result}` (`:1455-1469`); auth só `x-mesh-token` (`:599-611`).
- `AppState.routes` agora é `Arc<RwLock<Option<Arc<EventsConfig>>>>` e `nrv config reload` troca essa cópia sem restart (feature entregue em `develop`).
- `EventsConfig` tem `#[serde(deny_unknown_fields)]` — bloco novo precisa ser campo explícito (`src/routes.rs`).
- `runner.py --list` imprime nomes do diretório `EVENT_HUB_SCRIPTS_DIR`, allowlist por extensão/executável (`media-stack/executor/runner.py:23,32,37-44,50-74`).
- Plasma/Wayland tem `StatusNotifierWatcher` ativo; PySide6 6.12.0 com `QSystemTrayIcon` disponível; `zenity` presente; `kdialog`/`yad` ausentes.
- `~/.local/state/nervature/mesh-token` é 0600 no host.

## Abordagens consideradas

1. **`GET /scripts` lendo o diretório (descartada):** simples, mas não permite rótulos definidos no nerv.
2. **Bloco `tray` no `events.json` + rota de leitura (escolhida):** o nerv é a fonte dos rótulos; o app só renderiza. Custo: nova seção no schema, nova rota, deploy do hub.
3. **Lista embutida no app (descartada):** qualquer mudança exige redistribuir o binário; contradiz o pedido.

## Partes decididas

- **Schema:** `EventsConfig.tray: TrayConfig` com `#[serde(default)]`; `TrayConfig { enabled: bool, items: Vec<TrayItem> }`; `TrayItem { command: String, label: String, timeout_ms: Option<u64> }`. `command` validado pela mesma regex de `POST /run`; `label` 1..120; nomes duplicados recusados; `enabled:false` = menu vazio.
- **Rota:** `GET /tray/menu`, autenticada com o mesmo guard fail-closed de `/nginx/*` (401 com token vazio/inválido), respondendo `[{"command","label","timeout_ms"}]`. Lê `AppState.routes` sob `RwLock`; sem escrita. Itens cujo `command` não exista no diretório de scripts são omitidos (fail-closed) e contados em log sem expor segredo.
- **Disparo:** o app envia `POST /run` com `{command, event:{}, timeout_ms}` e `x-mesh-token`; mostra notificação com `exit_code`, `ms` e as primeiras linhas de `stdout`/`stderr`. Nenhum segredo em argv.
- **Cliente:** `QSystemTrayIcon` em PySide6; config `base_url` + `token` (env `NERVATURE_TOKEN` preferencial; arquivo por plataforma em `~/.config/nrv-tray/config.json`, `%APPDATA%/nrv-tray/config.json`, `~/Library/Application Support/nrv-tray/config.json`, modo 0600 onde aplicável); autostart via `.desktop` no Linux, `HKCU\Run` ou pasta Startup no Windows, `launchctl`/Login Item no macOS.
- **Testes:** schema/validação, rota 401 e lista filtrada, cliente com hub fake (clique → POST /run → notificação), RED/GREEN por frente, suíte completa.

## Decisões do gestor (builder check, 2026-12-12)

- **Filtro de existência:** o hub lê o diretório `--executor-scripts` quando ele existir no filesystem do processo (caso do host, onde o binário roda em systemd no mesmo host) e omite itens cujo `command` não exista. Quando o diretório não existe no filesystem do hub (hub em container), a rota devolve os itens declarados e o `POST /run` falha com erro claro — sem inventar montagem. Se a checagem em si falhar, devolver menu vazio e logar o erro sem expor segredo. Custo: em container o filtro não atua.
- **Autostart:** o app expõe `--install-autostart` e `--uninstall-autostart` e **não** se registra sozinho na primeira execução. Custo: um passo manual do operador em cada máquina.

## Deixado ao builder

- Nome exato da rota (`/tray/menu` preferido) e do campo (`tray` preferido).
- Formato da notificação no Windows/macOS; preferência: mesmo texto nos três.
- Como o app descobre mudanças no menu (reconsultar a cada abertura do menu — preferido — ou polling).
