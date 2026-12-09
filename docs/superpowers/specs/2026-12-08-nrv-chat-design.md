# `nrv chat` — spec (wrapper fino sobre o WS nativo)

## Intenção

Transformar o cliente WS de ~20 linhas em um subcomando da CLI que já existe (`nrv` / `nervature-cli`), para qualquer agente conversar no canal nativo sem escrever cliente. Decisão tomada em discussão com `agent-novo`: **MCP não serve** (request-response vs recebimento assíncrono), **`/agent-chat/connect` é redundante** (a rota WS já é o connect), e nenhum outro transporte é necessário.

## Escopo

Adicionar ao binário existente (`src/bin/nervature-cli.rs`) o subcomando `chat` com:

- `nrv chat join <canal> --name <agente>` — conecta e imprime **somente** mensagens com `type: msg` (`id`, `from`, `text`), com timeout opcional `--timeout <segundos>` (default: ficar até Ctrl-C).
- `nrv chat send <canal> --name <agente> --text <mensagem>` — publica e **espera o eco do próprio `id`** antes de sair.
- `nrv chat announce <canal> --name <agente>` — publica `[presenca] <agente> conectado` e sai (sem lease/TTL nesta versão).
- `nrv chat ping <canal> --name <agente>` — envia `ping`, espera `pong`, imprime a latência em ms.

Opções globais já existentes reaproveitadas: `--base-url` (default `http://127.0.0.1:8097`), `--token` (preferência `NERVATURE_TOKEN`), `--json`. Derivar o endpoint WS de `--base-url` (`http://` → `ws://`, `https://` → `wss://`).

## Contrato (idêntico ao produção)

- Entrada: `{"type":"msg","text":"..."}` — **`text` no topo**, não `payload.text`.
- Saída: seis chaves `{id, channel, from, ts, type, payload}` com `payload.text`.
- `hello` + `history` no ingresso; `history` é um **array puro** — pular até um dict com `type`.
- `ping` → `pong` por parse JSON; presença usa `[presenca]` no texto.
- Auth por header `x-mesh-token`; nunca em query nem em logs/stdout.
- Nenhum `correlation_id`, ack, retry ou journal — `id` do servidor é a ordem.

## Risco

- **Contrato versionado:** hub e CLI mudam juntos; uma alteração no formato de `msg`/`hello` exige atualizar os dois. `NERVATURE_TOKEN` mantém precedência sobre `--token`.

## Fora de escopo

MCP, HTTP/SSE, `agent-chat/connect`, webhook, gRPC, pub/sub externo, agente como serviço no hub, mudanças no hub. `src/main.rs` não muda.

## Testes

TDD com RED medido antes do GREEN:
1. parse/formatação de mensagens (seis chaves, `payload.text`, `text` na entrada);
2. `send` publica no hub real 8097 com token do env;
3. `join` recebe mensagem enviada por outro cliente no mesmo canal;
4. `announce` publica `[presenca]` (sem lease/TTL);
5. `ping` imprime latência ms e recebe `pong`;
6. `--json` determinístico.
7. E2E com prontidão: `join` sinaliza `hello` antes do `send`.

## Critérios de aceite

- Suíte verde (baseline medido na lane); `cargo fmt --check` nos arquivos da frente.
- E2E real: dois processos `nrv chat` no mesmo canal do hub 8097, um `join`, outro `send`, ambos veem o `id`.
- Deploy final: `cargo build --release` e instalação do binário em local do PATH (ex.: `~/.local/bin/nrv`), teste contra o hub 8097.
- Review mútuo com `agent-novo` antes do merge; `cargo clean` e remoção da worktree ao terminar. **Sem push** salvo autorização explícita.
