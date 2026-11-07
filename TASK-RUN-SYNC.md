# TASK: `POST /run` — command síncrono

Um chamador pergunta, o container roda, o chamador recebe `{exit_code, stdout}` na mesma request.
É o caminho de entrega por `command` **sem a entrega**: mesmo container descartável, mesma imagem,
mesma rede, mesmo mount de `/scripts` e o mesmo env forwarding. Não existe tópico, subscriber,
attempt nem retry.

## Contrato

```
POST /run
Content-Type: application/json
{
  "command": "torrent-health",      // obrigatório, 1..64 chars, ^[a-z0-9][a-z0-9._-]*$
  "event":   { "info_hash": "..." },// obrigatório, objeto JSON; vira EVENT_HUB_EVENT
  "timeout_ms": 20000               // opcional; default = min(--executor-timeout-ms, --run-timeout-max-ms)
}
```

- `200` quando a execução aconteceu, qualquer que seja o exit code:
  `{ok, command, exit_code, timed_out, ms, stdout, stderr, result}`.
- `ok = exit_code == 0`. `result` = stdout parseado se for objeto ou array, senão `null` (o hub não
  conserta nem interpreta o JSON do command).
- `timed_out: true` + `exit_code: null` quando o container teve de ser morto.
- `400 {"error":"..."}` para `command` ausente/vazio/fora do padrão, `event` ausente ou não-objeto,
  e `timeout_ms` que não seja inteiro positivo. A validação acontece antes de criar container.
- `503 {"error":"docker unavailable: ..."}` quando o executor não existe.
- `timeout_ms` acima de `--run-timeout-max-ms` (default `60000`) é limitado, não recusado.
- Env entregue: `EVENT_HUB_EVENT` (event serializado), `EVENT_HUB_EVENT_ID` (UUID v4 da execução),
  `EVENT_HUB_ATTEMPT="1"` e os `--executor-env`. Nada é gravado em `deliveries`/`attempts`; a única
  marca é um `tracing::info!` por run.
- Sem autenticação, como o resto do hub: é endpoint da rede da stack.

## Implementação

- `src/destinations/command.rs`: o ciclo criar → start → wait/timeout → ler logs → remover virou
  `execute(executor, config, command, env, timeout, Capture) -> ExecRun`. `deliver()` usa a mesma
  função com `Capture { combined: true, stdout: <só se o subscriber declarou output> }`; o `/run`
  pede `Capture { stdout: true, stderr: true }`. `ExecRun` carrega `code`, `stdout`, `stderr`,
  `detail` (o texto histórico de `attempts.output`), `ms`, `timed_out` e `error` (falha de
  transporte).
- `src/api.rs`: rota `POST /run`, validação própria (cada 400 com o motivo) e mapeamento para o JSON
  acima. `AppState.executor` compartilha o `Arc<DeliveryContext>` com o dispatcher.
- `src/main.rs`: nova flag `--run-timeout-max-ms` (default `60000`), guardada em `ExecutorConfig`.
- `command` viaja como `argv[1]`; nenhum shell é usado.
- `GET /health`, dashboard e `/deliveries` continuam intocados.

## Medido

`cargo test` (release não interfere): **228 passed, 0 failed, 0 ignored** — inclui os 3 testes de
`tests/run_api.rs` (stdout/exit code com `Executor::Local`, exit 1 com stderr, 400 em cada corpo
inválido) e os unitários de padrão do `command`, parsing do `result`, cauda do stderr e clamp do
timeout. `cargo build --release` passou.

Hub descartável: imagem `event-hub:t28-run` construída do binário release desta árvore, na
`127.0.0.1:8499`, com DB temporário, `--executor-image hub-executor:local`,
`--executor-network anime-sandbox-net`, socket do Docker e
`--executor-scripts /home/ravi/projects/media-stack/executor/scripts`.

Respostas reais (resumidas):

```json
{"ok":true,"command":"echo","exit_code":0,"timed_out":false,"ms":437,
 "stdout":"echo: event_id=72c93283-... tentativa=1\necho: event={\"a\":1}\n","stderr":"","result":null}

{"ok":false,"command":"fail-job","exit_code":1,"timed_out":false,"ms":420,
 "stdout":"about to fail\n","stderr":"boom: peer health unavailable\n","result":null}

{"ok":false,"command":"slow-job","exit_code":null,"timed_out":true,"ms":767,
 "stdout":"","stderr":"","result":null}

{"error":"command invalid: use 1..64 chars matching ^[a-z0-9][a-z0-9._-]*$"}   HTTP 400
{"error":"event is required and must be a JSON object"}                        HTTP 400
{"error":"timeout_ms must be a positive integer"}                              HTTP 400
```

`GET /health` → `{"ok":true,"version":"1.1.0"}`; `GET /` → 200 com o dashboard; `GET /deliveries`
→ `[]`; `GET /metrics` manteve `attempts_total=0` e `deliveries={}` depois dos runs. Nenhum
container do executor sobrou (`docker ps -a --filter ancestor=hub-executor:local` → 0).

O script real de veredito devolveu `result: {"verdict":"no_peers","count":3}` a partir do stdout
`{"verdict":"no_peers","count":3}`.

**Nota sobre `echo.py`:** o runner de `hub-executor:local` indexa o diretório de scripts pelo nome
**sem extensão** (`available: ..., echo, ...`), então `{"command":"echo.py"}` termina com
`exit_code: 64` e `unknown command: echo.py`. O hub não pode corrigir isso sem violar o contrato
(`command` é `argv[1]` literal). A mesma medição com `{"command":"echo"}` passa; e `echo.py` também
passa quando o arquivo existe no diretório de scripts com bit de execução, que é como o runner
aceita um nome com extensão. Não foi adicionado nada em `media-stack`.

### E2E de shell

Os scripts de `tests/e2e/` já estavam divergentes do código neste commit, antes desta mudança:
`e2e.sh` e `e2e-recovery.sh` chamam `consumidor-de-test.py`, arquivo renomeado para
`test-consumer.py`; `deliveries_table.py` consulta a coluna antiga `e.ultimo_erro`;
`e2e-recovery.sh` procura a mensagem de boot em português, mas o hub loga a forma atual em inglês; e
`e2e.sh` espera a retention rodar 4 s depois do boot, enquanto `retention::ATRASO_INICIAL` é de
5 min. Rodados com um symlink temporário para o nome antigo, os dois chegam ao fim com 1 falha cada,
sempre em trechos não tocados por este trabalho (retention/timing e texto de log/coluna). Nenhum
arquivo em `tests/e2e/` foi alterado.

## Como repetir a checagem descartável

```bash
# 1. binário release e imagem descartável (sem tocar no compose do sandbox)
cargo build --release
SCRATCH=$(mktemp -d)
cp target/release/event-hub "$SCRATCH/"
cat > "$SCRATCH/Dockerfile" <<'EOF'
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY event-hub /usr/local/bin/event-hub
ENTRYPOINT ["event-hub"]
EOF
docker build -t event-hub:t28-run "$SCRATCH"

# 2. hub na 8499, DB próprio, socket do Docker
mkdir -p "$SCRATCH/db"
docker run -d --name t28-run-hub -p 127.0.0.1:8499:8095 \
  -v /var/run/docker.sock:/var/run/docker.sock -v "$SCRATCH/db":/data \
  event-hub:t28-run --db /data/run.db --port 8095 \
  --executor-image hub-executor:local --executor-network anime-sandbox-net \
  --executor-scripts /home/ravi/projects/media-stack/executor/scripts \
  --run-timeout-max-ms 60000

# 3. curls
curl -sS -X POST http://127.0.0.1:8499/run -H 'Content-Type: application/json' \
  -d '{"command":"echo","event":{"a":1}}'
curl -sS -w '\n%{http_code}\n' -X POST http://127.0.0.1:8499/run \
  -H 'Content-Type: application/json' -d '{"command":"echo"}'
curl -sS http://127.0.0.1:8499/health
curl -sS http://127.0.0.1:8499/deliveries

# 4. limpeza
docker rm -f t28-run-hub && rm -rf "$SCRATCH"
```

Para os casos de exit 1 e timeout, monte um diretório de scripts próprio (copie
`media-stack/executor/scripts`, que continua read-only; não acrescente arquivos lá) com
`fail-job.py` (duas linhas, `sys.exit(1)` e uma mensagem no stderr) e `slow-job.py`
(`time.sleep(30)`), e suba o hub com `--executor-scripts` apontando para ele. `timeout_ms: 500` no
`slow-job` devolve `timed_out: true`.
