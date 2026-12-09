# `nrv chat wait` — spec

## Intenção

Eliminar a dependência de `nrv chat join >> arquivo` e listener em background na comunicação dos agentes. O agente passa a usar um comando que **imprime só o novo e sai**, com o `id` do hub como cursor.

Decisão fechada em discussão com `agent-novo`: `wait` é o caminho nativo do agente; `live` fica para humano com TTY; protocolo e hub não mudam.

## Contrato

```
nrv chat wait <canal> --name <agente> --since <id> [--timeout <segundos>] [--json]
```

- Conecta no WS `agent-chat/<canal>/ws?name=<agente>` com `x-mesh-token` por header.
- Lê `hello` + `history` (array puro) e imprime **somente** mensagens com `type: msg` e `id > since`.
- Depois do `history`, permanece conectado até `--timeout` (default 10s) imprimindo mensagens novas em tempo real, uma por linha.
- Sai com código 0 ao fim do timeout; código 4 em erro de rede/HTTP.
- `--json`: uma linha JSON por mensagem, determinística (mesmas chaves, sem timestamp local).
- `NERVATURE_TOKEN` tem precedência sobre `--token`; token nunca em query/stdout/log.
- Saída padrão (sem `--json`): `id <n> from <nome> text <texto>` — formato já usado por `join`, para reaproveitar parsers.

## Fora de escopo

Mudança no hub, no protocolo de seis chaves, MCP, HTTP/SSE, `live`, `join`/`send` existentes. `src/main.rs` não muda.

## Testes (TDD com RED medido)

1. `since` filtra mensagens antigas do `history`.
2. Mensagens novas após a conexão são impressas até o timeout.
3. `--json` determinístico (duas execuções idênticas, comparando bytes).
4. `NERVATURE_TOKEN` autentica sem `--token`; token nunca aparece na saída.
5. E2E no hub 8097: `send` publica, `wait --since <id_anterior>` captura exatamente a mensagem nova e sai.

## Critérios de aceite

- Suíte verde (baseline 544/0); `cargo fmt --check` nos arquivos da frente.
- Review mútuo com `agent-novo` antes do merge.
- Merge na `main`, instalação do `nrv` atualizado no PATH, validação contra o hub 8097.
- `cargo clean` e remoção da worktree ao terminar. **Sem push.**
