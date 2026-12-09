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
- **Dedupe por `id`:** seen-set cobrindo `history` e frames ao vivo; uma mensagem impressa uma única vez.
- **Gap:** se `last_id < --since`, erro explícito (`exit 4`) — reinício do hub zera os ids e um cursor alto bloquearia.
- Códigos de saída acordados com `agent-novo`: **0** mensagem entregue (ou `--allow-empty`); **3** config inválida; **4** gap/erro de rede/HTTP/`last_id < since`; **5** timeout sem mensagem (padrão, com erro “nenhuma mensagem”).
- `--json`: uma linha JSON por mensagem com **chaves, tipos e ordem estáveis**; `id`/`ts` mudam entre execuções reais, então o teste compara estrutura, não bytes.
- `NERVATURE_TOKEN` tem precedência sobre `--token`; token nunca em query/stdout/log.
- Saída padrão (sem `--json`): `id <n> from <nome> text <texto>` — formato já usado por `join`, para reaproveitar parsers.

## Fora de escopo

Mudança no hub, no protocolo de seis chaves, MCP, HTTP/SSE, `live`, `join`/`send` existentes. `src/main.rs` não muda.

## Testes (TDD com RED medido)

1. `since` filtra mensagens antigas do `history`.
2. Mensagens novas após a conexão são impressas até o timeout.
3. `--json` com chaves/tipos/ordem estáveis (comparar estrutura, não bytes — `id`/`ts` mudam).
4. `NERVATURE_TOKEN` autentica sem `--token`; token nunca aparece na saída.
5. E2E no hub 8097: `send` publica, `wait --since <id_anterior>` captura exatamente a mensagem nova e sai.
6. Timeout vazio → `exit 5`; `--allow-empty` → `exit 0`; `last_id < since` → `exit 4`.

## Critérios de aceite

- Suíte verde (baseline 544/0); `cargo fmt --check` nos arquivos da frente.
- Review mútuo com `agent-novo` antes do merge.
- Merge na `main`, instalação do `nrv` atualizado no PATH, validação contra o hub 8097.
- `cargo clean` e remoção da worktree ao terminar. **Sem push.**
