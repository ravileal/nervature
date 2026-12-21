# @nerv/test-sdk (piloto v0)

SDK fino e generico de suporte a testes sobre a API HTTP do hub nerv:
`connect` validando saude/schema, `events.publish/waitForEvent/waitForDelivery`
com deadline nomeado, `pipelines.waitRun`, `traces.get` e `scope` com
`teardown()` idempotente do que o SDK criou no escopo. Zero dependencia de
runtime (fetch nativo do Node >=18) e zero dominio (nada de anime/download/
flavor); ciclo de vida de compose/portas/subnet fica no harness do consumidor.

Desenho: `docs/superpowers/specs/2026-12-15-test-sdk-design.md`.

## Uso

```ts
import { connect } from '@nerv/test-sdk';

const nerv = await connect({ baseUrl: 'http://127.0.0.1:8097' }); // token do arquivo padrao
const scope = await nerv.scope({ node: 'anime2', name: 'e2e-download' });

const evt = await scope.events.publish('download.queued', payload);
await scope.events.waitForDelivery(evt.id, { subscriber: 'transmission-add', timeoutMs: 60_000 });
const run = await nerv.pipelines.waitRun(runId, { timeoutMs: 120_000 });
const trace = await nerv.traces.get(traceId01Hex32);

await scope.teardown();
```

- Token: lido de arquivo (`tokenFile`, env `NERV_TOKEN_FILE` ou
  `~/.config/event-hub/mesh-token`), enviado so no header `x-mesh-token` —
  nunca em URL, log ou argumento.
- Erros tipados com evidencia: timeout carrega recurso, ultimo estado
  observado e `waitedMs`; entrega `permanent_failure` falha na hora.
- `scope.teardown()` e idempotente, fecha o escopo (operacoes seguintes
  falham nomeadas) e devolve os ids dos eventos criados via escopo. O hub v0
  nao expoe delete de evento/topico, entao o teardown nao apaga eventos no
  hub: ele encerra o rastreio local do SDK. Nada fora do escopo e tocado.
- `events.waitForEvent` le `GET /flow` (o payload nao e' exposto por essa
  rota): o predicado recebe o `FlowEvent` (id, topic, source, cause,
  deliveries), nao o payload.

## Build reproduzivel (dist versionada, sem registry)

```bash
pnpm install --frozen-lockfile
pnpm build   # tsc -p tsconfig.json -> dist/{index,types,errors}.{js,d.ts}
pnpm test    # node --test test/ (fake HTTP em processo + smoke gated)
```

`dist/` e' commitada neste repo e o pacote e' `private: true` (publicacao em
registry bloqueada por desenho). Consumidores vendorizam a `dist` com um
header de procedencia (commit+data) e importam por caminho relativo estavel,
ex.: `scripts/lib/nerv-test-sdk/index.js` no repo consumidor:

```ts
import { connect } from '../../lib/nerv-test-sdk/index.js';
```

## Testes

- `test/fake-hub.mjs`: servidor HTTP em processo com as formas da API real
  (`/health`, `/mesh/status`, `POST /events/{topic}`, `/deliveries`,
  `/flow`, `/pipeline-runs/{id}`, `/trace/{id}/spans`).
- `test/sdk.test.mjs`: contrato completo (connect/schema/token, publish,
  esperas com timeout e piso de poll, run, traces, escopo/teardown).
- `test/smoke.test.mjs`: somente-leitura contra o hub local, gated por
  `NERV_SDK_SMOKE=1` (nunca publica evento no hub real).
