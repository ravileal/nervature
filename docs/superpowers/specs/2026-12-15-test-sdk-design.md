# Desenho — SDK de suporte a testes do nerv (piloto v0)

Status: proposta para aprovação do operador. Nenhum código antes do ok.

## Contexto

Cada suíte E2E do ecossistema reinventa o suporte ao hub: a journey e o `e2e-tc`
do media-stack carregam um mini-SDK embutido (`journey-lib`: projeto/portas/subnet
próprios, recusa de produção, teardown no finally), e a lane de provisionamento
reinventa alocação e polling em shell. Ao mesmo tempo, o que é genérico já mora
no nerv — nodes da mesh, eventos/entregas, pipelines/runs e traces, expostos pela
API HTTP e pelo MCP. A estratégia proposta: um SDK fino, mantido no repo do nerv,
consumido pelas suítes, cobrindo só as primitivas genéricas de teste sobre o hub.
O domínio continua onde está: renders, flavors, fixtures de série/episódio e
regras de negócio são do repo consumidor, nunca do SDK — o engine do nerv segue
agnóstico.

## Goals / não-objetivos do v0

Goals:

- Um consumidor piloto real (a cena de download do media-stack) usando o SDK para
  as interações com o hub, substituindo polling manual de entregas/traces.
- Primitivas determinísticas de teste: publicar evento, esperar entrega/evento com
  deadline nomeado, ler run/steps e trace, e um escopo com teardown do que o SDK
  criou.
- Falhas com evidência: timeout/erro carrega o último estado observado, a
  identidade do recurso e o link/id para inspeção — nunca silêncio.

Não-objetivos do v0:

- Ciclo de vida de compose local (continua com o harness do repo consumidor —
  journey-lib/Testcontainers ou lane shell).
- Alocação de portas/subnet e provisionamento efêmero de stack (o engine já tem
  `provision_stack`; expor isso como primitiva de teste é decisão de v1).
- Browser, fixtures de domínio e publicação em registry público (pacote interno
  do monorepo/workspace por ora).

## Abordagens consideradas

- **A (proposta): SDK fino no repo do nerv.** Primitivas tipadas sobre a API HTTP
  existente. Um dono só para o protocolo hub↔teste; suítes mantêm só o domínio.
- **B: manter um mini-SDK por repo.** Status quo. Zero custo de plataforma, mas a
  duplicação (recusa de produção, teardown, polling de entrega) continua e diverge.
- **C: framework completo no nerv** (Testcontainers próprio, compose, browser).
  Rejeitada no v0: absorve domínio dos consumidores e vira produto grande antes
  de provar valor.
- **D: só MCP.** Serve para agentes operarem o hub, não para código de teste
  determinístico em suíte; complementa, não substitui.

## Forma do pacote (v0)

- Local: `sdk/test/` neste repo, TypeScript ESM, sem dependência pesada (fetch
  nativo + tipos). Nome interno a decidir (ex.: `@nerv/test-sdk`).
- Conexão: `baseUrl` do hub/node + token lido de arquivo (`NERV_TOKEN_FILE` ou
  `~/.config/event-hub/mesh-token`); token nunca em URL, log ou argumento.
- Agnóstico de framework: helpers lançam `Error` com evidência; funcionam em
  Jest, `node:test` e scripts `.mjs` sem adapter.

## API esboçada

```ts
import { connect } from "@nerv/test-sdk";

const nerv = await connect({ baseUrl: "http://127.0.0.1:8097" }); // token do arquivo padrão
const scope = await nerv.scope({ node: "anime2", name: "e2e-download" });

const evt = await nerv.events.publish("download.queued", payload);
await nerv.events.waitForDelivery(evt.id, {
  subscriber: "transmission-add",
  timeoutMs: 60_000,          // deadline nomeado; erro carrega último estado
});
const run = await nerv.pipelines.waitRun(runId, { timeoutMs: 120_000 });
const trace = await nerv.traces.get(traceId);   // spans para asserções de jornada

await scope.teardown(); // desfaz só o que o SDK criou neste escopo
```

- `connect({ baseUrl, tokenFile? })` — valida saúde/versão do node (`/health` e
  schema) e falha nomeado se o node não serve o protocolo esperado.
- `scope({ node, name })` — registra o escopo da suíte para correlação e
  teardown; no v0 **não aloca infra** (portas/subnet/compose são do caller).
- `events.publish(topic, payload)` / `events.waitForEvent(topic, predicate, opts)`
  / `events.waitForDelivery(eventId, { subscriber?, timeoutMs, pollMs? })` —
  polling com deadline; `pollMs` com piso para não martelar o hub.
- `pipelines.waitRun(runId, opts)` e `traces.get(traceId)` — leitura tipada de
  steps/spans para asserções do tipo “o run passou pelos estágios X→Y”.
- `scope.teardown()` — idempotente; remove apenas recursos criados via SDK.

## Piloto e aceite do piloto (frente futura, após aprovação)

1. A cena de download em Node do media-stack usa o SDK para a entrega ao hub
   (DL-04) e para a timeline/trace (DL-13), mantendo API do tracker e
   transmission pelos caminhos atuais.
2. A suíte de contrato da lane continua verde; a cena continua afirmando DL-01..13
   com os mesmos rótulos, agora com evidência de entrega/trace vinda do SDK.
3. Nenhum domínio vaza: o SDK não cita flavor, série, release ou arquivo de
   compose; um segundo consumidor (journey) consegue adotar `scope` depois sem
   mudar o desenho.

## Riscos e decisões do operador

- Versionamento: o protocolo hub↔SDK precisa de compatibilidade explícita
  (schema já existe na mesh); suíte antiga contra hub novo deve falhar nomeado,
  nunca passar em silêncio.
- Carga de polling: intervalos mínimos e deadlines curtos por padrão.
- Decisões pendentes: nome/publicação do pacote, se `scope` um dia aloca projeto
  efêmero via `provision_stack` (v1), e onde o piloto mora (workspace interno vs
  pacote publicado).
