Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# POC OpenTelemetry — design curto (aprovado pelo operador)

## Intenção

Descobrir, com medição, quanto custa ter tracing distribuído no hub: instrumentação, export OTLP e overhead de runtime. É um **spike descartável**, não um feature de produção.

## Approaches consideradas

- **A — spans locais/stdout:** SDK OTel + exporter em memória, 2–3 spans impressos. Mais barato em código, mas não prova OTLP, sampler nem export; o recon mostrou que **também** exigiria download de crates. Descartada.
- **B faseada (escolhida):** Jaeger all-in-one isolado, OTLP gRPC na 4317, sampler head-based 1%, 2 spans (`GET /trace`, `ingest_event_local`) e medição de CPU/mem/export. Prova o caminho completo dentro do hub; propagação entre serviços fica para a fase 2.
- **B completa:** mesma coisa mais `traceparent` injetado nas chamadas ao executor. Cobre propagação, mas dobra escopo e risco; adiada.

## Constraints

- Worktree temporária `~/projects/.worktrees/nervature-otel-poc`, branch `feat/otel-poc`. **Sem merge na `main`, sem deploy, sem push.**
- Jaeger roda fora dos stacks de produção (portas 4317 e 16686 estão livres, medidas no recon). Nada de docker compose dos hubs é tocado.
- Crates `opentelemetry`, `opentelemetry_sdk`, `opentelemetry-otlp` e `tracing-opentelemetry` **não** estão em cache — o build precisa de rede. Subscriber atual é `tracing_subscriber::fmt()` + `EnvFilter(info)`.
- O POC é opt-in por `NERVATURE_OTEL_POC=1`; com a variável ausente o hub continua exatamente como hoje.
- Sampler: `TraceIdRatioBased(0.01)` com `ParentBased`; endpoint padrão `http://127.0.0.1:4317`.
- Nenhuma mudança em `/stream`, chat, pipelines, mesh, config, protocolo ou imagem dos hubs.

## Critérios de aceite do spike

- Com `NERVATURE_OTEL_POC=1`, uma requisição real gera spans com `trace_id`/`span_id` visíveis na API do Jaeger (`/api/traces?service=nervature`).
- Com a variável ausente, nenhum exporter é instalado e a suíte existente permanece verde.
- Overhead medido (RSS e latência antes/durante/depois) e número de spans exportados registrados no relatório da POC.
- Propagação entre serviços **fora de escopo** nesta fase — declarar explicitamente o que ficou sem prova.
