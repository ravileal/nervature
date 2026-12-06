# M2e-c1 — aprovação manual de etapa

Data: 2026-12-06 · Repo: `event-hub`

## Intenção
Permitir uma etapa de aprovação manual: o run pausa em `waiting` até alguém aprovar (ou rejeitar) pela API. Cobre o caso CircleCI "hold for approval".

## Objetivos
1. `StageConfig.manual: bool` (default false). Etapa manual não executa comando; cria step `waiting` e coloca o run em `waiting`.
2. `POST /pipeline-runs/{id}/approve` aprova o step em espera (step vira `succeeded`, run volta a `running` e o scheduler continua). `POST /pipeline-runs/{id}/reject` rejeita (step/run `failed`).
3. Worker espera aprovação (poll + notify) sem travar outros runs.
4. Front mostra estado `waiting` e botões Aprovar/Rejeitar no detalhe do run.
5. Testes: etapa manual pausa e segue após approve; reject falha o run.

## Não-objetivos
- Matriz de parâmetros, ambientes, permissões por usuário.
- Timeout de aprovação.

## Riscos
- Run fica `waiting` indefinidamente (sem timeout) — aceitável neste corte.
- Precisa acordar o worker ao aprovar.
