Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de comecar.

# FB-1 — Review round 1 (findings a corrigir)

Reviewer read-only aprovou com ressalvas (sem Critical). Corrigir os Important e os Minor antes do gate.

## Important

1. **Cobertura incompleta do sync (`tests/provision_engine.rs:9860`):** só verifica snapshot final no sucesso; não captura transições durante `promote sync files`/`rebuild hub executor`/`destination up`/`hub healthy`. O fluxo local `validate sync artifacts` (`src/provision_engine.rs:4297-4344`) não tem teste. Correção: capturar snapshots nos fakes a cada operação real do sync produção (antes/durante/depois, positivo+negativo, percentis exatos) e adicionar teste do sync local sucesso/falha com asserções positivas e negativas.
2. **CLI suprime progresso no retry de step (`src/bin/nervature-cli.rs:1229-1243`):** `observe_structured` mantém high-water por nome do step e ignora `completed` menor; em retry (`max_attempts > 1`) o novo attempt recomeça em 0% mas a CLI mantém a fase/percentual do anterior até superá-lo. Correção: resetar/chavear `StructuredSeen` quando o attempt mudar (`attempt_count`/`started_at`) e adicionar teste de retry (novo attempt em 0% aparece, sem manter fase antiga).

## Minor

- `ProgressCollector::fail_substep` (`src/provision_engine.rs:617`) é código morto/não testado; completações desconhecidas/duplicadas (`:601-615`) também não têm teste direto. Usar onde couber ou cobrir com unitários.
- `fail_step` atribui `last_completed` como substrato falho quando não há `current` nem substep pendente (`src/provision_engine.rs:630-648`); se a escrita do marcador do sync falhar após 4/4 (`:4262-4283`), “hub healthy” aparece como falho. Usar `"step"` ou nomear o pós-passo e testar.
- Teste TTY cobre sucesso/espera/final, mas falha estruturada só é testada no pipe; acrescentar asserção TTY de falha (paridade do item 3).
- `spec/37-provision-granular-progress.md` está untracked; incluir no commit desta rodada.

## Fora do escopo
- Reabrir contrato/design aprovado; tocar produção/Docker real; merge/push/deploy.
