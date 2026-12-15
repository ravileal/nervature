# TODO — SDK de testes do nerv, piloto v0 (Frente A)

Desenho: `docs/superpowers/specs/2026-12-15-test-sdk-design.md` (aprovado, commit `e212293`).
Escopo: somente `sdk/test/` neste repo. Sem push/merge; commits locais convencionais na branch.

- [in progress] 1. Interface congelada desenhada sobre a API HTTP real do hub (`/health`, `/mesh/status`, `POST /events/{topic}`, `/deliveries`, `/flow`, `/pipeline-runs/{id}`, `/trace/{id}/spans`) — prova: tipos em `src/types.ts` espelhando os shapes de `src/api.rs`/`src/api_pipelines.rs`/`src/models.rs` do nervature.
- [done] 2. Testes do fake HTTP escritos primeiro (RED medido) — prova: `node --test test/` falha por ausência do módulo antes da implementação.
- [done] 3. Implementação `connect`/`scope`/`events`/`pipelines`/`traces` em TypeScript ESM (fetch nativo, token só de arquivo + header, erros com evidência) — prova: `node --check` do dist + testes verdes.
- [done] 4. Build reproduzível da dist versionada (`pnpm install` + `pnpm build`, lockfile no repo, `private: true`) — prova: `dist/index.js` + `dist/index.d.ts` gerados e commitados.
- [done] 5. Smoke leitura-only contra o hub local 8097 no `connect` — prova: teste gated `NERV_SDK_SMOKE=1` verde, nenhum evento publicado no hub real.
- [in progress] 6. Contrato de interface e commits explícitos na branch — prova: `git show --stat` dos commits, retorno ao manager com exports/assinaturas/erros/entrypoint e justificativa do canal de consumo.
