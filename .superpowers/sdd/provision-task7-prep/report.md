# Report — frente `provision-task7-prep` (Task 7, Step 1 documental)

**Não verificado — aguardando liberação de CPU.**

Tarefa documental: nenhuma suíte foi executada nesta rodada (nem Rust,
nem shell — os headers das 15 suítes do media-stack foram somente lidos).
A única verificação executada foi `git diff --check`. Nenhum verde é
alegado para nenhuma linha da tabela.

## Entregáveis

- `docs/superpowers/provision-parity.md` — tabela das 15 suítes
  `executor/tests/pipeline-{provision,sync,verify}-*.test.sh` do
  media-stack (paths reais lidos em `/home/ravi/projects/media-stack`),
  cada uma mapeada para os testes Rust correspondentes desta branch
  (arquivo + função) ou para justificativa explícita
  keep-shell/superseded/follow-up com motivo. Placar honesto ao fim:
  4 cobertas no desenho, 8 parciais com gap nomeado, 3
  superseded/keep-shell — todas “escrito, não executado”.
- `docs/superpowers/provision-rollout-checklist.md` — sequência gated em
  10 passos (baseline somente-leitura de produção → compilar/testar tudo
  ao liberar CPU → publicar imagem via pipeline `event-hub` → atualizar
  bootstrap do hub local → flip do environment local para builtin com
  fallback shell → um run zero-config real com `MEDIA_DIR` de teste →
  teardown → conferência somente-leitura de produção → merge só então →
  aposentadoria dos `.sh` por último), cada item com comando-evidence
  esperado e critério de parada/rollback. Follow-ups nomeados ao fim
  (perfis plex/jellyfin, sync de produção, matriz de verify, etc.).
- `TODO.md` — seção PT71 atualizada por passo.

Nenhum código Rust foi tocado; media-stack foi apenas lido.

## Comandos pendentes (liberação de CPU / gates do rollout)

1. nervature: `/home/ravi/.cargo/bin/cargo test --test provision_spec --test run_workspace --test docker_adapter --test provision_engine`
2. nervature: `/home/ravi/.cargo/bin/cargo test --lib` e suíte completa `cargo test --no-fail-fast`
3. nervature: `rustfmt --edition 2021 --check` nos arquivos das frentes do engine
4. media-stack: `bash scripts/tests/provision-yaml.test.sh` (worktree com o manifesto da Task 5) + suítes shell dos perfis não migrados ainda verdes
5. As próprias 15 suítes shell desta tabela — só no contexto do Passo 1
   do checklist (baseline comparativo), nunca como gate de verde do engine.
6. Passos 2–9 do checklist (publish via `event-hub`, flip, run real,
   teardown, conferência de produção, merge) — todos manager/operador-gated;
   o executor para antes do run real.

## Ban-list respeitada

Sem compilar/testar/docker e sem rodar suítes shell; sem push/merge/
publish/deploy; media-stack somente leitura; nenhum código de produção
alterado; commit único com paths explícitos.
