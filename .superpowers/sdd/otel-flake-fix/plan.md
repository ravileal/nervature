# Plan — otel::tests::guard_shutdown_flushes_even_if_writer_flag_is_false

Lane: Frente B | worktree `.worktrees/nervature-otel-fix` | branch `feat/otel-flake-fix` | base `b9945cc`

## Steps

1. **done** — RED reproduzido: suíte base 30/30 verde sem carga; harness com 120 writers + 24 burners reproduz `lost=95/120` e `early=21/120`.
2. **done** — Causa raiz: (a) flush precoce pelo tick de 100 ms, (b) shutdown blocking no worker async estoura o ack de 5 s e o SDK engole o erro, (c) flag global + espera por sleep fixo.
3. **done** — Teste de repro determinístico: 2/2 FAILED na base (`left:1 right:0` e `left:0 right:1`, shutdown 5.000 s).
4. **done** — Implementação: `WriterConfig.flush_partial_on_idle` (seam), lock de teste, espera com deadline, `spawn_blocking` no shutdown. Produção inalterada.
5. **done** — GREEN: 60 execuções do módulo, 25×210 na lib, 28 testes de integração, harness 120/120.
6. **done** — Commit com paths explícitos + `report.md` com contagens.
