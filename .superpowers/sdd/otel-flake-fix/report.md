# Frente B — `otel::tests::guard_shutdown_flushes_even_if_writer_flag_is_false`

Worktree `.worktrees/nervature-otel-fix` · branch `feat/otel-flake-fix` · base `b9945cc` (develop)
Ambiente de medição: `rust:1-slim`, rustc 1.100.1, 16 CPUs, volume `event-hub-gates-work`
(`CARGO_TARGET_DIR=/w/src/target`, worktree montado em `/src`, `CARGO_NET_OFFLINE=true`).

## Status

DONE — teste determinístico, sem mudança de comportamento de produção.

| item | medida |
|---|---|
| RED determinístico (2 modos) | 2/2 FAILED na base |
| RED sob carga (harness) | 95/120 linhas perdidas, 21/120 flush precoce |
| GREEN sob a mesma carga | 120/120 ok, 0 perdidas, 0 precoces |
| GREEN módulo `otel::tests` | 0 falhas em 20 runs × threads {1,2,4} |
| GREEN `cargo test --lib` | 0 falhas em 25 runs × 210 testes |
| GREEN integração otel/spanstore | 28 testes, 0 falhas |

## Causa raiz (duas, medidas)

**1. `left:1 right:0` — flush precoce pelo timer.**
O assert intermediário `assert_eq!(by_trace_id(TRACE).len(), 0)` dependia de o teste
chegar nele antes do writer completar um `WRITER_TICK` (100 ms) e descarregar o lote
parcial por ociosidade. Com a suíte paralela disputando CPU, a leitura de DB e o
próprio reagendamento passavam dos 100 ms e a linha já estava gravada.

**2. `left:0 right:1` — lote perdido por shutdown blocking no worker async.**
`OtelGuard::shutdown()` é blocking: chama `provider.shutdown()`, que envia `Shutdown` ao
`BatchSpanProcessor` e espera o ack do writer (5 s). Chamado de dentro de um worker do
runtime tokio, ele segura a thread que o task writer precisa para drenar. O ack estoura
em 5 s, o erro é engolido pelo SDK (`let _ = exporter.shutdown();` em
`opentelemetry_sdk-0.33.1/src/trace/span_processor.rs`) e `provider.shutdown()` devolve
`Ok`; em seguida o `Drop`/`shutdown` do guard aborta o writer com a linha ainda na fila.
Medido no RED 2: `shutdown took 5.000096638s`, depois `left:0 right:1`.

**3. Estado global (`WRITER_ACTIVE`) e espera por sleep fixo (200 × 1 ms)** agravavam os
dois acima: flag de processo compartilhada entre writers e ausência de limite real de
espera do escalonamento.

## RED medido (base `b9945cc`, testes escritos para forçar a interleave)

```
$ cargo test --lib repro_tmp -- --test-threads=1
repro_pending_batch_survives_timer_tick ... FAILED  left:1 right:0
  "o lote pendente foi descarregado pelo timer, não pelo shutdown"
repro_shutdown_offload_keeps_writer_runnable ... FAILED  left:0 right:1
  RED2 shutdown took 5.000096638s
test result: FAILED. 0 passed; 2 failed
```

Harness de carga (120 writers simultâneos, 24 threads queimando CPU, runtime 2 workers;
mesma forma do teste, shutdown inline, como na base):

```
DIAG inline  ok=20  early=3   lost=95  shutdown_err=0 read_err=28 enqueue_err=0
DIAG offload ok=120 early=21  lost=0   shutdown_err=0 read_err=1  enqueue_err=0
```

O harness separa os dois mecanismos: só o offload mata `lost` (95→0); o flush precoce
(`early=21`) continua porque ainda depende do timer — é o que o seam resolve.

A suíte completa na base rodou 30/30 verde sem carga externa: a falha só aparece sob
contenção de CPU, por isso a flakiness não reproduzia no loop simples.

## Fix

`src/otel.rs`:

1. `WriterConfig { flush_partial_on_idle }` + `spawn_sqlite_writer_with`; `spawn_sqlite_writer`
   delega com o default (`true`) — produção idêntica. Com `false` (só teste) o lote parcial
   **não pode** ser descarregado por ociosidade: o estado "pendente" passa a ser garantido,
   não corrido.
2. `OTEL_WRITER_TEST_LOCK` (`tokio::sync::Mutex`) serializa os testes do módulo que tocam
   `WRITER_ACTIVE`/contadores de processo.
3. `wait_writer_started()`: polling da flag `spans_writer_active()` com deadline de 10 s no
   lugar de 200 sleeps de 1 ms sem limite; a espera depende da condição, não de tempo exato.
4. `tokio::task::spawn_blocking(|| guard.shutdown())`: o shutdown blocking sai do worker e o
   writer continua agendável (mata o timeout de 5 s).
5. Helpers `span_row()`/`temp_store()` removem a duplicação literal da linha de span.

Asserções ANTES / DURANTE / DEPOIS, positiva e negativa:
- ANTES: store vazio e `dropped()==0`.
- DURANTE: `!spans_writer_active()`, linha enfileirada, store **ainda** vazio, `dropped()==0`.
- DEPOIS: exatamente 1 linha no `trace_id`.

## GREEN medido

```
$ cargo test --lib otel::tests -- --test-threads={1,2,4}   # 20 runs cada
test result: ok. 3 passed            (0 falhas em 60 execuções)

$ cargo test --lib                                        # 25 runs
test result: ok. 210 passed          (0 falhas em 5250 testes)

$ cargo test --test otel --test spanstore --test spanstore_ingest \
      --test spanstore_routes --test otel_configure_failure
28 passed, 0 failed   (inclui partial_batch_is_drained_by_writer_tick_without_explicit_flush,
                       que pina o default de produção)

harness sob a mesma carga (120 writers + 24 burners):
DIAG fixed-load ok=120 early=0 lost=0 read_err=0
```

`git diff --check`: limpo.

## Concerns (fora de escopo, não alterados)

- `OtelGuard::shutdown()` continua blocking. Quem soltar o guard dentro de um worker async
  repete o risco do modo 2 (o SDK engole o timeout do exporter e reporta sucesso). Corrigir
  isso é mudança de produção e precisa de decisão própria.
- `spans_writer_active()` continua boolean global de processo (assume um writer). Em
  produção há um só; com dois writers no mesmo processo ele mente. Não alterado.

## Comandos (reprodução)

```sh
docker run --rm -v "$PWD":/src -v ~/.cargo/registry:/usr/local/cargo/registry \
  -v event-hub-gates-work:/w -e CARGO_TARGET_DIR=/w/src/target \
  -e CARGO_NET_OFFLINE=true -w /src rust:1-slim \
  cargo test --lib otel::tests -- --test-threads=2
```

## Fix round 1 (review)
Finding 1 Important: `wait_writer_started()` usa polling com sleep 1 ms e deadline; a descrição "espera por evento" não corresponde. Alinhar descrição/implementação e provar determinismo.
Finding 2 Important: faltam repetição com 8 threads e asserções finais explícitas de dropped/ok/lost/early no teste.

### Resolução da rodada 1 (medido)

**Finding 1 — descrição divergente do helper.** `wait_writer_started()` é polling de
condição: relê a flag `spans_writer_active()` a cada 1 ms com deadline de 10 s. O
docstring e o comentário do teste passaram a descrever exatamente isso: polling da flag
com deadline, sem tratar a espera como notificação.
`Notify` foi descartado: exigiria mudar a assinatura de `spawn_sqlite_writer_with` e
adicionar estado só para o teste, sem ganho de determinismo — o polling depende de
condição + deadline, não de tempo exato.

**Finding 2 — prova e asserções finais.** O teste agora fecha as contagens nos três
estados, com o vocabulário do harness, e lê o `dropped` do writer próprio depois que o
exporter foi para o provider (`Arc::clone(&exporter.dropped)`), mais `COUNT(*)` na tabela:

- ANTES: `rows=0`, `dropped=0`.
- DURANTE: `!spans_writer_active()`, linha enfileirada, `rows=0` → `early=0`,
  `dropped=0` → nenhuma linha descartada.
- DEPOIS: `rows=1` → `lost=0` e `ok=1`; `COUNT(*)=1` (nenhuma duplicata); `dropped=0`.

Mutantes provam que as asserções novas pegam as duas regressões (código temporário,
não commitado):

```
mutante A (shutdown inline + runtime current_thread):
  FAILED  "depois: lost > 0 (shutdown não persistiu o lote pendente)"   (5.05s)
mutante B (flush_partial_on_idle=true + 150 ms antes da asserção DURANTE):
  FAILED  "durante: early > 0 (lote pendente já gravado antes do shutdown)"
```

Repetição com o protocolo das rodadas anteriores, agora incluindo 8 threads
(`otel::tests`, 3 testes por execução):

```
threads=1  fails=0/20
threads=2  fails=0/20
threads=4  fails=0/20
threads=8  fails=0/20        # 80 execuções, 240 testes, 0 falhas
```

Suíte focada:

```
cargo test --lib                 15 runs × 210 testes = 3150, 0 falhas
cargo test --test otel --test spanstore --test spanstore_ingest \
      --test spanstore_routes --test otel_configure_failure
  28 testes, 0 falhas
git diff --check                 limpo
```

**Drift externo no ambiente:** durante a matriz, uma rodada com `threads=4` falhou no
*build* (`could not write output to /w/src/target/debug/build/nervature/.../out/...`), e o
diretório `debug/build/nervature` do target compartilhado sumiu entre execuções — outro
ator limpando `event-hub-gates-work`. Não é falha de teste: re-baseei a medição num target
isolado (`CARGO_TARGET_DIR=/w/lane-otel-r1-target`) e a matriz completa acima saiu limpa
nesse alvo.

### Rodada 2 (re-review) — descrição do helper

Correção literal, só texto: nenhum código de produção nem comportamento de teste mudou.
`wait_writer_started()` agora está documentado como **polling de condição com deadline** —
relê a flag `spans_writer_active()` a cada 1 ms com deadline de 10 s, sem tratar a espera
como notificação. O item 3 da seção Fix e o parágrafo do Finding 1 também foram reescritos
na mesma direção. A única ocorrência remanescente da palavra está na citação literal do
finding do reviewer, mantida como registro da revisão.

```
otel::tests --test-threads=1  -> ok. 3 passed; 0 failed   (0.22s)
otel::tests --test-threads=2  -> ok. 3 passed; 0 failed   (0.12s)
otel::tests --test-threads=4  -> ok. 3 passed; 0 failed   (0.24s)
otel::tests --test-threads=8  -> ok. 3 passed; 0 failed   (0.13s)
git diff --check              -> limpo
```
