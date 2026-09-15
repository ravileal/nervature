# TASK: refatoração de modularidade (os 3 pontos do review)

Estado atual: `cargo test` (5 testes) e `cargo build --release` passam; os E2E em `tests/e2e/` passam
(`tests/e2e/e2e.sh` é o funcional, `tests/e2e/e2e-recuperacao.sh` prova a recuperação de entrega em voo).

**Não mude o contrato dos endpoints nem o schema.** Os E2E precisam continuar passando.

## 1. Extrair a assinatura HMAC para um módulo próprio

Hoje `src/api.rs` faz `use crate::dispatcher::verificar_assinatura;` — uma dependência "de cima pra cima".

- Criar `src/assinatura.rs` com `assinar` e `verificar_assinatura` (e tudo que for exclusivo de HMAC/cripto)
  que hoje vivem em `src/dispatcher.rs`.
- `api.rs` e `dispatcher.rs` passam a importar de `assinatura`. A API **não** deve mais importar `dispatcher`.
- Levar junto os testes dessas funções, se existirem.

## 2. Extrair a lógica de ingest dos handlers

- Criar `src/servico.rs` com algo como
  `pub async fn ingerir_evento(pool, cache, hmac_segredo, topico, corpo, chave_idempotencia, assinatura)`
  contendo o que hoje está dentro do handler `receber_evento`: validar HMAC (quando configurado),
  dedupe por chave de idempotência, inserir o evento e criar as entregas (fan-out).
- O handler fica fino: extrai do request, chama o serviço, mapeia o resultado para o status HTTP
  (202 / 200 duplicado / 401 assinatura inválida / 404 tópico inexistente / 500).
- **Corrigir o `/metricas`**: hoje usa `unwrap_or(0)`, então erro de banco vira "0" silencioso — uma
  métrica que mente. Logar o erro e responder 500 quando a contagem falhar, em vez de mascarar.
- Trocar os `serde_json::to_value(...).unwrap()` dos handlers por tratamento de erro sem panic.

## 3. Quebrar o `db.rs` por agregado + testes de integração

- `src/db.rs` (468 linhas, 22 funções) vira `src/db/mod.rs` reexportando:
  `db/topicos.rs`, `db/assinantes.rs`, `db/eventos.rs`, `db/entregas.rs` (e `db/migracao.rs` para o
  schema/`init` se ajudar). **Mantenha os nomes públicos idênticos** (ex.: `db::criar_topico(...)`)
  para não tocar nos chamadores.
- Adicionar `tests/integracao.rs` com 2–4 testes usando um SQLite temporário (dev-dependency `tempfile`),
  cobrindo:
  a) ingest cria uma entrega por assinante ativo do tópico;
  b) `pegar_lote_entregas` pega o vencido e deixa `em_entrega`;
  c) `recuperar_em_entrega` devolve `em_entrega` → `pendente`;
  d) `backoff_ms` cresce e respeita o teto de 1h.

## Critérios de aceite

- `cargo test` passa (os 5 atuais + os novos) e `cargo build --release` passa.
- `grep -n "dispatcher" src/api.rs` não retorna nada.
- Nenhuma dependência de produção nova (só dev-dependency).
