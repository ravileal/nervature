# Plano: the JSON só descrevendo the fluxo of events

**Objetivo:** um único file declarativo descreve o *fabric* de events — tópicos, subscribers,
routes de input, timeouts e retry — e o **hub aplica** esse file no boot. O
`bus-provision.py` sai do path: provision deixa de ser um passo separado.

Hoje são dois lugares:
- `media-stack/scripts/routes.json` (JSON) — produtores: `seletor`, `routes`, `campos`, `default_topic`.
- `media-stack/scripts/bus-provision.py` (Python) — tópicos + subscribers (name, kind, url/command,
  timeout, retry). A table mora no código, não nos dados.

---

## Fase 0 — Escopo (0,5h)

**Entra no file:** tópicos + descrição; subscribers por tópico (name, kind `webhook|command`,
`url` ou `command`, `timeout_ms`, `max_attempts`, `backoff_ms`); os produtores com routes e mapa de
campos; `default_topic`.

**Não entra:** configuração interna dos serviços (perfis/formats do Sonarr, routes do nginx, labels do
Sablier) e **nenhum secret** — as chaves seguem no `.env` do host, indo pro executor via
`--executor-env`. Sem secret, o file pode viver no repo.

---

## Fase 1 — File único (1–2h) — delivery the "the JSON só"

1. A seção `topics` entra no **próprio `scripts/routes.json`** em vez de um `events.json` novo:
   o hub ignora chaves que não conhece, então o file continua servindo de `--routes` **sem
   nenhuma mudança no hub** — risco zero. O rename pra `events.json` (e a flag `--config`) fica
   pra Fase 2. Formato:

```json
{
  "topics": {
    "media.imported": {
      "description": "Media imported no Sonarr (Download/Upgrade)",
      "subscribers": [
        {"name": "ptbr-subs", "kind": "webhook", "url": "http://ptbr-subs:8080/events",
         "max_attempts": 4, "backoff_ms": 5000},
        {"name": "import-progressivo", "kind": "command", "command": "import-progressivo",
         "timeout_ms": 300000},
        {"name": "jellyfin-refresh", "kind": "command", "command": "jellyfin-refresh",
         "timeout_ms": 120000}
      ]
    }
  },
  "produtores": {
    "sonarr": { "seletor": "/eventType", "routes": { "...": ["..."] }, "campos": { "...": "..." } }
  },
  "default_topic": "nao.classified"
}
```

2. `bus-provision.py` passa a **ler** o JSON (`load_table()`, com `ROTAS_JSON` pra apontar
   outro file). A table `TOPOLOGIA` sai do código. Continua sendo ele que aplica — inclusive
   o idempotente "já exists, pula".
3. **Aceite conferido:** o provisioner aplicou **0 mudanças** (mesma topologia, agora vinda do
   JSON), o hub subiu lendo o file novo e o `e2e-events.sh` passou.

---

## Fase 2 — O hub aplica in_the boot — FEITO (the provisioner morreu)

1. **Feito sem rename:** o hub continua com `--routes` (é o mesmo file, que já traz a seção
   `topics`) — evita mexer em compose, e2e e README por causa de um name. A flag nova é
   `--config-dry_run` (dry-run). Sem seção `topics` no file, o comportamento é o de antes.
2. **Feito:** `ConfigRotas::validar()` — o `default_topic` e **todo** tópico citado em route precisam
   existir na seção `topics`, senão o hub recusa subir com mensagem clara (4 tests).
3. **Feito:** reconcile aditivo em `src/provision.rs` — cria tópicos e subscribers que faltam
   (casando por **name dentro do tópico**) e atualiza o que divergiu (compara kind/url/command/
   timeout/retry; **ignora o `secret`**, que não vem do repo, senão todo boot reescreveria).
   **Não remove nada**: a `--config-prune` ficou fora da v1 de propósito — é a parte perigosa, e o
   próprio plano já dizia que nunca é automática. Ganhou `db::subscribers::update_subscriber`.
4. **Feito:** `--config-dry_run` (dry-run), com test de integração provando que não escreve.
5. **Feito:** migração no e2e — o boot logou *"topologia do file confere com o banco (8 tópico(s),
   7 subscriber(s) declarados)"* e os 2 subscribers de test que só existem no e2e foram **preservados**
   (aditivo, como prometido).
6. **Feito:** 5 tests de integração (banco vazio cria tudo; 2ª passada não muda nada; divergência
   atualiza; dry-run não escreve; validação recusa) + 4 unit da validação + `e2e-events.sh` verde.
7. **Feito:** `bus-provision.py` removed do repo — provision deixou de ser um passo.

**Riscos e mitigações (como previsto):**
   - *Typo no JSON apagando subscriber* → v1 não deleta (só a flag explícita).
   - *Event chegando antes do hub subir* → não muda nada: hoje já depende do provisioner ter rodado;
     o hub passa a se provision sozinho, então na prática melhora.
   - *Ordem dos produtores* → irrelevante, JSON não ordena nada que importe aqui.

---

## Fase 3 — Depois (quando fizer sentido)

- List no file os produtores que publicam **direto** num tópico fixo (o `ptbr-subs` com
  `subtitle.status`) só como documentação — hoje eles não passam por route e não precisam.
- Gerar as routes do nginx a partir dos tópicos (hoje é overkill: só o `/health` e o `/metrics` são
  expostos na LAN).

---

## Esforçthe

| fase | esforço | risco |
|---|---|---|
| 0 escopo | 0,5h | — |
| 1 file único | 1–2h | baixo (não muda o hub) |
| 2 hub reconcilia | ~1 dia | médio (mexe no boot do hub) |
| 3 extras | conforme | baixo |

## Critérios of aceite

- Um file descreve tópicos, subscribers, routes e timeouts; nenhum deles em código.
- `bus-provision.py` não exists mais (na fase 2).
- Hub sobe com `--config` e o `/topics` bate com o file.
- `e2e-events.sh` verde e os 4 commands + `ptbr-subs` entregando igual.
