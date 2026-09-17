# Plano: um JSON só descrevendo o fluxo de eventos

**Objetivo:** um único arquivo declarativo descreve o *fabric* de eventos — tópicos, assinantes,
rotas de entrada, timeouts e retry — e o **hub aplica** esse arquivo no boot. O
`bus-provisionar.py` sai do caminho: provisionar deixa de ser um passo separado.

Hoje são dois lugares:
- `media-stack/scripts/rotas.json` (JSON) — produtores: `seletor`, `rotas`, `campos`, `topico_padrao`.
- `media-stack/scripts/bus-provisionar.py` (Python) — tópicos + assinantes (nome, tipo, url/comando,
  timeout, retry). A tabela mora no código, não nos dados.

---

## Fase 0 — Escopo (0,5h)

**Entra no arquivo:** tópicos + descrição; assinantes por tópico (nome, tipo `webhook|comando`,
`url` ou `comando`, `timeout_ms`, `max_tentativas`, `backoff_ms`); os produtores com rotas e mapa de
campos; `topico_padrao`.

**Não entra:** configuração interna dos serviços (perfis/formats do Sonarr, rotas do nginx, labels do
Sablier) e **nenhum segredo** — as chaves seguem no `.env` do host, indo pro executor via
`--executor-env`. Sem segredo, o arquivo pode viver no repo.

---

## Fase 1 — Arquivo único (1–2h) — entrega o "um JSON só"

1. A seção `topicos` entra no **próprio `scripts/rotas.json`** em vez de um `eventos.json` novo:
   o hub ignora chaves que não conhece, então o arquivo continua servindo de `--rotas` **sem
   nenhuma mudança no hub** — risco zero. O rename pra `eventos.json` (e a flag `--config`) fica
   pra Fase 2. Formato:

```json
{
  "topicos": {
    "midia.importada": {
      "descricao": "Midia importada no Sonarr (Download/Upgrade)",
      "assinantes": [
        {"nome": "ptbr-subs", "tipo": "webhook", "url": "http://ptbr-subs:8080/eventos",
         "max_tentativas": 4, "backoff_ms": 5000},
        {"nome": "import-progressivo", "tipo": "comando", "comando": "import-progressivo",
         "timeout_ms": 300000},
        {"nome": "jellyfin-refresh", "tipo": "comando", "comando": "jellyfin-refresh",
         "timeout_ms": 120000}
      ]
    }
  },
  "produtores": {
    "sonarr": { "seletor": "/eventType", "rotas": { "...": ["..."] }, "campos": { "...": "..." } }
  },
  "topico_padrao": "nao.classificado"
}
```

2. `bus-provisionar.py` passa a **ler** o JSON (`carregar_tabela()`, com `ROTAS_JSON` pra apontar
   outro arquivo). A tabela `TOPOLOGIA` sai do código. Continua sendo ele que aplica — inclusive
   o idempotente "já existe, pula".
3. **Aceite conferido:** o provisioner aplicou **0 mudanças** (mesma topologia, agora vinda do
   JSON), o hub subiu lendo o arquivo novo e o `e2e-eventos.sh` passou.

---

## Fase 2 — O hub aplica no boot (~1 dia) — o provisioner morre

1. Flag `--config <arquivo.json>` no hub (absorve o `--rotas`; se o arquivo não tiver `topicos`, o
   comportamento é o de hoje — migração suave).
2. **Validação na subida** (pega a classe de bug que a gente levou com o `Rename`): o `topico_padrao`
   e **todo** tópico citado em qualquer rota precisam existir na seção `topicos` — senão o hub
   **recusa subir** com mensagem clara. É o que impede evento indo pra tópico inexistente (404 e o
   evento se perde).
3. **Reconcile aditivo** no boot, logando o que fez:
   - cria tópicos que faltam;
   - cria assinantes que faltam (casando por **nome dentro do tópico**);
   - divergência (timeout/url/retry diferente do arquivo) → **atualiza** — *verificar antes* se a API
     tem update de assinante; se não tiver, é o único item novo de API a acrescentar;
   - **não deleta nada** na v1. Remover só com uma flag explícita (`--config-podar`), e nunca no boot.
4. `--config-conferir` (dry-run): mostra o que criaria/atualizaria sem tocar em nada.
5. **Migração sem downtime no e2e:** subir o hub com `--config` sobre o banco que já existe (o
   reconcile não acha nada a fazer) → conferir `/topicos` idêntico → só então remover o
   `bus-provisionar.py` do repo e do README.
6. **Testes:** unit do parse + integração de reconcile (banco vazio cria tudo; banco cheio não duplica;
   arquivo com tópico inválido recusa subir) + `e2e-eventos.sh` verde.
7. **Riscos e mitigações:**
   - *Typo no JSON apagando assinante* → v1 não deleta (só a flag explícita).
   - *Evento chegando antes do hub subir* → não muda nada: hoje já depende do provisioner ter rodado;
     o hub passa a se provisionar sozinho, então na prática melhora.
   - *Ordem dos produtores* → irrelevante, JSON não ordena nada que importe aqui.

---

## Fase 3 — Depois (quando fizer sentido)

- Listar no arquivo os produtores que publicam **direto** num tópico fixo (o `ptbr-subs` com
  `legenda.status`) só como documentação — hoje eles não passam por rota e não precisam.
- Gerar as rotas do nginx a partir dos tópicos (hoje é overkill: só o `/saude` e o `/metricas` são
  expostos na LAN).

---

## Esforço

| fase | esforço | risco |
|---|---|---|
| 0 escopo | 0,5h | — |
| 1 arquivo único | 1–2h | baixo (não muda o hub) |
| 2 hub reconcilia | ~1 dia | médio (mexe no boot do hub) |
| 3 extras | conforme | baixo |

## Critérios de aceite

- Um arquivo descreve tópicos, assinantes, rotas e timeouts; nenhum deles em código.
- `bus-provisionar.py` não existe mais (na fase 2).
- Hub sobe com `--config` e o `/topicos` bate com o arquivo.
- `e2e-eventos.sh` verde e os 4 comandos + `ptbr-subs` entregando igual.
