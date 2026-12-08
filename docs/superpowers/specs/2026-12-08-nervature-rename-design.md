# Nervature — design do rename

## Objetivo

Trocar o nome `event-hub` por **Nervature** porque o projeto deixou de ser um hub de eventos. O nome atual descreve apenas uma das nove capacidades hoje implementadas e cria a impressão errada de que o sistema é um broker de webhooks. O novo nome precisa ter apelo de produto (marketing) sem perder a cobertura do escopo real.

**Tagline:** *O sistema nervoso da sua infraestrutura.*

## Descrição do sistema

Nervature é um **plano de controle distribuído** para automação de infraestrutura. Roda como um binário Rust/axum com SQLite WAL, opcionalmente em múltiplas instâncias conectadas por uma malha assinada. Um único processo concentra:

- **Sinais (eventos):** `POST /events/{topic}` e `/ingest`, fan-out para subscribers, entrega HTTP ou por comando em container descartável, HMAC, idempotência, retry/backoff e SSE ao vivo.
- **Reflexos (agenda):** atividades com schedules `interval/daily/weekly/monthly/once`, janelas, pausas, tags e claim idempotente.
- **Músculos (pipelines/deploy):** estágios em DAG, condição `when`, matriz, ambientes nomeados, artefatos, gate manual de aprovação, retry por estágio e execução via executor Docker com limites de CPU/memória.
- **Memória (config declarativa):** `.event-hub.yml` versionado no repo, por namespace, com `plan`, `apply`, `rollback`, mapeamento repo→namespace, sync por push GitHub com dedupe por SHA e histórico de runs.
- **Malha (multi-nó):** identidade persistida, revisões assinadas e encadeadas por hash, `observe|apply`, anti-entropia, resolução de conflito, eleição de líder por prioridade, host-group com wake/sleep e config owner-first, release desejado e visão de drift/ordem.
- **Ciclo de vida de serviços:** wake/sleep de containers por gate HTTP ou uso no namespace, com reaper por inatividade e página de “starting” no wake.
- **Observabilidade:** dashboard React embutido (graph/list/sequência/pipelines/mesh), `/trace`, `/flow`, `/status`, `/metrics` e SDKs TypeScript e Python.

Em produção, três namespaces usam o sistema hoje: `host`, `anime2` e `couple-finance`, com tópicos, atividades, pipelines e serviços efêmeros.

## Opção escolhida

**Nervature**, com a tagline *“O sistema nervoso da sua infraestrutura.”*

A metáfora cobre o escopo sem lista de funcionalidades: sinais são eventos, reflexos são schedules, memória é config declarativa, músculos são pipelines e serviços, e a malha é o sistema nervoso distribuído. É curto, pronunciável, único e soa como produto.

## Abordagens consideradas

- **Relayweave** — “Eventos, rotinas e malha num só fio.” Cobre bus e malha com honestidade técnica, mas soa fabricado e menos comercial.
- **Flowloom** — “Onde seus fluxos se encontram.” Memorável e bonito, mas lido como ferramenta de workflow/deploy apenas.
- **Pulsegrid** — “Cada pulso, cada nó, sob controle.” Ótimo para o dashboard, mas evoca monitoramento, não controle.
- **Nervature** — metáfora completa + tagline explicativa. Escolhido.

Nomes que colidem com o ecossistema do operador (Hermes, Cortex, Synapse, Weave) foram descartados.

## Não-objectivos

- Não mudar comportamento, endpoints, schema de config nem contrato de SDKs.
- Não quebrar namespaces, revisões assinadas ou histórico de runs existentes.
- Não renomear variáveis de ambiente em uma primeira passagem se isso exigir mudança em produção; aliases podem ser mantidos.

## O que a migração cobrirá (detalhar no plano)

- Nome do repositório GitHub, crate Cargo, pacote npm e pacote PyPI.
- Imagem Docker (`ghcr.io/...`), `README.md`, docs e badges.
- Textos do dashboard e do front React.
- Nome do binário e dos comandos de deploy nos stacks (`media-stack`, `plex`, host systemd).
- Compatibilidade: manter aliases temporários de imagem/comando e avisar em log quando o nome antigo for usado.

## Próximo passo

Aprovar este doc. Depois, escrever o plano de implementação com `superpowers:writing-plans`, separando a renomeação de identidade (baixo risco) da migração de deploy (maior risco, com aliases e verificação E2E).
