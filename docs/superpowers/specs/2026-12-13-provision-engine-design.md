# Provision engine — desenho

Data: 2026-12-13. Projeto grande, dois repos: nervature (motor) e media-stack (domínio).

## Intent e causa raiz medida

O provisionamento vive em dois `.sh` gêmeos de 3.002 e 2.715 linhas, escritos para uso
interativo e executados como pipeline headless. Os runs 6/7/8/11/13/14/16/18/20 falharam
por classes repetidas: variável indefinida sob `set -u` no `.env`, prompt sem TTY, bind
container→host errado, comando presumido ausente, `STACK_DIR` fail-closed, colisão de
nome/porta por inputs explícitos, clone gravável reutilizado entre runs e erro real
escondido pelo truncamento. Cada correção cobriu um sintoma; o run seguinte expôs outra
camada.

## Goals

- Motor Rust no hub interpreta um manifesto declarativo do media-stack e executa ações
  builtin tipadas; YAML nunca carrega shell livre.
- Zero-config por run: identidade, portas e destino nascem no motor, não em input manual.
- Inputs do usuário mínimos: 2 obrigatórias (`MEDIA_DIR`, produto) e 1 opcional
  (`LAN_DOMAIN`); segredo só condicional quando o produto exige.
- Isolamento por run de filesystem, projeto Docker e portas; teardown automático.
- Falha sempre visível: seção, ação e cauda de erro persistidas no artefato do run.
- Migração incremental: AniDeck ponta a ponta primeiro, shell atual como fallback até a
  paridade; Plex/Jellyfin entram como perfis depois.

## Non-goals / anti-goals

- Não reimplementar o Docker Compose em Rust; compose roda via container irmão tipado.
- Não virar um interpretador shell genérico; catálogo fechado de ações builtin.
- Não guardar segredo em YAML, log ou argv; token só via ambiente do hub.
- Não remover imagens `hub-executor:trace-95538a3`/`hub-executor:local` nem tocar no
  anime2 fora do environment de produção explícito.

## Constraints

- `serde_yaml` 0.9 já é dependência do hub e já parseia config com
  `deny_unknown_fields` (`src/repo_config.rs`); `bollard` 0.19 também já está no grafo.
- O nome da stack é sempre `project_name`: local isolado vale
  `media-stack-<run_id>`; produção recebe o valor do environment. Nenhuma regra usa o
  literal como identidade.
- Decisão com dono único: nome, portas, paths e destino resolvem em funções canônicas
  do motor; YAML e CLI só consomem.
- Todo comportamento com estados nasce com teste antes/durante/depois, asserção positiva
  e negativa, incluindo transições proibidas.
- Deploy só via pipeline gated com relatório e ok do operador, nunca empurrado.

## Approaches consideradas

1. **Motor Rust no hub + YAML declarativo no media-stack (escolhida).** Validação antes
   de qualquer efeito, comandos tipados, um dono por decisão e plano testável. Custo:
   publicar imagem do hub para mudar o provisionamento e portar a cauda longa.
2. **Seguir corrigindo os `.sh`.** Barato por incidente, mas cada run expõe a camada
   seguinte; os gêmeos divergem e o estado compartilhado continua colidindo.
3. **YAML como script interpretado comando a comando.** Mantém a complexidade do shell
   com outra sintaxe; não elimina quoting, estado nem prompt.

## Design

- **Descoberta do clone:** o `nerv.json` externo declara `executor_source`
  (URL + `ref: develop`); o hub resolve o SHA, clona para cache imutável e, por run,
  copia para uma raiz gravável isolada. O YAML dentro do clone só descreve o desenho.
- **Manifesto do domínio (`provision.yaml` no media-stack):** schema, inputs mínimos,
  perfis por produto (`anideck|plex|jellyfin`, default `anideck`; sem `headless`),
  política de execução e stages como ações nomeadas do catálogo builtin.
- **Perfis são domínio:** quais apps sobem, VPN `warp`, fileset do compose, render de
  events/nginx e expectativas de verify moram no YAML/templates do media-stack.
- **Genérico fica no hub:** parser/validação, resolução de inputs, workspace por run,
  alocação de portas, adapter Docker, política de destino, progresso e resumo de falha.
- **Portas:** o usuário não escolhe; o motor sonda as preferências (80/32560), cai para
  a próxima livre distinta e grava só no `.env` do run; verify lê desse `.env`.
- **Paths:** tipos distintos para host, container e raiz do run; bind só nasce de path
  de host traduzido, nunca de literal de container.
- **Sync:** local escreve apenas na raiz do run; produção exige o environment
  correspondente, cujo `project_name` e destino são valores de deployment.
- **Observabilidade:** o motor emite `PROGRESS n/total` por seção e persiste
  `FailureSummary` (seção, ação, projeto, portas, cauda) no artefato do run.

## Verificação

- Unitários de parser/validação/resolução e do plano (inputs → plano), com RED antes.
- Integração com cloner e Docker fakes: capturas antes/durante/depois por transição.
- Um run real zero-config no hub local por perfil, começando pelo AniDeck, com
  teardown e conferência somente-leitura do ambiente de produção.
- Paridade mapeada contra as 44 suítes shell existentes antes de aposentar qualquer `.sh`.
