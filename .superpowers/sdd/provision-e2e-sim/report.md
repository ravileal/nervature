# Report — frente `provision-e2e-sim` (E2E simulado, sem stack real)

## Resultado medido

- `cargo test --test provision_e2e_sim`: **EXIT=0 — 2 passed, 0 failed**
  (`simulated_full_flow_provision_sync_verify_teardown`,
  `simulated_up_failure_writes_summary_and_tears_down_once`).
- Quatro suítes focadas existentes, mesmo comando combinado
  (`--test provision_spec --test run_workspace --test docker_adapter
  --test provision_engine --test provision_e2e_sim`): **EXIT=0 —
  83 passed, 0 failed** (provision_engine 38, provision_spec 19,
  docker_adapter 12, run_workspace 12, provision_e2e_sim 2).
- Nenhum Docker real, nenhuma rede, nenhuma escrita fora dos tempdirs
  dos testes; media-stack apenas lido (manifesto canônico).

## O que a simulação prova

Fluxo completo provision → sync → verify → teardown sobre fakes
registrados (cloner de checkout stub, transporte de compose que grava
requests e pode falhar programado no `up`, inspector de saúde fake),
partindo do parse do YAML fiel ao manifesto canônico, passando por
`load_seam_plan` (environment/preferências/resolução de inputs),
`RunWorkspace::prepare` em `runs/<run_id>-<projeto>`, clone fake para
staging promovido, `.env` estruturado (projeto, portas alocadas,
`SONARR_BASE`, `MEDIA_DIR`/`DOWNLOAD_DIR` derivados), requests
`config`→`up -d` com `docker-compose.nginx-conf.yml` por último no
fileset captured, marcador de sync só após a validação, verify lendo
projeto/portas do `.env` gerado via inspector, e exatamente um `down`
de teardown ao fim do verify verde — com ANTES/DURANTE/DEPOIS e
asserções negativas (sem `.env` antes, sem summary no sucesso, sem
marcador antes da validação, nenhum segredo em argv/env/output/summary,
fonte imutável intacta). O caminho de falha prova ainda: `up` falhando
persiste `FailureSummary` (seção/ação/projeto/portas, cauda redigida),
não deixa marcador de sync, dispara o teardown `containers_only` uma
vez e preserva o erro primário.

## O que só o run real prova (não provado aqui)

- Daemon Docker real: criação do sibling `docker:27-cli` via bollard,
  binds resolvidos pelo daemon no host, socket montado, `working_dir`.
- Compose real do media-stack: os 7 arquivos do fileset interpolam e
  validam/resolvem de verdade (variáveis, profiles, overlays) no
  `config`/`up` reais — a simulação só captura o argv e o fileset.
- Portas publicadas e estado dos containers segundo o daemon real
  (listagens bollard), probe/inspector contra o stack de pé.
- Clone real do AniDeck (rede, branch `main`, credencial extraheader
  contra o GitHub) e registro de identidade warp quando não há `.conf`.
- Saúde real dos serviços atrás do nginx nas portas alocadas e o down
  real derrubando o projeto — tudo isso é o run zero-config gated do
  checklist de rollout (Task 7, Passo 5), que continua pendente e
  é decisão do operador.

## Arquivos

- `tests/provision_e2e_sim.rs` (novo) — a simulação acima; fakes locais
  mínimos no padrão dos testes existentes (sem duplicar helpers de
  outros arquivos de teste, que são crates separados).
- Nenhuma mudança de comportamento em `src/` foi necessária (visibilidade
  já bastava); `TODO.md` atualizado por etapa (PES1).

## Fix round 1 (review)

1. Important: marcador de sync só é conferido ausente após provision e presente após sync retornar (`tests/provision_e2e_sim.rs:306-324`); falta provar ausência no instante da validação `config` do sync.
2. Important: verify recebe as mesmas portas do provision (`tests/provision_e2e_sim.rs:327-354`); falta provar leitura do `.env` (trocar portas no arquivo após o sync e assertar que verify usa os valores novos).
3. Minor: ausência de segredo verificada em campos selecionados, não nos arquivos gerados inteiros.
4. Minor: `TODO.md:1266-1267` com Step 3 simultaneamente done e pending.

## Fix round 1 (executor — testes reforçados, cargo normal)

Resultado medido: `cargo test --test provision_e2e_sim --test
provision_engine --test provision_spec --test run_workspace --test
docker_adapter` → **EXIT=0: 83 passed, 0 failed** (e2e_sim 2,
provision_engine 38, provision_spec 19, run_workspace 12,
docker_adapter 12 — ordem de execução do harness). Primeira compilação
desta rodada falhou só no arquivo de teste novo (import de
`write_run_env` e temporário em `from_utf8_lossy`), corrigido na hora.

1. **Marcador no instante:** o `SimTransport` agora registra, a cada
   compose call, se `.provision-synced.json` existia naquele instante
   (vetor paralelo aos requests). No caminho feliz o teste assere
   `[false, false, false]` — incluindo a chamada `config` do sync
   (índice 2) — e `true` só pela existência do arquivo após o sync
   retornar. O código já gravava o marcador só após a validação
   (`sync_act` pós-`run_act`): nenhuma mudança em `src/` foi necessária;
   a asserção no instante é a prova que faltava e falharia se o marcador
   voltasse a ser gravado antes.
2. **Verify lê do `.env`:** entre sync e verify o teste reescreve
   `NGINX_HTTP_PORT`/`NGINX_ALT_PORT` do `.env` gerado com sentinelas
   (`19080+`, distintas das alocadas no provision) e assere que o
   inspector recebe exatamente os sentinelas — a leitura é do arquivo,
   não do contexto (cujos campos seguem com as portas alocadas).
3. **Segredo fora de todos os arquivos:** novo helper varre
   recursivamente os arquivos regulares da raiz do run ao fim dos dois
   cenários (feliz e falha) e assere que a substring do segredo não
   aparece em nenhum deles — além das asserções já existentes em
   argv/env/summary/output.
4. **TODO:** removida a linha `pending` duplicada do Step 3 da seção
   PES1; resta um único estado coerente (`done`).

Nenhum código de produção foi alterado nesta rodada — só o arquivo de
teste, o `TODO.md` e este report. O que continua não provado pela
simulação é o mesmo da seção original (daemon/sibling/compose reais,
rede, saúde real), coisa do run gated do checklist.
