# engine-access-url — fix round dos findings do review (branch `fix/engine-access-url-v2`, base `912bd48`)

## Findings corrigidos

1. **Dono único da URL de acesso:** `resolve_access_base(ctx, values)` em `src/provision_engine.rs` é o único ponto de decisão da URL (override explícito de `SONARR_BASE` em ctx/input, ou valor custom do `.env` > `<profile.access_label>.<LAN_DOMAIN>` > loopback `127.0.0.1`). `build_anideck_env` grava `SONARR_BASE` por `AccessBase::base_url`; `verify_impl` consome o mesmo helper para `verify_url`, e `verify_stack_with` / `verify_stack_with_inspector` apenas injetam o check. A derivação duplicada que lia `ctx.profile.access_label` direto no verify foi removida.
2. **Saída honesta do verify:**
   - A linha `ok <url>` / `FAIL <url>` imprime exatamente a URL resolvida passada ao prober/inspector.
   - Quando a base resolvida é LAN, `TcpHealthProber::probe_url` conecta em `127.0.0.1:<porta>` (via `AccessBase::connect_host`) mantendo `Host: <label>.<lan>`; o nginx do stack roteia por `server_name`.
   - `probe_http` passou a aceitar `connect_host` opcional e usa o host da URL no header `Host` (com ou sem override).
   - No caminho `verify_stack_with_inspector`, a URL exibida é a base resolvida e o inspector continua checando o port publicado real.
3. **Matriz de testes (`tests/provision_engine.rs`):**
   - `lan_domain_and_access_label_shape_sonarr_base_and_lan_probe_line`: LAN via `LAN_DOMAIN` (sem `EVENT_HUB_INPUT_LAN_DOMAIN`), env `SONARR_BASE=http://anime.home.lan:8081`, saída do verify igual às URLs entregues ao prober (`FakeProber`), sem loopback.
   - `access_label_without_lan_domain_stays_loopback`: label sem LAN mantém loopback em env e verify.
   - `lan_domain_without_access_label_stays_loopback`: LAN sem label mantém loopback em env e verify.
   - `explicit_sonarr_base_override_wins_in_env_and_verify`: override `http://override.lan:9999` vence em `SONARR_BASE` e nas duas linhas/probes do verify, sem LAN nem loopback.
   - `verify_inspector_reports_resolved_lan_base`: caminho do inspector exibe a base LAN resolvida e checa as portas reais.
   - `lan_tcp_probe_dials_loopback_with_lan_host_header`: listeners reais em `127.0.0.1` provam conexão loopback com `Host: anime.home.lan` e saída LAN.
   - Teste anterior do patch substituído pela matriz acima (mesma cobertura LAN + novos casos).

## Medição

Comando:

`PATH="/home/ravi/.cargo/bin:/usr/local/bin:/usr/bin:/bin" cargo test --test provision_spec --test run_workspace --test docker_adapter --test provision_engine --test provision_e2e_sim`

Resultado: **EXIT=0 — 137 passed, 0 failed**:
- `provision_engine`: 76 passed / 0 failed
- `provision_spec`: 24 passed / 0 failed
- `docker_adapter`: 15 passed / 0 failed
- `run_workspace`: 12 passed / 0 failed
- `provision_e2e_sim`: 10 passed / 0 failed

`git diff --check`: limpo (EXIT=0). Commit único com paths explícitos (`src/provision_engine.rs`, `tests/provision_engine.rs`, `TODO.md`, `.superpowers/sdd/engine-access-url/report.md`). Sem push/merge, sem tocar media-stack, sem subagents.

## Concerns

- Override explícito de `SONARR_BASE` é exibido/sondado verbatim nas duas linhas do verify (o override carrega a própria porta); a checagem do inspector continua usando as portas geradas do `.env`.
- Um `.env` com `SONARR_BASE` custom é honrado pelo verify mesmo ausente no ctx, mas um `SONARR_BASE` loopback defasado cede para o label+LAN atual do perfil (precedência do perfil preservada).

## Fix round 1 (review)

1. Cobertura: falta o caso `access_label` + `EVENT_HUB_INPUT_LAN_DOMAIN` (o único teste com essa chave não tem label) — adicionar caso nos dois lados (env gerado e verify) assertando a URL LAN resolvida e a sonda com Host correspondente.

## Fix round 1 — resultado

- Novo teste `input_lan_domain_and_access_label_shape_env_and_probe_lan_url` em `tests/provision_engine.rs`: `access_label=anime` + `EVENT_HUB_INPUT_LAN_DOMAIN=input.lan` (com `LAN_DOMAIN=env.lan` presente para provar que o input vence) gera `.env` com `SONARR_BASE=http://anime.input.lan:8081`, e o verify com `TcpHealthProber` contra listeners reais em `127.0.0.1` imprime/sonda `http://anime.input.lan:<http>/` e `http://anime.input.lan:<alt>/` enviando `Host: anime.input.lan` nas duas requisições; asserções negativas para `127.0.0.1` e `env.lan`. A via input+label não revelou precedência errada em `resolve_access_base` (código de produção inalterado).
- Medido: cinco suítes focadas **EXIT=0 — 138 passed, 0 failed** (provision_engine 77, provision_spec 24, docker_adapter 15, run_workspace 12, provision_e2e_sim 10). `git diff --check` limpo; commit único com paths explícitos (`tests/provision_engine.rs`, `.superpowers/sdd/engine-access-url/report.md`), sem push.
