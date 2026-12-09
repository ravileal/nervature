# Submódulo `mdns/` — spec

## Intenção

Dar ao hub uma forma **opcional** de se anunciar na rede local (mDNS), hoje feita apenas no stack de mídia. O agente/hub precisa poder ser descoberto sem configurar IP manual, mas isso não pode virar dependência: falha de mDNS é aviso, nunca derruba o hub.

## Escopo

- Módulo `src/mdns.rs` com abstração de backend e três implementações:
  - `none` (default) — no-op, sem subprocess, sem dependência externa.
  - `avahi` (Linux) — publica via `avahi-publish` (subprocess), remove no shutdown.
  - `bonjour` (macOS) — publica via `dns-sd -R` (subprocess), remove no shutdown.
- Flags CLI: `--mdns-backend <none|avahi|bonjour>` (default `none`) e `--mdns-name <nome>` (default: nome do nó/mesh ou hostname). A porta anunciada é a do hub (`--port`).
- **Ciclo de vida:** anúncio no boot, retirada no shutdown (RAII/ Drop ou chamada explícita no caminho de shutdown existente). Se o binário do backend não existir ou falhar, `tracing::warn!` e segue — nunca `panic`, nunca aborta boot.
- Feature flags Cargo opcionais (`mdns-avahi`, `mdns-bonjour`), para o build padrão não exigir Ferramentas do sistema.

## Fora de escopo

Mudar o mDNS do `media-stack` (projeto separado), `/stream`, chat, pipelines, mesh, config declarativa, `src/main.rs` além do mínimo (flags + chamadas de boot/shutdown). Sem mudança de protocolo ou imagem dos hubs.

## Testes (TDD com RED medido)

1. Seleção de backend: `none` padrão; `avahi`/`bonjour` com feature correspondente;.backend desconhecido = erro de config.
2. Backend `none` não cria subprocess e `shutdown()` é no-op.
3. Backend `fake` (injeção) registra `announce(name,port)` e `withdraw()` — prova a ordem boot→shutdown e a retirada mesmo em erro.
4. Falha do backend (`spawn` inexistente) vira warning, não panic; hub continua.
5. Flags aceitas pelo binário (`--mdns-backend none`, `--mdns-name ...`) e `--help` as documenta.

## Critérios de aceite

- Suíte verde (baseline 551/0) com N testes novos; `cargo fmt --check` nos arquivos da frente.
- E2E local: binário com `--mdns-backend none` sobe, `/health` responde e shutdown limpo (sem warning inesperado).
- Review mútuo com `agent-novo` antes do merge; merge na `main`; `cargo clean` e remoção da worktree. **Sem push.**
- Nenhum hub em produção precisa ser recriado — default `none` mantém comportamento atual.
