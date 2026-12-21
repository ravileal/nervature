FROM rust:1-slim AS build

# Quantos jobs paralelos o cargo usa. Build com -j livre satura a maquina inteira
# (12 nucleos aqui) e trava o uso interativo; 3 mantem o build andando rapido o
# bastante sem monopolizar a CPU. Para mudar: docker build --build-arg CARGO_BUILD_JOBS=N
ARG CARGO_BUILD_JOBS=3
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
WORKDIR /app

COPY Cargo.toml Cargo.lock* ./
COPY src ./src
COPY tests ./tests
# a pagina do dashboard entra por include_str! (src/dashboard.rs) — precisa estar no contexto
COPY static ./static
# a skill embutida do MCP entra por include_str! (src/mcp_hub_skill.rs)
COPY skills ./skills

RUN cargo build --release

# O runtime PRECISA acompanhar o builder (rust:1-slim -> Debian trixie, glibc 2.41).
# O binario compilado aqui e linkado dinamicamente contra a glibc do builder e
# exige GLIBC_2.39, que nao existe no bookworm (glibc 2.36). Manter as duas
# imagens na mesma release do Debian evita o erro "version GLIBC_2.39 not found".
FROM debian:trixie-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl avahi-utils iproute2 nftables sqlite3 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /app/target/release/nervature /usr/local/bin/nervature
# Alias historico: permite `docker exec <hub> event-hub ...` dentro do container.
COPY --from=build /app/target/release/event-hub /usr/local/bin/event-hub
# Servidor MCP (stdio): agentes conectam via `docker exec -i <hub> nerv-mcp`.
COPY --from=build /app/target/release/nerv_mcp /usr/local/bin/nerv-mcp

RUN mkdir -p /data

ENV RUST_LOG=info
EXPOSE 8095

ENTRYPOINT ["nervature"]
CMD ["--port", "8095", "--db", "/data/nervature.db"]
