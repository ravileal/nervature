FROM rust:1-slim AS build
WORKDIR /app

COPY Cargo.toml Cargo.lock* ./
COPY src ./src
COPY tests ./tests

RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=build /app/target/release/webhook-bus /usr/local/bin/webhook-bus

ENV RUST_LOG=info
EXPOSE 8095

ENTRYPOINT ["webhook-bus"]
CMD ["--porta", "8095", "--db", "/data/bus.db"]
