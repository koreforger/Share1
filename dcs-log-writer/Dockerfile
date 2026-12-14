FROM rust:1.91-bookworm AS build
RUN apt-get update && apt-get install -y cmake build-essential perl pkg-config && rm -rf /var/lib/apt/lists/*
WORKDIR /app
ARG CARGO_FEATURES=""
COPY Cargo.toml Cargo.lock* ./
COPY vendor ./vendor
RUN mkdir src && printf 'fn main() {}\n' > src/main.rs && cargo build --release --locked --features "$CARGO_FEATURES"
COPY src ./src
COPY web ./web
COPY config/default-mappings.json ./config/default-mappings.json
RUN touch src/main.rs && cargo build --release --locked --features "$CARGO_FEATURES"
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /app/target/release/dcs-log-writer /usr/local/bin/dcs-log-writer
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 CMD ["dcs-log-writer", "healthcheck"]
ENTRYPOINT ["dcs-log-writer"]
CMD ["serve"]
