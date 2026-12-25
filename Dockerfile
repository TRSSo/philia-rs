# syntax=docker/dockerfile:1

FROM rust:bookworm AS builder
WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates

RUN cargo build --release --locked --bin philia-rs

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates tzdata \
  && rm -rf /var/lib/apt/lists/*

ENV TZ=Asia/Shanghai
WORKDIR /data

COPY --from=builder /src/target/release/philia-rs /usr/local/bin/philia-rs

VOLUME ["/data"]
EXPOSE 2530 2538

ENTRYPOINT ["/usr/local/bin/philia-rs"]
CMD ["tui", "--root", "/data"]
