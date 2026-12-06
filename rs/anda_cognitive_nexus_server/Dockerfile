# base image
FROM rust:slim-bookworm AS builder

RUN apt-get update \
    && apt-get install -y gcc g++ libc6-dev pkg-config libssl-dev wget

WORKDIR /build
COPY rs ./rs
COPY Cargo.toml ./
COPY rs/anda_cognitive_nexus_server/Cargo.lock ./Cargo.lock
RUN cargo build --locked --profile release-speed -p anda_cognitive_nexus_server

FROM debian:bookworm-slim AS runtime

# install dependency tools
RUN apt-get update \
    && apt-get install -y net-tools iptables iproute2 ca-certificates tzdata openssl \
    && update-ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# working directory
WORKDIR /app

# your custom setup goes here
COPY --from=builder /build/target/release-speed/anda-cognitive-nexus-server ./anda-cognitive-nexus-server

ENV ADDR="0.0.0.0:8080"

EXPOSE 8080
# entry point
ENTRYPOINT [ "/app/anda-cognitive-nexus-server" ]
