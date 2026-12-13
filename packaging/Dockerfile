# Multi-stage build for esuyo-tsdb. Build from the repository root
# (the build context is the repo root, not this directory):
#
#   docker build -f packaging/Dockerfile -t esuyo-tsdb .
#   docker run -d --name esuyo -v esuyo-data:/data \
#     -e ESUYO_PASSWORD='a-real-secret' -p 127.0.0.1:5432:5432 esuyo-tsdb
#
# The default auth mode is SCRAM, so ESUYO_PASSWORD (or a mounted
# --password-file) is required; --auth trust is refused on the
# non-loopback listen address used here. There is deliberately no
# HEALTHCHECK: the image carries no PostgreSQL client to probe with.
#
# Raft mode note: the Raft sibling meta file lives next to the data
# root (<parent>/<name>.raft_meta.json), so in Raft mode pass a
# nested data dir such as --data-dir /data/db (the dir above it is
# writable by the esuyo user) rather than /data itself.

FROM rust:1-bookworm AS builder

# ring (via pgwire) needs a C compiler at build time.
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc perl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked \
        --bin esuyo-server --bin esuyo-gateway \
    && mkdir -p /out \
    && cp target/release/esuyo-server target/release/esuyo-gateway /out/

FROM debian:bookworm-slim

RUN groupadd --system --gid 10001 esuyo \
    && useradd --system --uid 10001 --gid esuyo \
        --home-dir /data --shell /usr/sbin/nologin esuyo \
    && install -d -o esuyo -g esuyo /data

COPY --from=builder /out/esuyo-server /out/esuyo-gateway /usr/local/bin/

USER esuyo
VOLUME ["/data"]
EXPOSE 5432

ENTRYPOINT ["/usr/local/bin/esuyo-server"]
CMD ["--data-dir", "/data", "--listen", "0.0.0.0:5432"]
