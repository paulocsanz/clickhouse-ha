ARG CLICKHOUSE_VERSION=26.8

# ============================================================
# Rust builder stage (statically linked with musl)
# ============================================================
FROM rust:1.90-alpine AS rust-builder

RUN apk add --no-cache musl-dev

WORKDIR /build

COPY Cargo.toml Cargo.lock ./
COPY common ./common
COPY clickhouse-wrapper ./clickhouse-wrapper

RUN cargo build --release -p clickhouse-wrapper

FROM scratch AS rust-binaries
COPY --from=rust-builder /build/target/release/clickhouse-wrapper /clickhouse-wrapper

# ============================================================
# Final stage: the official ClickHouse server with the wrapper in front
# ============================================================
FROM clickhouse/clickhouse-server:${CLICKHOUSE_VERSION}

USER root

# The wrapper issues the TLS certificate with openssl and the HEALTHCHECK
# below uses wget. Both ship in the upstream image; fail the build the day
# one of them stops doing so rather than at a customer's first boot.
RUN openssl version && wget --version >/dev/null

# The edge mode (CLICKHOUSE_MODE=edge) runs HAProxy from this same image, so
# the replicas, the Keeper nodes and the edge of one cluster share one tag.
RUN apt-get update \
    && apt-get install -y --no-install-recommends haproxy \
    && rm -rf /var/lib/apt/lists/* \
    && haproxy -v

COPY --from=rust-binaries --chmod=755 /clickhouse-wrapper /usr/local/bin/clickhouse-wrapper

# A standalone server becomes a replica through the `convert_to_replicated`
# flag, which came with 24.2. Fail the build on an older server rather than
# publish a tag whose cluster never becomes healthy.
RUN clickhouse-local --query "SELECT throwIf(toUInt32(splitByChar('.', version())[1]) * 100 + toUInt32(splitByChar('.', version())[2]) < 2402, 'this image needs ClickHouse 24.2 or later')" >/dev/null

# Runs as root, as upstream does: its entrypoint chowns the (runtime-mounted)
# volume and drops to the `clickhouse` user before starting the server. The
# wrapper needs root only for that hand-off and to write the server's
# certificate and configuration drop-in.

VOLUME ["/var/lib/clickhouse"]

# 8123 = HTTP, 9000 = native protocol
# 8443 = HTTPS, 9440 = native protocol over TLS
# 8080 = wrapper health server (/health, /role)
# 9009 = replica-to-replica fetches, 9181 and 9234 = Keeper client and Raft
# 8404 = HAProxy stats (edge mode)
EXPOSE 8123 9000 8443 9440 8080 9009 9181 9234 8404

HEALTHCHECK --interval=5s --timeout=3s --start-period=60s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8080/health || wget -qO- http://127.0.0.1:8404/stats || exit 1

# With no arguments, or with server flags (`--...`), the wrapper starts the
# server through the upstream entrypoint. Anything else (`clickhouse-client`,
# `bash`) is handed to the upstream entrypoint unchanged.
ENTRYPOINT ["clickhouse-wrapper"]
