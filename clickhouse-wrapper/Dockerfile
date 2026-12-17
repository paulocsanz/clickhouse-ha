ARG CLICKHOUSE_VERSION=26.8
# The server binary. `official` keeps the one of the upstream image. `railway` replaces it with
# Railway's build of the same release, taken from CLICKHOUSE_ENGINE_IMAGE (an image that holds it at
# /clickhouse): in a replicated database it creates a table written with a plain MergeTree-family
# engine as the Replicated engine of the same name, where the official server refuses the table.
ARG CLICKHOUSE_ENGINE=official
ARG CLICKHOUSE_ENGINE_IMAGE=scratch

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
# The server: the upstream image as it is, or with Railway's build of its binary
# ============================================================
FROM ${CLICKHOUSE_ENGINE_IMAGE} AS engine-binary

FROM clickhouse/clickhouse-server:${CLICKHOUSE_VERSION} AS engine-official

FROM engine-official AS engine-railway
USER root
COPY clickhouse-wrapper/engine-features.sh /tmp/engine-features.sh
RUN clickhouse-local --query "SELECT version()" >/tmp/upstream-version \
    && sh /tmp/engine-features.sh | LC_ALL=C sort -u >/tmp/upstream-features
COPY --from=engine-binary --chmod=755 /clickhouse /usr/bin/clickhouse
# The build must be of the release the upstream image carries: its configuration, its entrypoint
# and the wrapper's reading of the version all assume that release. And it must offer everything
# the upstream binary offers: a server whose tables use an engine the new binary lacks does not start.
RUN test "$(clickhouse-local --query 'SELECT version()')" = "$(cat /tmp/upstream-version)" \
    && sh /tmp/engine-features.sh | LC_ALL=C sort -u >/tmp/railway-features \
    && LC_ALL=C comm -23 /tmp/upstream-features /tmp/railway-features >/tmp/missing-features \
    && if [ -s /tmp/missing-features ]; then echo "Railway's build lacks:"; cat /tmp/missing-features; exit 1; fi \
    && rm /tmp/upstream-version /tmp/upstream-features /tmp/railway-features /tmp/missing-features /tmp/engine-features.sh \
    && mkdir -p /usr/share/clickhouse-wrapper && echo railway >/usr/share/clickhouse-wrapper/engine

# ============================================================
# Final stage: the ClickHouse server with the wrapper in front
# ============================================================
FROM engine-${CLICKHOUSE_ENGINE}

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

# The wrapper is tested from 23.3 on. Fail the build on an older server rather
# than publish a tag whose cluster was never seen healthy.
RUN clickhouse-local --query "SELECT throwIf(toUInt32(splitByChar('.', version())[1]) * 100 + toUInt32(splitByChar('.', version())[2]) < 2303, 'this image needs ClickHouse 23.3 or later')" >/dev/null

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
