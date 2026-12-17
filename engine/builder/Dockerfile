# A builder with the compiler a ClickHouse release was made with, for releases whose own
# clickhouse/binary-builder tag cannot be found (Docker Hub lists only the newest tags to anonymous
# readers). ClickHouse brings its own sysroot and C++ library, so the compiler and the build tools
# are all it needs from the image.
#   docker build --build-arg LLVM_VERSION=19 -t ch-engine-builder:19 engine/builder
FROM ubuntu:24.04
ARG LLVM_VERSION
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
      ca-certificates curl gnupg git python3 cmake ninja-build nasm yasm gawk perl bison flex file ccache \
 && if ! apt-cache policy "clang-${LLVM_VERSION}" | grep -q 'Candidate: [0-9]'; then \
      curl -fsSL https://apt.llvm.org/llvm-snapshot.gpg.key | gpg --dearmor -o /usr/share/keyrings/llvm.gpg \
   && echo "deb [signed-by=/usr/share/keyrings/llvm.gpg] http://apt.llvm.org/noble/ llvm-toolchain-noble-${LLVM_VERSION} main" >/etc/apt/sources.list.d/llvm.list \
   && apt-get update -qq; \
    fi \
 && apt-get install -y -qq --no-install-recommends "clang-${LLVM_VERSION}" "lld-${LLVM_VERSION}" "llvm-${LLVM_VERSION}" \
 && rm -rf /var/lib/apt/lists/*
ENV CC=clang-${LLVM_VERSION} CXX=clang++-${LLVM_VERSION}
