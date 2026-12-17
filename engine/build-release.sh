#!/usr/bin/env bash
# Runs INSIDE a builder image (clickhouse/binary-builder or a builder with its compiler), with the work
# volume on /work and this directory on /patch. Start it from a copy (cp /patch/build-release.sh
# /tmp/b.sh && bash /tmp/b.sh): bash reads a script as it runs, and this file may be edited meanwhile.
# Builds one ClickHouse release with the Railway engine patch (make-patch.py), for one architecture.
#   TAG=v24.12.6.70-stable TARGET=x86_64|aarch64 [JOBS=11] [STOP_AFTER=object] [SRC=<checkout of the tag>]
# Not the official binary's profile: no ThinLTO, no PGO/BOLT, no debug symbols. The same parts as the
# official binary otherwise, the ones written in Rust included.
# Sources in /work/src-$TAG (fetched here if fetch-in-container.sh did not already).
# Output: /work/out/$TAG/$TARGET/clickhouse (stripped) and /work/out/$TAG/engine.patch.
set -euo pipefail
: "${TAG:?TAG=v<release>-<lts|stable>}"
TARGET="${TARGET:-$(uname -m)}"
JOBS="${JOBS:-11}"
VERSION="${TAG#v}"; VERSION="${VERSION%-*}"
SRC="${SRC:-/work/src-$TAG}"
BUILD="/work/build-$TAG-$TARGET"
OUT="/work/out/$TAG/$TARGET"
stamp() { echo "[$(date -u +%H:%M:%S)] $TAG $TARGET: $*"; }
git config --global --add safe.directory '*'
# An arm64 builder image has no x86 assemblers: isa-l needs nasm, libhdfs3 needs yasm.
if [ "$TARGET" = x86_64 ] && ! { command -v nasm && command -v yasm; } >/dev/null; then
  stamp "installing nasm and yasm"
  { apt-get update -qq && apt-get install -y -qq nasm yasm; } >/dev/null 2>&1
fi
if [ ! -d "$SRC/.git" ] || [ "$(git -C "$SRC" describe --tags --exact-match 2>/dev/null || true)" != "$TAG" ] || [ ! -f "$SRC.fetched" ]; then
  stamp "fetching sources"
  TAG="$TAG" bash /patch/fetch-in-container.sh
fi
cd "$SRC"
COMMIT=$(git rev-parse HEAD)
# contrib/update-submodules.sh deletes the CMake files of third-party code ("we don't want to depend
# on them"). A cross build is the exception: it first builds gRPC's code generator for the machine
# it runs on, with the CMake files of these three.
if [ "$TARGET" != "$(uname -m)" ]; then
  for module in c-ares re2 zlib-ng; do git -C "contrib/$module" checkout -q -- . 2>/dev/null || true; done
  # Some releases check gRPC and LLVM out sparsely, yet the native builds of their code generators
  # read what the sparse checkout leaves out: a .proto under gRPC's test/ (24.12, 25.8), LLVM's
  # utils/ (25.8).
  for module in grpc llvm-project; do
    if [ "$(git -C "contrib/$module" config core.sparseCheckout 2>/dev/null)" = true ]; then
      git -C "contrib/$module" sparse-checkout disable
    fi
  done
fi
# A release from before the native generator build runs the gRPC plugin it has just compiled for the
# target. On an arm64 machine that runs x86 programs by translation (OrbStack, Docker Desktop), the
# plugin then only lacks the x86 C library.
if [ "$TARGET" = x86_64 ] && [ "$(uname -m)" = aarch64 ] && [ ! -e /lib64/ld-linux-x86-64.so.2 ] \
    && grep -q 'TARGET_FILE:grpc_cpp_plugin' contrib/grpc-cmake/CMakeLists.txt \
    && ! grep -q GRPC_CPP_PLUGIN_BUILD_DIR contrib/grpc-cmake/CMakeLists.txt; then
  stamp "installing the x86 C library"
  dpkg --add-architecture amd64
  sed -i 's/^Types: deb$/Types: deb\nArchitectures: arm64/' /etc/apt/sources.list.d/ubuntu.sources
  printf 'Types: deb\nURIs: http://archive.ubuntu.com/ubuntu\nSuites: noble noble-updates noble-security\nComponents: main\nArchitectures: amd64\nSigned-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg\n' \
    >/etc/apt/sources.list.d/amd64.sources
  { apt-get update -qq && apt-get install -y -qq libc6:amd64; } >/tmp/amd64-libc.log 2>&1 || { tail -5 /tmp/amd64-libc.log; exit 1; }
fi
# The parts of the server written in Rust (the DeltaLake reader, PRQL, WebAssembly functions; BLAKE3 on
# 23.3) need the toolchain the release's own CI image installs. One home per toolchain, on the volume.
# (24.12 names two, in an old and a new copy of the image's Dockerfile: the later one.)
RUST_TOOLCHAIN=$(grep -rhoE 'rustup toolchain install [^ ]+' --include=Dockerfile ci/docker docker 2>/dev/null | awk '{print $4}' | sort -u | tail -1 || true)
if [ -z "$RUST_TOOLCHAIN" ]; then echo "cannot tell the Rust toolchain of $TAG"; exit 1; fi
if ! rustup toolchain list 2>/dev/null | grep -q "^$RUST_TOOLCHAIN-"; then
  export RUSTUP_HOME="/work/rust/$RUST_TOOLCHAIN/rustup" CARGO_HOME="/work/rust/$RUST_TOOLCHAIN/cargo"
  export PATH="$CARGO_HOME/bin:$PATH"
  if ! rustup toolchain list 2>/dev/null | grep -q "^$RUST_TOOLCHAIN-"; then
    stamp "installing Rust $RUST_TOOLCHAIN"
    curl -fsSL -o /tmp/rustup-init "https://static.rust-lang.org/rustup/dist/$(uname -m)-unknown-linux-gnu/rustup-init"
    chmod +x /tmp/rustup-init
    { /tmp/rustup-init -y --no-modify-path --default-toolchain none \
      && rustup toolchain install "$RUST_TOOLCHAIN" --profile minimal --component rust-src \
           --target x86_64-unknown-linux-gnu --target aarch64-unknown-linux-gnu \
      && rustup default "$RUST_TOOLCHAIN"; } >/tmp/rust-install.log 2>&1 || { tail -8 /tmp/rust-install.log; exit 1; }
  fi
fi
# rustc and cargo of that toolchain themselves first on PATH, not rustup's stand-ins for them: the
# CMake code of an old release cannot read what a current rustup prints about its toolchains.
PATH="$(dirname "$(rustup which rustc --toolchain "$RUST_TOOLCHAIN")"):$PATH"
# cargo links the build scripts of its crates for this machine with "cc".
command -v cc >/dev/null || ln -s "$(command -v "$CC")" /usr/local/bin/cc
# The edits, from the pristine files every time.
PATCHED="src/Interpreters/InterpreterCreateQuery.cpp src/Interpreters/InterpreterDropQuery.cpp"
git checkout -q -- $PATCHED cmake/autogenerated_versions.txt CMakeLists.txt
python3 -I /patch/make-patch.py "$PWD"
mkdir -p "/work/out/$TAG" && git diff -- $PATCHED >"/work/out/$TAG/engine.patch"
# A shallow checkout of the tag carries the version of the last bump commit (x.y.z.1). The release's own:
sed -i -e "s/^SET(VERSION_GITHASH .*/SET(VERSION_GITHASH $COMMIT)/" \
  -e "s/^SET(VERSION_DESCRIBE .*/SET(VERSION_DESCRIBE $TAG)/" \
  -e "s/^SET(VERSION_STRING .*/SET(VERSION_STRING $VERSION)/" cmake/autogenerated_versions.txt
grep -q "VERSION_STRING $VERSION)" cmake/autogenerated_versions.txt
# Up to 25.8 there is no switch for "no debug symbols", and with them the tree is several times larger.
if ! grep -q DISABLE_ALL_DEBUG_SYMBOLS CMakeLists.txt; then
  sed -i 's/set (DEBUG_INFO_FLAGS "-g[^"]*")/set (DEBUG_INFO_FLAGS "-g0")/' CMakeLists.txt
  grep -q 'DEBUG_INFO_FLAGS "-g0"' CMakeLists.txt
fi
# A cross build configures a second, native tree for the code generators, and that one stops
# when it finds no compiler cache at all; so the builder images carry one.
CACHE=disabled
if command -v sccache >/dev/null; then CACHE=sccache; export SCCACHE_DIR=/work/sccache
elif command -v ccache >/dev/null; then CACHE=ccache; export CCACHE_DIR=/work/ccache; fi
stamp "cmake ($CC, cache $CACHE, $(rustc --version | cut -d" " -f1-2))"
# -U: a tree configured before keeps the Rust toolchain it found then.
cmake -S . -B "$BUILD" -G Ninja -U 'Rust_*' \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo -DDISABLE_ALL_DEBUG_SYMBOLS=1 -DENABLE_THINLTO=0 \
  -DENABLE_TESTS=0 -DENABLE_LEXER_TEST=0 -DENABLE_UTILS=0 -DENABLE_EXAMPLES=0 -DENABLE_RUST=1 \
  -DCOMPILER_CACHE="$CACHE" -DCMAKE_C_COMPILER="$CC" -DCMAKE_CXX_COMPILER="$CXX" \
  -DCMAKE_TOOLCHAIN_FILE="$PWD/cmake/linux/toolchain-$TARGET.cmake" \
  -DPARALLEL_COMPILE_JOBS="$JOBS" -DPARALLEL_LINK_JOBS=1 \
  -DWERROR=OFF -DCMAKE_COMPILE_WARNING_AS_ERROR=OFF >"$BUILD.cmake.log" 2>&1 || { grep -n -A8 "CMake Error" "$BUILD.cmake.log" | head -40; tail -8 "$BUILD.cmake.log"; exit 1; }
# The patched files first: a mistake in one shows in minutes, not after the rest of the tree.
OBJECTS=$(ninja -C "$BUILD" -t targets all 2>/dev/null | grep -o '^[^ ]*Interpreters/Interpreter\(Create\|Drop\)Query.cpp.o' | sort -u | tr '\n' ' ' || true)
if [ -n "$OBJECTS" ]; then
  stamp "the patched files alone"
  ninja -C "$BUILD" $OBJECTS >"$BUILD.object.log" 2>&1 || { grep -n "error:" -A6 "$BUILD.object.log" | head -60; tail -5 "$BUILD.object.log"; exit 1; }
fi
# STOP_AFTER=object: a preflight. The tree stays and the full build goes on from it.
if [ "${STOP_AFTER:-}" = object ]; then stamp "preflight passed"; exit 0; fi
stamp "ninja clickhouse (-j$JOBS)"
ninja -C "$BUILD" clickhouse >"$BUILD.ninja.log" 2>&1 || { grep -n "FAILED\|error:" "$BUILD.ninja.log" | head -30; tail -15 "$BUILD.ninja.log"; exit 1; }
mkdir -p "$OUT"
STRIP=$(command -v llvm-strip || ls /usr/bin/llvm-strip-* | head -1)
"$STRIP" -o "$OUT/clickhouse" "$BUILD/programs/clickhouse"
stamp "done"; ls -la "$OUT/clickhouse"
# The build tree is not reused by another release or architecture.
rm -rf "$BUILD"
df -h /work | tail -1
