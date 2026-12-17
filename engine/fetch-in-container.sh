#!/usr/bin/env bash
# Runs in any image with git. Fetches one release and its submodules into /work/src-$TAG, so the
# download of a release does not wait for the compile of another.
set -euo pipefail
: "${TAG:?}"
git config --global --add safe.directory '*'
mkdir -p "/work/src-$TAG" && cd "/work/src-$TAG"
[ -d .git ] || { git init -q . && git remote add origin https://github.com/ClickHouse/ClickHouse.git; }
git fetch -q --depth 1 origin "refs/tags/$TAG:refs/tags/$TAG" && git checkout -q -f "$TAG"
for attempt in 1 2 3 4; do
  echo "[$(date -u +%H:%M:%S)] $TAG: submodules (attempt $attempt)"
  if [ -x contrib/update-submodules.sh ]; then
    ./contrib/update-submodules.sh --max-procs 12 >"/work/src-$TAG.submodules.log" 2>&1 && break
  else
    { git submodule sync -q && git submodule update --init --depth 1 --jobs 12; } >"/work/src-$TAG.submodules.log" 2>&1 && break
  fi
  [ "$attempt" = 4 ] && { grep -i "fatal\|failed" "/work/src-$TAG.submodules.log" | tail -10; exit 1; }
done
touch "/work/src-$TAG.fetched"
echo "[$(date -u +%H:%M:%S)] $TAG: fetched"; du -sh "/work/src-$TAG"
