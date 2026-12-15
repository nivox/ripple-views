#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_DIR="${SCRIPT_DIR}/lib"
OUT_SO="${OUT_DIR}/mongo.so"

if [[ -f "${OUT_SO}" && "${1:-}" != "--force" ]]; then
  echo "lua-mongo already built at ${OUT_SO} (pass --force to rebuild)"
  exit 0
fi

mkdir -p "${OUT_DIR}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

echo "Cloning neoxic/lua-mongo..."
git clone --depth 1 https://github.com/neoxic/lua-mongo.git "${TMP_DIR}/lua-mongo"

LUA_CFLAGS="$(pkg-config --cflags luajit 2>/dev/null || pkg-config --cflags lua-5.1 2>/dev/null || true)"
MONGOC_CFLAGS="$(pkg-config --cflags libmongoc-1.0)"
MONGOC_LIBS="$(pkg-config --libs libmongoc-1.0)"

SHARED_FLAG="-shared"
if [[ "$(uname -s)" == "Darwin" ]]; then
  SHARED_FLAG="-bundle -undefined dynamic_lookup"
fi

echo "Building lua-mongo -> ${OUT_SO}..."
# shellcheck disable=SC2086
cc -O2 -fPIC ${SHARED_FLAG} \
  -I"${TMP_DIR}/lua-mongo/src" \
  ${LUA_CFLAGS} \
  ${MONGOC_CFLAGS} \
  "${TMP_DIR}"/lua-mongo/src/*.c \
  ${MONGOC_LIBS} \
  -o "${OUT_SO}"

echo "Installed lua-mongo to ${OUT_SO}"
