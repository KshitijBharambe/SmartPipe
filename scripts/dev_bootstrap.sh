#!/usr/bin/env bash
# Dev-machine bootstrap: prepares the local venv after `uv sync`.
#
# Currently fixes a known LightGBM-on-macOS-arm64 wheel issue where the
# bundled `lib_lightgbm.dylib` declares an @rpath of `/opt/homebrew/opt/libomp`
# but Homebrew is not always available. We patch the rpath to also search
# the dylib's own directory and drop a libomp.dylib next to it, sourced from
# the scikit-learn wheel which already ships an arm64 libomp on this venv.
#
# Idempotent — re-running is a no-op once the patch is in place.

set -euo pipefail

if [[ "$OSTYPE" != "darwin"* ]]; then
    exit 0
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VENV="${ROOT_DIR}/.venv"
SITE_PACKAGES="${VENV}/lib/python3.13/site-packages"
LGBM_LIB_DIR="${SITE_PACKAGES}/lightgbm/lib"
LGBM_DYLIB="${LGBM_LIB_DIR}/lib_lightgbm.dylib"
SKLEARN_OMP="${SITE_PACKAGES}/sklearn/.dylibs/libomp.dylib"
TARGET_OMP="${LGBM_LIB_DIR}/libomp.dylib"

if [[ ! -f "${LGBM_DYLIB}" ]]; then
    echo "lightgbm wheel not present in ${VENV}; run 'uv sync' first." >&2
    exit 1
fi

ARCH="$(uname -m)"
if [[ "${ARCH}" != "arm64" ]]; then
    exit 0
fi

if otool -l "${LGBM_DYLIB}" | grep -q "@loader_path"; then
    echo "lightgbm rpath already patched."
else
    install_name_tool -add_rpath "@loader_path" "${LGBM_DYLIB}"
    echo "added @loader_path rpath to lightgbm dylib."
fi

if [[ ! -f "${TARGET_OMP}" ]]; then
    if [[ ! -f "${SKLEARN_OMP}" ]]; then
        echo "scikit-learn libomp not found at ${SKLEARN_OMP}; install scikit-learn first." >&2
        exit 1
    fi
    cp "${SKLEARN_OMP}" "${TARGET_OMP}"
    echo "copied libomp.dylib next to lightgbm dylib."
else
    echo "libomp.dylib already present alongside lightgbm dylib."
fi

echo "dev bootstrap complete."
