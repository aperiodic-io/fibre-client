#!/usr/bin/env bash
# Builds the SDKs' codec from this crate (results/sdk-codec.md): codec.wasm beside the
# TypeScript SDK, and the shared library for the platform beside the Python SDK's precog.py.
# Neither is committed: CI builds them before the SDKs' tests, `npm pack` runs this
# (`prepack`), and a Python wheel carries the library (clients/python/setup.py builds it).
#   clients/codec/build.sh (codec/build.sh in aperiodic-io/precog-client, its mirror)
set -euo pipefail
# the SDKs' folder: clients/ in precog, the root of precog-client; typescript/ and python/ beside
cd "$(dirname "$0")/.."
root=$(git rev-parse --show-toplevel 2> /dev/null || pwd)
export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=true CARGO_PROFILE_RELEASE_LTO=true \
  CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_PANIC=abort CARGO_PROFILE_RELEASE_OPT_LEVEL=3
export RUSTFLAGS="--remap-path-prefix=$root=/precog --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo"
target=$root/target/sdk-codec
rustup target add wasm32-unknown-unknown > /dev/null 2>&1 || true
cargo rustc -q --release --manifest-path codec/Cargo.toml --crate-type cdylib --target wasm32-unknown-unknown --target-dir "$target"
cp "$target/wasm32-unknown-unknown/release/precog_codec.wasm" typescript/codec.wasm
cargo rustc -q --release --manifest-path codec/Cargo.toml --crate-type cdylib --target-dir "$target"
case "$(uname -s)" in
  Darwin) lib=libprecog_codec.dylib ;;
  *) lib=libprecog_codec.so ;;
esac
cp "$target/release/$lib" python/
