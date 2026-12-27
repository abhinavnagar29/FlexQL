#!/bin/sh
# Compiles the engine to site/flexql.wasm. Needs Zig (or: pip install ziglang, then ZIG="python -m ziglang").
set -e
cd "$(dirname "$0")"
${ZIG:-zig} c++ -target wasm32-wasi -mcpu=generic+simd128+bulk_memory -std=c++17 -O2 -DNDEBUG -fno-exceptions -fno-rtti -fno-sanitize=all \
  -Ishim -I../../include bridge.cpp ../../src/client/flexql.cpp \
  -mexec-model=reactor -Wl,--strip-all -Wl,-z,stack-size=1048576 -o ../site/flexql.wasm
