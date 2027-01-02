#!/bin/sh
# programs.sh LLVM OUTPUT: build the Atto programs that tests/programs.rs runs.
# LLVM is a checkout of atto-source.llvm with `atto-llvm` built, or ATTO_LLVM names the
# compiler. With ATTO_ACTOR_OUTPUT=.o it is orescranelift. They are
# OUTPUT/transfers, OUTPUT/many and OUTPUT/waits.
set -eu
[ $# = 2 ] || { echo "usage: $0 LLVM OUTPUT" >&2; exit 2; }
here="$(cd "$(dirname "$0")" && pwd -P)"
llvm="$(cd "$1" && pwd -P)"
mkdir -p "$2/programs"
out="$(cd "$2" && pwd -P)"
cargo build --locked --manifest-path "$here/Cargo.toml" --lib
for name in transfers many waits; do
  at="$out/programs/$name"
  source="$llvm/tests/fixtures/event-sourced-program-v1/$name.atto"
  if [ "${ATTO_ACTOR_OUTPUT:-}" = .o ]; then
    "$ATTO_LLVM" emit-hosted-nominal-object-v1 "$source" > "$at.o"
  else
    "${ATTO_LLVM:-$llvm/nominal-compiler/target/debug/atto-llvm}" --emit-nominal-llvm-v1 "$source" -o "$at.ll"
    clang -c -O1 -Wno-override-module "$at.ll" -o "$at.o"
  fi
  ATTO_RUNTIME_OBJECTS="$out/programs/runtime" ATTO_EVENTLOG="$here" \
    ATTO_EVENTLOG_LIBRARY="${CARGO_TARGET_DIR:-$here/target}/debug" \
    bash "$llvm/scripts/build-native-source-cli.sh" "$at.o" "$at.out"
  cp "$at.out/native-cli" "$out/$name"
done
