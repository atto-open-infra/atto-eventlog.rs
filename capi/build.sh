#!/bin/sh
# build.sh LLVM OUTPUT: build the programs that tests/actors.rs and transactions.rs run.
# LLVM is a checkout of atto-source.llvm with `atto-llvm` built, or ATTO_LLVM names the
# compiler. For orescranelift, which writes an object, also set ATTO_ACTOR_OUTPUT=.o.
# They are OUTPUT/host and OUTPUT/transactions. SANITIZE can be a list for -fsanitize.
set -eu
[ $# = 2 ] || { echo "usage: $0 LLVM OUTPUT" >&2; exit 2; }
here="$(cd "$(dirname "$0")" && pwd -P)"
llvm="$(cd "$1" && pwd -P)"
mkdir -p "$2/actor"
out="$(cd "$2" && pwd -P)"
actor="$out/actor/account${ATTO_ACTOR_OUTPUT:-.ll}"
rm -f "$actor"
cargo build --locked --manifest-path "$here/Cargo.toml" --lib
lib="${CARGO_TARGET_DIR:-$here/target}/debug"
"${ATTO_LLVM:-$llvm/nominal-compiler/target/debug/atto-llvm}" --event-sourced-actor-v1 \
  "$llvm/tests/fixtures/event-sourced-actor-v1/publishing_account.atto" -o "$actor"
runtime="$llvm/src/main/cpp/oreslang/runtime"
flags="-O1 -g -pthread ${SANITIZE:+-fsanitize=$SANITIZE}"
set -- "-I$runtime" "-I$llvm/src/main/cpp"
for name in NativeOresVM NativeActorScheduler NativeActorFuture; do
  clang $flags "$@" -std=c11 -c "$runtime/$name.c" -o "$out/$name.o"
done
clang++ $flags "$@" -std=c++17 -Wall -Wextra -Werror -pedantic "-I$here/include" \
  "-DATTO_TEST_STORAGE=\"$here/tests/storage.hpp\"" \
  -c "$llvm/tests/event_sourced_service_v1_host.cpp" -o "$out/host.o"
clang++ $flags "$@" -std=c++17 -Wall -Wextra -Werror -pedantic "-I$here/include" \
  -c "$here/tests/transactions.cpp" -o "$out/transactions.o"
for program in host transactions; do
  clang++ $flags -Wno-override-module "$actor" "$out"/Native*.o "$out/$program.o" \
    "-L$lib" -latto_eventlog_c "-Wl,-rpath,$lib" -lsqlite3 -o "$out/$program"
done
