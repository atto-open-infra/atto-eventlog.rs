#!/bin/sh
# build.sh COMPILER RUNTIME OUTPUT: compile guests/account.atto to a native program.
# COMPILER is a checkout of atto-source.cranelift with `orescranelift` built,
# RUNTIME one of atto-source.llvm. The program is OUTPUT/native-cli.
set -eu
[ $# = 3 ] || { echo "usage: $0 COMPILER RUNTIME OUTPUT" >&2; exit 2; }
guest="$(cd "$(dirname "$0")/guests" && pwd -P)/account.atto"
mkdir -p "$3"
"$1/target/debug/orescranelift" emit-hosted-nominal-object-v1 "$guest" > "$3/account.o"
bash "$2/scripts/build-native-source-cli.sh" "$3/account.o" "$3"
