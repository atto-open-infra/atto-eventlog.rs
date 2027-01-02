#!/usr/bin/env bash
# Builds the bank, runs it on five nodes on this computer, kills two of them, loses all five,
# and restores a backup. It checks every balance and fails if one is wrong.
#
#   ./run.sh LLVM DIRECTORY
#
# LLVM is a checkout of atto-source.llvm with `atto-llvm` built, or ATTO_LLVM names the
# compiler. DIRECTORY must be new or empty. Needs cargo, protoc, clang, SQLite and openssl.
# The nodes use ten ports from BANK_PORT on, by default 7101.
set -euo pipefail
[[ $# -eq 2 ]] || { echo "usage: $0 LLVM DIRECTORY" >&2; exit 2; }
here="$(cd "$(dirname "$0")" && pwd -P)" root="$(cd "$(dirname "$0")/../.." && pwd -P)"
llvm="$(cd "$1" && pwd -P)"
mkdir -p "$2"
dir="$(cd "$2" && pwd -P)"
[[ -z "$(ls -A "$dir")" ]] || { echo "$dir is not empty" >&2; exit 2; }
port=${BANK_PORT:-7101}

step() { printf '\n== %s\n' "$*"; }

step "Build the nodes, the accounts and the program that runs them"
cargo build --locked --manifest-path "$root/net/Cargo.toml" --bin atto-eventlog-net
cargo build --locked --manifest-path "$root/capi/Cargo.toml" --lib
node="${CARGO_TARGET_DIR:-$root/net/target}/debug/atto-eventlog-net"
library="${CARGO_TARGET_DIR:-$root/capi/target}/debug"
mkdir "$dir/build"
"${ATTO_LLVM:-$llvm/nominal-compiler/target/debug/atto-llvm}" --event-sourced-actor-v1 \
  "$here/bank.atto" -o "$dir/build/account.ll"
clang++ -std=c++17 -O1 -Wall -Wextra -Werror -Wno-override-module \
  -I"$llvm/src/main/cpp/oreslang/runtime" -I"$root/capi/include" \
  "$here/bank.cpp" -x ir "$dir/build/account.ll" \
  -L"$library" -latto_eventlog_c "-Wl,-rpath,$library" -lsqlite3 -o "$dir/build/bank"

step "Make an authority and a certificate for each node and for the bank"
mkdir "$dir/authority"
cd "$dir/authority"
key() { openssl ecparam -name prime256v1 -genkey -noout -out "$1.pem"; }
key ca
cat >ca.conf <<'CONF'
[req]
distinguished_name = name
x509_extensions = authority
prompt = no
[name]
CN = bank example
[authority]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign
CONF
openssl req -new -x509 -sha256 -key ca.pem -days 30 -config ca.conf -out ca.crt
openssl x509 -in ca.crt -outform DER -out ca.der
# NAME DIRECTORY: a certificate with this name, its key and the authority
certificate() {
  mkdir -p "$2"
  key "$1"
  openssl req -new -key "$1.pem" -subj "/CN=$1" -out "$1.csr"
  printf 'subjectAltName = DNS:%s\n' "$1" >"$1.ext"
  openssl x509 -req -sha256 -in "$1.csr" -CA ca.crt -CAkey ca.pem -CAcreateserial -days 30 \
    -extfile "$1.ext" -outform DER -out "$2/cert.der" 2>/dev/null
  openssl pkcs8 -topk8 -nocrypt -in "$1.pem" -outform DER -out "$2/key.der"
  cp ca.der "$2/ca.der"
}
certificate bank "$dir/bank"
for id in 1 2 3 4 5; do certificate "node-$id" "$dir/node-$id"; done

step "Describe the group"
# The first five ports are for the nodes among themselves, the others for clients.
echo "tenant bank" >"$dir/bank/journal.conf"
for id in 1 2 3 4 5; do
  echo "member $id 127.0.0.1:$((port + 4 + id))" >>"$dir/bank/journal.conf"
  {
    echo "node $id"
    echo "group accounts"
    echo "peers 127.0.0.1:$((port - 1 + id))"
    echo "clients 127.0.0.1:$((port + 4 + id))"
    echo "tenant bank bank.der"
    for peer in 1 2 3 4 5; do
      [[ $peer == "$id" ]] || echo "peer $peer 127.0.0.1:$((port - 1 + peer)) node-$peer.der"
    done
  } >"$dir/node-$id/node.conf"
  cp "$dir/bank/cert.der" "$dir/node-$id/bank.der"
  for peer in 1 2 3 4 5; do
    [[ $peer == "$id" ]] || cp "$dir/node-$peer/cert.der" "$dir/node-$id/node-$peer.der"
  done
done
cat "$dir/node-1/node.conf"

pids=(0 0 0 0 0 0)
start() {
  "$node" "$dir/node-$1" >>"$dir/node-$1.log" 2>&1 &
  pids[$1]=$!
}
# As if the power was cut.
stop() {
  kill -9 "${pids[$1]}"
  wait "${pids[$1]}" 2>/dev/null || true
  pids[$1]=0
}
finish() {
  code=$?
  for id in 1 2 3 4 5; do [[ ${pids[$id]} == 0 ]] || stop $id; done
  [[ $code == 0 ]] || tail -n 5 "$dir"/node-?.log | cut -c 1-200
}
trap finish EXIT

bank() { "$dir/build/bank" "$dir/bank" "$@"; }
# EXPECTED COMMAND...: show what the bank says, and check it
check() {
  local expected=$1 said
  shift
  printf '$ bank %s\n' "$*"
  said="$(bank "$@" || true)"
  echo "$said"
  [[ "$said" == "$expected" ]] || { echo "expected: $expected" >&2; exit 1; }
}

step "Start five nodes, and open two accounts"
for id in 1 2 3 4 5; do start $id; done
check "done" open ada
check "done" open bob
check "done" deposit pay-1 ada 10000

step "Move money. A repeat with the same ID changes nothing"
check "done" transfer pay-2 ada bob 3000
check "done before" transfer pay-2 ada bob 3000
check "refused: not enough money" transfer pay-3 ada bob 999999
check $'ada 7000\nbob 3000' show ada bob

step "Lose two nodes. The other three are a majority and go on"
stop 1
stop 2
check "done" transfer pay-4 ada bob 500
check $'ada 6500\nbob 3500' show ada bob
start 1
start 2

step "Make a backup, and move more money after it"
"$node" backup "$dir/node-3" "$dir/backup"
check "done" transfer pay-5 bob ada 100
check $'ada 6600\nbob 3400' show ada bob

step "Lose everything. Restore the backup on five empty nodes"
for id in 1 2 3 4 5; do
  stop $id
  # Only the configuration and the certificates are left.
  rm "$dir/node-$id"/raft.db* "$dir/node-$id"/journal.db*
done
for id in 1 2 3 4 5; do "$node" restore "$dir/node-$id" "$dir/backup" 1 >"$dir/restored-$id"; done
cat "$dir/restored-1"
for id in 2 3 4 5; do cmp "$dir/restored-1" "$dir/restored-$id"; done
for id in 1 2 3 4 5; do start $id; done

step "pay-5 came after the backup, so it is gone. Sent again, it is carried out once"
check $'ada 6500\nbob 3500' show ada bob
check "done" transfer pay-5 bob ada 100
check "done before" transfer pay-4 ada bob 500
check $'ada 6600\nbob 3400' show ada bob

step "Every balance was right"
