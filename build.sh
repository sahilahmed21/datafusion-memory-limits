#!/bin/bash
# Run inside Linux/WSL. Usage: build.sh [datafusion-rev]
# No argument: the pinned 56.0.0 in harness/Cargo.toml, plus the dhat variant and the data sets.
# With a rev: ~/dfmem/dfmem-main built against that commit.
set -euo pipefail
export CARGO_TARGET_DIR=$HOME/dfmem/target
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$HOME/dfmem"
if [ $# -eq 1 ]; then
  work=$HOME/dfmem/harness-main
  mkdir -p "$work" && cp -r "$here/harness/." "$work/"
  sed -i "s/rev = \"[0-9a-f]*\"/rev = \"$1\"/" "$work/Cargo.toml"
  (cd "$work" && cargo build --release)
  cp "$CARGO_TARGET_DIR/release/dfmem" "$HOME/dfmem/dfmem-main"
  exit
fi
cd "$here/harness"
cargo build --release --features dhat-heap
cp "$CARGO_TARGET_DIR/release/dfmem" "$HOME/dfmem/dfmem-dhat"
cargo build --release
cp "$CARGO_TARGET_DIR/release/dfmem" "$HOME/dfmem/dfmem"

gen() { [ -f "$HOME/dfmem/data/$1/t.parquet" ] || { mkdir -p "$HOME/dfmem/data/$1"; "$HOME/dfmem/dfmem" gen "$HOME/dfmem/data/$1" "$1" "$2"; }; }
gen uniform 12000000
gen skew 4000000
gen distinct 4000000
du -sh "$HOME"/dfmem/data/*
