#!/usr/bin/env bash

set -e

BIN=./target/release/conc-map-bench
DATA_DIR=results

RUSTFLAGS='-C target_feature=+avx2' cargo build --release

function plot {
    cat "$DATA_DIR/$1.csv" | "$BIN" plot "$DATA_DIR" "$1"
}

plot ReadHeavy.std
plot Exchange.std
plot RapidGrow.std
plot ReadHeavy.ahash
plot Exchange.ahash
plot RapidGrow.ahash
