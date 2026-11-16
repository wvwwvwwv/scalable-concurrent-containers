set -x

BIN=../target/release/extended_benches
OUT=./results_intel
RUSTFLAGS='-C target_feature=+avx2' cargo build --release

mkdir -p "$OUT"

function bench {
    ARGS="--operations 4 $2"
    date

    file="$OUT/$1.csv"

    if [ -s "$file" ]; then
        ARGS+=" --csv-no-headers"
    fi

    skip=$(cat "$file" | cut -d, -f1 | uniq | paste -sd ' ' -)

    if ! "$BIN" bench -w $1 $ARGS --skip $skip --csv 2>>"$file"; then
        bench "$1" "$2"
    fi
}

function plot {
    cat "$OUT/$1.csv" | "$BIN" plot "$OUT" "$1"
}

bench ReadHeavy
plot ReadHeavy
bench Exchange
plot Exchange
bench RapidGrow
plot RapidGrow

date
