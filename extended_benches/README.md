# Extended Benchmarks for SCC: a fork of [`conc-map-bench`](https://github.com/xacrimon/conc-map-bench)

It is a fork of [`conc-map-bench`](https://github.com/xacrimon/conc-map-bench).

## Workloads

### Read Heavy

```
read   98%
insert  1%
remove  1%
update  0%
```

### Exchange

```
read    10%
insert  40%
remove  40%
update  10%
```

### Rapid Grow

```
read    5%
insert 80%
remove  5%
update 10%
```

## Results

Rust: 1.93 (RUSTFLAGS='-C target_feature=+avx2') / OS: SLES 15 SP7 / CPU: Intel(R) Xeon(R) Gold 6448H (24 cores, 48 threads)

## Read Heavy (std hasher)

| | |
:-------------------------:|:-------------------------:
![](results/ReadHeavy.std.throughput.svg) | ![](results/ReadHeavy.std.latency.svg)

### Exchange (std hasher)

| | |
:-------------------------:|:-------------------------:
![](results/Exchange.std.throughput.svg) | ![](results/Exchange.std.latency.svg)

### Rapid Grow (std hasher)

| | |
:-------------------------:|:-------------------------:
![](results/RapidGrow.std.throughput.svg) | ![](results/RapidGrow.std.latency.svg)

### Read Heavy (ahash)

| | |
:-------------------------:|:-------------------------:
![](results/ReadHeavy.ahash.throughput.svg) | ![](results/ReadHeavy.ahash.latency.svg)

### Exchange (ahash)

| | |
:-------------------------:|:-------------------------:
![](results/Exchange.ahash.throughput.svg) | ![](results/Exchange.ahash.latency.svg)

### Rapid Grow (ahash)

| | |
:-------------------------:|:-------------------------:
![](results/RapidGrow.ahash.throughput.svg) | ![](results/RapidGrow.ahash.latency.svg)
