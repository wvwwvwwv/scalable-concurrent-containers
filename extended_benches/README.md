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

## Read Heavy

| | |
:-------------------------:|:-------------------------:
![](results/ReadHeavy.throughput.svg) | ![](results/ReadHeavy.latency.svg)

### Exchange

| | |
:-------------------------:|:-------------------------:
![](results/Exchange.throughput.svg) | ![](results/Exchange.latency.svg)

### Rapid Grow

| | |
:-------------------------:|:-------------------------:
![](results/RapidGrow.throughput.svg) | ![](results/RapidGrow.latency.svg)
