# Extended Benchmarks for SCC: a fork of [`conc-map-bench`](https://github.com/xacrimon/conc-map-bench)

```
Rust: 1.93 (RUSTFLAGS='-C target_feature=+avx2')
OS: SLES 15 SP7
CPU: Intel(R) Xeon(R) Gold 6448H (24 cores, 48 threads)
```

## Read Heavy

```
read  insert remove update
98%   1%     1%     0%
```

| | |
:-------------------------:|:-------------------------:
![](results/ReadHeavy.throughput.svg) | ![](results/ReadHeavy.latency.svg)

### Exchange

```
read  insert remove update
10%   40%    40%    10%
```

| | |
:-------------------------:|:-------------------------:
![](results/Exchange.throughput.svg) | ![](results/Exchange.latency.svg)

### Rapid Grow

```
read  insert remove update
5%    80%    5%     10%
```

| | |
:-------------------------:|:-------------------------:
![](results/RapidGrow.throughput.svg) | ![](results/RapidGrow.latency.svg)
