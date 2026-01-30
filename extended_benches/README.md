# Multi-threaded Throughput Tests for SCC

The benchmark tests are based on [`conc-map-bench`](https://github.com/xacrimon/conc-map-bench).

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
![](results_intel/ReadHeavy.throughput.svg) | ![](results_intel/ReadHeavy.latency.svg)

### Exchange

```
read  insert remove update
10%   40%    40%    10%
```

| | |
:-------------------------:|:-------------------------:
![](results_intel/Exchange.throughput.svg) | ![](results_intel/Exchange.latency.svg)

### Rapid Grow

```
read  insert remove update
5%    80%    5%     10%
```

| | |
:-------------------------:|:-------------------------:
![](results_intel/RapidGrow.throughput.svg) | ![](results_intel/RapidGrow.latency.svg)
