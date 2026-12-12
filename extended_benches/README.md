# Multithreaded Throughput Tests for SCC

The benchmark tests are based on [`conc-map-bench`](https://github.com/xacrimon/conc-map-bench).

## Intel

```
Rust: 1.100.0 (RUSTFLAGS='-C target-feature=+avx2')
OS: SLES 15 SP7
CPU: Intel(R) Xeon(R) Gold 6448H (24 cores, 48 threads)
```

### Read-heavy workload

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

### Rapid-growth workload

```
read  insert remove update
5%    80%    5%     10%
```

| | |
:-------------------------:|:-------------------------:
![](results_intel/RapidGrow.throughput.svg) | ![](results_intel/RapidGrow.latency.svg)


## Apple

```
Rust: 1.100.0
OS: macOS 27.2.1
CPU: Apple M4 Pro
```

### Read-heavy workload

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

### Rapid-growth workload

```
read  insert remove update
5%    80%    5%     10%
```

| | |
:-------------------------:|:-------------------------:
![](results/RapidGrow.throughput.svg) | ![](results/RapidGrow.latency.svg)
