mod common;

use std::hash::BuildHasherDefault;
use std::hint::black_box;
use std::time::{Duration, Instant};

use common::{CollidingHasher, KEYS, OPERATIONS, mixed_phase, parallel, read_phase};
use criterion::async_executor::FuturesExecutor;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use scc::HashMap;

fn populated_map() -> HashMap<u64, u64> {
    let map = HashMap::with_capacity(KEYS as usize);
    for key in 0..KEYS {
        assert!(map.insert_sync(key, key).is_ok());
    }
    map
}

fn cleared_map() -> HashMap<u64, u64> {
    let map = populated_map();
    map.clear_sync();
    assert!(map.is_empty());
    map
}

fn insert_remove(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashMap: insert_remove");
    for (name, asynchronous) in [("async", true), ("sync", false)] {
        group.bench_function(name, |b| {
            let map = HashMap::<u64, u64>::default();
            assert!(map.insert_sync(0, 0).is_ok());
            if asynchronous {
                b.to_async(FuturesExecutor).iter(|| async {
                    assert!(map.insert_async(1, 1).await.is_ok());
                    assert!(map.remove_async(&1).await.is_some());
                });
            } else {
                b.iter(|| {
                    assert!(map.insert_sync(1, 1).is_ok());
                    assert!(map.remove_sync(&1).is_some());
                });
            }
        });
    }
    group.finish();
}

fn insert(c: &mut Criterion) {
    let mut cold = c.benchmark_group("HashMap: insert_cold");
    for (name, asynchronous) in [("async", true), ("sync", false)] {
        cold.bench_function(name, |b| {
            if asynchronous {
                b.to_async(FuturesExecutor).iter_custom(async |iters| {
                    let map = HashMap::<u64, u64>::default();
                    let start = Instant::now();
                    for key in 0..iters {
                        assert!(map.insert_async(key, key).await.is_ok());
                    }
                    start.elapsed()
                });
            } else {
                b.iter_custom(|iters| {
                    let map = HashMap::<u64, u64>::default();
                    let start = Instant::now();
                    for key in 0..iters {
                        assert!(map.insert_sync(key, key).is_ok());
                    }
                    start.elapsed()
                });
            }
        });
    }
    cold.finish();

    let mut warmed = c.benchmark_group("HashMap: insert_warmed_up");
    warmed.throughput(Throughput::Elements(KEYS));
    for (name, asynchronous) in [("async", true), ("sync", false)] {
        warmed.bench_function(name, |b| {
            if asynchronous {
                b.to_async(FuturesExecutor).iter_batched(
                    cleared_map,
                    async |map| {
                        for key in 0..KEYS {
                            assert!(map.insert_async(black_box(key), key).await.is_ok());
                        }
                        map
                    },
                    BatchSize::PerIteration,
                );
            } else {
                b.iter_batched(
                    cleared_map,
                    |map| {
                        for key in 0..KEYS {
                            assert!(map.insert_sync(black_box(key), key).is_ok());
                        }
                        map
                    },
                    BatchSize::PerIteration,
                );
            }
        });
    }
    warmed.finish();
}

fn read(c: &mut Criterion) {
    let map = populated_map();
    let mut group = c.benchmark_group("HashMap: read");
    for (name, asynchronous) in [("async", true), ("sync", false)] {
        group.bench_function(name, |b| {
            if asynchronous {
                b.to_async(FuturesExecutor).iter_custom(async |iters| {
                    let start = Instant::now();
                    for i in 0..iters {
                        black_box(map.read_async(&black_box(i % KEYS), |_, v| *v).await);
                    }
                    start.elapsed()
                });
            } else {
                b.iter_custom(|iters| {
                    let start = Instant::now();
                    for i in 0..iters {
                        black_box(map.read_sync(&black_box(i % KEYS), |_, v| *v));
                    }
                    start.elapsed()
                });
            }
        });
    }
    group.finish();
}

fn insert_instrumented_growth(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashMap: insert, instrumented growth");
    let mut batch = 0_u64;
    let mut percentile_sums = [0_u128; 3];
    let mut max_latency = 0_u128;
    let mut latencies = Vec::with_capacity(KEYS as usize);
    group.bench_function("bounded batch", |b| {
        b.iter_custom(|iters| {
            let mut elapsed = Duration::ZERO;
            for _ in 0..iters {
                let map = HashMap::<u64, u64>::default();
                latencies.clear();
                let start = Instant::now();
                for key in 0..KEYS {
                    let operation_start = Instant::now();
                    assert!(map.insert_sync(black_box(key), key).is_ok());
                    latencies.push(operation_start.elapsed());
                }
                elapsed += start.elapsed();
                latencies.sort_unstable();
                for (percentile, sum) in [50, 95, 99].into_iter().zip(&mut percentile_sums) {
                    *sum += latencies[(latencies.len() - 1) * percentile / 100].as_nanos();
                }
                max_latency = max_latency.max(latencies.last().unwrap().as_nanos());
                batch += 1;
            }
            elapsed
        });
    });
    group.finish();
    if batch != 0 {
        println!(
            "HashMap insertion latencies ({batch} batches, including warm-up): \
             mean per-batch p50={} ns, p95={} ns, p99={} ns; max={} ns",
            percentile_sums[0] / u128::from(batch),
            percentile_sums[1] / u128::from(batch),
            percentile_sums[2] / u128::from(batch),
            max_latency,
        );
    }
}

fn relocate_overflow(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashMap: relocate overflow");
    for entries in [81_u64, 256] {
        group.throughput(Throughput::Elements(entries));
        group.bench_function(entries.to_string(), |b| {
            b.iter_batched(
                || {
                    let map = HashMap::with_capacity_and_hasher(
                        8192,
                        BuildHasherDefault::<CollidingHasher>::default(),
                    );
                    for key in 0..entries {
                        assert!(map.insert_sync(key, key).is_ok());
                    }
                    let capacity = map.capacity();
                    drop(map.reserve(capacity).unwrap());
                    assert!(map.capacity() > capacity);
                    map
                },
                |map| {
                    let entry = map.get_sync(&black_box(0)).unwrap();
                    black_box(*entry);
                    drop(entry);
                    map
                },
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

fn throughput(c: &mut Criterion) {
    let map = populated_map();
    let mut read = c.benchmark_group("HashMap: read_throughput");
    read.throughput(Throughput::Elements(OPERATIONS));
    for (name, offset) in [("hits", 0), ("misses", KEYS)] {
        read.bench_function(name, |b| {
            parallel(b, |thread_id, iterations| {
                read_phase(thread_id, iterations, offset, |key| {
                    map.read_sync(&key, |_, v| *v)
                })
            });
        });
    }
    read.finish();

    let mut mixed = c.benchmark_group("HashMap: read_write_throughput");
    mixed.throughput(Throughput::Elements(OPERATIONS));
    for (name, key_count, hot) in [("distributed", KEYS, false), ("hot keys", 64, true)] {
        mixed.bench_function(name, |b| {
            parallel(b, |thread_id, iterations| {
                mixed_phase(thread_id, iterations, key_count, hot, |key, write| {
                    Some(
                        if write {
                            map.update_sync(&key, |_, v| {
                                *v = key.wrapping_add(key);
                                *v
                            })
                        } else {
                            map.read_sync(&key, |_, v| *v)
                        }
                        .unwrap(),
                    )
                })
            });
        });
    }
    mixed.finish();

    let mut insert = c.benchmark_group("HashMap: insert_throughput");
    insert.throughput(Throughput::Elements(KEYS));
    insert.bench_function("fixed batch", |b| {
        b.iter(|| {
            let map = HashMap::with_capacity(KEYS as usize);
            for key in 0..KEYS {
                assert!(map.insert_sync(key, key).is_ok());
            }
            black_box(map.len())
        });
    });
    insert.finish();
}

criterion_group!(
    hash_map,
    insert_remove,
    insert,
    insert_instrumented_growth,
    read,
    relocate_overflow,
    throughput
);
criterion_main!(hash_map);
