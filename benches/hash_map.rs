use criterion::async_executor::FuturesExecutor;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use scc::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::hint::black_box;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const KEYS: u64 = 16_384;

fn populated_map() -> HashMap<u64, u64> {
    let map = HashMap::with_capacity(KEYS as usize);
    for key in 0..KEYS {
        assert!(map.insert_sync(key, key).is_ok());
    }
    map
}

fn insert_remove_single_async(c: &mut Criterion) {
    c.bench_function("HashMap: insert_remove_single_async", |b| {
        let hashmap: HashMap<u64, u64> = HashMap::default();
        assert!(hashmap.insert_sync(0, 0).is_ok());
        async fn test(hashmap: &HashMap<u64, u64>) {
            assert!(hashmap.insert_async(1, 1).await.is_ok());
            assert!(hashmap.remove_async(&1).await.is_some());
        }
        b.to_async(FuturesExecutor).iter(|| test(&hashmap));
    });
}

fn insert_remove_single_sync(c: &mut Criterion) {
    c.bench_function("HashMap: insert_remove_single_sync", |b| {
        let hashmap: HashMap<u64, u64> = HashMap::default();
        assert!(hashmap.insert_sync(0, 0).is_ok());
        fn test(hashmap: &HashMap<u64, u64>) {
            assert!(hashmap.insert_sync(1, 1).is_ok());
            assert!(hashmap.remove_sync(&1).is_some());
        }
        b.iter(|| test(&hashmap));
    });
}

fn insert_cold_async(c: &mut Criterion) {
    c.bench_function("HashMap: insert_cold_async", |b| {
        b.to_async(FuturesExecutor).iter_custom(async |iters| {
            let hashmap: HashMap<u64, u64> = HashMap::default();
            let start = Instant::now();
            for i in 0..iters {
                assert!(hashmap.insert_async(i, i).await.is_ok());
            }
            start.elapsed()
        })
    });
}

fn insert_cold_sync(c: &mut Criterion) {
    c.bench_function("HashMap: insert_cold_sync", |b| {
        b.iter_custom(|iters| {
            let hashmap: HashMap<u64, u64> = HashMap::default();
            let start = Instant::now();
            for i in 0..iters {
                assert!(hashmap.insert_sync(i, i).is_ok());
            }
            start.elapsed()
        })
    });
}

fn insert_warmed_up_async(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashMap: insert_warmed_up_async");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("fixed batch", |b| {
        b.to_async(FuturesExecutor).iter_batched(
            || {
                let hashmap = populated_map();
                hashmap.clear_sync();
                assert!(hashmap.is_empty());
                hashmap
            },
            async |hashmap| {
                for key in 0..KEYS {
                    assert!(hashmap.insert_async(black_box(key), key).await.is_ok());
                }
                hashmap
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

fn insert_warmed_up_sync(c: &mut Criterion) {
    let mut group = c.benchmark_group("HashMap: insert_warmed_up_sync");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("fixed batch", |b| {
        b.iter_batched(
            || {
                let hashmap = populated_map();
                hashmap.clear_sync();
                assert!(hashmap.is_empty());
                hashmap
            },
            |hashmap| {
                for key in 0..KEYS {
                    assert!(hashmap.insert_sync(black_box(key), key).is_ok());
                }
                hashmap
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

fn read_async(c: &mut Criterion) {
    let hashmap = populated_map();
    c.bench_function("HashMap: read_async", |b| {
        b.to_async(FuturesExecutor).iter_custom(async |iters| {
            let start = Instant::now();
            for i in 0..iters {
                let key = black_box(i % KEYS);
                black_box(hashmap.read_async(&key, |_, v| *v).await);
            }
            start.elapsed()
        });
    });
}

fn read_sync(c: &mut Criterion) {
    let hashmap = populated_map();
    c.bench_function("HashMap: read_sync", |b| {
        b.iter_custom(|iters| {
            let start = Instant::now();
            for i in 0..iters {
                let key = black_box(i % KEYS);
                black_box(hashmap.read_sync(&key, |_, v| *v));
            }
            start.elapsed()
        });
    });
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
                let hashmap = HashMap::<u64, u64>::default();
                latencies.clear();
                let start = Instant::now();
                for key in 0..KEYS {
                    let operation_start = Instant::now();
                    assert!(hashmap.insert_sync(black_box(key), key).is_ok());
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
    #[derive(Default)]
    struct CollidingHasher;
    impl Hasher for CollidingHasher {
        fn finish(&self) -> u64 {
            0
        }
        fn write(&mut self, _: &[u8]) {}
    }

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
    let capacity = KEYS as usize;
    let num_ops: u64 = 65536;
    let num_threads: usize = 4;

    let hashmap = populated_map();

    let mut read = c.benchmark_group("read_throughput");
    read.throughput(Throughput::Elements(num_ops));
    for (name, offset) in [("hits", 0), ("misses", capacity as u64)] {
        read.bench_function(format!("HashMap: read, throughput/{name}"), |b| {
            let phase = Barrier::new(num_threads + 1);
            let iterations = AtomicU64::new(0);
            let stop = AtomicBool::new(false);
            thread::scope(|scope| {
                for thread_id in 0..num_threads {
                    let (map, phase, iterations, stop) = (&hashmap, &phase, &iterations, &stop);
                    scope.spawn(move || {
                        loop {
                            phase.wait();
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            let mut sum = 0_u64;
                            for _ in 0..iterations.load(Ordering::Relaxed) {
                                for k in 0..num_ops / num_threads as u64 {
                                    let key = black_box(
                                        (k * num_threads as u64 + thread_id as u64)
                                            % capacity as u64
                                            + offset,
                                    );
                                    if let Some(v) = map.read_sync(&key, |_, v| *v) {
                                        sum = sum.wrapping_add(v);
                                    }
                                }
                            }
                            black_box(sum);
                            phase.wait();
                        }
                    });
                }
                b.iter_custom(|iters| {
                    iterations.store(iters, Ordering::Relaxed);
                    let start = Instant::now();
                    phase.wait();
                    phase.wait();
                    start.elapsed()
                });
                stop.store(true, Ordering::Relaxed);
                phase.wait();
            });
        });
    }
    read.finish();

    let mut read_write = c.benchmark_group("read_write_throughput");
    read_write.throughput(Throughput::Elements(num_ops));
    for (workload, key_count) in [("distributed", capacity as u64), ("hot keys", 64)] {
        read_write.bench_function(
            format!("HashMap: read 0.9 write 0.1, throughput/{workload}"),
            |b| {
                let phase = Barrier::new(num_threads + 1);
                let iterations = AtomicU64::new(0);
                let stop = AtomicBool::new(false);
                thread::scope(|scope| {
                    for thread_id in 0..num_threads {
                        let (map, phase, iterations, stop) = (&hashmap, &phase, &iterations, &stop);
                        scope.spawn(move || {
                            loop {
                                phase.wait();
                                if stop.load(Ordering::Relaxed) {
                                    break;
                                }
                                let mut sum = 0_u64;
                                for _ in 0..iterations.load(Ordering::Relaxed) {
                                    for operation in 0..num_ops / num_threads as u64 {
                                        let key = black_box(if workload == "hot keys" {
                                            operation % key_count
                                        } else {
                                            (operation * num_threads as u64 + thread_id as u64)
                                                % key_count
                                        });
                                        let value = if operation % 10 == 0 {
                                            map.update_sync(&key, |_, v| {
                                                *v = key.wrapping_add(key);
                                                *v
                                            })
                                        } else {
                                            map.read_sync(&key, |_, v| *v)
                                        };
                                        sum = sum.wrapping_add(value.unwrap());
                                    }
                                }
                                black_box(sum);
                                phase.wait();
                            }
                        });
                    }
                    b.iter_custom(|iters| {
                        iterations.store(iters, Ordering::Relaxed);
                        let start = Instant::now();
                        phase.wait();
                        phase.wait();
                        start.elapsed()
                    });
                    stop.store(true, Ordering::Relaxed);
                    phase.wait();
                });
            },
        );
    }
    read_write.finish();

    let mut insert = c.benchmark_group("insert_throughput");
    insert.throughput(Throughput::Elements(capacity as u64));
    insert.bench_function("HashMap: insert, throughput", |b| {
        b.iter(|| {
            let hashmap = HashMap::with_capacity(capacity);
            for k in 0..capacity as u64 {
                assert!(hashmap.insert_sync(k, k).is_ok());
            }
            black_box(hashmap.len())
        });
    });
    insert.finish();
}

criterion_group!(
    hash_map,
    insert_remove_single_async,
    insert_remove_single_sync,
    insert_cold_async,
    insert_cold_sync,
    insert_warmed_up_async,
    insert_warmed_up_sync,
    insert_instrumented_growth,
    read_async,
    read_sync,
    relocate_overflow,
    throughput
);
criterion_main!(hash_map);
