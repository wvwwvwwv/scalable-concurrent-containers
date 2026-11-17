use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use scc::{Guard, HashIndex};
use std::hash::{BuildHasherDefault, Hasher};
use std::hint::black_box;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

const KEYS: u64 = 16_384;

fn populated_index() -> HashIndex<u64, u64> {
    let index = HashIndex::with_capacity(KEYS as usize);
    for key in 0..KEYS {
        assert!(index.insert_sync(key, key).is_ok());
    }
    // Validate the fixed hit/miss key domains outside measurement.
    let guard = Guard::new();
    for key in 0..KEYS {
        assert_eq!(index.peek(&key, &guard), Some(&key));
        assert!(index.peek(&(key + KEYS), &guard).is_none());
    }
    assert_eq!(index.iter(&guard).count(), KEYS as usize);
    index
}

fn iter_with(c: &mut Criterion) {
    let hashindex = populated_index();
    let mut group = c.benchmark_group("HashIndex: iter_with");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("full scan", |b| {
        b.iter(|| {
            let guard = Guard::new();
            let sum = hashindex
                .iter(&guard)
                .fold(0_u64, |sum, (_, value)| sum.wrapping_add(*black_box(value)));
            black_box(sum)
        });
    });
    group.finish();
}

fn peek(c: &mut Criterion) {
    let hashindex = populated_index();
    c.bench_function("HashIndex: peek", |b| {
        b.iter_custom(|iters| {
            let guard = Guard::new();
            let start = Instant::now();
            for i in 0..iters {
                let key = black_box(i % KEYS);
                black_box(hashindex.peek(&key, &guard));
            }
            start.elapsed()
        });
    });
}

fn peek_with(c: &mut Criterion) {
    let hashindex = populated_index();
    c.bench_function("HashIndex: peek_with", |b| {
        b.iter_custom(|iters| {
            let start = Instant::now();
            for i in 0..iters {
                let key = black_box(i % KEYS);
                black_box(hashindex.peek_with(&key, |_, v| *v));
            }
            start.elapsed()
        });
    });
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

    let mut group = c.benchmark_group("HashIndex: relocate overflow");
    for entries in [81_u64, 256] {
        group.throughput(Throughput::Elements(entries));
        group.bench_function(entries.to_string(), |b| {
            b.iter_batched(
                || {
                    let index = HashIndex::with_capacity_and_hasher(
                        8192,
                        BuildHasherDefault::<CollidingHasher>::default(),
                    );
                    for key in 0..entries {
                        assert!(index.insert_sync(key, key).is_ok());
                    }
                    let capacity = index.capacity();
                    drop(index.reserve(capacity).unwrap());
                    assert!(index.capacity() > capacity);
                    index
                },
                |index| {
                    let entry = index.get_sync(&black_box(0)).unwrap();
                    black_box(*entry);
                    drop(entry);
                    index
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

    let hashindex = populated_index();

    let mut read = c.benchmark_group("read_throughput");
    read.throughput(Throughput::Elements(num_ops));
    for (name, offset) in [("hits", 0), ("misses", capacity as u64)] {
        read.bench_function(format!("HashIndex: read, throughput/{name}"), |b| {
            let phase = Barrier::new(num_threads + 1);
            let iterations = AtomicU64::new(0);
            let stop = AtomicBool::new(false);
            thread::scope(|scope| {
                for thread_id in 0..num_threads {
                    let (index, phase, iterations, stop) = (&hashindex, &phase, &iterations, &stop);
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
                                    if let Some(v) = index.read_sync(&key, |_, v| *v) {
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
            format!("HashIndex: read 0.9 write 0.1, throughput/{workload}"),
            |b| {
                let phase = Barrier::new(num_threads + 1);
                let iterations = AtomicU64::new(0);
                let stop = AtomicBool::new(false);
                let missing_reads = AtomicU64::new(0);
                let missing_updates = AtomicU64::new(0);
                thread::scope(|scope| {
                    for thread_id in 0..num_threads {
                        let (index, phase, iterations, stop) =
                            (&hashindex, &phase, &iterations, &stop);
                        let (missing_reads, missing_updates) = (&missing_reads, &missing_updates);
                        scope.spawn(move || {
                            let (mut reads, mut updates) = (0_u64, 0_u64);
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
                                            if let Some(mut entry) = index.get_sync(&key) {
                                                entry.update(key.wrapping_add(key));
                                                Some(*entry)
                                            } else {
                                                updates += 1;
                                                None
                                            }
                                        } else {
                                            let value = index.read_sync(&key, |_, v| *v);
                                            reads += u64::from(value.is_none());
                                            value
                                        };
                                        sum = sum.wrapping_add(value.unwrap_or(0));
                                    }
                                }
                                black_box(sum);
                                phase.wait();
                            }
                            missing_reads.fetch_add(reads, Ordering::Relaxed);
                            missing_updates.fetch_add(updates, Ordering::Relaxed);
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
                assert_eq!(missing_reads.load(Ordering::Relaxed), 0);
                assert_eq!(missing_updates.load(Ordering::Relaxed), 0);
            },
        );
    }
    read_write.finish();

    let mut insert = c.benchmark_group("insert_throughput");
    insert.throughput(Throughput::Elements(capacity as u64));
    insert.bench_function("HashIndex: insert, throughput", |b| {
        b.iter(|| {
            let hashindex = HashIndex::with_capacity(capacity);
            for k in 0..capacity as u64 {
                assert!(hashindex.insert_sync(k, k).is_ok());
            }
            black_box(hashindex.len())
        });
    });
    insert.finish();
}

criterion_group!(
    hash_index,
    iter_with,
    peek,
    peek_with,
    relocate_overflow,
    throughput
);
criterion_main!(hash_index);
