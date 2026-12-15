mod common;

use std::hash::BuildHasherDefault;
use std::hint::black_box;
use std::time::Instant;

use common::{CollidingHasher, KEYS, OPERATIONS, mixed_phase, parallel, read_phase};
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use scc::{Guard, HashIndex};

fn populated_index() -> HashIndex<u64, u64> {
    let index = HashIndex::with_capacity(KEYS as usize);
    for key in 0..KEYS {
        assert!(index.insert_sync(key, key).is_ok());
    }
    index
}

fn iter(c: &mut Criterion) {
    let index = populated_index();
    let mut group = c.benchmark_group("HashIndex: iter");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("full scan", |b| {
        b.iter(|| {
            let guard = Guard::new();
            black_box(
                index
                    .iter(&guard)
                    .fold(0_u64, |sum, (_, value)| sum.wrapping_add(*black_box(value))),
            )
        });
    });
    group.finish();
}

fn peek(c: &mut Criterion) {
    let index = populated_index();
    let mut group = c.benchmark_group("HashIndex: peek");
    group.bench_function("guard", |b| {
        b.iter_custom(|iters| {
            let guard = Guard::new();
            let start = Instant::now();
            for i in 0..iters {
                black_box(index.peek(&black_box(i % KEYS), &guard));
            }
            start.elapsed()
        });
    });
    group.bench_function("with", |b| {
        b.iter_custom(|iters| {
            let start = Instant::now();
            for i in 0..iters {
                black_box(index.peek_with(&black_box(i % KEYS), |_, v| *v));
            }
            start.elapsed()
        });
    });
    group.finish();
}

fn relocate_overflow(c: &mut Criterion) {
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
    let index = populated_index();
    let mut read = c.benchmark_group("HashIndex: read_throughput");
    read.throughput(Throughput::Elements(OPERATIONS));
    for (name, offset) in [("hits", 0), ("misses", KEYS)] {
        read.bench_function(name, |b| {
            parallel(b, |thread_id, iterations| {
                read_phase(thread_id, iterations, offset, |key| {
                    index.read_sync(&key, |_, v| *v)
                })
            });
        });
    }
    read.finish();

    let mut mixed = c.benchmark_group("HashIndex: read_write_throughput");
    mixed.throughput(Throughput::Elements(OPERATIONS));
    for (name, key_count, hot) in [("distributed", KEYS, false), ("hot keys", 64, true)] {
        mixed.bench_function(name, |b| {
            let missing = parallel(b, |thread_id, iterations| {
                mixed_phase(thread_id, iterations, key_count, hot, |key, write| {
                    if write {
                        index.get_sync(&key).map(|mut entry| {
                            entry.update(key.wrapping_add(key));
                            *entry
                        })
                    } else {
                        index.read_sync(&key, |_, v| *v)
                    }
                })
            });
            assert_eq!(missing, (0, 0));
        });
    }
    mixed.finish();

    let mut insert = c.benchmark_group("HashIndex: insert_throughput");
    insert.throughput(Throughput::Elements(KEYS));
    insert.bench_function("fixed batch", |b| {
        b.iter(|| {
            let index = HashIndex::with_capacity(KEYS as usize);
            for key in 0..KEYS {
                assert!(index.insert_sync(key, key).is_ok());
            }
            black_box(index.len())
        });
    });
    insert.finish();
}

criterion_group!(hash_index, iter, peek, relocate_overflow, throughput);
criterion_main!(hash_index);
