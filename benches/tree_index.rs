use criterion::async_executor::FuturesExecutor;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use scc::{Guard, TreeIndex};
use std::{hint::black_box, time::Instant};

const KEYS: u64 = 4096;

fn populated_tree() -> TreeIndex<u64, u64> {
    let tree = TreeIndex::default();
    for key in 0..KEYS {
        assert!(tree.insert_sync(key, key).is_ok());
    }
    tree
}

fn insert_async(c: &mut Criterion) {
    let mut group = c.benchmark_group("TreeIndex: insert_async");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("ascending batch", |b| {
        b.to_async(FuturesExecutor).iter_batched(
            TreeIndex::<u64, u64>::default,
            async |treeindex| {
                for i in 0..KEYS {
                    assert!(treeindex.insert_async(black_box(i), i).await.is_ok());
                }
                treeindex
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

fn insert_sync(c: &mut Criterion) {
    let mut group = c.benchmark_group("TreeIndex: insert_sync");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("ascending batch", |b| {
        b.iter_batched(
            TreeIndex::<u64, u64>::default,
            |treeindex| {
                for i in 0..KEYS {
                    assert!(treeindex.insert_sync(black_box(i), i).is_ok());
                }
                treeindex
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

fn insert_rev(c: &mut Criterion) {
    let mut group = c.benchmark_group("TreeIndex: insert_sync, rev");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("descending batch", |b| {
        b.iter_batched(
            TreeIndex::<u64, u64>::default,
            |treeindex| {
                for i in (0..KEYS).rev() {
                    assert!(treeindex.insert_sync(black_box(i), i).is_ok());
                }
                treeindex
            },
            BatchSize::PerIteration,
        );
    });
    group.finish();
}

fn iter(c: &mut Criterion) {
    let treeindex = populated_tree();
    let mut group = c.benchmark_group("TreeIndex: iter");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("full scan", |b| {
        b.iter(|| {
            let guard = Guard::new();
            let sum = treeindex
                .iter(&guard)
                .fold(0_u64, |sum, (_, value)| sum.wrapping_add(*black_box(value)));
            black_box(sum)
        });
    });
    group.finish();
}

fn range(c: &mut Criterion) {
    let treeindex = populated_tree();
    let mut group = c.benchmark_group("TreeIndex: range");
    for length in [1_u64, 64] {
        let guard = Guard::new();
        for lower in [0, KEYS - length] {
            let expected: Vec<_> = (lower..lower + length).collect();
            let forward: Vec<_> = treeindex
                .range(lower..lower + length, &guard)
                .map(|(key, _)| *key)
                .collect();
            assert_eq!(forward, expected);
            let mut backward = treeindex.range(lower..lower + length, &guard);
            for key in expected.iter().rev() {
                assert_eq!(backward.next_back().map(|(key, _)| *key), Some(*key));
            }
            assert!(backward.next_back().is_none());
        }
        drop(guard);
        group.throughput(Throughput::Elements(length));
        group.bench_function(format!("{length} results"), |b| {
            b.iter_custom(|iters| {
                let guard = Guard::new();
                let start = Instant::now();
                for i in 0..iters {
                    let lower = black_box(i % (KEYS - length + 1));
                    let sum = treeindex
                        .range(lower..lower + length, &guard)
                        .fold(0_u64, |sum, (_, value)| sum.wrapping_add(*black_box(value)));
                    black_box(sum);
                }
                start.elapsed()
            });
        });
    }
    group.finish();
}

fn range_rev(c: &mut Criterion) {
    let treeindex = populated_tree();
    let mut group = c.benchmark_group("TreeIndex: range, rev");
    for length in [1_u64, 64] {
        let guard = Guard::new();
        for lower in [0, KEYS - length] {
            let expected: Vec<_> = (lower..lower + length).collect();
            let forward: Vec<_> = treeindex
                .range(lower..lower + length, &guard)
                .map(|(key, _)| *key)
                .collect();
            assert_eq!(forward, expected);
            let mut backward = treeindex.range(lower..lower + length, &guard);
            for key in expected.iter().rev() {
                assert_eq!(backward.next_back().map(|(key, _)| *key), Some(*key));
            }
            assert!(backward.next_back().is_none());
        }
        drop(guard);
        group.throughput(Throughput::Elements(length));
        group.bench_function(format!("{length} results"), |b| {
            b.iter_custom(|iters| {
                let guard = Guard::new();
                let start = Instant::now();
                for i in 0..iters {
                    let lower = black_box(i % (KEYS - length + 1));
                    let mut range = treeindex.range(lower..lower + length, &guard);
                    let mut sum = 0_u64;
                    while let Some((_, value)) = range.next_back() {
                        sum = sum.wrapping_add(*black_box(value));
                    }
                    black_box(sum);
                }
                start.elapsed()
            });
        });
    }
    group.finish();
}

fn peek(c: &mut Criterion) {
    let treeindex = populated_tree();
    c.bench_function("TreeIndex: peek", |b| {
        b.iter_custom(|iters| {
            let guard = Guard::new();
            let start = Instant::now();
            for i in 0..iters {
                let key = black_box(i % KEYS);
                black_box(treeindex.peek(&key, &guard));
            }
            start.elapsed()
        });
    });
}

fn peek_long_key(c: &mut Criterion) {
    let treeindex: TreeIndex<[u64; 8], u64> = TreeIndex::default();
    for i in 0..KEYS {
        let mut key = [0; 8];
        key[3] = i;
        assert!(treeindex.insert_sync(key, i).is_ok());
    }
    c.bench_function("TreeIndex: peek_long_key", |b| {
        b.iter_custom(|iters| {
            let guard = Guard::new();
            let start = Instant::now();
            for i in 0..iters {
                let mut key = [0; 8];
                key[3] = i % KEYS;
                black_box(treeindex.peek(black_box(&key), &guard));
            }
            start.elapsed()
        });
    });
}

criterion_group!(
    tree_index,
    insert_async,
    insert_sync,
    insert_rev,
    iter,
    range,
    range_rev,
    peek,
    peek_long_key,
);
criterion_main!(tree_index);
