use std::hint::black_box;
use std::time::Instant;

use criterion::async_executor::FuturesExecutor;
use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use scc::{Guard, TreeIndex};

const KEYS: u64 = 4096;

fn populated_tree() -> TreeIndex<u64, u64> {
    let treeindex = TreeIndex::default();
    for key in 0..KEYS {
        assert!(treeindex.insert_sync(key, key).is_ok());
    }
    treeindex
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

#[allow(clippy::while_let_on_iterator)]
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
    group.bench_function("full scan next", |b| {
        b.iter(|| {
            let guard = Guard::new();
            let mut iter = treeindex.iter(&guard);
            let mut sum = 0_u64;
            while let Some((_, value)) = iter.next() {
                sum = sum.wrapping_add(*black_box(value));
            }
            black_box(sum)
        });
    });
    group.bench_function("reverse scan", |b| {
        b.iter(|| {
            let guard = Guard::new();
            let sum = treeindex
                .iter(&guard)
                .rfold(0_u64, |sum, (_, value)| sum.wrapping_add(*black_box(value)));
            black_box(sum)
        });
    });
    group.bench_function("reverse scan next_back", |b| {
        b.iter(|| {
            let guard = Guard::new();
            let mut iter = treeindex.iter(&guard);
            let mut sum = 0_u64;
            while let Some((_, value)) = iter.next_back() {
                sum = sum.wrapping_add(*black_box(value));
            }
            black_box(sum)
        });
    });
    group.finish();

    for workload in ["descending", "shuffled", "sparse"] {
        let treeindex = TreeIndex::new();
        for i in 0..KEYS {
            let key = if workload == "descending" {
                KEYS - i - 1
            } else {
                // A permutation of the power-of-two key space.
                (i * 257) % KEYS
            };
            assert!(treeindex.insert_sync(key, key).is_ok());
        }
        let count = if workload == "sparse" {
            for key in (0..KEYS).filter(|key| key % 4 != 0) {
                assert!(treeindex.remove_sync(&key));
            }
            KEYS / 4
        } else {
            KEYS
        };
        let mut group = c.benchmark_group(format!("TreeIndex: iter {workload}"));
        group.throughput(Throughput::Elements(count));
        group.bench_function("fold", |b| {
            b.iter(|| {
                let guard = Guard::new();
                black_box(
                    treeindex
                        .iter(&guard)
                        .fold(0_u64, |sum, (_, value)| sum.wrapping_add(*black_box(value))),
                )
            });
        });
        group.bench_function("next", |b| {
            b.iter(|| {
                let guard = Guard::new();
                let mut iter = treeindex.iter(&guard);
                let mut sum = 0_u64;
                while let Some((_, value)) = iter.next() {
                    sum = sum.wrapping_add(*black_box(value));
                }
                black_box(sum)
            });
        });
        group.finish();
    }
}

fn validate_range(tree: &TreeIndex<u64, u64>, length: u64) {
    let guard = Guard::new();
    for lower in [0, KEYS - length] {
        let expected: Vec<_> = (lower..lower + length).collect();
        let forward: Vec<_> = tree
            .range(lower..lower + length, &guard)
            .map(|(key, _)| *key)
            .collect();
        assert_eq!(forward, expected);
        let mut backward = tree.range(lower..lower + length, &guard);
        for key in expected.iter().rev() {
            assert_eq!(backward.next_back().map(|(key, _)| *key), Some(*key));
        }
        assert!(backward.next_back().is_none());
    }
}

fn range(c: &mut Criterion) {
    let treeindex = populated_tree();
    let mut group = c.benchmark_group("TreeIndex: range");
    for length in [1_u64, 64] {
        validate_range(&treeindex, length);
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
        validate_range(&treeindex, length);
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
