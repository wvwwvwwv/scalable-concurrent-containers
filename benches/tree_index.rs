use std::hint::black_box;
use std::time::Instant;

use criterion::async_executor::FuturesExecutor;
use criterion::measurement::WallTime;
use criterion::{
    BatchSize, BenchmarkGroup, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
};
use scc::{Guard, TreeIndex};

const KEYS: u64 = 4096;

#[derive(Clone, Copy)]
enum Workload {
    Ascending,
    Descending,
    Shuffled,
    Sparse,
}

impl Workload {
    #[inline]
    const fn name(self) -> &'static str {
        match self {
            Self::Ascending => "ascending",
            Self::Descending => "descending",
            Self::Shuffled => "shuffled",
            Self::Sparse => "sparse",
        }
    }
}

#[inline]
const fn scan_name<const BACKWARD: bool, const FOLD: bool>() -> &'static str {
    match (BACKWARD, FOLD) {
        (false, true) => "fold",
        (false, false) => "next",
        (true, true) => "rfold",
        (true, false) => "next_back",
    }
}

fn populated_tree(workload: Workload) -> TreeIndex<u64, u64> {
    let treeindex = TreeIndex::default();
    for i in 0..KEYS {
        let key = match workload {
            Workload::Ascending => i,
            Workload::Descending => KEYS - i - 1,
            // An odd stride permutes the power-of-two key space.
            Workload::Shuffled | Workload::Sparse => (i * 257) % KEYS,
        };
        assert!(treeindex.insert_sync(key, key).is_ok());
    }
    if matches!(workload, Workload::Sparse) {
        for key in (0..KEYS).filter(|key| key % 4 != 0) {
            assert!(treeindex.remove_sync(&key));
        }
    }
    treeindex
}

#[inline]
fn scan<'a, I, const BACKWARD: bool, const FOLD: bool>(mut entries: I) -> u64
where
    I: DoubleEndedIterator<Item = (&'a u64, &'a u64)>,
{
    let add = |sum: u64, (_, value): (&u64, &u64)| sum.wrapping_add(*black_box(value));
    if FOLD {
        if BACKWARD {
            entries.rfold(0, add)
        } else {
            entries.fold(0, add)
        }
    } else {
        // Explicit stepping is the control; do not replace it with another fold.
        let mut sum = 0_u64;
        loop {
            let entry = if BACKWARD {
                entries.next_back()
            } else {
                entries.next()
            };
            let Some(entry) = entry else {
                return sum;
            };
            sum = add(sum, entry);
        }
    }
}

fn validate_scan<'a, I>(entries: I, expected: u64)
where
    I: Clone + DoubleEndedIterator<Item = (&'a u64, &'a u64)>,
{
    assert_eq!(scan::<_, false, true>(entries.clone()), expected);
    assert_eq!(scan::<_, false, false>(entries.clone()), expected);
    assert_eq!(scan::<_, true, true>(entries.clone()), expected);
    assert_eq!(scan::<_, true, false>(entries), expected);
}

fn insert_async(c: &mut Criterion) {
    let mut group = c.benchmark_group("TreeIndex: insert_async");
    group.throughput(Throughput::Elements(KEYS));
    group.bench_function("ascending", |b| {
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
    for workload in [Workload::Ascending, Workload::Descending] {
        group.bench_function(workload.name(), |b| {
            b.iter_batched(
                TreeIndex::<u64, u64>::default,
                |treeindex| {
                    for i in 0..KEYS {
                        let key = match workload {
                            Workload::Descending => KEYS - i - 1,
                            _ => i,
                        };
                        assert!(treeindex.insert_sync(black_box(key), key).is_ok());
                    }
                    treeindex
                },
                BatchSize::PerIteration,
            );
        });
    }
    group.finish();
}

fn bench_iter<const BACKWARD: bool, const FOLD: bool>(
    group: &mut BenchmarkGroup<'_, WallTime>,
    tree: &TreeIndex<u64, u64>,
    workload: Workload,
) {
    group.bench_function(
        BenchmarkId::new(workload.name(), scan_name::<BACKWARD, FOLD>()),
        |b| {
            b.iter(|| {
                // Full scans include per-scan epoch setup, unlike range microbenchmarks.
                let guard = Guard::new();
                black_box(scan::<_, BACKWARD, FOLD>(tree.iter(&guard)))
            });
        },
    );
}

fn iter(c: &mut Criterion) {
    let mut group = c.benchmark_group("TreeIndex: iter");
    for workload in [
        Workload::Ascending,
        Workload::Descending,
        Workload::Shuffled,
        Workload::Sparse,
    ] {
        let tree = populated_tree(workload);
        let count = if matches!(workload, Workload::Sparse) {
            KEYS / 4
        } else {
            KEYS
        };
        {
            let guard = Guard::new();
            let expected = if matches!(workload, Workload::Sparse) {
                (0..KEYS).step_by(4).sum()
            } else {
                (0..KEYS).sum()
            };
            validate_scan(tree.iter(&guard), expected);
        }
        group.throughput(Throughput::Elements(count));
        bench_iter::<false, true>(&mut group, &tree, workload);
        bench_iter::<false, false>(&mut group, &tree, workload);
        bench_iter::<true, true>(&mut group, &tree, workload);
        bench_iter::<true, false>(&mut group, &tree, workload);
    }
    group.finish();
}

fn validate_range(tree: &TreeIndex<u64, u64>, length: u64) {
    let guard = Guard::new();
    for lower in std::iter::once(0).chain((length != KEYS).then_some(KEYS - length)) {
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
        validate_scan(
            tree.range(lower..lower + length, &guard),
            expected.iter().sum(),
        );
    }
}

fn bench_range<const BACKWARD: bool, const FOLD: bool>(
    group: &mut BenchmarkGroup<'_, WallTime>,
    tree: &TreeIndex<u64, u64>,
    length: u64,
) {
    group.bench_function(
        BenchmarkId::new(scan_name::<BACKWARD, FOLD>(), length),
        |b| {
            b.iter_custom(|iters| {
                // Amortize epoch setup to isolate range startup and traversal.
                let guard = Guard::new();
                let start = Instant::now();
                for i in 0..iters {
                    let lower = black_box(i % (KEYS - length + 1));
                    black_box(scan::<_, BACKWARD, FOLD>(
                        tree.range(lower..lower + length, &guard),
                    ));
                }
                start.elapsed()
            });
        },
    );
}

fn range(c: &mut Criterion) {
    let tree = populated_tree(Workload::Ascending);
    let mut group = c.benchmark_group("TreeIndex: range");
    for length in [1_u64, 64, KEYS] {
        validate_range(&tree, length);
        group.throughput(Throughput::Elements(length));
        bench_range::<false, true>(&mut group, &tree, length);
        bench_range::<false, false>(&mut group, &tree, length);
        bench_range::<true, true>(&mut group, &tree, length);
        bench_range::<true, false>(&mut group, &tree, length);
    }
    group.finish();
}

fn peek(c: &mut Criterion) {
    let treeindex = populated_tree(Workload::Ascending);
    let mut group = c.benchmark_group("TreeIndex: peek");
    group.throughput(Throughput::Elements(1));
    group.bench_function("u64", |b| {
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

    let treeindex: TreeIndex<[u64; 8], u64> = TreeIndex::default();
    for i in 0..KEYS {
        let mut key = [0; 8];
        key[3] = i;
        assert!(treeindex.insert_sync(key, i).is_ok());
    }
    group.bench_function("u64x8", |b| {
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
    group.finish();
}

criterion_group!(tree_index, insert_async, insert_sync, iter, range, peek);
criterion_main!(tree_index);
