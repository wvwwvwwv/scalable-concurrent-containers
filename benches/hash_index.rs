use std::{hint::black_box, thread, time::Instant};

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use scc::{Guard, HashIndex};

fn iter_with(c: &mut Criterion) {
    c.bench_function("HashIndex: iter_with", |b| {
        b.iter_custom(|iters| {
            let hashindex: HashIndex<u64, u64> = HashIndex::with_capacity(iters as usize * 2);
            for i in 0..iters {
                assert!(hashindex.insert_sync(i, i).is_ok());
            }
            let start = Instant::now();
            let guard = Guard::new();
            let iter = hashindex.iter(&guard);
            for e in iter {
                assert_eq!(e.0, e.1);
            }
            start.elapsed()
        })
    });
}

fn peek(c: &mut Criterion) {
    c.bench_function("HashIndex: peek", |b| {
        b.iter_custom(|iters| {
            let hashindex: HashIndex<u64, u64> = HashIndex::with_capacity(iters as usize * 2);
            for i in 0..iters {
                assert!(hashindex.insert_sync(i, i).is_ok());
            }
            let start = Instant::now();
            let guard = Guard::new();
            for i in 0..iters {
                assert_eq!(hashindex.peek(&i, &guard), Some(&i));
            }
            start.elapsed()
        })
    });
}

fn peek_with(c: &mut Criterion) {
    c.bench_function("HashIndex: peek_with", |b| {
        b.iter_custom(|iters| {
            let hashindex: HashIndex<u64, u64> = HashIndex::with_capacity(iters as usize * 2);
            for i in 0..iters {
                assert!(hashindex.insert_sync(i, i).is_ok());
            }
            let start = Instant::now();
            for i in 0..iters {
                assert_eq!(hashindex.peek_with(&i, |_, v| *v == i), Some(true));
            }
            start.elapsed()
        })
    });
}

fn throughput(c: &mut Criterion) {
    let capacity: usize = 16384;
    let num_ops: u64 = 65536;
    let num_threads: usize = 4;

    let hashindex = HashIndex::with_capacity(capacity);
    for key in 0..capacity as u64 {
        assert!(hashindex.insert_sync(key, key).is_ok());
    }

    // 200us: target = 150us.
    let mut read = c.benchmark_group("read_throughput");
    read.throughput(Throughput::Elements(num_ops));
    read.bench_function("HashIndex: read, throughput", |b| {
        b.iter(|| {
            thread::scope(|scope| {
                let mut threads = Vec::with_capacity(num_threads);
                let hashmap = &hashindex;
                for thread_id in 0..num_threads {
                    threads.push(scope.spawn(move || {
                        let mut sum: u64 = 0;
                        for k in (0..num_ops / num_threads as u64)
                            .map(|k| k * num_threads as u64 + thread_id as u64)
                        {
                            if let Some(v) = hashmap.peek_with(&k, |_, v| *v) {
                                sum = sum.wrapping_add(v);
                            }
                        }
                        black_box(sum);
                    }));
                }
                for thread in threads {
                    assert!(thread.join().is_ok());
                }
            })
        });
    });
    read.finish();

    // 64ms: target = 1ms.
    let mut read_write = c.benchmark_group("read_write_throughput");
    read_write.throughput(Throughput::Elements(num_ops));
    read_write.bench_function("HashIndex: read 0.9 write 0.1, throughput", |b| {
        b.iter(|| {
            let mut sum: u64 = 0;
            for k in 0..num_ops {
                if k % 10 == 0 {
                    if let Some(mut v) = hashindex.get_sync(&k) {
                        v.update(k.wrapping_add(k));
                        sum = sum.wrapping_add(*v);
                    }
                } else if let Some(v) = hashindex.read_sync(&k, |_, v| *v) {
                    sum = sum.wrapping_add(v);
                }
            }
            black_box(sum)
        });
    });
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

criterion_group!(hash_index, iter_with, peek, peek_with, throughput);
criterion_main!(hash_index);
