use criterion::{Criterion, criterion_group, criterion_main};
use scc::HashCache;
use std::hint::black_box;
use std::time::Instant;

fn get_saturated(c: &mut Criterion) {
    let hashcache: HashCache<u64, u64> = HashCache::with_capacity(64, 64);
    for k in 0..256 {
        assert!(hashcache.put_sync(k, k).is_ok());
    }
    let residents: Vec<_> = (0..256)
        .filter(|key| hashcache.get_sync(key).is_some())
        .collect();
    assert_eq!(residents.len(), 64);
    for key in &residents {
        assert_eq!(*hashcache.get_sync(key).unwrap().get(), *key);
    }
    assert!(hashcache.get_sync(&256).is_none());

    let mut group = c.benchmark_group("HashCache: get, saturated");
    for (workload, hit_every) in [
        ("hits and LRU promotion", 1),
        ("misses", 0),
        ("mixed 50% hits", 2),
    ] {
        group.bench_function(workload, |b| {
            b.iter_custom(|iters| {
                let start = Instant::now();
                for i in 0..iters {
                    let key = if hit_every != 0 && i % hit_every == 0 {
                        residents[((i / hit_every) % residents.len() as u64) as usize]
                    } else {
                        256 + i % 256
                    };
                    black_box(hashcache.get_sync(black_box(&key)));
                }
                start.elapsed()
            });
        });
    }
    group.finish();
}

fn put_saturated(c: &mut Criterion) {
    let hashcache: HashCache<u64, u64> = HashCache::with_capacity(64, 64);
    for k in 0..256 {
        assert!(hashcache.put_sync(k, k).is_ok());
    }
    let mut max_key = 256;
    c.bench_function("HashCache: put, saturated", |b| {
        b.iter_custom(|iters| {
            let start = Instant::now();
            for i in max_key..(max_key + iters) {
                assert!(hashcache.put_sync(i, i).is_ok());
            }
            max_key += iters;
            start.elapsed()
        })
    });
}

criterion_group!(hash_cache, get_saturated, put_saturated);
criterion_main!(hash_cache);
