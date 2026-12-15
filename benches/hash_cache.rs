use std::hint::black_box;
use std::time::Instant;

use criterion::{Criterion, criterion_group, criterion_main};
use scc::HashCache;

fn saturated_cache() -> HashCache<u64, u64> {
    let cache = HashCache::with_capacity(64, 64);
    for key in 0..256 {
        assert!(cache.put_sync(key, key).is_ok());
    }
    cache
}

fn saturated(c: &mut Criterion) {
    let cache = saturated_cache();
    let residents: Vec<_> = (0..256)
        .filter(|key| cache.get_sync(key).is_some())
        .collect();
    assert_eq!(residents.len(), 64);
    for key in &residents {
        assert_eq!(*cache.get_sync(key).unwrap().get(), *key);
    }
    assert!(cache.get_sync(&256).is_none());

    let mut group = c.benchmark_group("HashCache: saturated");
    for (name, hit_every) in [
        ("get/hits and LRU promotion", 1),
        ("get/misses", 0),
        ("get/mixed 50% hits", 2),
    ] {
        group.bench_function(name, |b| {
            b.iter_custom(|iters| {
                let start = Instant::now();
                for i in 0..iters {
                    let key = if hit_every != 0 && i % hit_every == 0 {
                        residents[((i / hit_every) % residents.len() as u64) as usize]
                    } else {
                        256 + i % 256
                    };
                    black_box(cache.get_sync(black_box(&key)));
                }
                start.elapsed()
            });
        });
    }
    let cache = saturated_cache();
    let mut max_key = 256;
    group.bench_function("put/eviction", |b| {
        b.iter_custom(|iters| {
            let start = Instant::now();
            for key in max_key..max_key + iters {
                assert!(cache.put_sync(key, key).is_ok());
            }
            max_key += iters;
            start.elapsed()
        });
    });
    group.finish();
}

criterion_group!(hash_cache, saturated);
criterion_main!(hash_cache);
