use std::hash::{BuildHasher, RandomState};

use crate::SERIALIZER;

static BUCKET_LEN: usize = 32;

#[allow(clippy::cast_precision_loss)]
fn to_f64(value: usize) -> f64 {
    value as f64
}

#[ignore = "experiment"]
#[test]
fn sample() {
    let _guard = SERIALIZER.lock().unwrap();

    let build_hasher = RandomState::new();
    for b in [
        2, 8, 32, 128, 512, 2048, 8192, 32768, 131_072, 524_288, 2_097_152,
    ] {
        let mut buckets = vec![0; b];
        for key in 0..b * BUCKET_LEN {
            #[allow(clippy::cast_possible_truncation)]
            let hash = build_hasher.hash_one(key) as usize;
            buckets[hash % b] += 1;
        }
        println!("---------------");
        let mut s = 1;
        while s < b {
            let estimation: usize = buckets.iter().take(s).sum::<usize>() * (b / s);
            println!(
                "Num buckets: {b}, sample size: {s}, entries: {}, estimation: {estimation}, accuracy: {:.4}%",
                b * BUCKET_LEN,
                (to_f64(estimation) / to_f64(b * BUCKET_LEN)) * 100.0
            );
            s *= 2;
        }
        println!("---------------");
        let c = b.trailing_zeros().next_power_of_two() as usize;
        let estimation: usize = buckets.iter().take(c).sum::<usize>() * (b / c);
        println!(
            "(Log2({b})) Num buckets: {b}, sample size: {c}, entries: {}, estimation: {estimation}, accuracy: {:.4}%",
            b * BUCKET_LEN,
            (to_f64(estimation) / to_f64(b * BUCKET_LEN)) * 100.0
        );
        let estimation: usize = buckets.iter().take(c * 2).sum::<usize>() * (b / (c * 2));
        println!(
            "(Log2({b}) * 2) Num buckets: {b}, sample size: {}, entries: {}, estimation: {estimation}, accuracy: {:.4}%",
            c * 2,
            b * BUCKET_LEN,
            (to_f64(estimation) / to_f64(b * BUCKET_LEN)) * 100.0
        );
        let fc = b.min(256);
        let estimation: usize = buckets.iter().take(fc).sum::<usize>() * (b / fc);
        println!(
            "(max(C, 256)) Num buckets: {b}, sample size: {fc}, entries: {}, estimation: {estimation}, accuracy: {:.4}%",
            b * BUCKET_LEN,
            (to_f64(estimation) / to_f64(b * BUCKET_LEN)) * 100.0
        );
    }
}

#[ignore = "experiment"]
#[test]
fn overflow() {
    let _guard = SERIALIZER.lock().unwrap();

    let build_hasher = RandomState::new();
    for b in [32, 128, 512, 2048, 8192, 32768, 131_072, 524_288, 2_097_152] {
        let resize_when = 26;
        let mut buckets: Vec<usize> = vec![0; b];
        let n = (b / 32) * resize_when * BUCKET_LEN;
        for key in 0..n {
            #[allow(clippy::cast_possible_truncation)]
            let hash = build_hasher.hash_one(key) as usize;
            buckets[hash % b] += 1;
        }
        let mut o = 0;
        let mut m = 0;
        let mut map = Vec::new();
        for c in &buckets {
            let overflow = c.saturating_sub(BUCKET_LEN);
            if overflow != 0 {
                o += 1;
                if m < overflow {
                    m = overflow;
                }
            }
            if map.len() < overflow + 1 {
                map.resize(overflow + 1, 0);
            }
            map[overflow] += 1;
        }
        println!(
            "Num buckets: {b}, ratio: {resize_when}/32, entries: {n}, overflows: {o}, max: {m}, rate: {:.4}%",
            (to_f64(o) / to_f64(b)) * 100.0
        );
        for d in map.iter().enumerate() {
            let acc: usize = map.iter().skip(d.0).sum();
            print!("{}:{} {acc} ", d.0, d.1);
        }
        println!();
    }
}
