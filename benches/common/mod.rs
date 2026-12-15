use std::hash::Hasher;
use std::hint::black_box;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

use criterion::Bencher;
use criterion::measurement::WallTime;

pub const KEYS: u64 = 16_384;
pub const OPERATIONS: u64 = 65_536;
pub const THREADS: usize = 4;

#[derive(Default)]
pub struct CollidingHasher;
impl Hasher for CollidingHasher {
    fn finish(&self) -> u64 {
        0
    }
    fn write(&mut self, _: &[u8]) {}
}

pub fn read_phase(
    thread_id: usize,
    iterations: u64,
    offset: u64,
    read: impl Fn(u64) -> Option<u64>,
) -> (u64, u64, u64) {
    let mut sum = 0_u64;
    for _ in 0..iterations {
        for operation in 0..OPERATIONS / THREADS as u64 {
            let key = black_box((operation * THREADS as u64 + thread_id as u64) % KEYS + offset);
            if let Some(value) = read(key) {
                sum = sum.wrapping_add(value);
            }
        }
    }
    (sum, 0, 0)
}

pub fn mixed_phase(
    thread_id: usize,
    iterations: u64,
    key_count: u64,
    hot: bool,
    access: impl Fn(u64, bool) -> Option<u64>,
) -> (u64, u64, u64) {
    let (mut sum, mut reads, mut updates) = (0_u64, 0, 0);
    for _ in 0..iterations {
        for operation in 0..OPERATIONS / THREADS as u64 {
            let key = black_box(if hot {
                operation % key_count
            } else {
                (operation * THREADS as u64 + thread_id as u64) % key_count
            });
            let write = operation % 10 == 0;
            let value = access(key, write);
            if value.is_none() {
                if write {
                    updates += 1;
                } else {
                    reads += 1;
                }
            }
            sum = sum.wrapping_add(value.unwrap_or(0));
        }
    }
    (sum, reads, updates)
}

pub fn parallel(
    b: &mut Bencher<'_, WallTime>,
    work: impl Fn(usize, u64) -> (u64, u64, u64) + Sync,
) -> (u64, u64) {
    let phase = Barrier::new(THREADS + 1);
    let iterations = AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let missing_reads = AtomicU64::new(0);
    let missing_updates = AtomicU64::new(0);
    thread::scope(|scope| {
        for thread_id in 0..THREADS {
            let (phase, iterations, stop, work) = (&phase, &iterations, &stop, &work);
            let (missing_reads, missing_updates) = (&missing_reads, &missing_updates);
            scope.spawn(move || {
                let (mut reads, mut updates) = (0, 0);
                loop {
                    phase.wait();
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let (sum, phase_reads, phase_updates) =
                        work(thread_id, iterations.load(Ordering::Relaxed));
                    reads += phase_reads;
                    updates += phase_updates;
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
    (
        missing_reads.load(Ordering::Relaxed),
        missing_updates.load(Ordering::Relaxed),
    )
}
