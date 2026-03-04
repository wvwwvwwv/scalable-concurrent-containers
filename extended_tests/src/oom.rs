use std::alloc::{GlobalAlloc, Layout, System};
use std::any::Any;
use std::hash::Hash;
use std::panic::{UnwindSafe, catch_unwind};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize};
use std::thread::{self, ThreadId};

use scc::{Guard, HashCache, HashIndex, HashMap, Shared, TreeIndex};

use crate::SERIALIZER;

struct OOMAllocator;

unsafe impl GlobalAlloc for OOMAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // This does not work nicely in the release mode.
        panic_if(|| rand::random::<u32>().is_multiple_of(2 + PANIC_COUNT.load(Relaxed)));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn thread_id() -> u64 {
    unsafe { std::mem::transmute::<ThreadId, u64>(thread::current().id()) }
}

#[global_allocator]
static GLOBAL: OOMAllocator = OOMAllocator;

static OOM_TEST: AtomicU64 = const { AtomicU64::new(0) };
static IN_PANIC: AtomicBool = const { AtomicBool::new(false) };
static PANIC_COUNT: AtomicU32 = const { AtomicU32::new(0) };

fn panic_if<F: FnOnce() -> bool>(f: F) {
    if OOM_TEST.load(Acquire) == thread_id() && !IN_PANIC.load(Acquire) {
        IN_PANIC.swap(true, Release);
        if f() {
            IN_PANIC.swap(true, Release);
            PANIC_COUNT.fetch_add(1, Release);
            panic!("Emulation failure");
        } else {
            IN_PANIC.swap(false, Release);
        }
    }
}

pub(crate) struct ExitGuard<F: FnOnce()> {
    drop_callback: Option<F>,
}

impl<F: FnOnce()> ExitGuard<F> {
    #[inline]
    const fn new(drop_callback: F) -> Self {
        Self {
            drop_callback: Some(drop_callback),
        }
    }
}

impl<F: FnOnce()> Drop for ExitGuard<F> {
    fn drop(&mut self) {
        if let Some(f) = self.drop_callback.take() {
            f();
        }
    }
}

struct R(Box<(&'static AtomicUsize, bool)>);
impl R {
    fn new(cnt: &'static AtomicUsize, panic_free_drop: bool) -> R {
        let boxed = Box::new((cnt, panic_free_drop));
        cnt.fetch_add(1, AcqRel);
        R(boxed)
    }
}
impl Clone for R {
    fn clone(&self) -> Self {
        let boxed = Box::new((self.0.0, self.0.1));
        self.0.0.fetch_add(1, AcqRel);
        Self(boxed)
    }
}
impl Drop for R {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, AcqRel);
        panic_if(|| !self.0.1 && rand::random::<u8>().is_multiple_of(11));
    }
}

#[allow(clippy::redundant_allocation)]
struct K(usize, Box<&'static AtomicUsize>);
impl K {
    fn new(key: usize, cnt: &'static AtomicUsize) -> K {
        let boxed = Box::new(cnt);
        cnt.fetch_add(1, AcqRel);
        K(key, boxed)
    }
}
impl Clone for K {
    fn clone(&self) -> Self {
        let cnt: &'static AtomicUsize = *self.1;
        K::new(self.0, cnt)
    }
}
impl Drop for K {
    fn drop(&mut self) {
        self.1.fetch_sub(1, AcqRel);
    }
}
impl Eq for K {}
impl Hash for K {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}
impl Ord for K {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}
impl PartialEq for K {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl PartialOrd for K {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

static INST_CNT: AtomicUsize = AtomicUsize::new(0);

fn test_oom<F: FnOnce() + Send + UnwindSafe>(f: F) -> Result<(), Box<dyn Any + Send>> {
    let result = catch_unwind(|| {
        OOM_TEST.swap(thread_id(), Release);
        let _guard = ExitGuard::new(|| {
            OOM_TEST.swap(0, Release);
        });
        f();
    });
    IN_PANIC.swap(false, Release);
    result
}

fn run_test<F: FnOnce(usize)>(f: F, repeat: usize) {
    PANIC_COUNT.swap(0, Release);
    f(repeat);

    while INST_CNT.load(Acquire) != 0 {
        let _: Result<(), Box<dyn Any + Send>> = catch_unwind(|| {
            OOM_TEST.swap(thread_id(), Release);
            let _guard = ExitGuard::new(|| {
                OOM_TEST.swap(0, Release);
            });
            Guard::new().accelerate();
        });
    }
}

fn ebr(repeat: usize) {
    for _ in 0..repeat {
        let _result: Result<(), Box<dyn Any + Send>> = test_oom(|| {
            // `sdd` implementation is not ready for this: may lead to a memory leak if the
            // collector is not ready when the shared pointer is dropped.
            Guard::new().accelerate();
            let r = Shared::new(R::new(&INST_CNT, false));
            assert_ne!(INST_CNT.load(Relaxed), 0);
            drop(r);
        });
    }
}

fn hash_map_1(repeat: usize) {
    let hashmap: HashMap<K, R> = HashMap::default();
    let mut key = K::new(0, &INST_CNT);
    for k in 0..repeat {
        key.0 = k;
        let result: Result<(), Box<dyn Any + Send>> = test_oom(|| {
            hashmap
                .entry_sync(K::new(k, &INST_CNT))
                .or_insert_with(|| R::new(&INST_CNT, true));
        });
        assert_eq!(hashmap.read_sync(&key, |_, _| ()).is_some(), result.is_ok());
    }
    drop(hashmap);
}

fn hash_map_2(repeat: usize) {
    let hashmap: HashMap<K, R> = HashMap::default();
    let mut key = K::new(0, &INST_CNT);
    for k in 0..repeat {
        key.0 = k;
        let result: Result<(), Box<dyn Any + Send>> = test_oom(|| {
            let scc::hash_map::Entry::<K, R>::Vacant(entry) =
                hashmap.entry_sync(K::new(k, &INST_CNT))
            else {
                return;
            };
            entry.insert_entry(R::new(&INST_CNT, true));
        });
        assert_eq!(hashmap.read_sync(&key, |_, _| ()).is_some(), result.is_ok());
    }
    drop(hashmap);
}

fn hash_index_1(repeat: usize) {
    let hashindex: HashIndex<K, R> = HashIndex::default();
    let mut key = K::new(0, &INST_CNT);
    for k in 0..repeat {
        key.0 = k;
        let result: Result<(), Box<dyn Any + Send>> = test_oom(|| {
            hashindex
                .entry_sync(K::new(k, &INST_CNT))
                .or_insert_with(|| R::new(&INST_CNT, true));
        });
        assert_eq!(
            hashindex.peek_with(&key, |_, _| ()).is_some(),
            result.is_ok()
        );
    }
    drop(hashindex);
}

fn hash_index_2(repeat: usize) {
    let hashindex: HashIndex<K, R> = HashIndex::default();
    let mut key = K::new(0, &INST_CNT);
    for k in 0..repeat {
        key.0 = k;
        let result: Result<(), Box<dyn Any + Send>> = test_oom(|| {
            let scc::hash_index::Entry::<K, R>::Vacant(entry) =
                hashindex.entry_sync(K::new(k, &INST_CNT))
            else {
                return;
            };
            entry.insert_entry(R::new(&INST_CNT, true));
        });
        assert_eq!(
            hashindex.peek_with(&key, |_, _| ()).is_some(),
            result.is_ok()
        );
    }
    drop(hashindex);
}

fn hash_cache(repeat: usize) {
    let hashcache: HashCache<K, R> = HashCache::default();
    let mut key = K::new(0, &INST_CNT);
    for k in 0..repeat {
        key.0 = k;
        let result: Result<(), Box<dyn Any + Send>> = test_oom(|| {
            assert!(
                hashcache
                    .put_sync(K::new(k, &INST_CNT), R::new(&INST_CNT, true))
                    .is_ok()
            );
        });
        assert_eq!(hashcache.get_sync(&key).is_some(), result.is_ok());
    }
    drop(hashcache);
}

fn tree_index_1(repeat: usize) {
    let treeindex: TreeIndex<K, R> = TreeIndex::default();
    let mut key = K::new(0, &INST_CNT);
    for k in 0..repeat {
        key.0 = k;
        let result: Result<(), Box<dyn Any + Send>> = test_oom(|| {
            assert!(
                treeindex
                    .insert_sync(K::new(k, &INST_CNT), R::new(&INST_CNT, true))
                    .is_ok()
            );
        });
        assert_eq!(
            treeindex.peek_with(&key, |_, _| ()).is_some(),
            result.is_ok()
        );
    }
    drop(treeindex);
}

fn tree_index_2(repeat: usize) {
    let treeindex: TreeIndex<K, R> = TreeIndex::default();
    let mut key = K::new(0, &INST_CNT);
    for k in 0..repeat {
        assert!(
            treeindex
                .insert_sync(K::new(k, &INST_CNT), R::new(&INST_CNT, true))
                .is_ok()
        );
    }
    for k in 0..repeat {
        key.0 = k;
        let result: Result<(), Box<dyn Any + Send>> = test_oom(|| {
            treeindex.remove_sync(&key);
        });
        assert!(result.is_err() || treeindex.peek_with(&key, |_, _| ()).is_none());
    }
    drop(treeindex);
}

#[cfg_attr(miri, ignore)]
#[test]
fn oom_ebr() {
    let _guard = SERIALIZER.lock().unwrap();
    let repeat = 256;
    run_test(ebr, repeat);
}

#[cfg_attr(miri, ignore)]
#[test]
fn oom_hash_map_1() {
    let _guard = SERIALIZER.lock().unwrap();
    let repeat = 1024;
    run_test(hash_map_1, repeat);
}

#[cfg_attr(miri, ignore)]
#[test]
fn oom_hash_map_2() {
    let _guard = SERIALIZER.lock().unwrap();
    let repeat = 1024;
    run_test(hash_map_2, repeat);
}

#[cfg_attr(miri, ignore)]
#[test]
fn oom_hash_index_1() {
    let _guard = SERIALIZER.lock().unwrap();
    let repeat = 1024;
    run_test(hash_index_1, repeat);
}

#[cfg_attr(miri, ignore)]
#[test]
fn oom_hash_index_2() {
    let _guard = SERIALIZER.lock().unwrap();
    let repeat = 1024;
    run_test(hash_index_2, repeat);
}

#[cfg_attr(miri, ignore)]
#[test]
fn oom_hash_cache() {
    let _guard = SERIALIZER.lock().unwrap();
    let repeat = 1024;
    run_test(hash_cache, repeat);
}

#[cfg_attr(miri, ignore)]
#[test]
fn oom_tree_index_1() {
    let _guard = SERIALIZER.lock().unwrap();
    let repeat = 4096;
    run_test(tree_index_1, repeat);
}

#[cfg_attr(miri, ignore)]
#[test]
fn oom_tree_index_2() {
    let _guard = SERIALIZER.lock().unwrap();
    let repeat = 4096;
    run_test(tree_index_2, repeat);
}
