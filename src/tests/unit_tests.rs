use std::cell::Cell;

thread_local! {
    static PANIC_ENABLED: Cell<bool> = const { Cell::new(false) };
    static PANIC_RANDOM: Cell<u64> = const { Cell::new(0x4d59_5df4_d0f3_3173) };
    static PANIC_COUNT: Cell<u64> = const { Cell::new(0) };
}

/// Emulates allocation or user-code panics.
pub(crate) fn emulate_panic() {
    if !PANIC_ENABLED.get() || std::thread::panicking() {
        return;
    }
    let mut random = PANIC_RANDOM.get();
    random ^= random << 13;
    random ^= random >> 7;
    random ^= random << 17;
    PANIC_RANDOM.set(random);
    let count = PANIC_COUNT.get();
    if random < u64::MAX / (2 + count) {
        PANIC_ENABLED.set(false);
        PANIC_COUNT.set(count + 1);
        panic!("emulated panic");
    }
}

mod emulated_panic {
    use std::cmp::Ordering;
    use std::hash::{Hash, Hasher};
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
    use std::ptr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::thread;
    use std::time::{Duration, Instant};

    use futures::executor::block_on;

    use super::{PANIC_COUNT, PANIC_ENABLED, PANIC_RANDOM, emulate_panic};
    use crate::exit_guard::ExitGuard;
    use crate::{Guard, HashCache, HashIndex, HashMap, TreeIndex, hash_index, hash_map};

    thread_local! {
        static PANIC_ON_DROP: super::Cell<*const AtomicUsize> = const { super::Cell::new(ptr::null()) };
    }

    struct Payload(Arc<AtomicUsize>);
    impl Payload {
        fn new(live: &Arc<AtomicUsize>) -> Self {
            emulate_panic();
            live.fetch_add(1, Relaxed);
            Self(live.clone())
        }
    }
    impl Clone for Payload {
        fn clone(&self) -> Self {
            Self::new(&self.0)
        }
    }
    impl Drop for Payload {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Relaxed);
            if PANIC_ON_DROP.get() == Arc::as_ptr(&self.0) {
                PANIC_ON_DROP.set(ptr::null());
                panic!("emulated destructor panic");
            }
        }
    }

    struct Key(usize, Payload);
    impl Key {
        fn new(key: usize, live: &Arc<AtomicUsize>) -> Self {
            Self(key, Payload::new(live))
        }
    }
    impl Clone for Key {
        fn clone(&self) -> Self {
            Self(self.0, self.1.clone())
        }
    }
    impl Hash for Key {
        fn hash<H: Hasher>(&self, state: &mut H) {
            emulate_panic();
            self.0.hash(state);
        }
    }
    impl PartialEq for Key {
        fn eq(&self, other: &Self) -> bool {
            emulate_panic();
            self.0 == other.0
        }
    }
    impl Eq for Key {}
    impl Ord for Key {
        fn cmp(&self, other: &Self) -> Ordering {
            emulate_panic();
            self.0.cmp(&other.0)
        }
    }
    impl PartialOrd for Key {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    fn attempt(f: impl FnOnce()) -> bool {
        assert!(!PANIC_ENABLED.replace(true));
        let _reset = ExitGuard::new((), |()| PANIC_ENABLED.set(false));
        let count = PANIC_COUNT.get();
        match catch_unwind(AssertUnwindSafe(f)) {
            Ok(()) => true,
            Err(payload) => {
                if PANIC_COUNT.get() == count {
                    resume_unwind(payload);
                }
                false
            }
        }
    }

    fn run(f: impl FnOnce(&Arc<AtomicUsize>)) {
        // Each test has its own live counter and thread-local injection state.
        PANIC_COUNT.set(0);
        PANIC_RANDOM.set(0x4d59_5df4_d0f3_3173);
        let live = Arc::new(AtomicUsize::new(0));
        f(&live);
        assert!(!PANIC_ENABLED.get());
        assert!(PANIC_COUNT.get() > 0, "no injected panics");
        let deadline = Instant::now() + Duration::from_secs(10);
        while live.load(Relaxed) != 0 && Instant::now() < deadline {
            Guard::new().accelerate();
            thread::yield_now();
        }
        assert_eq!(live.load(Relaxed), 0, "leaked keys or values");
    }

    macro_rules! hash_entry_test {
        ($name:ident, $container:ident, $vacant:path, $explicit:expr) => {
            #[test]
            fn $name() {
                for asynchronous in [false, true] {
                    run(|live| {
                        let table = $container::<Key, Payload>::default();
                        let mut key = Key::new(0, live);
                        let max_key = if cfg!(miri) { 64 } else { 1024 };
                        let mut inserted = [false; 1024];
                        for (k, expected) in inserted.iter_mut().enumerate().take(max_key) {
                            key.0 = k;
                            let success = attempt(|| {
                                let entry = if asynchronous {
                                    block_on(table.entry_async(Key::new(k, live)))
                                } else {
                                    table.entry_sync(Key::new(k, live))
                                };
                                if $explicit {
                                    let $vacant(entry) = entry else {
                                        panic!("unexpected occupied entry");
                                    };
                                    entry.insert_entry(Payload::new(live));
                                } else {
                                    entry.or_insert_with(|| Payload::new(live));
                                }
                            });
                            *expected = success;
                            assert_eq!(table.read_sync(&key, |_, _| ()).is_some(), success);
                        }
                        // Failed cloning must leave the original table unchanged.
                        attempt(|| drop(table.clone()));
                        for (k, expected) in inserted.into_iter().enumerate().take(max_key) {
                            key.0 = k;
                            attempt(|| {
                                table.read_sync(&key, |_, _| emulate_panic());
                            });
                            attempt(|| {
                                table.remove_if_sync(&key, |_| {
                                    emulate_panic();
                                    false
                                });
                            });
                            assert_eq!(table.read_sync(&key, |_, _| ()).is_some(), expected);
                        }
                    });
                }
            }
        };
    }

    hash_entry_test!(hash_map_entry, HashMap, hash_map::Entry::Vacant, false);
    hash_entry_test!(
        hash_map_insert_entry,
        HashMap,
        hash_map::Entry::Vacant,
        true
    );
    hash_entry_test!(
        hash_index_entry,
        HashIndex,
        hash_index::Entry::Vacant,
        false
    );
    hash_entry_test!(
        hash_index_insert_entry,
        HashIndex,
        hash_index::Entry::Vacant,
        true
    );

    #[test]
    fn retain_drop_panic() {
        macro_rules! check {
            ($table:expr, $insert:ident) => {
                for asynchronous in [false, true] {
                    for key_drop in [false, true] {
                        let keys = Arc::new(AtomicUsize::new(0));
                        let values = Arc::new(AtomicUsize::new(0));
                        let table = $table;
                        for k in 0..16 {
                            assert!(
                                table
                                    .$insert(Key::new(k, &keys), Payload::new(&values))
                                    .is_ok()
                            );
                        }
                        PANIC_ON_DROP.set(Arc::as_ptr(if key_drop { &keys } else { &values }));
                        let result = catch_unwind(AssertUnwindSafe(|| {
                            if asynchronous {
                                block_on(table.retain_async(|k, _| k.0 != 0));
                            } else {
                                table.retain_sync(|k, _| k.0 != 0);
                            }
                        }));
                        PANIC_ON_DROP.set(ptr::null());
                        assert!(result.is_err());
                        assert_eq!(table.len(), 15);
                        for k in 0..16 {
                            assert_eq!(table.contains_sync(&Key::new(k, &keys)), k != 0);
                        }
                        assert!(
                            table
                                .$insert(Key::new(0, &keys), Payload::new(&values))
                                .is_ok()
                        );
                        table.retain_sync(|_, _| false);
                        assert!(table.is_empty());
                    }
                }
            };
        }
        check!(HashMap::<Key, Payload>::with_capacity(64), insert_sync);
        check!(HashCache::<Key, Payload>::with_capacity(64, 64), put_sync);
    }

    #[test]
    fn hash_cache() {
        for asynchronous in [false, true] {
            run(|live| {
                let cache = HashCache::<Key, Payload>::default();
                let mut key = Key::new(0, live);
                let max_key = if cfg!(miri) { 64 } else { 1024 };
                for k in 0..max_key {
                    key.0 = k;
                    let success = attempt(|| {
                        let result = if asynchronous {
                            block_on(cache.put_async(Key::new(k, live), Payload::new(live)))
                        } else {
                            cache.put_sync(Key::new(k, live), Payload::new(live))
                        };
                        assert!(result.is_ok());
                    });
                    assert_eq!(cache.get_sync(&key).is_some(), success);
                }
            });
        }
    }

    #[test]
    fn tree_index_insert() {
        for asynchronous in [false, true] {
            run(|live| {
                let tree = TreeIndex::<Key, Payload>::default();
                let mut key = Key::new(0, live);
                let max_key = if cfg!(miri) { 64 } else { 4096 };
                let mut inserted = [false; 4096];
                // Visit each key once in a nonmonotonic order.
                for i in 0..max_key {
                    let k = (i * 2053) % max_key;
                    key.0 = k;
                    let success = attempt(|| {
                        let result = if asynchronous {
                            block_on(tree.insert_async(Key::new(k, live), Payload::new(live)))
                        } else {
                            tree.insert_sync(Key::new(k, live), Payload::new(live))
                        };
                        assert!(result.is_ok());
                    });
                    inserted[k] = success;
                    assert_eq!(tree.peek_with(&key, |_, _| ()).is_some(), success);
                }
                for (k, expected) in inserted.into_iter().enumerate().take(max_key) {
                    key.0 = k;
                    assert_eq!(tree.peek_with(&key, |_, _| ()).is_some(), expected);
                }
            });
        }
    }

    #[test]
    fn tree_index_remove() {
        for asynchronous in [false, true] {
            run(|live| {
                let tree = TreeIndex::<Key, Payload>::default();
                let mut key = Key::new(0, live);
                let max_key = if cfg!(miri) { 64 } else { 4096 };
                for k in 0..max_key {
                    assert!(
                        tree.insert_sync(Key::new(k, live), Payload::new(live))
                            .is_ok()
                    );
                }
                for k in 0..max_key {
                    key.0 = k;
                    let success = attempt(|| {
                        if asynchronous {
                            block_on(tree.remove_async(&key));
                        } else {
                            tree.remove_sync(&key);
                        }
                    });
                    assert!(!success || tree.peek_with(&key, |_, _| ()).is_none());
                }
                // Finish failed removals with injection disabled, checking the tree remains usable.
                for k in 0..max_key {
                    key.0 = k;
                    tree.remove_sync(&key);
                    assert!(tree.peek_with(&key, |_, _| ()).is_none());
                }
                assert!(tree.is_empty());
            });
        }
    }
}

mod common {
    use std::fmt::Debug;
    use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::thread::panicking;

    use futures::executor::block_on;
    use sdd::AtomicRaw;

    use crate::exit_guard::ExitGuard;
    use crate::hash_table::HashTable;
    use crate::hash_table::bucket::{CACHE, DoublyLinkedList, LruList, Writer};
    use crate::hash_table::bucket::{EntryPtr, MAP};
    use crate::hash_table::bucket_array::BucketArray;
    use crate::{Equivalent, HashCache, HashIndex, HashMap, HashSet, TreeIndex};

    #[test]
    fn relocation_panic() {
        static PANIC: AtomicBool = AtomicBool::new(false);
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        struct Key(usize);
        impl PartialEq for Key {
            fn eq(&self, other: &Self) -> bool {
                assert!(!panicking(), "equality during rollback");
                self.0 == other.0
            }
        }
        impl Eq for Key {}

        impl Hash for Key {
            fn hash<H: Hasher>(&self, state: &mut H) {
                if PANIC.load(Relaxed) {
                    assert_ne!(self.0, 40, "hash panic during relocation");
                }
                0_usize.hash(state);
            }
        }

        macro_rules! check {
            ($container:ident) => {{
                let table = $container::<Key, R>::with_capacity(8192);
                for key in 0..81 {
                    assert!(table.insert_sync(Key(key), R::new(&INST_CNT)).is_ok());
                }
                let reservation = table.reserve(table.capacity()).unwrap();
                PANIC.store(true, Relaxed);
                let result = catch_unwind(AssertUnwindSafe(|| {
                    table.read_sync(&Key(0), |_, _| ());
                }));
                PANIC.store(false, Relaxed);
                assert!(result.is_err());
                assert_eq!(INST_CNT.load(Relaxed), 81);
                for key in 0..81 {
                    assert!(table.read_sync(&Key(key), |_, _| ()).is_some());
                }
                assert_eq!(table.len(), 81);
                drop(reservation);
                drop(table);
                assert_eq!(INST_CNT.load(Relaxed), 0);
            }};
        }

        check!(HashMap);
        check!(HashIndex);
    }

    #[test]
    fn cache_relocation_panic() {
        static PANIC: AtomicBool = AtomicBool::new(false);
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);
        #[derive(Default)]
        struct ZeroHasher;
        impl Hasher for ZeroHasher {
            fn finish(&self) -> u64 {
                0
            }
            fn write(&mut self, _: &[u8]) {}
        }
        struct Key(usize);
        impl PartialEq for Key {
            fn eq(&self, other: &Self) -> bool {
                assert!(!panicking(), "equality during rollback");
                self.0 == other.0
            }
        }
        impl Eq for Key {}
        impl Hash for Key {
            fn hash<H: Hasher>(&self, state: &mut H) {
                if PANIC.load(Relaxed) {
                    assert_ne!(self.0, 40, "cache relocation panic");
                }
                0_usize.hash(state);
            }
        }
        let cache = HashCache::with_hasher(BuildHasherDefault::<ZeroHasher>::default());
        let old = BucketArray::<Key, R, DoublyLinkedList, CACHE>::alloc(64, AtomicRaw::null());
        let current = BucketArray::<Key, R, DoublyLinkedList, CACHE>::alloc(256, AtomicRaw::null());
        {
            let source = Writer::lock_sync(old.bucket(0)).unwrap();
            for key in 0..81 {
                source.insert(old.data_block(0), 0, (Key(key), R::new(&INST_CNT)));
            }
        }
        PANIC.store(true, Relaxed);
        let result = catch_unwind(AssertUnwindSafe(|| {
            let source = Writer::lock_sync(old.bucket(0)).unwrap();
            cache.relocate_bucket_sync::<false>(&current, &old, 0, source);
        }));
        PANIC.store(false, Relaxed);
        assert!(result.is_err());
        assert_eq!(old.bucket(0).len(), 81);
        assert_eq!(current.bucket(0).len(), 0);
        assert_eq!(INST_CNT.load(Relaxed), 81);
        let source = Writer::lock_sync(old.bucket(0)).unwrap();
        assert!(cache.relocate_bucket_sync::<false>(&current, &old, 0, source));
        assert_eq!(current.bucket(0).len(), 81);
        {
            let target = Writer::lock_sync(current.bucket(0)).unwrap();
            for key in 0..81 {
                assert!(
                    target
                        .get_entry_ptr(current.data_block(0), &Key(key), 0)
                        .is_valid()
                );
            }
        }
        unsafe {
            current.drop_in_place();
            old.drop_in_place();
        }
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn shrink_relocation_rollback() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);
        struct Key(usize);
        impl PartialEq for Key {
            fn eq(&self, other: &Self) -> bool {
                assert!(!panicking(), "equality during rollback");
                self.0 == other.0
            }
        }
        impl Eq for Key {}
        impl Hash for Key {
            fn hash<H: Hasher>(&self, state: &mut H) {
                0_usize.hash(state);
            }
        }
        fn check<H: BuildHasher, L: LruList, const TYPE: char>(
            table: &impl HashTable<Key, R, H, L, TYPE>,
        ) {
            let old = BucketArray::<Key, R, L, TYPE>::alloc(256, AtomicRaw::null());
            let current = BucketArray::<Key, R, L, TYPE>::alloc(64, AtomicRaw::null());
            {
                let source = Writer::lock_sync(old.bucket(0)).unwrap();
                for key in 100..141 {
                    source.insert(old.data_block(0), 0, (Key(key), R::new(&INST_CNT)));
                }
            }
            let source = Writer::lock_sync(old.bucket(0)).unwrap();
            assert!(table.relocate_bucket_sync::<false>(&current, &old, 0, source));
            {
                let target = Writer::lock_sync(current.bucket(0)).unwrap();
                for key in 108..116 {
                    let mut entry = target.get_entry_ptr(current.data_block(0), &Key(key), 0);
                    drop(target.remove(current.data_block(0), &mut entry));
                }
                assert_eq!(target.len(), 33);
            }
            {
                let source = Writer::lock_sync(old.bucket(1)).unwrap();
                for key in 0..64 {
                    source.insert(old.data_block(1), 0, (Key(key), R::new(&INST_CNT)));
                }
            }
            let result = catch_unwind(AssertUnwindSafe(|| {
                let source = Writer::lock_sync(old.bucket(1)).unwrap();
                let target = Writer::lock_sync(current.bucket(0)).unwrap();
                let _rollback = ExitGuard::new(target.begin_relocation(), |state| {
                    target.discard_relocated(&state);
                });
                let mut entry = EntryPtr::null();
                for _ in 0..20 {
                    assert!(entry.find_next(&source));
                    target.insert_from(current.data_block(0), 0, old.data_block(1), &entry);
                }
                assert_eq!(target.len(), 53);
                // Inject failure at a between-entry boundary.
                panic!("second source migration failed");
            }));
            assert!(result.is_err());
            assert_eq!(old.bucket(1).len(), 64);
            assert_eq!(current.bucket(0).len(), 33);
            assert_eq!(INST_CNT.load(Relaxed), 97);
            if TYPE == CACHE {
                let target = Writer::lock_sync(current.bucket(0)).unwrap();
                for key in 108..116 {
                    let entry =
                        target.insert(current.data_block(0), 0, (Key(key), R::new(&INST_CNT)));
                    target.update_lru_tail(&entry);
                }
                for key in (100..108).chain(116..132) {
                    let entry = target.get_entry_ptr(current.data_block(0), &Key(key), 0);
                    target.update_lru_tail(&entry);
                }
                let evicted = target.evict_lru_head(current.data_block(0)).unwrap();
                assert_eq!(evicted.0.0, 108);
                drop(evicted);
            }
            let source = Writer::lock_sync(old.bucket(1)).unwrap();
            assert!(table.relocate_bucket_sync::<false>(&current, &old, 1, source));
            assert_eq!(
                current.bucket(0).len(),
                if TYPE == CACHE { 104 } else { 97 }
            );
            {
                let target = Writer::lock_sync(current.bucket(0)).unwrap();
                for key in 0..64 {
                    assert!(
                        target
                            .get_entry_ptr(current.data_block(0), &Key(key), 0)
                            .is_valid()
                    );
                }
                for key in 100..141 {
                    if (108..116).contains(&key) {
                        continue;
                    }
                    assert!(
                        target
                            .get_entry_ptr(current.data_block(0), &Key(key), 0)
                            .is_valid()
                    );
                }
            }
            unsafe {
                current.drop_in_place();
                old.drop_in_place();
            }
            assert_eq!(INST_CNT.load(Relaxed), 0);
        }
        check::<_, (), MAP>(&HashMap::new());
        check::<_, DoublyLinkedList, CACHE>(&HashCache::new());
    }

    #[test]
    fn equivalent() {
        let map = HashMap::<EqTest, usize>::default();
        let index = HashIndex::<EqTest, usize>::default();
        let cache = HashCache::<EqTest, usize>::default();
        let set = HashSet::<EqTest>::default();
        assert!(map.insert_sync(EqTest("HELLO".to_owned(), 1), 1).is_ok());
        assert!(index.insert_sync(EqTest("HELLO".to_owned(), 1), 1).is_ok());
        assert!(cache.put_sync(EqTest("HELLO".to_owned(), 1), 1).is_ok());
        assert!(set.insert_sync(EqTest("HELLO".to_owned(), 1)).is_ok());
        check_equivalent(|key| map.contains_sync(key));
        check_equivalent(|key| index.contains(key));
        check_equivalent(|key| cache.contains_sync(key));
        check_equivalent(|key| set.contains_sync(key));
    }

    pub fn check_equality<T: Default + Debug + PartialEq>(
        insert: impl Fn(&T, &str, usize),
        remove: impl Fn(&T, &str),
    ) {
        let first = T::default();
        let second = T::default();
        assert_eq!(first, second);
        insert(&first, "Hi", 1);
        assert_ne!(first, second);
        insert(&second, "Hello", 2);
        assert_ne!(first, second);
        insert(&first, "Hello", 2);
        assert_ne!(first, second);
        insert(&second, "Hi", 1);
        assert_eq!(first, second);
        remove(&first, "Hi");
        assert_ne!(first, second);
    }

    fn check_equivalent(contains: impl Fn(&str) -> bool) {
        assert!(!contains("NO"));
        assert!(contains("HELLO"));
    }

    enum DropTable {
        Map(HashMap<usize, R>),
        Index(HashIndex<usize, R>),
        Cache(HashCache<usize, R>),
        Tree(TreeIndex<usize, R>),
    }

    async fn check_insert_drop(count: &'static AtomicUsize, size: usize, asynchronous: bool) {
        for table in [
            DropTable::Map(HashMap::default()),
            DropTable::Index(HashIndex::default()),
            DropTable::Cache(HashCache::default()),
            DropTable::Tree(TreeIndex::default()),
        ] {
            for key in 0..size {
                let value = R::new(count);
                let inserted = match (&table, asynchronous) {
                    (DropTable::Map(map), false) => map.insert_sync(key, value).is_ok(),
                    (DropTable::Map(map), true) => map.insert_async(key, value).await.is_ok(),
                    (DropTable::Index(index), false) => index.insert_sync(key, value).is_ok(),
                    (DropTable::Index(index), true) => index.insert_async(key, value).await.is_ok(),
                    (DropTable::Cache(cache), false) => cache.put_sync(key, value).is_ok(),
                    (DropTable::Cache(cache), true) => cache.put_async(key, value).await.is_ok(),
                    (DropTable::Tree(tree), false) => tree.insert_sync(key, value).is_ok(),
                    (DropTable::Tree(tree), true) => tree.insert_async(key, value).await.is_ok(),
                };
                assert!(inserted);
            }
            let entries = match &table {
                DropTable::Map(map) => map.len(),
                DropTable::Index(index) => index.len(),
                DropTable::Cache(cache) => cache.len(),
                DropTable::Tree(tree) => tree.len(),
            };
            if matches!(&table, DropTable::Cache(_)) {
                assert!(entries <= size);
            } else {
                assert_eq!(entries, size);
            }
            if matches!(&table, DropTable::Index(_) | DropTable::Tree(_)) {
                assert!(count.load(Relaxed) >= entries);
            } else {
                assert_eq!(count.load(Relaxed), entries);
            }
            drop(table);
            assert_eq!(count.load(Relaxed), 0);
        }
    }

    #[test]
    fn insert_drop_sync() {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        block_on(check_insert_drop(&COUNT, 256, false));
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn insert_drop_async() {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        check_insert_drop(&COUNT, 1024, true).await;
    }

    pub struct LocalRef<'a>(&'a AtomicUsize);

    impl<'a> LocalRef<'a> {
        pub fn new(count: &'a AtomicUsize) -> Self {
            count.fetch_add(1, Relaxed);
            Self(count)
        }
    }

    impl Drop for LocalRef<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Relaxed);
        }
    }

    pub struct R(pub &'static AtomicUsize);
    impl R {
        pub fn new(cnt: &'static AtomicUsize) -> R {
            cnt.fetch_add(1, Relaxed);
            R(cnt)
        }
    }
    impl Clone for R {
        fn clone(&self) -> Self {
            self.0.fetch_add(1, Relaxed);
            R(self.0)
        }
    }
    impl Drop for R {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Relaxed);
        }
    }

    #[derive(Debug)]
    pub struct MaybeEq(pub u64, pub u64);
    impl Eq for MaybeEq {}
    impl Hash for MaybeEq {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.0.hash(state);
        }
    }
    impl PartialEq for MaybeEq {
        fn eq(&self, other: &Self) -> bool {
            self.0 == other.0
        }
    }

    #[derive(Debug, Eq, PartialEq)]
    pub struct EqTest(pub String, pub usize);

    impl Equivalent<EqTest> for str {
        fn equivalent(&self, key: &EqTest) -> bool {
            key.0.eq(self)
        }
    }

    impl Hash for EqTest {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.0.hash(state);
        }
    }
}

mod hashmap {
    use std::collections::BTreeSet;
    use std::future::Future;
    use std::hash::{Hash, Hasher};
    use std::mem::size_of;
    use std::panic::{AssertUnwindSafe, RefUnwindSafe, UnwindSafe, catch_unwind};
    use std::rc::Rc;
    use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
    use std::sync::atomic::{AtomicU64, AtomicUsize};
    use std::sync::{Arc, Barrier};
    use std::task::Context;
    use std::thread;
    use std::time::Duration;

    use futures::future::join_all;
    use futures::task::noop_waker_ref;
    use proptest::prelude::*;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    use tokio::sync::Barrier as AsyncBarrier;
    use tokio::task::{spawn as spawn_task, yield_now};

    use super::common::{LocalRef as L, MaybeEq, R, check_equality};
    use crate::data_block::DataBlock;
    use crate::hash_map::{self, Entry, ReplaceResult, Reserve};
    use crate::hash_table::HashTable;
    use crate::hash_table::bucket::{
        BUCKET_LEN, CACHE, DoublyLinkedList, INDEX, LruList, MAP, Writer,
    };
    use crate::hash_table::bucket_array::BucketArray;
    use crate::utils::AsyncGuard;
    use crate::{HashCache, HashIndex, HashMap, HashSet, TreeIndex};
    use sdd::AtomicRaw;

    static_assertions::assert_eq_size!(DataBlock<u8, u64, 32>, [u64; 36]);
    static_assertions::assert_eq_size!(Option<Writer<usize, usize, (), MAP>>, usize);
    static_assertions::assert_impl_all!(AsyncGuard: Send, Sync);
    static_assertions::assert_eq_size!(AsyncGuard, usize);
    static_assertions::assert_not_impl_any!(HashMap<Rc<String>, Rc<String>>: Send, Sync);
    static_assertions::assert_not_impl_any!(hash_map::Entry<Rc<String>, Rc<String>>: Send, Sync);
    static_assertions::assert_impl_all!(HashMap<String, String>: Send, Sync, RefUnwindSafe, UnwindSafe);
    static_assertions::assert_impl_all!(Reserve<String, String>: Send, Sync, UnwindSafe);
    static_assertions::assert_not_impl_any!(HashMap<String, *const String>: Send, Sync);
    static_assertions::assert_not_impl_any!(Reserve<String, *const String>: Send, Sync);
    static_assertions::assert_impl_all!(hash_map::OccupiedEntry<String, String>: Send, Sync);
    static_assertions::assert_not_impl_any!(hash_map::OccupiedEntry<String, *const String>: Send, Sync, RefUnwindSafe, UnwindSafe);
    static_assertions::assert_impl_all!(hash_map::VacantEntry<String, String>: Send, Sync);
    static_assertions::assert_not_impl_any!(hash_map::VacantEntry<String, *const String>: Send, Sync, RefUnwindSafe, UnwindSafe);

    struct Data {
        data: usize,
        checker: Arc<AtomicUsize>,
    }

    impl Data {
        fn new(data: usize, checker: Arc<AtomicUsize>) -> Data {
            checker.fetch_add(1, Relaxed);
            Data { data, checker }
        }
    }

    impl Clone for Data {
        fn clone(&self) -> Self {
            Data::new(self.data, self.checker.clone())
        }
    }

    impl Drop for Data {
        fn drop(&mut self) {
            self.checker.fetch_sub(1, Relaxed);
        }
    }

    impl Eq for Data {}

    impl Hash for Data {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.data.hash(state);
        }
    }

    impl PartialEq for Data {
        fn eq(&self, other: &Self) -> bool {
            self.data == other.data
        }
    }

    #[test]
    fn relocate_bucket_async_laziness() {
        fn assert_send(_: &impl Send) {}

        for populated in [false, true] {
            let hashmap = HashMap::<usize, usize>::default();
            let old =
                BucketArray::<usize, usize, (), MAP>::alloc(BUCKET_LEN * 2, AtomicRaw::null());
            let current =
                BucketArray::<usize, usize, (), MAP>::alloc(BUCKET_LEN * 8, AtomicRaw::null());
            let old_writer = Writer::lock_sync(old.bucket(0)).unwrap();
            if populated {
                old_writer.insert(old.data_block(0), 0, (0, 0));
            }
            let async_guard = AsyncGuard::default();
            let future = hashmap.relocate_bucket_async(&current, &old, 0, old_writer, &async_guard);
            assert_send(&future);
            assert!(!async_guard.has_guard());
            assert_eq!(old.bucket(0).len(), usize::from(populated));
            drop(future);

            assert!(!async_guard.has_guard());
            assert!(Writer::try_lock(old.bucket(0)).unwrap().is_some());
            assert_eq!(old.bucket(0).len(), usize::from(populated));
            for i in 0..current.len() {
                assert_eq!(current.bucket(i).len(), 0);
                assert!(Writer::try_lock(current.bucket(i)).unwrap().is_some());
            }
        }
    }

    #[test]
    fn async_rehash_cancellation() {
        type Map = HashMap<usize, usize, std::hash::BuildHasherDefault<fnv::FnvHasher>>;
        fn assert_send(_: &impl Send) {}

        for incremental in [false, true] {
            for blocked_index in 0..=4 {
                let hashmap = Map::with_capacity_and_hasher(
                    BUCKET_LEN * 8,
                    std::hash::BuildHasherDefault::default(),
                );
                let guard = crate::Guard::new();
                let current = hashmap.get_or_create_array(&guard);
                let old =
                    BucketArray::<usize, usize, (), MAP>::alloc(BUCKET_LEN * 2, AtomicRaw::null());
                current.linked_array_var().store(old.into_raw(), Release);
                let old = current.linked_array(&guard).unwrap();
                let key = (0..1024)
                    .find(|key| old.bucket_index(hashmap.hash(key)) == 0)
                    .unwrap();
                let writer = Writer::lock_sync(old.bucket(0)).unwrap();
                writer.insert(old.data_block(0), hashmap.hash(&key), (key, key));
                drop(writer);
                let async_guard = AsyncGuard::default();
                let rehash = || {
                    let dedup = hashmap.dedup_bucket_async(current, 0, &async_guard);
                    let rehash = hashmap.incremental_rehash_async(current, &async_guard);
                    assert_send(&dedup);
                    assert_send(&rehash);
                    async move {
                        if incremental {
                            rehash.await
                        } else {
                            dedup.await
                        }
                    }
                };

                drop(rehash());
                assert!(!async_guard.has_guard());
                assert_eq!(old.rehashing_metadata().load(Relaxed), 0);
                let blocked_bucket = if blocked_index == 0 {
                    old.bucket(0)
                } else {
                    current.bucket(blocked_index - 1)
                };
                let blocker = Writer::lock_sync(blocked_bucket).unwrap();
                let mut future = Box::pin(rehash());
                let mut context = Context::from_waker(noop_waker_ref());
                assert!(future.as_mut().poll(&mut context).is_pending());
                if incremental {
                    assert_ne!(old.rehashing_metadata().load(Relaxed), 0);
                }
                drop(future);
                drop(blocker);

                // Both paths relocate buckets: cancellation must release every acquired lock.
                assert_eq!(old.rehashing_metadata().load(Relaxed), 0);
                assert!(current.has_linked_array());
                assert!(Writer::try_lock(old.bucket(0)).unwrap().is_some());
                assert_eq!(old.bucket(0).len(), 1);
                for i in 0..4 {
                    assert!(Writer::try_lock(current.bucket(i)).unwrap().is_some());
                    assert_eq!(current.bucket(i).len(), 0);
                }

                assert!(futures::executor::block_on(rehash()));
                assert!(Writer::try_lock(old.bucket(0)).unwrap().is_none());
                if incremental {
                    assert!(!current.has_linked_array());
                    assert!(Map::start_incremental_rehash(old).is_none());
                }
                assert_eq!(hashmap.read_sync(&key, |_, value| *value), Some(key));
            }
        }
    }

    #[test]
    fn dedup_bucket_async_revalidation() {
        let hashmap = HashMap::<usize, usize>::with_capacity(BUCKET_LEN * 8);
        let guard = crate::Guard::new();
        let current = hashmap.get_or_create_array(&guard);
        let stale = BucketArray::<usize, usize, (), MAP>::alloc(BUCKET_LEN * 2, AtomicRaw::null());
        let async_guard = AsyncGuard::default();
        assert!(!futures::executor::block_on(hashmap.dedup_bucket_async(
            &stale,
            0,
            &async_guard
        )));

        current.linked_array_var().store(stale.into_raw(), Release);
        let old = current.linked_array(&guard).unwrap();
        let blocker = Writer::lock_sync(old.bucket(0)).unwrap();
        let mut future = Box::pin(hashmap.dedup_bucket_async(current, 0, &async_guard));
        let mut context = Context::from_waker(noop_waker_ref());
        assert!(future.as_mut().poll(&mut context).is_pending());
        assert!(!async_guard.has_guard());
        assert!(hashmap.relocate_bucket_sync::<false>(current, old, 0, blocker));

        // A killed bucket after suspension must force a retry, not accept a stale reference.
        assert!(!futures::executor::block_on(future));
        assert!(futures::executor::block_on(hashmap.dedup_bucket_async(
            current,
            0,
            &async_guard
        )));
    }

    #[test]
    fn async_writer_acquisition() {
        fn assert_send(_: &impl Send) {}

        fn check<T, H, L: LruList, const TYPE: char>(table: &T)
        where
            T: HashTable<usize, usize, H, L, TYPE>,
            H: std::hash::BuildHasher,
        {
            let guard = crate::Guard::new();
            drop(table.writer_async(0));
            drop(table.optional_writer_async(0));
            assert!(table.array(&guard).is_none());
            assert!(futures::executor::block_on(table.optional_writer_async(0)).is_none());
            assert!(table.array(&guard).is_none());

            let locked = futures::executor::block_on(table.writer_async(0));
            let array = table.array(&guard).unwrap();
            assert_eq!(locked.bucket_index, 0);
            assert!(std::ptr::eq(locked.array(), array));
            assert_eq!(locked.data_block, array.data_block(0));
            let mut optional = Box::pin(table.optional_writer_async(0));
            let mut context = Context::from_waker(noop_waker_ref());
            assert!(optional.as_mut().poll(&mut context).is_pending());
            drop(optional);
            drop(locked);
            assert!(Writer::try_lock(array.bucket(0)).unwrap().is_some());

            let locked = futures::executor::block_on(table.optional_writer_async(0)).unwrap();
            assert_eq!(locked.bucket_index, 0);
            assert!(std::ptr::eq(locked.array(), array));
        }

        let map = HashMap::<usize, usize>::default();
        assert_send(&map.writer_async(0));
        assert_send(&map.optional_writer_async(0));
        check::<_, _, (), MAP>(&map);
        let index = HashIndex::<usize, usize>::default();
        assert_send(&index.writer_async(0));
        assert_send(&index.optional_writer_async(0));
        check::<_, _, (), INDEX>(&index);
        let cache = HashCache::<usize, usize>::default();
        assert_send(&cache.writer_async(0));
        assert_send(&cache.optional_writer_async(0));
        check::<_, _, DoublyLinkedList, CACHE>(&cache);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn async_reader_laziness_and_cancellation() {
        struct Query(usize, Arc<AtomicUsize>);
        impl crate::Equivalent<usize> for Query {
            fn equivalent(&self, key: &usize) -> bool {
                self.0 == *key
            }
        }
        impl Hash for Query {
            fn hash<H: Hasher>(&self, state: &mut H) {
                let count = self.1.fetch_add(1, Relaxed);
                assert_ne!(count, usize::MAX, "hash panic");
                self.0.hash(state);
            }
        }
        struct Capture(Arc<AtomicUsize>);
        impl Drop for Capture {
            fn drop(&mut self) {
                self.0.fetch_add(1, Relaxed);
            }
        }
        fn callback(
            calls: &Arc<AtomicUsize>,
            drops: &Arc<AtomicUsize>,
        ) -> impl FnOnce(&usize, &usize) -> usize {
            let calls = calls.clone();
            let capture = Capture(drops.clone());
            move |_, value| {
                calls.fetch_add(1, Relaxed);
                drop(capture);
                *value
            }
        }
        fn assert_send(_: &impl Send) {}

        fn check<T, H, L: LruList, const TYPE: char>(table: &T)
        where
            T: HashTable<usize, usize, H, L, TYPE>,
            H: std::hash::BuildHasher,
        {
            let hashes = Arc::new(AtomicUsize::new(0));
            let calls = Arc::new(AtomicUsize::new(0));
            let drops = Arc::new(AtomicUsize::new(0));
            let query = Query(0, hashes.clone());
            let guard = crate::Guard::new();
            let future = table.reader_async(&query, callback(&calls, &drops));
            assert_eq!(hashes.load(Relaxed), 0);
            assert_eq!(drops.load(Relaxed), 0);
            drop(future);
            assert_eq!(hashes.load(Relaxed), 0);
            assert_eq!(calls.load(Relaxed), 0);
            assert_eq!(drops.load(Relaxed), 1);
            assert!(table.array(&guard).is_none());

            assert_eq!(
                futures::executor::block_on(table.reader_async(&query, callback(&calls, &drops))),
                None
            );
            assert_eq!(hashes.load(Relaxed), 1);
            assert_eq!(calls.load(Relaxed), 0);
            assert_eq!(drops.load(Relaxed), 2);
            assert!(table.array(&guard).is_none());

            let array = table.get_or_create_array(&guard);
            let hash = table.hash(&0_usize);
            let index = array.bucket_index(hash);
            let bucket = array.bucket(index);
            let blocker = Writer::lock_sync(bucket).unwrap();
            blocker.insert(array.data_block(index), hash, (0, 7));
            let mut future = Box::pin(table.reader_async(&query, callback(&calls, &drops)));
            let mut context = Context::from_waker(noop_waker_ref());
            assert!(future.as_mut().poll(&mut context).is_pending());
            assert!(future.as_mut().poll(&mut context).is_pending());
            assert_eq!(hashes.load(Relaxed), 2);
            assert_eq!(calls.load(Relaxed), 0);
            assert_eq!(drops.load(Relaxed), 2);
            drop(future);
            assert_eq!(drops.load(Relaxed), 3);
            let mut resumed = Box::pin(table.reader_async(&query, callback(&calls, &drops)));
            assert!(resumed.as_mut().poll(&mut context).is_pending());
            assert_eq!(hashes.load(Relaxed), 3);
            drop(blocker);
            assert_eq!(futures::executor::block_on(resumed), Some(7));
            assert!(Writer::try_lock(bucket).unwrap().is_some());
            assert_eq!(hashes.load(Relaxed), 3);
            assert_eq!(calls.load(Relaxed), 1);
            assert_eq!(drops.load(Relaxed), 4);

            assert_eq!(
                futures::executor::block_on(table.reader_async(&query, callback(&calls, &drops))),
                Some(7)
            );
            assert_eq!(hashes.load(Relaxed), 4);
            assert_eq!(calls.load(Relaxed), 2);
            assert_eq!(drops.load(Relaxed), 5);
            let missing = Query(1, hashes.clone());
            assert_eq!(
                futures::executor::block_on(table.reader_async(&missing, callback(&calls, &drops))),
                None
            );
            assert_eq!(hashes.load(Relaxed), 5);
            assert_eq!(calls.load(Relaxed), 2);
            assert_eq!(drops.load(Relaxed), 6);

            hashes.store(usize::MAX, Relaxed);
            let future = table.reader_async(&query, callback(&calls, &drops));
            assert!(
                catch_unwind(AssertUnwindSafe(|| { futures::executor::block_on(future) })).is_err()
            );
            assert_eq!(calls.load(Relaxed), 2);
            assert_eq!(drops.load(Relaxed), 7);
            assert!(Writer::try_lock(bucket).unwrap().is_some());

            hashes.store(0, Relaxed);
            for pending in [false, true] {
                let callback = callback(&calls, &drops);
                let blocker = pending.then(|| Writer::lock_sync(bucket).unwrap());
                let mut future = Box::pin(table.reader_async(&query, move |key, value| {
                    callback(key, value);
                    panic!("callback panic");
                }));
                if pending {
                    assert!(future.as_mut().poll(&mut context).is_pending());
                }
                drop(blocker);
                assert!(
                    catch_unwind(AssertUnwindSafe(|| { futures::executor::block_on(future) }))
                        .is_err()
                );
                assert_eq!(hashes.load(Relaxed), 1 + usize::from(pending));
                assert_eq!(calls.load(Relaxed), 3 + usize::from(pending));
                assert_eq!(drops.load(Relaxed), 8 + usize::from(pending));
                assert!(Writer::try_lock(bucket).unwrap().is_some());
            }
        }

        let map = HashMap::<usize, usize>::default();
        assert_send(&map.reader_async(&0, |_, value| *value));
        check::<_, _, (), MAP>(&map);
        let index = HashIndex::<usize, usize>::default();
        assert_send(&index.reader_async(&0, |_, value| *value));
        check::<_, _, (), INDEX>(&index);
        let cache = HashCache::<usize, usize>::default();
        assert_send(&cache.reader_async(&0, |_, value| *value));
        check::<_, _, DoublyLinkedList, CACHE>(&cache);
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn async_traversal_laziness_cancellation_and_revalidation() {
        struct Capture(Arc<AtomicUsize>);
        impl Drop for Capture {
            fn drop(&mut self) {
                self.0.fetch_add(1, Relaxed);
            }
        }
        fn traversal<'a, T, H, L, const TYPE: char>(
            table: &'a T,
            writer: bool,
            calls: Arc<AtomicUsize>,
            drops: Arc<AtomicUsize>,
            stop_after: usize,
        ) -> std::pin::Pin<Box<dyn Future<Output = bool> + 'a>>
        where
            T: HashTable<usize, usize, H, L, TYPE>,
            H: std::hash::BuildHasher + 'a,
            L: LruList + 'a,
        {
            let capture = Capture(drops);
            let mut visited = 0;
            if writer {
                Box::pin(crate::utils::map_future(
                    table.for_each_writer_async(0, 0, move |locked, removed, _| {
                        let _ = &capture;
                        visited += 1;
                        calls.fetch_add(1, Relaxed);
                        if visited == stop_after {
                            *removed = true;
                        }
                        drop(locked);
                        visited < stop_after
                    }),
                    |()| true,
                ))
            } else {
                Box::pin(table.for_each_reader_async(move |reader, _| {
                    let _ = &capture;
                    visited += 1;
                    calls.fetch_add(1, Relaxed);
                    drop(reader);
                    visited < stop_after
                }))
            }
        }
        fn check<T, H, L: LruList, const TYPE: char>(table: &T, writer: bool)
        where
            T: HashTable<usize, usize, H, L, TYPE>,
            H: std::hash::BuildHasher,
        {
            let guard = crate::Guard::new();
            let calls = Arc::new(AtomicUsize::new(0));
            let drops = Arc::new(AtomicUsize::new(0));
            let future = traversal(table, writer, calls.clone(), drops.clone(), usize::MAX);
            assert!(table.array(&guard).is_none());
            assert_eq!(calls.load(Relaxed), 0);
            assert_eq!(drops.load(Relaxed), 0);
            drop(future);
            assert_eq!(drops.load(Relaxed), 1);
            assert!(table.array(&guard).is_none());
            assert!(futures::executor::block_on(traversal(
                table,
                writer,
                calls.clone(),
                drops.clone(),
                usize::MAX
            )));
            assert_eq!(calls.load(Relaxed), 0);
            assert_eq!(drops.load(Relaxed), 2);

            let array = table.get_or_create_array(&guard);
            let blocker = Writer::lock_sync(array.bucket(1)).unwrap();
            let mut context = Context::from_waker(noop_waker_ref());
            let mut future = traversal(table, writer, calls.clone(), drops.clone(), usize::MAX);
            assert!(future.as_mut().poll(&mut context).is_pending());
            assert_eq!(calls.load(Relaxed), 1);
            assert_eq!(drops.load(Relaxed), 2);
            drop(future);
            assert_eq!(drops.load(Relaxed), 3);
            assert!(Writer::try_lock(array.bucket(0)).unwrap().is_some());

            calls.store(0, Relaxed);
            let mut future = traversal(table, writer, calls.clone(), drops.clone(), usize::MAX);
            assert!(future.as_mut().poll(&mut context).is_pending());
            assert_eq!(calls.load(Relaxed), 1);
            let replacement = BucketArray::<usize, usize, L, TYPE>::alloc(
                BUCKET_LEN * 8,
                AtomicRaw::new(table.array_var().load(Acquire, &guard)),
            );
            let expected_calls = 1 + replacement.len() - replacement.len() / array.len();
            table.array_var().store(replacement.into_raw(), Release);
            drop(blocker);
            assert!(futures::executor::block_on(future));
            assert_eq!(calls.load(Relaxed), expected_calls);
            assert_eq!(drops.load(Relaxed), 4);

            if writer {
                let current = table.array(&guard).unwrap();
                let mut indices = Vec::new();
                futures::executor::block_on(table.for_each_writer_async(
                    2,
                    current.len(),
                    |locked, removed, _| {
                        assert!(!*removed);
                        indices.push(locked.bucket_index);
                        true
                    },
                ));
                assert_eq!(indices, (2..current.len()).collect::<Vec<_>>());
            }

            calls.store(0, Relaxed);
            let result = futures::executor::block_on(traversal(
                table,
                writer,
                calls.clone(),
                drops.clone(),
                1,
            ));
            assert_eq!(result, writer);
            assert_eq!(calls.load(Relaxed), 1);
            assert_eq!(drops.load(Relaxed), 5);
        }
        fn assert_send(_: &impl Send) {}

        for writer in [false, true] {
            let map = HashMap::<usize, usize>::default();
            assert_send(&map.for_each_reader_async(|_, _| true));
            assert_send(&map.for_each_writer_async(0, 0, |_, _, _| true));
            check::<_, _, (), MAP>(&map, writer);
            let index = HashIndex::<usize, usize>::default();
            assert_send(&index.for_each_reader_async(|_, _| true));
            assert_send(&index.for_each_writer_async(0, 0, |_, _, _| true));
            check::<_, _, (), INDEX>(&index, writer);
            let cache = HashCache::<usize, usize>::default();
            assert_send(&cache.for_each_reader_async(|_, _| true));
            assert_send(&cache.for_each_writer_async(0, 0, |_, _, _| true));
            check::<_, _, DoublyLinkedList, CACHE>(&cache, writer);
        }
    }

    #[test]
    fn async_future_sizes() {
        check_future_sizes::<_, _, (), MAP>(&HashMap::<usize, usize>::with_capacity(64));
        check_future_sizes::<_, _, (), INDEX>(&HashIndex::<usize, usize>::with_capacity(64));
        check_future_sizes::<_, _, DoublyLinkedList, CACHE>(
            &HashCache::<usize, usize>::with_capacity(64, 64),
        );
    }

    fn check_future_sizes<T, H, L: LruList, const TYPE: char>(table: &T)
    where
        T: HashTable<usize, usize, H, L, TYPE>,
        H: std::hash::BuildHasher,
    {
        let guard = crate::Guard::new();
        let array = table.get_or_create_array(&guard);
        let async_guard = AsyncGuard::default();
        let bucket = array.bucket(0);
        let sizes = [
            ("writer", size_of_val(&table.writer_async(0))),
            (
                "optional_writer",
                size_of_val(&table.optional_writer_async(0)),
            ),
            ("reader", size_of_val(&table.reader_async(&0, |_, v| *v))),
            (
                "rehash",
                size_of_val(&table.incremental_rehash_async(array, &async_guard)),
            ),
            (
                "dedup",
                size_of_val(&table.dedup_bucket_async(array, 0, &async_guard)),
            ),
            (
                "relocate",
                size_of_val(&table.relocate_bucket_async(
                    array,
                    array,
                    0,
                    Writer::try_lock(bucket).unwrap().unwrap(),
                    &async_guard,
                )),
            ),
            (
                "lock",
                size_of_val(&Writer::lock_async(bucket, &async_guard)),
            ),
            (
                "reader_traversal",
                size_of_val(&table.for_each_reader_async(|_, _| true)),
            ),
            (
                "writer_traversal",
                size_of_val(&table.for_each_writer_async(0, array.len(), |_, _, _| true)),
            ),
        ];
        for (name, size) in sizes {
            let limit = match name {
                "writer" | "optional_writer" => 368,
                "reader" | "reader_traversal" => 376,
                "rehash" => 320,
                "dedup" => 328,
                "relocate" => 264,
                "lock" => 168,
                "writer_traversal" => 384,
                _ => unreachable!(),
            };
            eprintln!("HashTable<{TYPE}>::{name}: {size} bytes (limit {limit})");
            assert!(size <= limit, "HashTable<{TYPE}>::{name}: {size} > {limit}");
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn future_size() {
        let hashmap_small = HashMap::<(), ()>::default();
        let hashmap = HashMap::<u64, u64>::default();
        let hashmap_large = HashMap::<Vec<usize>, [u64; 32]>::default();
        let hashindex = HashIndex::<u64, u64>::default();
        let hashcache = HashCache::<u64, u64>::default();
        let hashset = HashSet::<u64>::default();
        let treeindex_small = TreeIndex::<(), ()>::default();
        let treeindex = TreeIndex::<u64, u64>::default();
        let treeindex_large = TreeIndex::<Vec<usize>, [u64; 32]>::default();
        for (name, size, limit) in [
            (
                "HashMap<()>::get",
                size_of_val(&hashmap_small.get_async(&())),
                416,
            ),
            (
                "HashMap<()>::contains",
                size_of_val(&hashmap_small.contains_async(&())),
                384,
            ),
            (
                "HashMap<()>::insert",
                size_of_val(&hashmap_small.insert_async((), ())),
                400,
            ),
            (
                "HashMap<()>::entry",
                size_of_val(&hashmap_small.entry_async(())),
                400,
            ),
            (
                "HashMap<()>::read",
                size_of_val(&hashmap_small.read_async(&(), |(), ()| {})),
                376,
            ),
            (
                "HashMap<()>::remove",
                size_of_val(&hashmap_small.remove_async(&())),
                416,
            ),
            (
                "HashMap<()>::iter",
                size_of_val(&hashmap_small.iter_async(|(), ()| true)),
                376,
            ),
            (
                "HashMap<u64>::get",
                size_of_val(&hashmap.get_async(&0)),
                416,
            ),
            (
                "HashMap<u64>::contains",
                size_of_val(&hashmap.contains_async(&0)),
                384,
            ),
            (
                "HashMap<u64>::insert",
                size_of_val(&hashmap.insert_async(0, 0)),
                424,
            ),
            (
                "HashMap<u64>::entry",
                size_of_val(&hashmap.entry_async(0)),
                416,
            ),
            (
                "HashMap<u64>::read",
                size_of_val(&hashmap.read_async(&0, |_, _| {})),
                376,
            ),
            (
                "HashMap<u64>::remove",
                size_of_val(&hashmap.remove_async(&0)),
                416,
            ),
            (
                "HashMap<u64>::iter",
                size_of_val(&hashmap.iter_async(|_, _| true)),
                376,
            ),
            (
                "HashMap<large>::get",
                size_of_val(&hashmap_large.get_async(&vec![])),
                416,
            ),
            (
                "HashMap<large>::contains",
                size_of_val(&hashmap_large.contains_async(&vec![])),
                384,
            ),
            (
                "HashMap<large>::insert",
                size_of_val(&hashmap_large.insert_async(vec![], [0; 32])),
                704,
            ),
            (
                "HashMap<large>::entry",
                size_of_val(&hashmap_large.entry_async(vec![])),
                448,
            ),
            (
                "HashMap<large>::read",
                size_of_val(&hashmap_large.read_async(&vec![], |_, _| {})),
                376,
            ),
            (
                "HashMap<large>::remove",
                size_of_val(&hashmap_large.remove_async(&vec![])),
                416,
            ),
            (
                "HashMap<large>::iter",
                size_of_val(&hashmap_large.iter_async(|_, _| true)),
                376,
            ),
            (
                "HashMap<u64>::begin",
                size_of_val(&hashmap.begin_async()),
                480,
            ),
            (
                "HashIndex::begin",
                size_of_val(&hashindex.begin_async()),
                480,
            ),
            ("HashIndex::get", size_of_val(&hashindex.get_async(&0)), 416),
            (
                "HashIndex::insert",
                size_of_val(&hashindex.insert_async(0, 0)),
                424,
            ),
            (
                "HashIndex::entry",
                size_of_val(&hashindex.entry_async(0)),
                416,
            ),
            (
                "HashIndex::read",
                size_of_val(&hashindex.read_async(&0, |_, _| {})),
                400,
            ),
            (
                "HashIndex::remove",
                size_of_val(&hashindex.remove_async(&0)),
                416,
            ),
            (
                "HashIndex::iter",
                size_of_val(&hashindex.iter_async(|_, _| true)),
                376,
            ),
            ("HashCache::get", size_of_val(&hashcache.get_async(&0)), 416),
            (
                "HashCache::put",
                size_of_val(&hashcache.put_async(0, 0)),
                424,
            ),
            (
                "HashCache::entry",
                size_of_val(&hashcache.entry_async(0)),
                416,
            ),
            (
                "HashCache::contains",
                size_of_val(&hashcache.contains_async(&0)),
                384,
            ),
            (
                "HashCache::read",
                size_of_val(&hashcache.read_async(&0, |_, _| {})),
                376,
            ),
            (
                "HashCache::remove",
                size_of_val(&hashcache.remove_async(&0)),
                416,
            ),
            (
                "HashCache::iter",
                size_of_val(&hashcache.iter_async(|_, _| true)),
                376,
            ),
            (
                "HashSet::insert",
                size_of_val(&hashset.insert_async(0)),
                424,
            ),
            (
                "HashSet::read",
                size_of_val(&hashset.read_async(&0, |_| {})),
                376,
            ),
            (
                "HashSet::contains",
                size_of_val(&hashset.contains_async(&0)),
                384,
            ),
            (
                "HashSet::remove",
                size_of_val(&hashset.remove_async(&0)),
                424,
            ),
            (
                "HashSet::remove_if",
                size_of_val(&hashset.remove_if_async(&0, || true)),
                424,
            ),
            (
                "HashSet::iter",
                size_of_val(&hashset.iter_async(|_| true)),
                376,
            ),
            (
                "HashSet::retain",
                size_of_val(&hashset.retain_async(|_| true)),
                448,
            ),
            ("HashSet::clear", size_of_val(&hashset.clear_async()), 464),
            (
                "TreeIndex<()>::insert",
                size_of_val(&treeindex_small.insert_async((), ())),
                208,
            ),
            (
                "TreeIndex<()>::upsert",
                size_of_val(&treeindex_small.upsert_async((), ())),
                208,
            ),
            (
                "TreeIndex<()>::remove",
                size_of_val(&treeindex_small.remove_async(&())),
                224,
            ),
            (
                "TreeIndex<()>::remove_if",
                size_of_val(&treeindex_small.remove_if_async(&(), |()| true)),
                224,
            ),
            (
                "TreeIndex<()>::read",
                size_of_val(&treeindex_small.read_async(&(), |(), ()| {})),
                224,
            ),
            (
                "TreeIndex<()>::remove_range",
                size_of_val(&treeindex_small.remove_range_async(()..())),
                208,
            ),
            (
                "TreeIndex<u64>::insert",
                size_of_val(&treeindex.insert_async(0, 0)),
                240,
            ),
            (
                "TreeIndex<u64>::upsert",
                size_of_val(&treeindex.upsert_async(0, 0)),
                240,
            ),
            (
                "TreeIndex<u64>::remove",
                size_of_val(&treeindex.remove_async(&0)),
                224,
            ),
            (
                "TreeIndex<u64>::remove_if",
                size_of_val(&treeindex.remove_if_async(&0, |_| true)),
                224,
            ),
            (
                "TreeIndex<u64>::read",
                size_of_val(&treeindex.read_async(&0, |_, _| {})),
                224,
            ),
            (
                "TreeIndex<u64>::remove_range",
                size_of_val(&treeindex.remove_range_async(0u64..10)),
                240,
            ),
            (
                "TreeIndex<large>::insert",
                size_of_val(&treeindex_large.insert_async(vec![], [0; 32])),
                768,
            ),
            (
                "TreeIndex<large>::upsert",
                size_of_val(&treeindex_large.upsert_async(vec![], [0; 32])),
                768,
            ),
            (
                "TreeIndex<large>::remove",
                size_of_val(&treeindex_large.remove_async(&vec![])),
                224,
            ),
            (
                "TreeIndex<large>::remove_if",
                size_of_val(&treeindex_large.remove_if_async(&vec![], |_| true)),
                224,
            ),
            (
                "TreeIndex<large>::read",
                size_of_val(&treeindex_large.read_async(&vec![], |_, _| {})),
                224,
            ),
            (
                "TreeIndex<large>::remove_range",
                size_of_val(&treeindex_large.remove_range_async(vec![]..vec![1])),
                304,
            ),
        ] {
            eprintln!("{name}: {size} bytes (limit {limit})");
            assert!(size <= limit, "{name}: {size} > {limit}");
        }
    }

    #[test]
    fn future_size_inputs() {
        #[derive(Clone, Copy, Eq, Hash, PartialEq)]
        #[repr(align(64))]
        struct Aligned(u64);

        let index = HashIndex::<Vec<usize>, [u64; 32]>::default();
        let cache = HashCache::<Vec<usize>, [u64; 32]>::default();
        let aligned = HashMap::<Aligned, Aligned>::default();
        let map = HashMap::<u64, u64>::default();
        let capture = [0_u8; 128];
        for (name, size, limit) in [
            (
                "HashIndex<large>::insert",
                size_of_val(&index.insert_async(vec![], [0; 32])),
                704,
            ),
            (
                "HashCache<large>::put",
                size_of_val(&cache.put_async(vec![], [0; 32])),
                704,
            ),
            (
                "HashMap<aligned>::insert",
                size_of_val(&aligned.insert_async(Aligned(0), Aligned(0))),
                704,
            ),
            (
                "HashMap<captured>::read",
                size_of_val(&map.read_async(&0, move |_, _| capture[0])),
                504,
            ),
        ] {
            eprintln!("{name}: {size} bytes (limit {limit})");
            assert!(size <= limit, "{name}: {size} > {limit}");
        }
    }

    #[test]
    fn async_insert_laziness_and_cancellation() {
        struct Key(Arc<AtomicUsize>, Arc<AtomicUsize>);
        impl PartialEq for Key {
            fn eq(&self, _: &Self) -> bool {
                true
            }
        }
        impl Eq for Key {}
        impl Hash for Key {
            fn hash<H: Hasher>(&self, state: &mut H) {
                let count = self.0.fetch_add(1, Relaxed);
                assert_ne!(count, usize::MAX, "hash panic");
                0_usize.hash(state);
            }
        }
        impl Drop for Key {
            fn drop(&mut self) {
                self.1.fetch_add(1, Relaxed);
            }
        }
        struct Value(Arc<AtomicUsize>);
        impl Drop for Value {
            fn drop(&mut self) {
                self.0.fetch_add(1, Relaxed);
            }
        }

        fn check<T, H, L, F, const TYPE: char>(table: &T, insert: impl Fn(Key, Value) -> F)
        where
            T: HashTable<Key, Value, H, L, TYPE>,
            H: std::hash::BuildHasher,
            L: crate::hash_table::bucket::LruList,
            F: Future,
        {
            let hashes = Arc::new(AtomicUsize::new(0));
            let keys = Arc::new(AtomicUsize::new(0));
            let values = Arc::new(AtomicUsize::new(0));
            let key = || Key(hashes.clone(), keys.clone());
            let value = || Value(values.clone());
            let guard = crate::Guard::new();
            let array = table.get_or_create_array(&guard);
            let hash = table.hash(&key());
            hashes.store(0, Relaxed);
            keys.store(0, Relaxed);
            let bucket = array.bucket(array.bucket_index(hash));
            let writer = Writer::try_lock(bucket).unwrap().unwrap();

            let unpolled = insert(key(), value());
            assert_eq!(hashes.load(Relaxed), 0);
            drop(unpolled);
            assert_eq!(keys.load(Relaxed), 1);
            assert_eq!(values.load(Relaxed), 1);

            let mut pending = Box::pin(insert(key(), value()));
            assert_eq!(hashes.load(Relaxed), 0);
            let mut cx = Context::from_waker(noop_waker_ref());
            assert!(pending.as_mut().poll(&mut cx).is_pending());
            assert_eq!(hashes.load(Relaxed), 1);
            assert_eq!(keys.load(Relaxed), 1);
            assert_eq!(values.load(Relaxed), 1);
            drop(pending);
            assert_eq!(keys.load(Relaxed), 2);
            assert_eq!(values.load(Relaxed), 2);
            drop(writer);
            assert!(Writer::try_lock(bucket).unwrap().is_some());
            assert_eq!(table.num_entries(&guard), 0);

            hashes.store(usize::MAX, Relaxed);
            let panic = insert(key(), value());
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    let mut panic = Box::pin(panic);
                    panic.as_mut().poll(&mut cx)
                }))
                .is_err()
            );
            assert_eq!(keys.load(Relaxed), 3);
            assert_eq!(values.load(Relaxed), 3);
            assert!(Writer::try_lock(bucket).unwrap().is_some());
        }

        let map = HashMap::with_capacity(64);
        check(&map, |key, value| map.insert_async(key, value));
        let index = HashIndex::with_capacity(64);
        check(&index, |key, value| index.insert_async(key, value));
        let cache = HashCache::with_capacity(64, 64);
        check(&cache, |key, value| cache.put_async(key, value));
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn async_iteration_result() {
        let hashmap = HashMap::<u64, u64>::default();
        let hashcache = HashCache::<u64, u64>::default();
        let hashindex = HashIndex::<u64, u64>::default();
        let hashset = HashSet::<u64>::default();
        assert!(hashmap.iter_async(|_, _| false).await);
        assert!(hashcache.iter_async(|_, _| false).await);
        assert!(hashindex.iter_async(|_, _| false).await);
        assert!(hashset.iter_async(|_| false).await);
        for key in 0..2 {
            assert!(hashmap.insert_sync(key, key).is_ok());
            assert!(hashcache.put_sync(key, key).is_ok());
            assert!(hashindex.insert_sync(key, key).is_ok());
            assert!(hashset.insert_sync(key).is_ok());
        }
        let mut counts = [0; 4];
        let stopped = [
            hashmap
                .iter_async(|_, _| {
                    counts[0] += 1;
                    false
                })
                .await,
            hashcache
                .iter_async(|_, _| {
                    counts[1] += 1;
                    false
                })
                .await,
            hashindex
                .iter_async(|_, _| {
                    counts[2] += 1;
                    false
                })
                .await,
            hashset
                .iter_async(|_| {
                    counts[3] += 1;
                    false
                })
                .await,
        ];
        assert_eq!(stopped, [false; 4]);
        assert_eq!(counts, [1; 4]);
        counts.fill(0);
        let completed = [
            hashmap
                .iter_async(|_, _| {
                    counts[0] += 1;
                    true
                })
                .await,
            hashcache
                .iter_async(|_, _| {
                    counts[1] += 1;
                    true
                })
                .await,
            hashindex
                .iter_async(|_, _| {
                    counts[2] += 1;
                    true
                })
                .await,
            hashset
                .iter_async(|_| {
                    counts[3] += 1;
                    true
                })
                .await,
        ];
        assert_eq!(completed, [true; 4]);
        assert_eq!(counts, [2; 4]);
    }

    #[test]
    fn zero_sized_types() {
        static DROPS: AtomicUsize = AtomicUsize::new(0);

        #[derive(Default, Eq, Hash, PartialEq)]
        #[repr(align(64))]
        struct Z;
        impl Drop for Z {
            fn drop(&mut self) {
                DROPS.fetch_add(1, Relaxed);
            }
        }
        assert_eq!(size_of::<Z>(), 0);

        for capacity in [0, 64, 256] {
            let hashmap = HashMap::<Z, Z>::with_capacity(capacity);
            assert!(hashmap.insert_sync(Z, Z).is_ok());
            assert_eq!(hashmap.len(), 1);
            assert_eq!(hashmap.read_sync(&Z, |_, _| ()), Some(()));
        }
        assert_eq!(DROPS.load(Relaxed), 9);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn capacity_async() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let hashmap: HashMap<usize, R> = HashMap::default();
        let workload_size = 1_048_576;
        for k in 0..workload_size {
            assert!(hashmap.insert_async(k, R::new(&INST_CNT)).await.is_ok());
        }
        assert_eq!(INST_CNT.load(Relaxed), workload_size);
        assert_eq!(hashmap.len(), workload_size);
        assert!(hashmap.capacity() >= workload_size);
        drop(hashmap);
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[test]
    fn capacity_sync() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let hashmap: HashMap<usize, R> = HashMap::default();
        assert_eq!(hashmap.capacity(), 0);
        assert!(
            hashmap
                .reserve((1_usize << (usize::BITS - 1)) + 1)
                .is_none()
        );

        let reserved_capacity = if cfg!(miri) { 4096 } else { 1_048_576_usize };

        let reserve = hashmap.reserve(reserved_capacity);
        assert!(reserve.is_some());
        for k in 0..256 {
            assert!(hashmap.insert_sync(k, R::new(&INST_CNT)).is_ok());
        }
        assert_eq!(hashmap.capacity(), reserved_capacity);
        assert_eq!(hashmap.len(), 256);
        for k in 0..256 {
            assert!(hashmap.insert_sync(k, R::new(&INST_CNT)).is_err());
        }

        drop(reserve);
        hashmap.clear_sync();

        assert!(hashmap.capacity() < reserved_capacity);
        assert_eq!(hashmap.len(), 0);
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[test]
    fn reserve_panic() {
        let hashmap = HashMap::<u64, u64>::with_capacity(64);
        let map_reservation = hashmap.reserve(1).unwrap();
        assert!(hashmap.insert_sync(1, 1).is_ok());
        let capacity = hashmap.capacity_range();
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _ = hashmap.reserve(1_usize << (usize::BITS - 3));
        }));
        assert!(result.is_err());
        assert_eq!(hashmap.capacity_range(), capacity);
        drop(map_reservation);
    }

    #[test]
    fn insert_remove_single() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let hashmap: Arc<HashMap<usize, R>> = Arc::default();
        assert!(hashmap.insert_sync(0, R::new(&INST_CNT)).is_ok());
        let hashmap_clone = hashmap.clone();
        let thread_1 = thread::spawn(move || {
            let _entry = hashmap_clone.get_sync(&0);
        });
        let thread_2 = thread::spawn(move || {
            if let Some(entry) = hashmap.get_sync(&0usize) {
                let _v = entry.remove();
            }
        });
        assert!(thread_1.join().is_ok());
        assert!(thread_2.join().is_ok());
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn replace_async() {
        let hashmap: HashMap<MaybeEq, u64> = HashMap::default();
        let workload_size = 256;
        for k in 0..workload_size {
            let ReplaceResult::NotReplaced(v) = hashmap.replace_async(MaybeEq(k, 0)).await else {
                unreachable!();
            };
            v.insert_entry(k);
        }
        for k in 0..workload_size {
            let ReplaceResult::Replaced(o, p) = hashmap.replace_async(MaybeEq(k, 1)).await else {
                unreachable!();
            };
            assert_eq!(p.1, 0);
            assert_eq!(o.get(), &k);
        }
        assert!(hashmap.any_async(|k, _| k.1 == 0).await.is_none());
    }

    #[test]
    fn replace_sync() {
        let hashmap: HashMap<MaybeEq, u64> = HashMap::default();
        let workload_size = 256;
        for k in 0..workload_size {
            let ReplaceResult::NotReplaced(v) = hashmap.replace_sync(MaybeEq(k, 0)) else {
                unreachable!();
            };
            v.insert_entry(k);
        }
        for k in 0..workload_size {
            let ReplaceResult::Replaced(o, p) = hashmap.replace_sync(MaybeEq(k, 1)) else {
                unreachable!();
            };
            assert_eq!(p.1, 0);
            assert_eq!(o.get(), &k);
        }
        assert!(hashmap.any_sync(|k, _| k.1 == 0).is_none());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn clear_async() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let hashmap: HashMap<usize, R> = HashMap::default();
        let workload_size = 1_usize << 18;
        for _ in 0..2 {
            for k in 0..workload_size {
                assert!(hashmap.insert_async(k, R::new(&INST_CNT)).await.is_ok());
            }
            assert_eq!(INST_CNT.load(Relaxed), workload_size);
            assert_eq!(hashmap.len(), workload_size);
            hashmap.clear_async().await;
            assert_eq!(INST_CNT.load(Relaxed), 0);
        }
    }

    #[test]
    fn clear_sync() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let hashmap: HashMap<usize, R> = HashMap::default();
        for workload_size in 2..64 {
            for k in 0..workload_size {
                assert!(hashmap.insert_sync(k, R::new(&INST_CNT)).is_ok());
            }
            assert_eq!(INST_CNT.load(Relaxed), workload_size);
            assert_eq!(hashmap.len(), workload_size);
            hashmap.clear_sync();
            assert_eq!(INST_CNT.load(Relaxed), 0);
        }
    }

    #[test]
    fn read_remove_sync() {
        let hashmap = Arc::new(HashMap::<String, Vec<u8>>::new());
        let barrier = Arc::new(Barrier::new(2));

        hashmap.insert_sync("first".into(), vec![123]).unwrap();

        let hashmap_clone = hashmap.clone();
        let barrier_clone = barrier.clone();
        let task = thread::spawn(move || {
            hashmap_clone.read_sync("first", |_key, value| {
                {
                    let first_item = value.first();
                    assert_eq!(first_item.unwrap(), &123_u8);
                }
                barrier_clone.wait();
                thread::sleep(Duration::from_millis(16));
                {
                    let first_item = value.first();
                    assert_eq!(first_item.unwrap(), &123_u8);
                }
            });
        });

        barrier.wait();
        assert!(hashmap.remove_sync("first").is_some());
        assert!(task.join().is_ok());
    }

    #[test]
    fn traits() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let workload_size = 256;
        let hashmap = (0..workload_size * 2)
            .map(|k| (k / 2, R::new(&INST_CNT)))
            .collect::<HashMap<usize, R>>();
        assert_eq!(hashmap.len(), workload_size);
        assert_eq!(INST_CNT.load(Relaxed), workload_size);
        let hashmap_clone = hashmap.clone();
        hashmap.clear_sync();
        for k in 0..workload_size {
            assert!(hashmap_clone.read_sync(&k, |_, _| ()).is_some());
        }
        hashmap_clone.clear_sync();
        assert_eq!(INST_CNT.load(Relaxed), 0);

        check_equality::<HashMap<String, usize>>(
            |table, key, value| assert!(table.insert_sync(key.to_owned(), value).is_ok()),
            |table, key| assert!(table.remove_sync(key).is_some()),
        );
    }

    #[test]
    fn string_key() {
        let num_iter = if cfg!(miri) { 4 } else { 4096 };
        let hashmap1: HashMap<String, u32> = HashMap::default();
        let hashmap2: HashMap<u32, String> = HashMap::default();
        let mut checker1 = BTreeSet::new();
        let mut checker2 = BTreeSet::new();
        let mut runner = TestRunner::default();
        for i in 0..num_iter {
            let prop_str = "[a-z]{1,16}".new_tree(&mut runner).unwrap();
            let str_val = prop_str.current();
            if hashmap1.insert_sync(str_val.clone(), i).is_ok() {
                checker1.insert((str_val.clone(), i));
            }
            let str_borrowed = str_val.as_str();
            assert!(hashmap1.contains_sync(str_borrowed));
            assert!(hashmap1.read_sync(str_borrowed, |_, _| ()).is_some());

            if hashmap2.insert_sync(i, str_val.clone()).is_ok() {
                checker2.insert((i, str_val.clone()));
            }
        }
        assert_eq!(hashmap1.len(), checker1.len());
        assert_eq!(hashmap2.len(), checker2.len());
        for iter in checker1 {
            let v = hashmap1.remove_sync(iter.0.as_str());
            assert_eq!(v.unwrap().1, iter.1);
        }
        for iter in checker2 {
            let e = hashmap2.entry_sync(iter.0);
            match e {
                Entry::Occupied(o) => assert_eq!(o.remove(), iter.1),
                Entry::Vacant(_) => unreachable!(),
            }
        }
        assert_eq!(hashmap1.len(), 0);
        assert_eq!(hashmap2.len(), 0);
    }

    #[test]
    fn local_ref() {
        let workload_size = 256;
        let cnt = AtomicUsize::new(0);
        let hashmap: HashMap<usize, L> = HashMap::default();

        for k in 0..workload_size {
            assert!(hashmap.insert_sync(k, L::new(&cnt)).is_ok());
        }
        hashmap.retain_sync(|k, _| {
            assert!(*k < workload_size);
            true
        });
        assert_eq!(cnt.load(Relaxed), workload_size);

        for k in 0..workload_size / 2 {
            assert!(hashmap.remove_sync(&k).is_some());
        }
        hashmap.retain_sync(|k, _| {
            assert!(*k >= workload_size / 2);
            true
        });
        assert_eq!(cnt.load(Relaxed), workload_size / 2);

        drop(hashmap);
        assert_eq!(cnt.load(Relaxed), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn insert_async() {
        for shared in [false, true] {
            for _ in 0..64 {
                let hashmap = Arc::new(HashMap::<usize, usize>::default());
                let num_tasks = 8;
                let workload_size = if shared { 80 } else { 256 };
                let mut tasks = Vec::with_capacity(num_tasks);
                let barrier = Arc::new(AsyncBarrier::new(num_tasks));
                for task_id in 0..num_tasks {
                    let barrier = barrier.clone();
                    let hashmap = hashmap.clone();
                    tasks.push(spawn_task(async move {
                        barrier.wait().await;
                        let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                        for id in range.clone() {
                            assert!(hashmap.insert_async(id, id).await.is_ok());
                            if shared {
                                yield_now().await;
                                assert_eq!(hashmap.insert_async(id, id).await, Err((id, id)));
                                let _ = hashmap.insert_async(num_tasks * workload_size, 0).await;
                            }
                        }
                        for id in range {
                            assert_eq!(hashmap.insert_async(id, id).await, Err((id, id)));
                        }
                    }));
                }
                for task in join_all(tasks).await {
                    task.unwrap();
                }
                assert_eq!(
                    hashmap.len(),
                    num_tasks * workload_size + usize::from(shared)
                );
            }
        }
    }

    #[test]
    fn insert_sync() {
        let num_threads = if cfg!(miri) { 2 } else { 8 };
        let num_iters = if cfg!(miri) { 1 } else { 64 };
        for shared in [false, true] {
            for _ in 0..num_iters {
                let hashmap = Arc::new(HashMap::<usize, usize>::default());
                let workload_size = if shared { 16 + num_iters } else { 256 };
                let mut threads = Vec::with_capacity(num_threads);
                let barrier = Arc::new(Barrier::new(num_threads));
                for thread_id in 0..num_threads {
                    let barrier = barrier.clone();
                    let hashmap = hashmap.clone();
                    threads.push(thread::spawn(move || {
                        barrier.wait();
                        let range = (thread_id * workload_size)..((thread_id + 1) * workload_size);
                        for id in range.clone() {
                            assert!(hashmap.insert_sync(id, id).is_ok());
                            if shared {
                                thread::yield_now();
                                assert_eq!(hashmap.insert_sync(id, id), Err((id, id)));
                                let _ = hashmap.insert_sync(num_threads * workload_size, 0);
                            }
                        }
                        for id in range {
                            assert_eq!(hashmap.insert_sync(id, id), Err((id, id)));
                        }
                    }));
                }
                for thread in threads {
                    thread.join().unwrap();
                }
                assert_eq!(
                    hashmap.len(),
                    num_threads * workload_size + usize::from(shared)
                );
            }
        }
    }
    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn insert_update_read_remove_async() {
        let hashmap: Arc<HashMap<usize, usize>> = Arc::new(HashMap::default());
        let num_tasks = 8;
        let workload_size = 256;
        let mut tasks = Vec::with_capacity(num_tasks);
        let barrier = Arc::new(AsyncBarrier::new(num_tasks));
        for task_id in 0..num_tasks {
            let barrier = barrier.clone();
            let hashmap = hashmap.clone();
            tasks.push(spawn_task(async move {
                barrier.wait().await;
                let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                for id in range.clone() {
                    let result = hashmap.update_async(&id, |_, _| 1).await;
                    assert!(result.is_none());
                }
                for id in range.clone() {
                    if id % 10 == 0 {
                        hashmap.entry_async(id).await.or_insert(id);
                    } else if id % 3 == 0 {
                        let entry = hashmap.entry_async(id).await;
                        let o = match entry {
                            Entry::Occupied(mut o) => {
                                *o.get_mut() = id;
                                o
                            }
                            Entry::Vacant(v) => v.insert_entry(id),
                        };
                        assert_eq!(*o.get(), id);
                    } else {
                        let result = hashmap.insert_async(id, id).await;
                        assert!(result.is_ok());
                    }
                }
                for id in range.clone() {
                    if id % 7 == 4 {
                        let entry = hashmap.entry_async(id).await;
                        match entry {
                            Entry::Occupied(mut o) => {
                                *o.get_mut() += 1;
                            }
                            Entry::Vacant(v) => {
                                v.insert_entry(id);
                            }
                        }
                    } else {
                        let result = hashmap
                            .update_async(&id, |_, v| {
                                *v += 1;
                                *v
                            })
                            .await;
                        assert_eq!(result, Some(id + 1));
                    }
                }
                for id in range.clone() {
                    let result = hashmap.read_async(&id, |_, v| *v).await;
                    assert_eq!(result, Some(id + 1));
                    assert_eq!(*hashmap.get_async(&id).await.unwrap().get(), id + 1);
                }
                for id in range.clone() {
                    let result = hashmap.remove_if_async(&id, |v| *v == id + 1).await;
                    assert_eq!(result, Some((id, id + 1)));
                    assert!(hashmap.read_async(&id, |_, v| *v).await.is_none());
                    assert!(hashmap.get_async(&id).await.is_none());
                }
                for id in range {
                    let result = hashmap.remove_if_async(&id, |v| *v == id + 1).await;
                    assert_eq!(result, None);
                }
            }));
        }

        for task in join_all(tasks).await {
            assert!(task.is_ok());
        }

        assert_eq!(hashmap.len(), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn entry_read_next_async() {
        let hashmap: Arc<HashMap<usize, usize>> = Arc::new(HashMap::default());
        for _ in 0..64 {
            let num_tasks = 8;
            let workload_size = 512;
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let hashmap = hashmap.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashmap.insert_async(id, id).await;
                        assert!(result.is_ok());
                    }
                    for id in range.clone() {
                        assert!(hashmap.read_async(&id, |_, _| ()).await.is_some());
                    }

                    let mut in_range = 0;
                    let mut entry = hashmap.begin_async().await;
                    while let Some(current_entry) = entry.take() {
                        if range.contains(current_entry.key()) {
                            in_range += 1;
                        }
                        entry = current_entry.next_async().await;
                    }
                    assert!(in_range >= workload_size, "{in_range} {workload_size}");

                    let mut removed = 0;
                    hashmap
                        .retain_async(|k, _| {
                            if range.contains(k) {
                                removed += 1;
                                false
                            } else {
                                true
                            }
                        })
                        .await;
                    assert_eq!(removed, workload_size);

                    let mut entry = hashmap.begin_async().await;
                    while let Some(current_entry) = entry.take() {
                        assert!(!range.contains(current_entry.key()));
                        entry = current_entry.next_async().await;
                    }
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }

            assert_eq!(hashmap.len(), 0);
        }
    }

    #[test]
    fn entry_read_next_sync() {
        let num_iter = if cfg!(miri) { 1 } else { 64 };
        let hashmap: Arc<HashMap<usize, usize>> = Arc::new(HashMap::default());
        for _ in 0..num_iter {
            let num_threads = if cfg!(miri) { 2 } else { 8 };
            let workload_size = 256;
            let mut threads = Vec::with_capacity(num_threads);
            let barrier = Arc::new(Barrier::new(num_threads));
            for thread_id in 0..num_threads {
                let barrier = barrier.clone();
                let hashmap = hashmap.clone();
                threads.push(thread::spawn(move || {
                    barrier.wait();
                    let range = (thread_id * workload_size)..((thread_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashmap.insert_sync(id, id);
                        assert!(result.is_ok());
                    }
                    for id in range.clone() {
                        assert!(hashmap.read_sync(&id, |_, _| ()).is_some());
                    }

                    let mut in_range = 0;
                    let mut entry = hashmap.begin_sync();
                    while let Some(current_entry) = entry.take() {
                        if range.contains(current_entry.key()) {
                            in_range += 1;
                        }
                        entry = current_entry.next_sync();
                    }
                    assert!(in_range >= workload_size, "{in_range} {workload_size}");

                    let mut removed = 0;
                    hashmap.retain_sync(|k, _| {
                        if range.contains(k) {
                            removed += 1;
                            false
                        } else {
                            true
                        }
                    });
                    assert_eq!(removed, workload_size);

                    let mut entry = hashmap.begin_sync();
                    while let Some(current_entry) = entry.take() {
                        assert!(!range.contains(current_entry.key()));
                        entry = current_entry.next_sync();
                    }
                }));
            }

            for thread in threads {
                assert!(thread.join().is_ok());
            }

            assert_eq!(hashmap.len(), 0);
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn insert_any_async() {
        let hashmap: Arc<HashMap<usize, usize>> = Arc::new(HashMap::default());
        for _ in 0..64 {
            let num_tasks = 8;
            let workload_size = 512;
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let hashmap = hashmap.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashmap.insert_async(id, id).await;
                        assert!(result.is_ok());
                    }
                    for id in range.clone() {
                        let result = hashmap.insert_async(id, id).await;
                        assert_eq!(result, Err((id, id)));
                    }
                    let mut iterated = 0;
                    hashmap
                        .retain_async(|k, _| {
                            if range.contains(k) {
                                iterated += 1;
                            }
                            true
                        })
                        .await;
                    assert!(iterated >= workload_size);

                    let mut removed = 0;
                    hashmap
                        .retain_async(|k, _| {
                            if range.contains(k) {
                                removed += 1;
                                false
                            } else {
                                true
                            }
                        })
                        .await;
                    assert_eq!(removed, workload_size);
                    assert!(hashmap.iter_async(|k, _| !range.contains(k)).await);
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }

            assert_eq!(hashmap.len(), 0);
        }
    }

    #[test]
    fn insert_any_sync() {
        let num_iter = if cfg!(miri) { 2 } else { 64 };
        let hashmap: Arc<HashMap<usize, usize>> = Arc::new(HashMap::default());
        for _ in 0..num_iter {
            let num_threads = if cfg!(miri) { 2 } else { 8 };
            let workload_size = 256;
            let mut threads = Vec::with_capacity(num_threads);
            let barrier = Arc::new(Barrier::new(num_threads));
            for thread_id in 0..num_threads {
                let barrier = barrier.clone();
                let hashmap = hashmap.clone();
                threads.push(thread::spawn(move || {
                    barrier.wait();
                    let range = (thread_id * workload_size)..((thread_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashmap.insert_sync(id, id);
                        assert!(result.is_ok());
                    }
                    for id in range.clone() {
                        let result = hashmap.insert_sync(id, id);
                        assert_eq!(result, Err((id, id)));
                    }
                    let mut iterated = 0;
                    hashmap.retain_sync(|k, _| {
                        if range.contains(k) {
                            iterated += 1;
                        }
                        true
                    });
                    assert!(iterated >= workload_size);

                    let mut removed = 0;
                    hashmap.retain_sync(|k, _| {
                        if range.contains(k) {
                            removed += 1;
                            false
                        } else {
                            true
                        }
                    });
                    assert_eq!(removed, workload_size);
                    assert!(hashmap.iter_sync(|k, _| !range.contains(k)));
                }));
            }

            for thread in threads {
                assert!(thread.join().is_ok());
            }

            assert_eq!(hashmap.len(), 0);
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn insert_retain_remove_async() {
        let data_size = 4096;
        for _ in 0..16 {
            let hashmap: Arc<HashMap<u64, u64>> = Arc::new(HashMap::default());
            let hashmap_clone = hashmap.clone();
            let barrier = Arc::new(AsyncBarrier::new(2));
            let barrier_clone = barrier.clone();
            let inserted = Arc::new(AtomicU64::new(0));
            let inserted_clone = inserted.clone();
            let removed = Arc::new(AtomicU64::new(data_size));
            let removed_clone = removed.clone();
            let task = spawn_task(async move {
                barrier_clone.wait().await;
                let mut checker = BTreeSet::new();
                let mut max = inserted_clone.load(Acquire);
                hashmap_clone.retain_sync(|k, _| {
                    checker.insert(*k);
                    true
                });
                for key in 0..max {
                    assert!(checker.contains(&key));
                }

                barrier_clone.wait().await;
                checker.clear();
                max = inserted_clone.load(Acquire);
                hashmap_clone
                    .retain_async(|k, _| {
                        checker.insert(*k);
                        true
                    })
                    .await;
                for key in 0..max {
                    assert!(checker.contains(&key));
                }

                barrier_clone.wait().await;
                max = removed_clone.load(Acquire);
                hashmap_clone.retain_sync(|k, _| {
                    assert!(*k < max);
                    true
                });

                barrier_clone.wait().await;
                max = removed_clone.load(Acquire);
                hashmap_clone
                    .retain_async(|k, _| {
                        assert!(*k < max);
                        true
                    })
                    .await;
            });

            barrier.wait().await;
            for i in 0..data_size {
                if i == data_size / 2 {
                    barrier.wait().await;
                }
                assert!(hashmap.insert_sync(i, i).is_ok());
                inserted.store(i, Release);
            }

            barrier.wait().await;
            for i in (0..data_size).rev() {
                if i == data_size / 2 {
                    barrier.wait().await;
                }
                assert!(hashmap.remove_sync(&i).is_some());
                removed.store(i, Release);
            }

            assert!(task.await.is_ok());
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn insert_prune_any_async() {
        let hashmap: Arc<HashMap<usize, usize>> = Arc::new(HashMap::default());
        for _ in 0..256 {
            let num_tasks = 8;
            let workload_size = 256;
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let hashmap = hashmap.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashmap.insert_async(id, id).await;
                        assert!(result.is_ok());
                    }
                    let mut removed = 0;
                    hashmap
                        .iter_mut_async(|e| {
                            if range.contains(e.key()) {
                                let (k, v) = e.consume();
                                assert_eq!(k, v);
                                removed += 1;
                            }
                            true
                        })
                        .await;
                    assert_eq!(removed, workload_size);
                    assert!(hashmap.iter_async(|k, _| !range.contains(k)).await);
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }

            assert_eq!(hashmap.len(), 0);
        }
    }

    #[test]
    fn insert_prune_any_sync() {
        let num_threads = if cfg!(miri) { 2 } else { 8 };
        let num_iters = if cfg!(miri) { 1 } else { 256 };
        let hashmap: Arc<HashMap<usize, usize>> = Arc::new(HashMap::default());
        for _ in 0..num_iters {
            let workload_size = 256;
            let mut threads = Vec::with_capacity(num_threads);
            let barrier = Arc::new(Barrier::new(num_threads));
            for thread_id in 0..num_threads {
                let barrier = barrier.clone();
                let hashmap = hashmap.clone();
                threads.push(thread::spawn(move || {
                    barrier.wait();
                    let range = (thread_id * workload_size)..((thread_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashmap.insert_sync(id, id);
                        assert!(result.is_ok());
                    }
                    let mut removed = 0;
                    hashmap.iter_mut_sync(|e| {
                        if range.contains(e.key()) {
                            let (k, v) = e.consume();
                            assert_eq!(k, v);
                            removed += 1;
                        }
                        true
                    });
                    assert_eq!(removed, workload_size);
                    assert!(hashmap.iter_sync(|k, _| !range.contains(k)));
                }));
            }

            for thread in threads {
                assert!(thread.join().is_ok());
            }

            assert_eq!(hashmap.len(), 0);
        }
    }

    proptest! {
        #[cfg_attr(miri, ignore)]
        #[test]
        fn insert_prop(key in 0_usize..16) {
            let range = 256;
            let checker = Arc::new(AtomicUsize::new(0));
            let hashmap: HashMap<Data, Data> = HashMap::default();
            for d in key..(key + range * 2) {
                assert!(
                    hashmap
                        .insert_sync(Data::new(d, checker.clone()), Data::new(d, checker.clone()))
                        .is_ok()
                );
                *hashmap
                    .entry_sync(Data::new(d, checker.clone()))
                    .or_insert(Data::new(d + 1, checker.clone()))
                    .get_mut() = Data::new(d + 2, checker.clone());
            }

            let mut removed = 0;
            hashmap.retain_sync(|k, _| {
                if k.data >= key + range {
                    removed += 1;
                    false
                } else {
                    true
                }
            });
            assert_eq!(removed, range);

            assert_eq!(hashmap.len(), range);
            let mut found_keys = 0;
            hashmap.retain_sync(|k, v| {
                assert!(k.data < key + range);
                assert!(v.data >= key);
                found_keys += 1;
                true
            });
            assert_eq!(found_keys, range);
            assert_eq!(checker.load(Relaxed), range * 2);
            for d in key..(key + range) {
                assert!(hashmap.contains_sync(&Data::new(d, checker.clone())));
            }
            for d in key..(key + range) {
                assert!(hashmap.remove_sync(&Data::new(d, checker.clone())).is_some());
            }
            assert_eq!(checker.load(Relaxed), 0);

            for d in key..(key + range) {
                assert!(
                    hashmap
                        .insert_sync(Data::new(d, checker.clone()), Data::new(d, checker.clone()))
                        .is_ok()
                );
                *hashmap
                    .entry_sync(Data::new(d, checker.clone()))
                    .or_insert(Data::new(d + 1, checker.clone()))
                    .get_mut() = Data::new(d + 2, checker.clone());
            }
            hashmap.clear_sync();
            assert_eq!(checker.load(Relaxed), 0);

            for d in key..(key + range) {
                assert!(
                    hashmap
                        .insert_sync(Data::new(d, checker.clone()), Data::new(d, checker.clone()))
                        .is_ok()
                );
                *hashmap
                    .entry_sync(Data::new(d, checker.clone()))
                    .or_insert(Data::new(d + 1, checker.clone()))
                    .get_mut() = Data::new(d + 2, checker.clone());
            }
            assert_eq!(checker.load(Relaxed), range * 2);
            drop(hashmap);
            assert_eq!(checker.load(Relaxed), 0);
        }
    }
}

mod hashindex {
    use std::collections::BTreeSet;
    use std::hash::{BuildHasherDefault, Hasher};
    use std::hint::black_box;
    use std::panic::UnwindSafe;
    use std::ptr;
    use std::rc::Rc;
    use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
    use std::sync::atomic::{AtomicU64, AtomicUsize, fence};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use futures::future::join_all;
    use proptest::strategy::{Strategy, ValueTree};
    use proptest::test_runner::TestRunner;
    use tokio::sync::Barrier as AsyncBarrier;
    use tokio::task::spawn as spawn_task;

    use super::common::{LocalRef as L, R, check_equality};
    use crate::hash_index::{self, Iter};
    use crate::{Guard, HashIndex};

    static_assertions::assert_not_impl_any!(HashIndex<Rc<String>, Rc<String>>: Send, Sync);
    static_assertions::assert_not_impl_any!(hash_index::Entry<Rc<String>, Rc<String>>: Send, Sync);
    static_assertions::assert_impl_all!(HashIndex<String, String>: Send, Sync, UnwindSafe);
    static_assertions::assert_impl_all!(Iter<'static, String, String>: UnwindSafe);
    static_assertions::assert_not_impl_any!(HashIndex<String, *const String>: Send, Sync);
    static_assertions::assert_not_impl_any!(Iter<'static, String, *const String>: Send, Sync);

    #[test]
    fn boxed_peek_resize() {
        const COUNT: usize = 256;

        let hashindex = HashIndex::<Box<usize>, Box<usize>>::new();
        assert!(hashindex.insert_sync(Box::new(0), Box::new(1)).is_ok());
        let guard = Guard::new();
        let retained = hashindex.iter(&guard).next().unwrap();
        let initial_capacity = hashindex.capacity();
        let _reserve = hashindex.reserve(COUNT).unwrap();
        for key in 1..COUNT {
            assert!(
                hashindex
                    .insert_sync(Box::new(key), Box::new(key + 1))
                    .is_ok()
            );
        }
        assert!(hashindex.capacity() > initial_capacity);

        let current = hashindex.iter(&guard).find(|(key, _)| ***key == 0).unwrap();
        assert!(!ptr::eq(retained.0, current.0));
        assert!(!ptr::eq(retained.1, current.1));
        // Reading an old snapshot must not invalidate the relocated owning pointers.
        assert_eq!((**retained.0, **retained.1), (0, 1));
        assert_eq!((**current.0, **current.1), (0, 1));
        assert_eq!(
            hashindex.peek_with(&Box::new(0), |key, val| (**key, **val)),
            Some((0, 1))
        );
        assert_eq!(hashindex.len(), COUNT);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn clear_async() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let workload_size = ((1_usize << 18) / 16) * 15;
        for _ in 0..2 {
            let hashindex: HashIndex<usize, R> = HashIndex::default();
            for k in 0..workload_size {
                assert!(hashindex.insert_async(k, R::new(&INST_CNT)).await.is_ok());
            }
            assert!(INST_CNT.load(Relaxed) >= workload_size);
            assert_eq!(hashindex.len(), workload_size);
            hashindex.clear_async().await;
            drop(hashindex);
            assert_eq!(INST_CNT.load(Relaxed), 0);
        }
    }

    #[test]
    fn clear_sync() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        for workload_size in 2..64 {
            let hashindex: HashIndex<usize, R> = HashIndex::default();
            for k in 0..workload_size {
                assert!(hashindex.insert_sync(k, R::new(&INST_CNT)).is_ok());
            }
            assert!(INST_CNT.load(Relaxed) >= workload_size);
            assert_eq!(hashindex.len(), workload_size);
            hashindex.clear_sync();
            drop(hashindex);
            assert_eq!(INST_CNT.load(Relaxed), 0);
        }
    }

    #[test]
    fn traits() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let workload_size = 256;
        let hashindex = (0..workload_size)
            .map(|k| (k / 2, R::new(&INST_CNT)))
            .collect::<HashIndex<usize, R>>();
        assert_eq!(hashindex.len(), workload_size / 2);
        drop(hashindex);
        assert_eq!(INST_CNT.load(Relaxed), 0);

        let hashindex: HashIndex<usize, R> = HashIndex::with_capacity(1024);

        for k in 0..workload_size {
            assert!(hashindex.insert_sync(k, R::new(&INST_CNT)).is_ok());
        }
        let hashindex_clone = hashindex.clone();
        drop(hashindex);
        for k in 0..workload_size {
            assert!(hashindex_clone.peek_with(&k, |_, _| ()).is_some());
        }
        drop(hashindex_clone);
        assert_eq!(INST_CNT.load(Relaxed), 0);

        check_equality::<HashIndex<String, usize>>(
            |table, key, value| assert!(table.insert_sync(key.to_owned(), value).is_ok()),
            |table, key| assert!(table.remove_sync(key)),
        );
    }

    #[test]
    fn read_write() {
        let hashindex: Arc<HashIndex<u64, u64>> = Arc::new(HashIndex::new());
        assert!(hashindex.insert_sync(3, 3).is_ok());
        let hashindex_clone = hashindex.clone();
        let reader = thread::spawn(move || {
            for _ in 0..256 {
                let g = Guard::new();
                if let Some(v) = hashindex_clone.peek(&3, &g) {
                    black_box(*v);
                }
            }
        });
        let writer = thread::spawn(move || {
            for _ in 0..256 {
                assert!(hashindex.remove_sync(&3));
                assert!(hashindex.insert_sync(3, 3).is_ok());
            }
        });
        assert!(reader.join().is_ok());
        assert!(writer.join().is_ok());
    }

    #[test]
    fn peek_update() {
        #[derive(Default)]
        struct CollidingHasher;
        impl Hasher for CollidingHasher {
            fn finish(&self) -> u64 {
                0
            }
            fn write(&mut self, _: &[u8]) {}
        }

        let num_iter = if cfg!(miri) { 2 } else { 16 };
        let num_threads = if cfg!(miri) { 2 } else { 4 };
        for _ in 0..num_iter {
            let index = HashIndex::<u64, u64, BuildHasherDefault<CollidingHasher>>::default();
            index.insert_sync(0, 0).unwrap();
            let barrier = Barrier::new(num_threads);
            let missing = thread::scope(|scope| {
                let workers = (0..num_threads)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            let mut missing = 0;
                            for value in 0..num_iter * num_iter {
                                index.get_sync(&0).unwrap().update(value);
                                let guard = Guard::new();
                                missing += usize::from(index.peek(&0, &guard).is_none());
                            }
                            missing
                        })
                    })
                    .collect::<Vec<_>>();
                workers
                    .into_iter()
                    .map(|worker| worker.join().unwrap())
                    .sum::<usize>()
            });
            assert!(index.peek_with(&0, |_, _| ()).is_some());
            assert_eq!(missing, 0);
        }
    }

    #[test]
    fn string_key() {
        let num_iter = if cfg!(miri) { 4 } else { 4096 };
        let hashindex1: HashIndex<String, u32> = HashIndex::default();
        let hashindex2: HashIndex<u32, String> = HashIndex::default();
        let mut checker1 = BTreeSet::new();
        let mut checker2 = BTreeSet::new();
        let mut runner = TestRunner::default();
        for i in 0..num_iter {
            let prop_str = "[a-z]{1,16}".new_tree(&mut runner).unwrap();
            let str_val = prop_str.current();
            if hashindex1.insert_sync(str_val.clone(), i).is_ok() {
                checker1.insert((str_val.clone(), i));
            }
            let str_borrowed = str_val.as_str();
            assert!(hashindex1.peek_with(str_borrowed, |_, _| ()).is_some());

            if hashindex2.insert_sync(i, str_val.clone()).is_ok() {
                checker2.insert((i, str_val.clone()));
            }
        }
        assert_eq!(hashindex1.len(), checker1.len());
        assert_eq!(hashindex2.len(), checker2.len());
        for iter in checker1 {
            assert!(hashindex1.remove_sync(iter.0.as_str()));
        }
        for iter in checker2 {
            assert!(hashindex2.remove_sync(&iter.0));
        }
        assert_eq!(hashindex1.len(), 0);
        assert_eq!(hashindex2.len(), 0);
    }

    #[test]
    fn local_ref() {
        let workload_size = 256;
        let cnt = AtomicUsize::new(0);
        let hashindex: HashIndex<usize, L> = HashIndex::default();

        for k in 0..workload_size {
            assert!(hashindex.insert_sync(k, L::new(&cnt)).is_ok());
        }
        hashindex.retain_sync(|k, _| {
            assert!(*k < workload_size);
            true
        });
        assert_eq!(cnt.load(Relaxed), workload_size);

        for k in 0..workload_size / 2 {
            assert!(hashindex.remove_sync(&k));
        }
        hashindex.retain_sync(|k, _| {
            assert!(*k >= workload_size / 2);
            true
        });

        drop(hashindex);
        assert_eq!(cnt.load(Relaxed), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 48)]
    async fn insert_peek_remove_async() {
        let hashindex: Arc<HashIndex<usize, (usize, usize)>> = Arc::new(HashIndex::default());
        let num_tasks = 32;
        let workload_size = 4 * 1024 * 1024;

        for k in 0..num_tasks {
            assert!(hashindex.insert_async(k, (k, k)).await.is_ok());
        }

        let mut tasks = Vec::with_capacity(num_tasks);
        let barrier = Arc::new(AsyncBarrier::new(num_tasks));
        for task_id in 0..num_tasks {
            let barrier = barrier.clone();
            let hashindex = hashindex.clone();
            tasks.push(spawn_task(async move {
                barrier.wait().await;
                if task_id == 0 {
                    for k in num_tasks..workload_size {
                        assert!(hashindex.insert_async(k, (k, k)).await.is_ok());
                    }
                    for k in num_tasks..workload_size {
                        assert!(hashindex.remove_async(&k).await);
                    }
                } else {
                    for k in 0..num_tasks {
                        if k % 2 == 0 {
                            assert!(hashindex.peek_with(&k, |_, _| ()).is_some());
                        } else {
                            assert!(hashindex.read_async(&k, |_, _| ()).await.is_some());
                        }
                    }
                }
            }));
        }

        for task in join_all(tasks).await {
            assert!(task.is_ok());
        }
    }

    #[test]
    fn insert_peek_remove_sync() {
        let hashindex: Arc<HashIndex<usize, usize>> = Arc::new(HashIndex::default());
        let num_threads = if cfg!(miri) { 2 } else { 4 };
        let workload_size = if cfg!(miri) { 512 } else { 1024 * 1024 };

        for k in 0..num_threads {
            assert!(hashindex.insert_sync(k, k).is_ok());
        }

        let mut threads = Vec::with_capacity(num_threads);
        let barrier = Arc::new(Barrier::new(num_threads));
        for task_id in 0..num_threads {
            let barrier = barrier.clone();
            let hashindex = hashindex.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                if task_id == 0 {
                    for k in num_threads..workload_size {
                        assert!(hashindex.insert_sync(k, k).is_ok());
                    }
                    for k in num_threads..workload_size {
                        assert!(hashindex.remove_sync(&k));
                    }
                } else {
                    for k in 0..num_threads {
                        if k % 2 == 0 {
                            assert!(hashindex.peek_with(&k, |_, _| ()).is_some());
                        } else {
                            assert!(hashindex.read_sync(&k, |_, _| ()).is_some());
                        }
                    }
                }
            }));
        }

        for thread in threads {
            assert!(thread.join().is_ok());
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn peek_remove_insert_async() {
        let hashindex: Arc<HashIndex<usize, String>> = Arc::new(HashIndex::default());
        let num_tasks = 4;
        let num_iter = 64;
        let workload_size = 256;

        let str = "HOW ARE YOU HOW ARE YOU";
        for k in 0..num_tasks * workload_size {
            assert!(hashindex.insert_async(k, str.to_string()).await.is_ok());
        }

        let mut tasks = Vec::with_capacity(num_tasks);
        let barrier = Arc::new(AsyncBarrier::new(num_tasks));
        for task_id in 0..num_tasks {
            let barrier = barrier.clone();
            let hashindex = hashindex.clone();
            tasks.push(spawn_task(async move {
                barrier.wait().await;
                let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                if task_id == 0 {
                    for _ in 0..num_iter {
                        let v = {
                            let guard = Guard::new();
                            let v = hashindex.peek(&(task_id * workload_size), &guard).unwrap();
                            assert_eq!(str, v);
                            v.to_owned()
                        };
                        fence(Acquire);
                        for id in range.clone() {
                            assert!(hashindex.remove_async(&id).await);
                            assert!(hashindex.insert_async(id, str.to_string()).await.is_ok());
                        }
                        fence(Acquire);
                        assert_eq!(str, v);
                    }
                } else {
                    for _ in 0..num_iter {
                        for id in range.clone() {
                            assert!(hashindex.remove_async(&id).await);
                            assert!(hashindex.insert_async(id, str.to_string()).await.is_ok());
                        }
                    }
                }
            }));
        }

        for task in join_all(tasks).await {
            assert!(task.is_ok());
        }

        assert_eq!(hashindex.len(), num_tasks * workload_size);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn rebuild_async() {
        let hashindex: Arc<HashIndex<usize, usize>> = Arc::new(HashIndex::default());
        let num_tasks = 4;
        let num_iter = 64;
        let workload_size = 256;

        for k in 0..num_tasks * workload_size {
            assert!(hashindex.insert_sync(k, k).is_ok());
        }

        let mut tasks = Vec::with_capacity(num_tasks);
        let barrier = Arc::new(AsyncBarrier::new(num_tasks));
        for task_id in 0..num_tasks {
            let barrier = barrier.clone();
            let hashindex = hashindex.clone();
            tasks.push(spawn_task(async move {
                barrier.wait().await;
                let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                for _ in 0..num_iter {
                    for id in range.clone() {
                        assert!(hashindex.remove_async(&id).await);
                        assert!(hashindex.insert_async(id, id).await.is_ok());
                    }
                }
            }));
        }

        for task in join_all(tasks).await {
            assert!(task.is_ok());
        }

        assert_eq!(hashindex.len(), num_tasks * workload_size);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn entry_read_next_async() {
        let hashindex: Arc<HashIndex<usize, usize>> = Arc::new(HashIndex::default());
        for _ in 0..64 {
            let num_tasks = 8;
            let workload_size = 512;
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let hashindex = hashindex.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashindex.insert_async(id, id).await;
                        assert!(result.is_ok());
                    }
                    for id in range.clone() {
                        assert!(hashindex.peek_with(&id, |_, _| ()).is_some());
                    }

                    let mut in_range = 0;
                    let mut entry = hashindex.begin_async().await;
                    while let Some(current_entry) = entry.take() {
                        if range.contains(current_entry.key()) {
                            in_range += 1;
                        }
                        entry = current_entry.next_async().await;
                    }
                    assert!(in_range >= workload_size, "{in_range} {workload_size}");

                    let mut removed = 0;
                    hashindex
                        .retain_async(|k, _| {
                            if range.contains(k) {
                                removed += 1;
                                false
                            } else {
                                true
                            }
                        })
                        .await;
                    assert_eq!(removed, workload_size);

                    let mut entry = hashindex.begin_async().await;
                    while let Some(current_entry) = entry.take() {
                        assert!(!range.contains(current_entry.key()));
                        entry = current_entry.next_async().await;
                    }
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }

            assert_eq!(hashindex.len(), 0);
        }
    }

    #[test]
    fn entry_read_next_sync() {
        let num_iter = if cfg!(miri) { 2 } else { 64 };
        let hashindex: Arc<HashIndex<usize, usize>> = Arc::new(HashIndex::default());
        for _ in 0..num_iter {
            let num_threads = if cfg!(miri) { 2 } else { 8 };
            let workload_size = if cfg!(miri) { 64 } else { 256 };
            let mut threads = Vec::with_capacity(num_threads);
            let barrier = Arc::new(Barrier::new(num_threads));
            for thread_id in 0..num_threads {
                let barrier = barrier.clone();
                let hashindex = hashindex.clone();
                threads.push(thread::spawn(move || {
                    barrier.wait();
                    let range = (thread_id * workload_size)..((thread_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashindex.insert_sync(id, id);
                        assert!(result.is_ok());
                    }
                    for id in range.clone() {
                        assert!(hashindex.peek_with(&id, |_, _| ()).is_some());
                    }

                    let mut in_range = 0;
                    let mut entry = hashindex.begin_sync();
                    while let Some(current_entry) = entry.take() {
                        if range.contains(current_entry.key()) {
                            in_range += 1;
                        }
                        entry = current_entry.next_sync();
                    }
                    assert!(in_range >= workload_size, "{in_range} {workload_size}");

                    let mut removed = 0;
                    hashindex.retain_sync(|k, _| {
                        if range.contains(k) {
                            removed += 1;
                            false
                        } else {
                            true
                        }
                    });
                    assert_eq!(removed, workload_size);

                    let mut entry = hashindex.begin_sync();
                    while let Some(current_entry) = entry.take() {
                        assert!(!range.contains(current_entry.key()));
                        entry = current_entry.next_sync();
                    }
                }));
            }

            for thread in threads {
                assert!(thread.join().is_ok());
            }

            assert_eq!(hashindex.len(), 0);
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn insert_retain_remove_async() {
        let data_size = 4096;
        for _ in 0..16 {
            let hashindex: Arc<HashIndex<u64, u64>> = Arc::new(HashIndex::default());
            let hashindex_clone = hashindex.clone();
            let barrier = Arc::new(AsyncBarrier::new(2));
            let barrier_clone = barrier.clone();
            let inserted = Arc::new(AtomicU64::new(0));
            let inserted_clone = inserted.clone();
            let removed = Arc::new(AtomicU64::new(data_size));
            let removed_clone = removed.clone();
            let task = spawn_task(async move {
                barrier_clone.wait().await;
                let mut checker = BTreeSet::new();
                let mut max = inserted_clone.load(Acquire);
                hashindex_clone.retain_sync(|k, _| {
                    checker.insert(*k);
                    true
                });
                for key in 0..max {
                    assert!(checker.contains(&key));
                }

                barrier_clone.wait().await;
                checker.clear();
                max = inserted_clone.load(Acquire);
                hashindex_clone
                    .retain_async(|k, _| {
                        checker.insert(*k);
                        true
                    })
                    .await;
                for key in 0..max {
                    assert!(checker.contains(&key));
                }

                barrier_clone.wait().await;
                max = removed_clone.load(Acquire);
                hashindex_clone.retain_sync(|k, _| {
                    assert!(*k < max);
                    true
                });

                barrier_clone.wait().await;
                max = removed_clone.load(Acquire);
                hashindex_clone
                    .retain_async(|k, _| {
                        assert!(*k < max);
                        true
                    })
                    .await;
            });

            barrier.wait().await;
            for i in 0..data_size {
                if i == data_size / 2 {
                    barrier.wait().await;
                }
                assert!(hashindex.insert_sync(i, i).is_ok());
                inserted.store(i, Release);
            }

            barrier.wait().await;
            for i in (0..data_size).rev() {
                if i == data_size / 2 {
                    barrier.wait().await;
                }
                assert!(hashindex.remove_sync(&i));
                removed.store(i, Release);
            }

            assert!(task.await.is_ok());
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn update_get_async() {
        let hashindex: Arc<HashIndex<usize, usize>> = Arc::new(HashIndex::default());
        for _ in 0..256 {
            let num_tasks = 8;
            let workload_size = 256;
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let hashindex = hashindex.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashindex.insert_async(id, id).await;
                        assert!(result.is_ok());
                        let entry = hashindex.get_async(&id).await.unwrap();
                        assert_eq!(*entry.get(), id);
                    }
                    for id in range.clone() {
                        hashindex.peek_with(&id, |k, v| assert_eq!(k, v));
                        let mut entry = hashindex.get_async(&id).await.unwrap();
                        assert_eq!(*entry.get(), id);
                        entry.update(usize::MAX);
                    }
                    for id in range.clone() {
                        hashindex.peek_with(&id, |_, v| assert_eq!(*v, usize::MAX));
                        let entry = hashindex.get_async(&id).await.unwrap();
                        assert_eq!(*entry.get(), usize::MAX);
                        entry.remove_entry();
                    }
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }

            assert_eq!(hashindex.len(), 0);
        }
    }

    #[test]
    fn update_get_sync() {
        let num_threads = if cfg!(miri) { 2 } else { 8 };
        let num_iters = if cfg!(miri) { 1 } else { 256 };
        let hashindex: Arc<HashIndex<usize, usize>> = Arc::new(HashIndex::default());
        for _ in 0..num_iters {
            let workload_size = 256;
            let mut threads = Vec::with_capacity(num_threads);
            let barrier = Arc::new(Barrier::new(num_threads));
            for thread_id in 0..num_threads {
                let barrier = barrier.clone();
                let hashindex = hashindex.clone();
                threads.push(thread::spawn(move || {
                    barrier.wait();
                    let range = (thread_id * workload_size)..((thread_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashindex.insert_sync(id, id);
                        assert!(result.is_ok());
                        let entry = hashindex.get_sync(&id).unwrap();
                        assert_eq!(*entry.get(), id);
                    }
                    for id in range.clone() {
                        hashindex.peek_with(&id, |k, v| assert_eq!(k, v));
                        let mut entry = hashindex.get_sync(&id).unwrap();
                        assert_eq!(*entry.get(), id);
                        entry.update(usize::MAX);
                    }
                    for id in range.clone() {
                        hashindex.peek_with(&id, |_, v| assert_eq!(*v, usize::MAX));
                        let entry = hashindex.get_sync(&id).unwrap();
                        assert_eq!(*entry.get(), usize::MAX);
                        entry.remove_entry();
                    }
                }));
            }

            for thread in threads {
                assert!(thread.join().is_ok());
            }

            assert_eq!(hashindex.len(), 0);
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn insert_retain_async() {
        let hashindex: Arc<HashIndex<usize, usize>> = Arc::new(HashIndex::default());
        for _ in 0..256 {
            let num_tasks = 8;
            let workload_size = 256;
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let hashindex = hashindex.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        let result = hashindex.insert_async(id, id).await;
                        assert!(result.is_ok());
                    }
                    for id in range.clone() {
                        let result = hashindex.insert_async(id, id).await;
                        assert_eq!(result, Err((id, id)));
                    }
                    let mut iterated = 0;
                    hashindex.iter(&Guard::new()).for_each(|(k, _)| {
                        if range.contains(k) {
                            iterated += 1;
                        }
                    });
                    assert!(iterated >= workload_size);
                    assert!(
                        hashindex
                            .iter(&Guard::new())
                            .any(|(k, _)| range.contains(k))
                    );

                    let mut removed = 0;
                    hashindex
                        .retain_async(|k, _| {
                            if range.contains(k) {
                                removed += 1;
                                false
                            } else {
                                true
                            }
                        })
                        .await;
                    assert_eq!(removed, workload_size);
                    assert!(
                        !hashindex
                            .iter(&Guard::new())
                            .any(|(k, _)| range.contains(k))
                    );
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }

            assert_eq!(hashindex.len(), 0);
        }
    }
}

mod hashset {
    use std::cell::Cell;
    use std::future::Future;
    use std::panic::UnwindSafe;
    use std::rc::Rc;

    use super::common::check_equality;
    use crate::HashSet;

    static_assertions::assert_not_impl_any!(HashSet<Rc<String>>: Send, Sync);
    static_assertions::assert_impl_all!(HashSet<String>: Send, Sync, UnwindSafe);
    static_assertions::assert_not_impl_any!(HashSet<*const String>: Send, Sync);

    fn send_future<F: Future + Send>(future: F) -> F {
        future
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn async_wrappers() {
        let hashset = HashSet::<String>::default();
        let insertion = send_future(hashset.insert_async("a".to_owned()));
        assert!(!hashset.contains_sync("a"));
        assert_eq!(insertion.await, Ok(()));
        assert_eq!(
            send_future(hashset.insert_async("a".to_owned())).await,
            Err("a".to_owned())
        );
        assert!(send_future(hashset.contains_async("a")).await);
        assert!(!send_future(hashset.contains_async("missing")).await);

        let called = Cell::new(false);
        let read = hashset.read_async("a", |key| {
            called.set(true);
            key.len()
        });
        assert!(!called.get());
        assert_eq!(read.await, Some(1));
        assert!(called.get());
        called.set(false);
        assert_eq!(
            hashset.read_async("missing", |_| called.set(true)).await,
            None
        );
        assert!(!called.get());
        assert_eq!(
            send_future(hashset.remove_if_async("a", || false)).await,
            None
        );
        assert_eq!(
            send_future(hashset.remove_if_async("a", || true)).await,
            Some("a".to_owned())
        );
        assert_eq!(send_future(hashset.remove_async("missing")).await, None);

        assert!(
            send_future(hashset.insert_async("a".to_owned()))
                .await
                .is_ok()
        );
        assert!(
            send_future(hashset.insert_async("b".to_owned()))
                .await
                .is_ok()
        );
        let mut visited = 0;
        assert!(
            hashset
                .iter_async(|_| {
                    visited += 1;
                    true
                })
                .await
        );
        assert_eq!(visited, 2);
        send_future(hashset.retain_async(|key| key == "a")).await;
        assert_eq!(
            send_future(hashset.remove_async("a")).await,
            Some("a".to_owned())
        );
        assert!(hashset.is_empty());
        assert!(hashset.insert_async("c".to_owned()).await.is_ok());
        send_future(hashset.clear_async()).await;
        assert!(hashset.is_empty());
    }

    #[test]
    fn traits() {
        let workload_size = 256;
        let hashset = (0..workload_size)
            .map(|k| k / 2)
            .collect::<HashSet<usize>>();
        assert_eq!(hashset.len(), workload_size / 2);

        check_equality::<HashSet<String>>(
            |table, key, _| assert!(table.insert_sync(key.to_owned()).is_ok()),
            |table, key| assert!(table.remove_sync(key).is_some()),
        );
    }
}

mod hashcache {
    use std::hash::{BuildHasherDefault, Hasher};
    use std::iter::from_fn;
    use std::panic::UnwindSafe;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;
    use std::thread;

    use futures::future::join_all;
    use proptest::prelude::*;
    use tokio::sync::Barrier as AsyncBarrier;
    use tokio::task::spawn as spawn_task;

    use super::common::{MaybeEq, R};
    use crate::HashCache;
    use crate::hash_cache::{self, ReplaceResult};

    static_assertions::assert_not_impl_any!(HashCache<Rc<String>, Rc<String>>: Send, Sync);
    static_assertions::assert_not_impl_any!(hash_cache::Entry<Rc<String>, Rc<String>>: Send, Sync);
    static_assertions::assert_impl_all!(HashCache<String, String>: Send, Sync, UnwindSafe);
    static_assertions::assert_not_impl_any!(HashCache<String, *const String>: Send, Sync);
    static_assertions::assert_impl_all!(hash_cache::OccupiedEntry<String, String>: Send, Sync);
    static_assertions::assert_not_impl_any!(hash_cache::OccupiedEntry<String, *const String>: Send, Sync, UnwindSafe);
    static_assertions::assert_impl_all!(hash_cache::VacantEntry<String, String>: Send, Sync);
    static_assertions::assert_not_impl_any!(hash_cache::VacantEntry<String, *const String>: Send, Sync, UnwindSafe);

    #[cfg_attr(miri, ignore)]
    #[test]
    fn set_maximum_capacity() {
        let hashcache: HashCache<usize, usize> = HashCache::with_capacity(128, 256);
        for key in 4096..8192 {
            assert!(hashcache.put_sync(key, key).is_ok());
        }
        thread::scope(|scope| {
            for worker in 0..4 {
                let hashcache = &hashcache;
                scope.spawn(move || {
                    for k in 0..256 {
                        hashcache.set_maximum_capacity(if k % 2 == 0 { 64 } else { 1024 });
                        assert!(hashcache.put_sync(worker * 256 + k, k).is_ok());
                        assert_eq!(*hashcache.capacity_range().start(), 128);
                        assert!(*hashcache.capacity_range().end() >= 128);
                        hashcache.remove_sync(&(worker * 256 + k));
                    }
                });
            }
        });
        assert_eq!(hashcache.set_maximum_capacity(512), 512);
        assert_eq!(hashcache.capacity_range(), 128..=512);
    }

    #[cfg_attr(miri, ignore)]
    #[test]
    fn automatic_shrink_preserves_entries() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        #[derive(Default)]
        struct IdentityHasher(u64);
        impl Hasher for IdentityHasher {
            fn finish(&self) -> u64 {
                self.0
            }
            fn write(&mut self, _: &[u8]) {
                unreachable!()
            }
            fn write_u64(&mut self, key: u64) {
                self.0 = key;
            }
        }
        let cache = HashCache::with_capacity_and_hasher(
            256,
            1024,
            BuildHasherDefault::<IdentityHasher>::default(),
        );
        let key = |bucket: u64, slot: u64| (bucket << 59) | (slot << 8);
        for slot in 0..25 {
            for bucket in 0..32 {
                assert!(matches!(
                    cache.put_sync(key(bucket, slot), R::new(&INST_CNT)),
                    Ok(None)
                ));
            }
        }
        assert_eq!(cache.capacity(), 1024);
        assert_eq!(cache.len(), 800);
        let mut removed = 0;
        for bucket in 0..32 {
            if (8..12).contains(&bucket) {
                continue;
            }
            for slot in 0..25 {
                if cache.remove_sync(&key(bucket, slot)).is_some() {
                    removed += 1;
                }
            }
        }
        assert_eq!(cache.capacity(), 256);
        assert_eq!(removed, 700);
        assert_eq!(cache.len(), 100);
        assert_eq!(INST_CNT.load(Relaxed), 100);
        for bucket in 8..12 {
            for slot in 0..25 {
                assert!(cache.remove_sync(&key(bucket, slot)).is_some());
            }
        }
        assert!(cache.is_empty());
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[test]
    fn maximum_capacity_shrink() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let hashcache = HashCache::<usize, R>::with_capacity(0, 512);
        for key in 0..4096 {
            assert!(hashcache.put_sync(key, R::new(&INST_CNT)).is_ok());
        }
        assert_eq!(hashcache.capacity(), 512);
        assert_eq!(hashcache.len(), 512);
        assert_eq!(INST_CNT.load(Relaxed), 512);

        assert_eq!(hashcache.set_maximum_capacity(256), 256);
        assert_eq!(hashcache.set_maximum_capacity(64), 64);
        for key in 4096..8192 {
            assert!(hashcache.put_sync(key, R::new(&INST_CNT)).is_ok());
        }
        assert_eq!(hashcache.capacity_range(), 0..=64);
        assert_eq!(hashcache.capacity(), 64);
        assert_eq!(hashcache.len(), 512);
        assert_eq!(INST_CNT.load(Relaxed), 512);
        drop(hashcache);
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[test]
    fn from_iter() {
        let hashcache = (0..1024)
            .filter(|_| true)
            .map(|k| (k, k))
            .collect::<HashCache<usize, usize>>();
        assert_eq!(*hashcache.capacity_range().start(), 1024);
        assert!(*hashcache.capacity_range().end() >= 2048);
        assert!(hashcache.len() > 64);

        let mut entries = (0..1024).map(|k| (k, k));
        let hashcache = from_fn(|| entries.next()).collect::<HashCache<usize, usize>>();
        assert_eq!(*hashcache.capacity_range().start(), 0);
        assert!(*hashcache.capacity_range().end() >= 2048);
        assert!(hashcache.len() > 64);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn replace_async() {
        let hashcache: HashCache<MaybeEq, u64> = HashCache::default();
        let workload_size = 256;
        for k in 0..workload_size {
            let ReplaceResult::NotReplaced(v) = hashcache.replace_async(MaybeEq(k, 0)).await else {
                unreachable!();
            };
            v.put_entry(k);
        }
        for k in 0..workload_size {
            let ReplaceResult::Replaced(o, p) = hashcache.replace_async(MaybeEq(k, 1)).await else {
                continue;
            };
            assert_eq!(p.1, 0);
            assert_eq!(o.get(), &k);
        }
        assert!(hashcache.iter_async(|k, _| k.1 == 1).await);
    }

    #[test]
    fn replace_sync() {
        let hashcache: HashCache<MaybeEq, u64> = HashCache::default();
        let workload_size = 256;
        for k in 0..workload_size {
            let ReplaceResult::NotReplaced(v) = hashcache.replace_sync(MaybeEq(k, 0)) else {
                unreachable!();
            };
            v.put_entry(k);
        }
        for k in 0..workload_size {
            let ReplaceResult::Replaced(o, p) = hashcache.replace_sync(MaybeEq(k, 1)) else {
                continue;
            };
            assert_eq!(p.1, 0);
            assert_eq!(o.get(), &k);
        }
        assert!(hashcache.iter_sync(|k, _| k.1 == 1));
    }

    #[test]
    fn put_full_clear_put() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);
        let capacity = 256;
        let hashcache: HashCache<usize, R> = HashCache::with_capacity(capacity, capacity);

        let mut max_key = 0;
        for k in 0..=capacity {
            if let Ok(Some(_)) = hashcache.put_sync(k, R::new(&INST_CNT)) {
                max_key = k;
                break;
            }
        }

        hashcache.clear_sync();
        for k in 0..=capacity {
            if let Ok(Some(_)) = hashcache.put_sync(k, R::new(&INST_CNT)) {
                assert_eq!(max_key, k);
                break;
            }
        }

        assert!(INST_CNT.load(Relaxed) <= hashcache.capacity());
        drop(hashcache);
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn put_full_clear_put_async() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);
        let capacity = 256;
        let hashcache: HashCache<usize, R> = HashCache::with_capacity(capacity, capacity);

        let mut max_key = 0;
        for k in 0..=capacity {
            if let Ok(Some(_)) = hashcache.put_async(k, R::new(&INST_CNT)).await {
                max_key = k;
                break;
            }
        }

        for i in 0..4 {
            if i % 2 == 0 {
                hashcache.clear_async().await;
            } else {
                hashcache.clear_sync();
            }
            for k in 0..=capacity {
                if let Ok(Some(_)) = hashcache.put_async(k, R::new(&INST_CNT)).await {
                    assert_eq!(max_key, k);
                    break;
                }
            }
        }

        assert!(INST_CNT.load(Relaxed) <= hashcache.capacity());
        drop(hashcache);
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[test]
    fn put_retain_get() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);
        let workload_size = 256;
        let retain_limit = 64;
        let hashcache: HashCache<usize, R> = HashCache::with_capacity(0, 256);

        for k in 0..workload_size {
            assert!(hashcache.put_sync(k, R::new(&INST_CNT)).is_ok());
        }

        hashcache.retain_sync(|k, _| *k <= retain_limit);
        for k in 0..workload_size {
            if hashcache.get_sync(&k).is_some() {
                assert!(k <= retain_limit);
            }
        }
        for k in 0..workload_size {
            if hashcache.put_sync(k, R::new(&INST_CNT)).is_err() {
                assert!(k <= retain_limit);
            }
        }

        hashcache.retain_sync(|k, _| *k > retain_limit);
        for k in 0..workload_size {
            if hashcache.get_sync(&k).is_some() {
                assert!(k > retain_limit);
            }
        }
        for k in 0..workload_size {
            if hashcache.put_sync(k, R::new(&INST_CNT)).is_err() {
                assert!(k > retain_limit);
            }
        }

        assert!(INST_CNT.load(Relaxed) <= hashcache.capacity());
        drop(hashcache);

        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[test]
    fn sparse_cache() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);
        let hashcache = HashCache::<usize, R>::with_capacity(64, 64);
        for s in 0..16 {
            for k in s * 4..s * 4 + 4 {
                assert!(hashcache.put_sync(k, R::new(&INST_CNT)).is_ok());
            }
            hashcache.retain_sync(|k, _| *k % 2 == 0);
            for k in s * 4..s * 4 + 4 {
                if hashcache.put_sync(k, R::new(&INST_CNT)).is_err() {
                    assert_eq!(k % 2, 0);
                }
            }
            hashcache.clear_sync();
        }

        drop(hashcache);

        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn put_get_remove() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);
        let hashcache: Arc<HashCache<usize, R>> = Arc::new(HashCache::default());
        for _ in 0..256 {
            let num_tasks = 8;
            let workload_size = 256;
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let hashcache = hashcache.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        if id % 4 == 0 {
                            hashcache.entry_async(id).await.or_put(R::new(&INST_CNT));
                        } else {
                            assert!(hashcache.put_async(id, R::new(&INST_CNT)).await.is_ok());
                        }
                    }
                    let mut hit_count = 0;
                    for id in range.clone() {
                        let hit = hashcache.get_async(&id).await.is_some();
                        if hit {
                            hit_count += 1;
                        }
                    }
                    assert!(hit_count <= *hashcache.capacity_range().end());
                    let mut remove_count = 0;
                    for id in range.clone() {
                        let removed = hashcache.remove_async(&id).await.is_some();
                        if removed {
                            remove_count += 1;
                        }
                    }
                    assert!(remove_count <= hit_count);
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }

            assert_eq!(hashcache.len(), 0);
        }
        drop(hashcache);
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn put_remove_maintain() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);
        for _ in 0..64 {
            let hashcache: Arc<HashCache<usize, R>> = Arc::new(HashCache::with_capacity(256, 1024));
            let num_tasks = 8;
            let workload_size = 2048;
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            let evicted = Arc::new(AtomicUsize::new(0));
            let removed = Arc::new(AtomicUsize::new(0));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let evicted = evicted.clone();
                let removed = removed.clone();
                let hashcache = hashcache.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    let mut cnt = 0;
                    for key in range.clone() {
                        let result = hashcache.put_async(key, R::new(&INST_CNT)).await;
                        match result {
                            Ok(Some(_)) => cnt += 1,
                            Ok(_) => (),
                            Err(_) => unreachable!(),
                        }
                    }
                    evicted.fetch_add(cnt, Relaxed);
                    cnt = 0;
                    for key in range.clone() {
                        let result = hashcache.remove_async(&key).await;
                        if result.is_some() {
                            cnt += 1;
                        }
                    }
                    removed.fetch_add(cnt, Relaxed);
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }
            assert_eq!(
                evicted.load(Relaxed) + removed.load(Relaxed),
                workload_size * num_tasks
            );
            assert_eq!(hashcache.len(), 0);
            assert_eq!(INST_CNT.load(Relaxed), 0);
        }
    }

    proptest! {
        #[cfg_attr(miri, ignore)]
        #[test]
        fn capacity(xs in 0_usize..256) {
            let hashcache: HashCache<usize, usize> = HashCache::with_capacity(0, 64);
            for k in 0..xs {
                assert!(hashcache.put_sync(k, k).is_ok());
            }
            assert!(hashcache.capacity() <= 64);

            let hashcache: HashCache<usize, usize> = HashCache::with_capacity(xs, xs * 2);
            for k in 0..xs {
                assert!(hashcache.put_sync(k, k).is_ok());
            }
            if xs == 0 {
                assert_eq!(hashcache.capacity_range(), 0..=64);
            } else {
                assert_eq!(hashcache.capacity_range(), xs.next_power_of_two().max(64)..=(xs * 2).next_power_of_two().max(64));
            }
         }
    }
}

mod treeindex {
    use std::borrow::Borrow;
    use std::cmp::Ordering;
    use std::collections::BTreeSet;
    use std::iter::empty;
    use std::ops::RangeInclusive;
    use std::panic::{AssertUnwindSafe, UnwindSafe, catch_unwind};
    use std::rc::Rc;
    use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use futures::future::join_all;
    use proptest::prelude::*;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    use sdd::Shared;
    use tokio::sync::Barrier as AsyncBarrier;
    use tokio::task::spawn as spawn_task;
    use tokio::task::yield_now;

    use super::common::{R, check_equality};
    use crate::tree_index::{Iter, Proximity, Range};
    use crate::{Comparable, Equivalent, Guard, TreeIndex};

    static_assertions::assert_not_impl_any!(TreeIndex<Rc<String>, Rc<String>>: Send, Sync);
    static_assertions::assert_impl_all!(TreeIndex<String, String>: Send, Sync, UnwindSafe);
    static_assertions::assert_impl_all!(Iter<'static, String, String>: UnwindSafe);
    static_assertions::assert_impl_all!(Range<'static, String, String, String, RangeInclusive<String>>: UnwindSafe);
    static_assertions::assert_not_impl_any!(TreeIndex<String, *const String>: Send, Sync);
    static_assertions::assert_not_impl_any!(Iter<'static, String, *const String>: Send, Sync);
    static_assertions::assert_not_impl_any!(Range<'static, String, *const String, String, RangeInclusive<String>>: Send, Sync);

    #[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
    struct CmpTest(String, usize);

    impl Comparable<CmpTest> for &str {
        fn compare(&self, key: &CmpTest) -> Ordering {
            self.cmp(&key.0.borrow())
        }
    }

    impl Equivalent<CmpTest> for &str {
        fn equivalent(&self, key: &CmpTest) -> bool {
            key.0.eq(self)
        }
    }

    #[test]
    fn comparable() {
        let tree: TreeIndex<CmpTest, usize> = TreeIndex::default();

        for key in ["A", "B", "C", "Z", "Y", "X"] {
            assert!(tree.insert_sync(CmpTest(key.to_owned(), 0), 0).is_ok());
            assert_eq!(tree.peek_with(&key, |_, val| *val), Some(0));
        }

        let guard = Guard::new();
        let keys = tree
            .range("B".."Y", &guard)
            .fold(Vec::new(), |mut keys, (key, _)| {
                keys.push(key.0.as_str());
                keys
            });
        assert_eq!(keys, ["B", "C", "X"]);
        let keys = tree
            .range("B".."Y", &guard)
            .rfold(Vec::new(), |mut keys, (key, _)| {
                keys.push(key.0.as_str());
                keys
            });
        assert_eq!(keys, ["X", "C", "B"]);
        let mut range = tree.range("C".."Y", &guard);
        assert_eq!(range.next().unwrap().0.0, "C");
        assert_eq!(range.next_back().unwrap().0.0, "X");
        assert!(range.next_back().is_none());
        assert!(range.next().is_none());

        tree.remove_range_sync("C".."Y");

        for key in ["A", "B", "C", "X", "Y", "Z"] {
            let expected = if ("C".."Y").contains(&key) {
                None
            } else {
                Some(0)
            };
            assert_eq!(tree.peek_with(&key, |_, val| *val), expected);
        }
    }

    #[test]
    fn boxed_insert() {
        let tree = TreeIndex::new();
        assert!(tree.insert_sync(1_u32, Box::new(0_u8)).is_ok());
        drop(tree);

        let tree = TreeIndex::new();
        assert!(tree.insert_sync(Box::new(1_u32), Box::new(2_u32)).is_ok());
        let cloned = tree.clone();
        assert_eq!(
            cloned.peek_with(&Box::new(1), |key, val| (**key, **val)),
            Some((1, 2))
        );
        assert_eq!(
            tree.insert_sync(Box::new(1), Box::new(3)),
            Err((Box::new(1), Box::new(3)))
        );
        tree.upsert_sync(Box::new(1), Box::new(4));
        assert_eq!(tree.peek_with(&Box::new(1), |_, val| **val), Some(4));
    }

    #[test]
    fn boxed_node_split() {
        const LEAF_LEN: u32 = if usize::BITS == 64 { 15 } else { 7 };

        let count = (LEAF_LEN + 1) * (LEAF_LEN + 1);
        let tree = TreeIndex::new();
        let guard = Guard::new();
        assert!(
            tree.insert_sync(Box::new(count - 1), Box::new(count))
                .is_ok()
        );
        let retained = tree.peek_entry(&Box::new(count - 1), &guard).unwrap();
        for key in (0..count - 1).rev() {
            assert!(tree.insert_sync(Box::new(key), Box::new(key + 1)).is_ok());
        }
        assert_eq!((**retained.0, **retained.1), (count - 1, count));
        let cloned = tree.clone();
        for tree in [&tree, &cloned] {
            assert_eq!(tree.len(), count as usize);
            for (expected, (key, val)) in tree.iter(&guard).enumerate() {
                let expected = u32::try_from(expected).unwrap();
                assert_eq!((**key, **val), (expected, expected + 1));
            }
            for key in 0..count {
                assert_eq!(
                    tree.peek_with(&Box::new(key), |_, val| **val),
                    Some(key + 1)
                );
            }
        }
    }

    #[test]
    fn leaf_split_cmp_panic() {
        const LEAF_LEN: usize = if usize::BITS == 64 { 15 } else { 7 };
        static CMP_UNTIL_PANIC: AtomicUsize = AtomicUsize::new(0);
        static PANIC_DELAY: AtomicUsize = AtomicUsize::new(1);
        static DROPS: [AtomicUsize; LEAF_LEN + 2] = [const { AtomicUsize::new(0) }; LEAF_LEN + 2];

        #[derive(Eq, PartialEq)]
        struct Key(usize);

        impl Clone for Key {
            fn clone(&self) -> Self {
                CMP_UNTIL_PANIC.store(PANIC_DELAY.load(Relaxed), Relaxed);
                Self(self.0)
            }
        }

        impl Ord for Key {
            fn cmp(&self, other: &Self) -> Ordering {
                let remaining = CMP_UNTIL_PANIC.load(Relaxed);
                if remaining != 0 {
                    CMP_UNTIL_PANIC.store(remaining - 1, Relaxed);
                    assert_ne!(remaining, 1);
                }
                self.0.cmp(&other.0)
            }
        }

        impl PartialOrd for Key {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        struct Value(usize);

        impl Drop for Value {
            fn drop(&mut self) {
                DROPS[self.0].fetch_add(1, Relaxed);
            }
        }

        for upsert in [false, true] {
            for panic_delay in [1, 2] {
                PANIC_DELAY.store(panic_delay, Relaxed);
                for count in &DROPS {
                    count.store(0, Relaxed);
                }
                let treeindex = TreeIndex::new();
                // Descending keys avoid the ascending append optimization.
                for key in (0..LEAF_LEN).rev() {
                    assert!(treeindex.insert_sync(Key(key), Value(key)).is_ok());
                }
                let result = catch_unwind(AssertUnwindSafe(|| {
                    if upsert {
                        treeindex.upsert_sync(Key(LEAF_LEN), Value(LEAF_LEN));
                    } else {
                        assert!(
                            treeindex
                                .insert_sync(Key(LEAF_LEN), Value(LEAF_LEN))
                                .is_ok()
                        );
                    }
                }));
                assert!(result.is_err());
                assert_eq!(treeindex.len(), LEAF_LEN);
                drop(treeindex);

                let v = Shared::new(Value(LEAF_LEN + 1));
                drop(v);

                // Temporary split leaves may be reclaimed through the global collector.
                while DROPS[LEAF_LEN + 1].load(Relaxed) == 0 {
                    Guard::new().accelerate();
                    thread::yield_now();
                }
                let drops: Vec<_> = DROPS.iter().map(|count| count.load(Relaxed)).collect();
                assert_eq!(drops, vec![1; LEAF_LEN + 2]);
            }
        }
    }

    #[test]
    fn insert_remove_clear() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let num_threads = 3;
        let num_iter = if cfg!(miri) { 1 } else { 64 };
        let workload_size = if cfg!(miri) { 32 } else { 1024 };
        let tree: Arc<TreeIndex<String, R>> = Arc::new(TreeIndex::default());
        let mut threads = Vec::with_capacity(num_threads);
        let barrier = Arc::new(Barrier::new(num_threads));
        for task_id in 0..num_threads {
            let barrier = barrier.clone();
            let treeindex = tree.clone();
            threads.push(thread::spawn(move || {
                for _ in 0..num_iter {
                    barrier.wait();
                    match task_id {
                        0 => {
                            for k in 0..workload_size {
                                assert!(
                                    treeindex
                                        .insert_sync(format!("{k}"), R::new(&INST_CNT))
                                        .is_ok()
                                );
                            }
                        }
                        1 => {
                            for k in 0..workload_size / 16 {
                                treeindex.remove_sync(format!("{}", k * 4).as_str());
                            }
                        }
                        _ => {
                            for _ in 0..workload_size / 64 {
                                if treeindex.len() >= workload_size / 4 {
                                    treeindex.clear();
                                }
                            }
                        }
                    }
                    treeindex.clear();
                }
                drop(treeindex);
            }));
        }

        for thread in threads {
            assert!(thread.join().is_ok());
        }

        drop(tree);
        assert_eq!(INST_CNT.load(Relaxed), 0);
    }

    #[test]
    fn reclaim() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let data_size = if cfg!(miri) { 512 } else { 4096 };
        let forward_size = if cfg!(miri) { 256 } else { 4096 };
        for (size, reverse) in [(forward_size, false), (data_size, true)] {
            let tree: TreeIndex<String, R> = TreeIndex::new();
            for k in 0..size {
                assert!(tree.insert_sync(format!("{k}"), R::new(&INST_CNT)).is_ok());
            }
            assert!(INST_CNT.load(Relaxed) >= size);
            assert_eq!(tree.len(), size);
            for k in 0..size {
                let key = if reverse { size - k - 1 } else { k };
                assert!(tree.remove_sync(&format!("{key}")));
            }
            assert!(tree.is_empty());
            drop(tree);
            assert_eq!(INST_CNT.load(Relaxed), 0);
        }

        let tree: TreeIndex<String, R> = TreeIndex::new();
        for k in 0..data_size {
            assert!(tree.insert_sync(format!("{k}"), R::new(&INST_CNT)).is_ok());
        }
        assert!(INST_CNT.load(Relaxed) >= data_size);
        assert_eq!(tree.len(), data_size);
        tree.clear();
        assert!(tree.is_empty());
        drop(tree);
        assert_eq!(INST_CNT.load(Relaxed), 0);

        for (size, clear) in [(256, false), (data_size / 16, true)] {
            let tree: TreeIndex<usize, R> = TreeIndex::new();
            for k in 0..size {
                assert!(tree.insert_sync(k, R::new(&INST_CNT)).is_ok());
            }
            if clear {
                tree.clear();
            } else {
                for k in 0..size {
                    assert!(tree.remove_sync(&k));
                }
            }
            assert!(tree.is_empty());
            drop(tree);
            assert_eq!(INST_CNT.load(Relaxed), 0);
        }
    }

    #[test]
    fn traits() {
        static INST_CNT: AtomicUsize = AtomicUsize::new(0);

        let empty = empty().collect::<TreeIndex<usize, usize>>();
        assert!(empty.is_empty());
        let treeindex = [(3, 30), (1, 10), (2, 20), (1, 11), (3, 31)]
            .into_iter()
            .collect::<TreeIndex<usize, usize>>();
        assert_eq!(treeindex.len(), 3);
        {
            let guard = Guard::new();
            assert!(treeindex.iter(&guard).eq([(&1, &10), (&2, &20), (&3, &30)]));
        }

        let tree: TreeIndex<usize, R> = TreeIndex::default();

        let workload_size = 256;
        for k in 0..workload_size {
            assert!(tree.insert_sync(k, R::new(&INST_CNT)).is_ok());
        }
        let tree_clone = tree.clone();
        tree.clear();
        for k in 0..workload_size {
            assert!(tree_clone.peek_with(&k, |_, _| ()).is_some());
        }
        tree_clone.clear();
        drop(tree);
        drop(tree_clone);
        assert_eq!(INST_CNT.load(Relaxed), 0);

        check_equality::<TreeIndex<String, usize>>(
            |table, key, value| assert!(table.insert_sync(key.to_owned(), value).is_ok()),
            |table, key| assert!(table.remove_sync(key)),
        );
    }

    #[test]
    fn local_ref() {
        struct L<'a>(&'a AtomicUsize, usize);
        impl<'a> L<'a> {
            fn new(cnt: &'a AtomicUsize, key: usize) -> Self {
                cnt.fetch_add(1, Relaxed);
                L(cnt, key)
            }
        }
        impl Clone for L<'_> {
            fn clone(&self) -> Self {
                self.0.fetch_add(1, Relaxed);
                Self(self.0, self.1)
            }
        }
        impl Drop for L<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Relaxed);
            }
        }
        impl Eq for L<'_> {}
        impl Ord for L<'_> {
            fn cmp(&self, other: &Self) -> Ordering {
                self.1.cmp(&other.1)
            }
        }
        impl PartialEq for L<'_> {
            fn eq(&self, other: &Self) -> bool {
                self.1 == other.1
            }
        }
        impl PartialOrd for L<'_> {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        let workload_size = 2048;
        let cnt = AtomicUsize::new(0);
        let treeindex: TreeIndex<L, L> = TreeIndex::default();

        for k in 0..workload_size {
            assert!(
                treeindex
                    .insert_sync(L::new(&cnt, k), L::new(&cnt, k))
                    .is_ok()
            );
        }
        assert!(cnt.load(Relaxed) >= workload_size * 2);

        for k in 0..workload_size / 2 {
            assert!(treeindex.remove_sync(&L::new(&cnt, k)));
        }

        drop(treeindex);
        assert_eq!(cnt.load(Relaxed), 0);
    }

    #[test]
    fn insert_peek() {
        let num_iter = if cfg!(miri) { 2 } else { 1024 };
        let tree1: TreeIndex<String, u32> = TreeIndex::default();
        let tree2: TreeIndex<u32, String> = TreeIndex::default();
        let mut checker1 = BTreeSet::new();
        let mut checker2 = BTreeSet::new();
        let mut runner = TestRunner::default();
        for i in 0..num_iter {
            let prop_str = "[a-z]{1,16}".new_tree(&mut runner).unwrap();
            let str_val = prop_str.current();
            if tree1.insert_sync(str_val.clone(), i).is_ok() {
                checker1.insert((str_val.clone(), i));
            }
            let str_borrowed = str_val.as_str();
            assert!(tree1.peek_with(str_borrowed, |_, _| ()).is_some());

            if tree2.insert_sync(i, str_val.clone()).is_ok() {
                checker2.insert((i, str_val.clone()));
            }
        }
        for iter in &checker1 {
            let v = tree1.peek_with(iter.0.as_str(), |_, v| *v);
            assert_eq!(v.unwrap(), iter.1);
        }
        for iter in &checker2 {
            let v = tree2.peek_with(&iter.0, |_, v| v.clone());
            assert_eq!(v.unwrap(), iter.1);
        }
    }

    #[test]
    fn fold_iter() {
        fn scan(reverse: bool, fold: bool) -> Vec<usize> {
            let tree = TreeIndex::new();
            for key in (0..=512).step_by(2) {
                assert!(tree.insert_sync(key, key).is_ok());
            }
            let guard = Guard::new();
            let mut iter = tree.iter(&guard);
            let mut first = true;
            let mut append = |mut entries: Vec<_>, (key, _): (&usize, &usize)| {
                entries.push(*key);
                if first {
                    first = false;
                    for new_key in (1..512).step_by(2) {
                        assert!(tree.insert_sync(new_key, new_key).is_ok());
                    }
                    tree.remove_range_sync(200..300);
                    for new_key in 200..300 {
                        assert!(tree.insert_sync(new_key, new_key).is_ok());
                    }
                }
                entries
            };
            if fold {
                if reverse {
                    iter.rfold(Vec::new(), append)
                } else {
                    iter.fold(Vec::new(), append)
                }
            } else {
                let mut entries = Vec::new();
                loop {
                    let entry = if reverse {
                        iter.next_back()
                    } else {
                        iter.next()
                    };
                    let Some(entry) = entry else {
                        return entries;
                    };
                    entries = append(entries, entry);
                }
            }
        }

        for reverse in [false, true] {
            let expected = scan(reverse, false);
            assert_ne!(expected, Vec::<usize>::new());
            assert!(expected.windows(2).all(|pair| if reverse {
                pair[0] > pair[1]
            } else {
                pair[0] < pair[1]
            }));
            assert_eq!(scan(reverse, true), expected);
        }
    }

    #[test]
    fn fold_iter_concurrent() {
        let tree = TreeIndex::new();
        for key in 0..256 {
            assert!(tree.insert_sync(key, key).is_ok());
        }
        thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..8 {
                    tree.remove_range_sync(64..192);
                    for key in (64..192).rev() {
                        assert!(tree.insert_sync(key, key).is_ok());
                    }
                }
            });
            for _ in 0..32 {
                let guard = Guard::new();
                let append = |mut keys: Vec<_>, (key, value): (&usize, &usize)| {
                    assert_eq!(key, value);
                    keys.push(*key);
                    keys
                };
                let keys = tree.iter(&guard).fold(Vec::new(), append);
                assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
                let keys = tree.iter(&guard).rfold(Vec::new(), append);
                assert!(keys.windows(2).all(|pair| pair[0] > pair[1]));
                let keys = tree.range(32..224, &guard).fold(Vec::new(), append);
                assert!(keys.iter().all(|key| (32..224).contains(key)));
                assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
                let keys = tree.range(32..224, &guard).rfold(Vec::new(), append);
                assert!(keys.iter().all(|key| (32..224).contains(key)));
                assert!(keys.windows(2).all(|pair| pair[0] > pair[1]));
            }
        });
    }

    #[test]
    fn fold_iter_panic() {
        for reverse in [false, true] {
            let tree = TreeIndex::new();
            for key in 0..64 {
                assert!(tree.insert_sync(key, key).is_ok());
            }
            let guard = Guard::new();
            let result = catch_unwind(AssertUnwindSafe(|| {
                let panic_at = if reverse { 32 } else { 31 };
                let callback = |count, (key, _): (&usize, &usize)| {
                    assert_ne!(*key, panic_at);
                    count + 1
                };
                if reverse {
                    tree.iter(&guard).rfold(0, callback)
                } else {
                    tree.iter(&guard).fold(0, callback)
                }
            }));
            assert!(result.is_err());
            assert!(tree.remove_sync(&32));
            assert!(tree.insert_sync(32, 32).is_ok());
            assert_eq!(tree.iter(&guard).fold(0, |count, _| count + 1), 64);
        }
    }

    #[test]
    fn double_ended_iter() {
        let workload_size = if cfg!(miri) { 1024 } else { 16384 };
        let tree: TreeIndex<usize, ()> = TreeIndex::default();
        for k in 0..workload_size {
            assert!(tree.insert_sync(k, ()).is_ok());
        }

        let guard = Guard::new();
        let mut de_iter = tree.iter(&guard);
        for k in 0..workload_size / 4 {
            assert_eq!(de_iter.next_back(), Some((&(workload_size - k - 1), &())));
        }
        for k in 0..workload_size / 4 {
            assert_eq!(de_iter.next(), Some((&k, &())));
        }
        for k in 0..workload_size / 4 {
            assert_eq!(
                de_iter.next_back(),
                Some((&(workload_size - k - 1 - workload_size / 4), &()))
            );
        }
        for k in 0..workload_size / 4 {
            assert_eq!(de_iter.next(), Some((&(k + workload_size / 4), &())));
        }
        assert!(de_iter.next().is_none());
        assert!(de_iter.next_back().is_none());
        assert_eq!(tree.iter(&guard).rev().count(), workload_size);
        assert_eq!(tree.iter(&guard).rev().rev().count(), workload_size);

        // Only one end of the iterator was exhausted.
        for rev in [true, false] {
            let mut de_iter = tree.iter(&guard);
            if rev {
                let mut prev = usize::MAX;
                while let Some((key, ())) = de_iter.next_back() {
                    assert!(prev > *key);
                    prev = *key;
                }
                assert!(de_iter.next().is_none());
                assert!(!de_iter.flip());
            } else {
                let mut prev = 0;
                for (key, ()) in de_iter.by_ref() {
                    assert!(prev == 0 || prev < *key);
                    prev = *key;
                }
                assert!(de_iter.next_back().is_none());
                assert!(!de_iter.flip());
            }
        }
    }

    #[test]
    fn fold_range() {
        use std::ops::Bound::{Excluded, Included, Unbounded};
        use std::ops::RangeBounds;

        fn remaining<R: RangeBounds<usize>>(
            mut range: Range<'_, usize, usize, usize, R>,
            reverse: bool,
        ) -> Vec<(usize, usize)> {
            let mut entries = Vec::new();
            loop {
                let entry = if reverse {
                    range.next_back()
                } else {
                    range.next()
                };
                let Some((key, value)) = entry else {
                    return entries;
                };
                entries.push((*key, *value));
            }
        }

        for len in [0, 1, 15, 64, 257] {
            let tree = TreeIndex::new();
            for key in (0..len).rev() {
                assert!(tree.insert_sync(key, key * 2).is_ok());
            }
            for sparse in [false, true] {
                if sparse {
                    for key in (0..len).filter(|key| key % 3 != 0) {
                        assert!(tree.remove_sync(&key));
                    }
                }
                let guard = Guard::new();
                let bounds = [
                    Unbounded,
                    Included(0),
                    Excluded(0),
                    Included(7),
                    Excluded(15),
                    Included(63),
                    Excluded(256),
                    Included(300),
                ];
                for lower in bounds {
                    for upper in bounds {
                        for (front, back) in
                            [(0, 0), (1, 0), (0, 1), (3, 4), (len + 1, 0), (0, len + 1)]
                        {
                            for flip in [false, true] {
                                let mut range = tree.range((lower, upper), &guard);
                                for _ in 0..front {
                                    range.next();
                                }
                                for _ in 0..back {
                                    range.next_back();
                                }
                                if flip {
                                    range.flip();
                                }
                                for reverse in [false, true] {
                                    let expected = remaining(range.clone(), reverse);
                                    let append =
                                        |mut entries: Vec<_>, (key, value): (&usize, &usize)| {
                                            entries.push((*key, *value));
                                            entries
                                        };
                                    let actual = if reverse {
                                        range.clone().rfold(Vec::new(), append)
                                    } else {
                                        range.clone().fold(Vec::new(), append)
                                    };
                                    assert_eq!(
                                        actual, expected,
                                        "len={len}, sparse={sparse}, bounds={lower:?}..{upper:?}, front={front}, back={back}, flip={flip}, reverse={reverse}"
                                    );
                                    if front == 0 && back == 0 && !flip {
                                        let mut expected: Vec<_> = (0..len)
                                            .filter(|key| {
                                                (!sparse || key % 3 == 0)
                                                    && (lower, upper).contains(key)
                                            })
                                            .map(|key| (key, key * 2))
                                            .collect();
                                        if reverse {
                                            expected.reverse();
                                        }
                                        assert_eq!(actual, expected);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn fold_range_mutation() {
        fn scan(reverse: bool, fold: bool) -> Vec<usize> {
            let tree = TreeIndex::new();
            for key in (0..=512).step_by(2) {
                assert!(tree.insert_sync(key, key).is_ok());
            }
            let guard = Guard::new();
            let mut range = tree.range(64..448, &guard);
            let mut first = true;
            let mut append = |mut entries: Vec<_>, (key, _): (&usize, &usize)| {
                entries.push(*key);
                if first {
                    first = false;
                    for new_key in (1..512).step_by(2) {
                        assert!(tree.insert_sync(new_key, new_key).is_ok());
                    }
                    tree.remove_range_sync(200..300);
                    for new_key in 200..300 {
                        assert!(tree.insert_sync(new_key, new_key).is_ok());
                    }
                }
                entries
            };
            if fold {
                if reverse {
                    range.rfold(Vec::new(), append)
                } else {
                    range.fold(Vec::new(), append)
                }
            } else {
                let mut entries = Vec::new();
                loop {
                    let entry = if reverse {
                        range.next_back()
                    } else {
                        range.next()
                    };
                    let Some(entry) = entry else {
                        return entries;
                    };
                    entries = append(entries, entry);
                }
            }
        }

        for reverse in [false, true] {
            let expected = scan(reverse, false);
            assert_ne!(expected, Vec::<usize>::new());
            assert!(expected.iter().all(|key| (64..448).contains(key)));
            assert_eq!(scan(reverse, true), expected);
        }
    }

    #[test]
    fn fold_range_panic() {
        for reverse in [false, true] {
            let tree = TreeIndex::new();
            for key in 0..64 {
                assert!(tree.insert_sync(key, key).is_ok());
            }
            let guard = Guard::new();
            let result = catch_unwind(AssertUnwindSafe(|| {
                let panic_at = if reverse { 32 } else { 31 };
                let callback = |count, (key, _): (&usize, &usize)| {
                    assert_ne!(*key, panic_at);
                    count + 1
                };
                if reverse {
                    tree.range(16..48, &guard).rfold(0, callback)
                } else {
                    tree.range(16..48, &guard).fold(0, callback)
                }
            }));
            assert!(result.is_err());
            assert!(tree.remove_sync(&32));
            assert!(tree.insert_sync(32, 32).is_ok());
            assert_eq!(tree.range(16..48, &guard).fold(0, |count, _| count + 1), 32);
        }
    }

    #[test]
    fn double_ended_range_iter() {
        let workload_size = if cfg!(miri) { 1024 } else { 16384 };
        let tree: TreeIndex<usize, ()> = TreeIndex::default();
        for k in 0..workload_size {
            assert!(tree.insert_sync(k, ()).is_ok());
        }

        let guard = Guard::new();
        let start = workload_size / 4;
        let end = (workload_size / 4) * 3;
        let mut de_range = tree.range(start..end, &guard);
        for k in 0..workload_size / 8 {
            assert_eq!(de_range.next_back(), Some((&(end - k - 1), &())));
        }
        for k in 0..workload_size / 8 {
            assert_eq!(de_range.next(), Some((&(start + k), &())));
        }
        for k in 0..workload_size / 8 {
            assert_eq!(
                de_range.next_back(),
                Some((&(end - k - 1 - workload_size / 8), &()))
            );
        }
        for k in 0..workload_size / 8 {
            assert_eq!(
                de_range.next(),
                Some((&(start + k + workload_size / 8), &()))
            );
        }
        assert!(de_range.next().is_none());
        assert!(de_range.next_back().is_none());
        assert_eq!(
            tree.range(0..=usize::MAX, &guard).rev().count(),
            workload_size
        );
        assert_eq!(
            tree.range(..usize::MAX, &guard).rev().rev().count(),
            workload_size
        );

        // Only one end of the iterator was exhausted.
        for rev in [true, false] {
            let mut de_range = tree.range(..usize::MAX, &guard);
            if rev {
                let mut prev = usize::MAX;
                while let Some((key, ())) = de_range.next_back() {
                    assert!(prev > *key);
                    prev = *key;
                }
                assert!(de_range.next().is_none());
                assert!(!de_range.flip());
            } else {
                let mut prev = 0;
                for (key, ()) in de_range.by_ref() {
                    assert!(prev == 0 || prev < *key);
                    prev = *key;
                }
                assert!(de_range.next_back().is_none());
                assert!(!de_range.flip());
            }
        }
    }

    #[test]
    fn range() {
        let tree: TreeIndex<String, usize> = TreeIndex::default();
        assert!(tree.insert_sync("Ape".to_owned(), 0).is_ok());
        assert!(tree.insert_sync("Apple".to_owned(), 1).is_ok());
        assert!(tree.insert_sync("Banana".to_owned(), 3).is_ok());
        assert!(tree.insert_sync("Badezimmer".to_owned(), 2).is_ok());
        assert_eq!(tree.range(..="Ball".to_owned(), &Guard::new()).count(), 3);
        assert_eq!(
            tree.range("Ape".to_owned()..="Ball".to_owned(), &Guard::new())
                .count(),
            3
        );
        assert_eq!(
            tree.range("Apex".to_owned()..="Ball".to_owned(), &Guard::new())
                .rev()
                .count(),
            2
        );
        assert_eq!(
            tree.range("Ace".to_owned()..="Ball".to_owned(), &Guard::new())
                .count(),
            3
        );
        assert_eq!(tree.range(..="Z".to_owned(), &Guard::new()).count(), 4);
        assert_eq!(
            tree.range("Ape".to_owned()..="Z".to_owned(), &Guard::new())
                .rev()
                .count(),
            4
        );
        assert_eq!(
            tree.range("Apex".to_owned()..="Z".to_owned(), &Guard::new())
                .count(),
            3
        );
        assert_eq!(
            tree.range("Ace".to_owned()..="Z".to_owned(), &Guard::new())
                .rev()
                .count(),
            4
        );
        assert_eq!(tree.range(.."Banana".to_owned(), &Guard::new()).count(), 3);
        assert_eq!(
            tree.range("Ape".to_owned().."Banana".to_owned(), &Guard::new())
                .count(),
            3
        );
        assert_eq!(
            tree.range("Apex".to_owned().."Banana".to_owned(), &Guard::new())
                .rev()
                .count(),
            2
        );
        assert_eq!(
            tree.range("Ace".to_owned().."Banana".to_owned(), &Guard::new())
                .count(),
            3
        );
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn insert_peek_remove_async() {
        let num_tasks = 8;
        let workload_size = 256;
        for _ in 0..256 {
            let tree: Arc<TreeIndex<usize, usize>> = Arc::new(TreeIndex::default());
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let treeindex = tree.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        assert!(treeindex.insert_async(id, id).await.is_ok());
                        assert!(treeindex.insert_async(id, id).await.is_err());
                    }
                    for id in range.clone() {
                        let result = treeindex.peek_with(&id, |_, v| *v);
                        assert_eq!(result, Some(id));
                    }
                    for id in range.clone() {
                        assert!(treeindex.remove_if_async(&id, |v| *v == id).await);
                    }
                    for id in range {
                        assert!(!treeindex.remove_if_async(&id, |v| *v == id).await);
                    }
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }
            assert_eq!(tree.len(), 0);
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn upsert_peek_remove_async() {
        let num_tasks = 8;
        let workload_size = 256;
        for _ in 0..256 {
            let tree: Arc<TreeIndex<usize, usize>> = Arc::new(TreeIndex::default());
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let treeindex = tree.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        treeindex.upsert_async(id, 0).await;
                        let result = treeindex.peek_with(&id, |_, v| *v);
                        assert_eq!(result, Some(0));
                        treeindex.upsert_async(id, id).await;
                    }
                    for id in range.clone() {
                        let result = treeindex.peek_with(&id, |_, v| *v);
                        assert_eq!(result, Some(id));
                    }
                    for id in range.clone() {
                        assert!(treeindex.remove_if_async(&id, |v| *v == id).await);
                    }
                    for id in range {
                        assert!(!treeindex.remove_if_async(&id, |v| *v == id).await);
                    }
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }
            assert_eq!(tree.len(), 0);
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn remove_range_async() {
        let num_tasks = 2;
        let workload_size = 4096;
        for _ in 0..16 {
            let tree: Arc<TreeIndex<usize, usize>> = Arc::new(TreeIndex::default());
            let mut tasks = Vec::with_capacity(num_tasks);
            let barrier = Arc::new(AsyncBarrier::new(num_tasks));
            let data = Arc::new(AtomicUsize::default());
            for task_id in 0..num_tasks {
                let barrier = barrier.clone();
                let data = data.clone();
                let treeindex = tree.clone();
                tasks.push(spawn_task(async move {
                    barrier.wait().await;
                    if task_id == 0 {
                        for k in 1..=workload_size {
                            assert!(treeindex.insert_async(k, k).await.is_ok());
                            assert!(treeindex.peek(&k, &Guard::new()).is_some());
                            data.store(k, Release);
                        }
                    } else {
                        loop {
                            let end_bound = data.load(Acquire);
                            if end_bound == workload_size {
                                break;
                            } else if end_bound <= 1 {
                                yield_now().await;
                                continue;
                            }
                            if end_bound % 2 == 0 {
                                let keys = treeindex
                                    .range(..end_bound, &Guard::new())
                                    .rev()
                                    .map(|(k, v)| (*k, *v))
                                    .collect::<Vec<_>>();
                                for (k, _) in keys {
                                    treeindex.remove_async(&k).await;
                                }
                            } else {
                                treeindex.remove_range_async(..end_bound).await;
                            }
                            if end_bound % 5 == 0 {
                                for (k, v) in treeindex.iter(&Guard::new()) {
                                    assert_eq!(k, v);
                                    assert!(!(..end_bound).contains(k), "{k}");
                                }
                            } else {
                                assert!(
                                    treeindex.peek(&(end_bound - 1), &Guard::new()).is_none(),
                                    "{end_bound} {}",
                                    data.load(Relaxed)
                                );
                                assert!(treeindex.peek(&end_bound, &Guard::new()).is_some());
                            }
                            // Give the scheduler a chance to run the other task.
                            yield_now().await;
                        }
                    }
                }));
            }

            for task in join_all(tasks).await {
                assert!(task.is_ok());
            }

            tree.remove_range_sync(..workload_size);
            assert!(tree.peek(&(workload_size - 1), &Guard::new()).is_none());
            assert!(tree.peek(&workload_size, &Guard::new()).is_some());
            assert_eq!(tree.len(), 1);
            assert_eq!(tree.depth(), 1);
        }
    }

    #[test]
    fn insert_peek_iter_sync() {
        let range = if cfg!(miri) { 64 } else { 4096 };
        let num_threads = if cfg!(miri) { 2 } else { 16 };
        let tree: Arc<TreeIndex<usize, usize>> = Arc::new(TreeIndex::new());
        let barrier = Arc::new(Barrier::new(num_threads));
        let mut threads = Vec::with_capacity(num_threads);
        for thread_id in 0..num_threads {
            let treeindex = tree.clone();
            let barrier = barrier.clone();
            threads.push(thread::spawn(move || {
                let first_key = thread_id * range;
                barrier.wait();
                for start in [first_key, first_key + range / 2] {
                    for key in start..start + range / 2 {
                        assert!(treeindex.insert_sync(key, key).is_ok());
                    }
                    for key in start..start + range / 2 {
                        assert_eq!(treeindex.peek_with(&key, |_, val| *val), Some(key));
                    }
                }
            }));
        }
        for thread in threads {
            assert!(thread.join().is_ok());
        }

        for key in 0..num_threads * range {
            assert_eq!(tree.peek_with(&key, |_, val| *val), Some(key));
        }
        let guard = Guard::new();
        assert!(
            tree.iter(&guard)
                .map(|(key, val)| (*key, *val))
                .eq((0..num_threads * range).map(|key| (key, key)))
        );
    }

    #[test]
    fn insert_peek_remove_range_sync() {
        let (num_threads, range) = if cfg!(miri) { (2, 8) } else { (8, 4096) };
        let tree: Arc<TreeIndex<usize, usize>> = Arc::new(TreeIndex::new());
        for t in 0..num_threads {
            // Fixed points.
            assert!(tree.insert_sync(t * range, t * range).is_ok());
        }
        let stopped: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Barrier::new(num_threads + 1));
        let mut threads = Vec::with_capacity(num_threads);
        for thread_id in 0..num_threads {
            let (tree, stopped, barrier) = (tree.clone(), stopped.clone(), barrier.clone());
            threads.push(thread::spawn(move || {
                let first = thread_id * range;
                barrier.wait();
                while !stopped.load(Relaxed) {
                    for k in (first + 1)..(first + range) {
                        assert!(tree.insert_sync(k, k).is_ok());
                    }
                    for k in (first + 1)..(first + range) {
                        assert!(tree.peek_with(&k, |k, v| assert_eq!(k, v)).is_some());
                    }
                    {
                        let guard = Guard::new();
                        let mut range_iter = tree.range(first.., &guard);
                        let mut entry = range_iter.next().unwrap();
                        assert_eq!(entry, (&first, &first));
                        entry = range_iter.next().unwrap();
                        assert_eq!(entry, (&(first + 1), &(first + 1)));
                        entry = range_iter.next().unwrap();
                        assert_eq!(entry, (&(first + 2), &(first + 2)));
                        entry = range_iter.next().unwrap();
                        assert_eq!(entry, (&(first + 3), &(first + 3)));
                    }

                    let key_at_halfway = first + range / 2;
                    for key in (first + 1)..(first + range) {
                        if key == key_at_halfway {
                            let guard = Guard::new();
                            let mut range_iter = tree.range((first + 1).., &guard);
                            let entry = range_iter.next().unwrap();
                            assert_eq!(entry, (&key_at_halfway, &key_at_halfway));
                            let entry = range_iter.next().unwrap();
                            assert_eq!(entry, (&(key_at_halfway + 1), &(key_at_halfway + 1)));
                        }
                        assert!(tree.remove_sync(&key));
                        assert!(!tree.remove_sync(&key));
                        assert!(tree.peek_with(&(first + 1), |_, _| ()).is_none());
                        assert!(tree.peek_with(&key, |_, _| ()).is_none());
                    }
                    for k in (first + 1)..(first + range) {
                        assert!(tree.peek_with(&k, |k, v| assert_eq!(k, v)).is_none());
                    }
                }
            }));
        }
        barrier.wait();

        let repeat = if cfg!(miri) { 16 } else { 512 };
        for _ in 0..repeat {
            let (mut found_0, mut found_markers) = (false, 0);
            let (mut prev_marker, mut prev_marker_rev) = (0, 0);
            let (mut prev, mut prev_rev) = (0, usize::MAX);
            let guard = Guard::new();
            let (mut iter, mut iter_ended, mut iter_rev_ended, mut rev) =
                (tree.iter(&guard), false, false, false);
            while !iter_ended || !iter_rev_ended {
                rev = iter_ended || (!iter_rev_ended && rev);
                let current = if rev { iter.next_back() } else { iter.next() };
                let Some((key, _)) = current else {
                    if rev {
                        iter_rev_ended = true;
                    } else {
                        iter_ended = true;
                    }
                    continue;
                };
                if key % range == 0 {
                    found_markers += 1;
                    if *key == 0 {
                        found_0 = true;
                    } else if rev {
                        assert!(prev_marker_rev == 0 || prev_marker_rev - range == *key);
                        prev_marker_rev = *key;
                    } else {
                        assert_eq!(prev_marker + range, *key);
                        prev_marker = *key;
                    }
                }
                assert!((rev && prev_rev > *key) || (!rev && (prev == 0 || prev < *key)));
                if rev {
                    prev_rev = *key;
                } else {
                    prev = *key;
                }
                rev = !rev;
            }
            assert!(found_0);
            assert_eq!(found_markers, num_threads);
        }

        stopped.store(true, Release);
        for thread in threads {
            assert!(thread.join().is_ok());
        }
    }

    #[test]
    fn insert_peek_remove_sync() {
        let num_threads = if cfg!(miri) { 2 } else { 16 };
        let tree: Arc<TreeIndex<usize, usize>> = Arc::new(TreeIndex::new());
        let barrier = Arc::new(Barrier::new(num_threads));
        let mut threads = Vec::with_capacity(num_threads);
        for thread_id in 0..num_threads {
            let treeindex = tree.clone();
            let barrier = barrier.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                let data_size = if cfg!(miri) { 16 } else { 4096 };
                for _ in 0..data_size {
                    let range = 0..32;
                    let inserted = range
                        .clone()
                        .filter(|i| treeindex.insert_sync(*i, thread_id).is_ok())
                        .count();
                    let found = range
                        .clone()
                        .filter(|i| {
                            treeindex
                                .peek_with(i, |_, v| *v == thread_id)
                                .is_some_and(|t| t)
                        })
                        .count();
                    let removed = range
                        .clone()
                        .filter(|i| treeindex.remove_if_sync(i, |v| *v == thread_id))
                        .count();
                    let removed_again = range
                        .clone()
                        .filter(|i| treeindex.remove_if_sync(i, |v| *v == thread_id))
                        .count();
                    assert_eq!(removed_again, 0);
                    assert_eq!(found, removed, "{inserted} {found} {removed}");
                    assert_eq!(inserted, found, "{inserted} {found} {removed}");
                }
            }));
        }
        for thread in threads {
            assert!(thread.join().is_ok());
        }
        assert_eq!(tree.len(), 0);
    }

    #[test]
    fn upsert_peek_remove_sync() {
        let num_threads = if cfg!(miri) { 4 } else { 16 };
        let tree: Arc<TreeIndex<usize, usize>> = Arc::new(TreeIndex::new());
        let barrier = Arc::new(Barrier::new(num_threads));
        let mut threads = Vec::with_capacity(num_threads);
        for thread_id in 0..num_threads {
            let treeindex = tree.clone();
            let barrier = barrier.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                let iteration = if cfg!(miri) { 32 } else { 1024 };
                for _ in 0..iteration {
                    let range = thread_id * 32..(thread_id + 1) * 32;
                    range.clone().for_each(|i| {
                        treeindex.upsert_sync(i, 0);
                    });
                    range.clone().for_each(|i| {
                        treeindex.upsert_sync(i, thread_id);
                    });
                    let found = range
                        .clone()
                        .filter(|i| {
                            treeindex
                                .peek_with(i, |_, v| *v == thread_id)
                                .is_some_and(|t| t)
                        })
                        .count();
                    let removed = range
                        .clone()
                        .filter(|i| treeindex.remove_if_sync(i, |v| *v == thread_id))
                        .count();
                    assert_eq!(found, removed, "{found} {removed}");
                }
            }));
        }
        for thread in threads {
            assert!(thread.join().is_ok());
        }
        assert_eq!(tree.len(), 0);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn insert_read_remove_async() {
        let num_tasks = 8;
        let tree: Arc<TreeIndex<usize, AtomicUsize>> = Arc::new(TreeIndex::new());
        let barrier = Arc::new(AsyncBarrier::new(num_tasks));
        let mut tasks = Vec::with_capacity(num_tasks);
        for task_id in 0..num_tasks {
            let treeindex = tree.clone();
            let barrier = barrier.clone();
            tasks.push(spawn_task(async move {
                barrier.wait().await;
                let data_size = 4096;
                let key_start = task_id * data_size;
                for i in 0..data_size {
                    assert!(
                        treeindex
                            .insert_async(key_start + i, AtomicUsize::new(task_id))
                            .await
                            .is_ok()
                    );
                }
                for i in 0..data_size {
                    assert_eq!(
                        treeindex
                            .read_async(&(key_start + i), |_, v| {
                                if v.load(Relaxed) == task_id {
                                    v.fetch_add(1, Relaxed) + 1
                                } else {
                                    0
                                }
                            })
                            .await,
                        Some(task_id + 1)
                    );
                    assert!(
                        treeindex
                            .insert_async(
                                key_start + i + num_tasks * data_size,
                                AtomicUsize::new(task_id)
                            )
                            .await
                            .is_ok()
                    );
                }
                for i in 0..data_size {
                    assert!(
                        treeindex
                            .remove_if_async(&(key_start + i), |v| v.load(Relaxed) == task_id + 1)
                            .await
                    );
                    assert!(
                        treeindex
                            .remove_if_async(&(key_start + i + num_tasks * data_size), |v| v
                                .load(Relaxed)
                                == task_id)
                            .await
                    );
                }
            }));
        }
        for task in join_all(tasks).await {
            assert!(task.is_ok());
        }
        assert_eq!(tree.len(), 0);
    }

    #[test]
    fn insert_read_remove_sync() {
        let num_threads = if cfg!(miri) { 2 } else { 16 };
        let tree: Arc<TreeIndex<usize, AtomicUsize>> = Arc::new(TreeIndex::new());
        let barrier = Arc::new(Barrier::new(num_threads));
        let mut threads = Vec::with_capacity(num_threads);
        for thread_id in 0..num_threads {
            let treeindex = tree.clone();
            let barrier = barrier.clone();
            threads.push(thread::spawn(move || {
                barrier.wait();
                let data_size = if cfg!(miri) { 16 } else { 4096 };
                let key_start = thread_id * data_size;
                for i in 0..data_size {
                    assert!(
                        treeindex
                            .insert_sync(key_start + i, AtomicUsize::new(thread_id))
                            .is_ok()
                    );
                }
                for i in 0..data_size {
                    assert_eq!(
                        treeindex.read_sync(&(key_start + i), |_, v| {
                            if v.load(Relaxed) == thread_id {
                                v.fetch_add(1, Relaxed) + 1
                            } else {
                                0
                            }
                        }),
                        Some(thread_id + 1)
                    );
                    assert!(
                        treeindex
                            .insert_sync(
                                key_start + i + num_threads * data_size,
                                AtomicUsize::new(thread_id)
                            )
                            .is_ok()
                    );
                }
                for i in 0..data_size {
                    assert!(
                        treeindex
                            .remove_if_sync(&(key_start + i), |v| v.load(Relaxed) == thread_id + 1)
                    );
                    assert!(
                        treeindex.remove_if_sync(&(key_start + i + num_threads * data_size), |v| v
                            .load(Relaxed)
                            == thread_id)
                    );
                }
            }));
        }
        for thread in threads {
            assert!(thread.join().is_ok());
        }
        assert_eq!(tree.len(), 0);
    }

    #[test]
    fn insert_remove_iter_sync() {
        let num_iter = if cfg!(miri) { 4 } else { 64 };
        let data_size = if cfg!(miri) { 128 } else { 4096 };
        for _ in 0..num_iter {
            let tree: Arc<TreeIndex<usize, u64>> = Arc::new(TreeIndex::default());
            let barrier = Arc::new(Barrier::new(3));
            let inserted = Arc::new(AtomicUsize::new(0));
            let removed = Arc::new(AtomicUsize::new(data_size));
            let mut threads = Vec::new();
            for _ in 0..2 {
                let treeindex = tree.clone();
                let barrier = barrier.clone();
                let inserted = inserted.clone();
                let removed = removed.clone();
                let thread = thread::spawn(move || {
                    for _ in 0..2 {
                        barrier.wait();
                        let max = inserted.load(Acquire);
                        let mut prev = 0;
                        let mut iterated = 0;
                        let guard = Guard::new();
                        for iter in treeindex.iter(&guard) {
                            assert!(
                                prev == 0
                                    || (*iter.0 <= max && prev + 1 == *iter.0)
                                    || *iter.0 > prev
                            );
                            prev = *iter.0;
                            iterated += 1;
                        }
                        assert!(iterated >= max);
                    }
                    for _ in 0..2 {
                        barrier.wait();
                        let mut prev = 0;
                        let max = removed.load(Acquire);
                        let guard = Guard::new();
                        for iter in treeindex.iter(&guard) {
                            let current = *iter.0;
                            assert!(current < max);
                            assert!(prev + 1 == current || prev == 0);
                            prev = current;
                        }
                    }
                });
                threads.push(thread);
            }
            barrier.wait();
            for i in 0..data_size {
                if i == data_size / 2 {
                    barrier.wait();
                }
                assert!(tree.insert_sync(i, 0).is_ok());
                inserted.store(i, Release);
            }
            barrier.wait();
            for i in (0..data_size).rev() {
                if i == data_size / 2 {
                    barrier.wait();
                }
                assert!(tree.remove_sync(&i));
                removed.store(i, Release);
            }
            for thread in threads {
                assert!(thread.join().is_ok());
            }
        }
    }

    #[test]
    fn insert_locate_remove_sync() {
        let (num_threads, range) = if cfg!(miri) { (2, 8) } else { (8, 1024) };
        let repeat = if cfg!(miri) { 4 } else { 512 };
        let offset = 7;
        let tree: Arc<TreeIndex<usize, usize>> = Arc::new(TreeIndex::new());

        for t in 0..num_threads {
            // Fixed points.
            assert!(
                tree.insert_sync(offset + t * range, offset + t * range)
                    .is_ok()
            );
        }

        let barrier = Arc::new(Barrier::new(num_threads));
        let mut threads = Vec::with_capacity(num_threads);
        for t in 0..num_threads {
            let (tree, barrier) = (tree.clone(), barrier.clone());
            threads.push(thread::spawn(move || {
                let first = offset + t * range;
                barrier.wait();
                for _ in 0..repeat {
                    let guard = Guard::new();
                    for k in (first + 1)..(first + range) {
                        assert!(tree.insert_sync(k, k).is_ok());
                    }
                    let Proximity::Exact(iter) = tree.locate(&first, &guard) else {
                        unreachable!("{:?}", tree.locate(&first, &guard));
                    };
                    assert_eq!(iter.get(), Some((&first, &first)));

                    for key in (first + 1)..(first + range) {
                        assert!(tree.remove_sync(&key));
                        assert!(!tree.remove_sync(&key));
                        assert!(tree.peek_with(&(first + 1), |_, _| ()).is_none());
                        assert!(tree.peek_with(&key, |_, _| ()).is_none());

                        if key != first + range - 1 {
                            let Proximity::Between(iter) = tree.locate(&key, &guard) else {
                                unreachable!();
                            };
                            assert_eq!(iter.get(), Some((&first, &first)));
                            assert_eq!(iter.get_back(), Some((&(key + 1), &(key + 1))));
                        }
                    }
                    let Proximity::Smaller(iter) = tree.locate(&usize::MAX, &guard) else {
                        unreachable!();
                    };
                    assert!(*iter.get_back().unwrap().0 <= offset + num_threads * range);

                    let Proximity::Larger(iter) = tree.locate(&0, &guard) else {
                        unreachable!();
                    };
                    assert_eq!(*iter.get().unwrap().0, offset);
                }
            }));
        }
        for thread in threads {
            assert!(thread.join().is_ok());
        }
    }

    proptest! {
        #[cfg_attr(miri, ignore)]
        #[test]
        fn remove_range_prop(lower in 0_usize..4096_usize, range in 0_usize..4096_usize) {
            let remove_range = lower..lower + range;
            let insert_range = (256_usize, 4095_usize);
            let treeindex = TreeIndex::default();
            for k in insert_range.0..=insert_range.1 {
                prop_assert!(treeindex.insert_sync(k, k).is_ok());
            }
            if usize::BITS == 32 {
                prop_assert_eq!(treeindex.depth(), 4);
            } else {
                prop_assert_eq!(treeindex.depth(), 3);
            }
            treeindex.remove_range_sync(remove_range.clone());
            if remove_range.contains(&insert_range.0) && remove_range.contains(&insert_range.1) {
                prop_assert!(treeindex.is_empty());
            }
            for (k, v) in treeindex.iter(&Guard::new()) {
                prop_assert_eq!(k, v);
                prop_assert!(!remove_range.contains(k), "{k}");
            }
            for k in 0_usize..4096_usize {
                if treeindex.peek_with(&k, |_, _| ()).is_some() {
                    prop_assert!(!remove_range.contains(&k), "{k}");
                }
            }
            for k in remove_range.clone() {
                prop_assert!(treeindex.insert_sync(k, k).is_ok());
            }
            let mut cnt = 0;
            for (k, v) in treeindex.iter(&Guard::new()) {
                prop_assert_eq!(k, v);
                if remove_range.contains(k) {
                    cnt += 1;
                }
            }
            assert_eq!(cnt, range);
        }
    }
}

#[cfg(feature = "serde")]
mod serde {
    use std::iter::from_fn;

    use serde::Deserialize;
    use serde::de::value::{Error, MapDeserializer};
    use serde::ser::{
        Error as SerError, Impossible, Serialize, SerializeMap, SerializeSeq, Serializer,
    };
    use serde_test::{Token, assert_tokens};

    use crate::{HashCache, HashIndex, HashMap, HashSet, TreeIndex};

    struct MutatingSerializer<F>(F);

    struct CountingEntries {
        declared: Option<usize>,
        emitted: usize,
    }

    impl CountingEntries {
        fn finish(self) -> Result<usize, Error> {
            if self.declared.is_some_and(|len| len != self.emitted) {
                return Err(Error::custom(
                    "declared length differs from emitted entries",
                ));
            }
            Ok(self.emitted)
        }
    }

    impl SerializeMap for CountingEntries {
        type Ok = usize;
        type Error = Error;

        fn serialize_key<T: Serialize + ?Sized>(&mut self, _key: &T) -> Result<(), Error> {
            Ok(())
        }

        fn serialize_value<T: Serialize + ?Sized>(&mut self, _value: &T) -> Result<(), Error> {
            self.emitted += 1;
            Ok(())
        }

        fn serialize_entry<K: Serialize + ?Sized, V: Serialize + ?Sized>(
            &mut self,
            _key: &K,
            _value: &V,
        ) -> Result<(), Error> {
            self.emitted += 1;
            Ok(())
        }

        fn end(self) -> Result<usize, Error> {
            self.finish()
        }
    }

    impl SerializeSeq for CountingEntries {
        type Ok = usize;
        type Error = Error;

        fn serialize_element<T: Serialize + ?Sized>(&mut self, _value: &T) -> Result<(), Error> {
            self.emitted += 1;
            Ok(())
        }

        fn end(self) -> Result<usize, Error> {
            self.finish()
        }
    }

    macro_rules! unsupported_serialization {
        ($($method:ident($($arg:ident: $ty:ty),*) -> $output:ty;)*) => {
            $(fn $method(self $(, $arg: $ty)*) -> Result<$output, Error> {
                Err(Error::custom("unsupported serialization type"))
            })*
        };
    }

    impl<F: FnOnce()> Serializer for MutatingSerializer<F> {
        type Ok = usize;
        type Error = Error;
        type SerializeSeq = CountingEntries;
        type SerializeMap = CountingEntries;
        type SerializeTuple = Impossible<usize, Error>;
        type SerializeTupleStruct = Impossible<usize, Error>;
        type SerializeTupleVariant = Impossible<usize, Error>;
        type SerializeStruct = Impossible<usize, Error>;
        type SerializeStructVariant = Impossible<usize, Error>;

        fn serialize_map(self, len: Option<usize>) -> Result<CountingEntries, Error> {
            (self.0)();
            Ok(CountingEntries {
                declared: len,
                emitted: 0,
            })
        }

        fn serialize_seq(self, len: Option<usize>) -> Result<CountingEntries, Error> {
            (self.0)();
            Ok(CountingEntries {
                declared: len,
                emitted: 0,
            })
        }

        unsupported_serialization! {
            serialize_bool(_v: bool) -> usize;
            serialize_i8(_v: i8) -> usize;
            serialize_i16(_v: i16) -> usize;
            serialize_i32(_v: i32) -> usize;
            serialize_i64(_v: i64) -> usize;
            serialize_u8(_v: u8) -> usize;
            serialize_u16(_v: u16) -> usize;
            serialize_u32(_v: u32) -> usize;
            serialize_u64(_v: u64) -> usize;
            serialize_f32(_v: f32) -> usize;
            serialize_f64(_v: f64) -> usize;
            serialize_char(_v: char) -> usize;
            serialize_str(_v: &str) -> usize;
            serialize_bytes(_v: &[u8]) -> usize;
            serialize_none() -> usize;
            serialize_unit() -> usize;
            serialize_unit_struct(_name: &'static str) -> usize;
            serialize_unit_variant(_name: &'static str, _index: u32, _variant: &'static str) -> usize;
            serialize_tuple(_len: usize) -> Self::SerializeTuple;
            serialize_tuple_struct(_name: &'static str, _len: usize) -> Self::SerializeTupleStruct;
            serialize_tuple_variant(_name: &'static str, _index: u32, _variant: &'static str, _len: usize) -> Self::SerializeTupleVariant;
            serialize_struct(_name: &'static str, _len: usize) -> Self::SerializeStruct;
            serialize_struct_variant(_name: &'static str, _index: u32, _variant: &'static str, _len: usize) -> Self::SerializeStructVariant;
        }

        fn serialize_some<T: Serialize + ?Sized>(self, _value: &T) -> Result<usize, Error> {
            Err(Error::custom("unsupported serialization type"))
        }

        fn serialize_newtype_struct<T: Serialize + ?Sized>(
            self,
            _name: &'static str,
            _value: &T,
        ) -> Result<usize, Error> {
            Err(Error::custom("unsupported serialization type"))
        }

        fn serialize_newtype_variant<T: Serialize + ?Sized>(
            self,
            _name: &'static str,
            _index: u32,
            _variant: &'static str,
            _value: &T,
        ) -> Result<usize, Error> {
            Err(Error::custom("unsupported serialization type"))
        }
    }

    #[test]
    fn mutation_after_length_request() {
        let map = HashMap::<u64, u64>::default();
        assert_eq!(
            map.serialize(MutatingSerializer(|| {
                assert!(map.insert_sync(1, 1).is_ok());
            }))
            .unwrap(),
            1
        );
        let set = HashSet::<u64>::default();
        assert_eq!(
            set.serialize(MutatingSerializer(|| {
                assert!(set.insert_sync(1).is_ok());
            }))
            .unwrap(),
            1
        );
        let index = HashIndex::<u64, u64>::default();
        assert_eq!(
            index
                .serialize(MutatingSerializer(|| {
                    assert!(index.insert_sync(1, 1).is_ok());
                }))
                .unwrap(),
            1
        );
        let cache = HashCache::<u64, u64>::with_capacity(0, 64);
        assert_eq!(
            cache
                .serialize(MutatingSerializer(|| {
                    assert!(cache.put_sync(1, 1).is_ok());
                }))
                .unwrap(),
            1
        );
        let tree = TreeIndex::<u64, u64>::default();
        assert_eq!(
            tree.serialize(MutatingSerializer(|| {
                assert!(tree.insert_sync(1, 1).is_ok());
            }))
            .unwrap(),
            1
        );
    }

    #[test]
    fn maps() {
        let tokens = [
            Token::Map { len: None },
            Token::U64(2),
            Token::I16(-6),
            Token::MapEnd,
        ];
        let hashmap: HashMap<u64, i16> = HashMap::new();
        assert!(hashmap.insert_sync(2, -6).is_ok());
        assert_tokens(&hashmap, &tokens);

        let hashindex: HashIndex<u64, i16> = HashIndex::new();
        assert!(hashindex.insert_sync(2, -6).is_ok());
        assert_tokens(&hashindex, &tokens);

        let hashcache: HashCache<u64, i16> = HashCache::with_capacity(0, 64);
        assert_tokens(&hashcache, &[Token::Map { len: None }, Token::MapEnd]);
        assert!(hashcache.put_sync(2, -6).is_ok());
        assert_tokens(&hashcache, &tokens);
    }

    #[test]
    fn hashset() {
        let hashset: HashSet<u64> = HashSet::new();
        assert!(hashset.insert_sync(2).is_ok());
        assert_tokens(
            &hashset,
            &[Token::Seq { len: None }, Token::U64(2), Token::SeqEnd],
        );
    }

    #[test]
    fn hashcache_capacity_growth() {
        let entries = (0..1024_u64).map(|k| (k, k));
        let hashcache =
            HashCache::<u64, u64>::deserialize(MapDeserializer::<_, Error>::new(entries)).unwrap();
        assert_eq!(*hashcache.capacity_range().start(), 1024);
        assert!(*hashcache.capacity_range().end() >= 2048);
        assert!(hashcache.len() > 64);

        let mut entries = (0..1024_u64).map(|k| (k, k));
        let entries = from_fn(|| entries.next());
        let hashcache =
            HashCache::<u64, u64>::deserialize(MapDeserializer::<_, Error>::new(entries)).unwrap();
        assert_eq!(*hashcache.capacity_range().start(), 0);
        assert!(*hashcache.capacity_range().end() >= 2048);
        assert!(hashcache.len() > 64);
    }

    #[test]
    fn treeindex() {
        let treeindex: TreeIndex<u64, i16> = TreeIndex::new();
        assert!(treeindex.insert_sync(4, -4).is_ok());
        assert!(treeindex.insert_sync(2, -6).is_ok());
        assert!(treeindex.insert_sync(3, -5).is_ok());
        assert_tokens(
            &treeindex,
            &[
                Token::Map { len: None },
                Token::U64(2),
                Token::I16(-6),
                Token::U64(3),
                Token::I16(-5),
                Token::U64(4),
                Token::I16(-4),
                Token::MapEnd,
            ],
        );
    }
}
