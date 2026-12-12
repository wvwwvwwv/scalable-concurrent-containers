use std::borrow::Borrow;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;

use fnv::FnvBuildHasher;
use loom::model::Builder;
use loom::sync::Arc;
use loom::thread::spawn;

use crate::{HashIndex, HashMap, TreeIndex};

#[derive(Debug)]
struct A(usize, Arc<AtomicUsize>);
impl A {
    fn new(d: usize, c: Arc<AtomicUsize>) -> Self {
        c.fetch_add(1, Relaxed);
        Self(d, c)
    }
}
impl Clone for A {
    fn clone(&self) -> Self {
        self.1.fetch_add(1, Relaxed);
        Self(self.0, self.1.clone())
    }
}
impl Drop for A {
    fn drop(&mut self) {
        self.1.fetch_sub(1, Relaxed);
    }
}

static SERIALIZER: Mutex<()> = Mutex::new(());

// Checks if the map is emptied correctly.
#[test]
fn hashmap_emptied() {
    let _guard = SERIALIZER.lock().unwrap();

    loom::model(|| {
        let hashmap: Arc<HashMap<usize, usize, FnvBuildHasher>> =
            Arc::new(HashMap::with_hasher(FnvBuildHasher::default()));
        assert!(hashmap.insert_sync(0, 0).is_ok());
        let hashmap_clone = hashmap.clone();
        let getter = loom::thread::spawn(move || {
            let entry = hashmap_clone.get_sync(&0)?;
            let _ = entry;
            Some(())
        });
        let remover = loom::thread::spawn(move || {
            let entry = hashmap.get_sync(&0)?;
            let _ = entry.remove();
            Some(())
        });
        assert!(getter.join().is_ok());
        assert!(remover.join().is_ok());
    });
}

// Checks if the key is visible when another thread is inserting a key.
#[test]
fn hashmap_key_visibility() {
    let _guard = SERIALIZER.lock().unwrap();

    let max_key = 58;
    for fixed_point in 0..3 {
        let mut model_builder_key_visibility = Builder::new();
        model_builder_key_visibility.max_threads = 2;
        model_builder_key_visibility.max_branches = 1_048_576;
        model_builder_key_visibility.check(move || {
            let hashmap: Arc<HashMap<usize, usize, FnvBuildHasher>> = Arc::new(
                HashMap::with_capacity_and_hasher(48, FnvBuildHasher::default()),
            );
            assert_eq!(hashmap.capacity(), 64);
            for k in 0..max_key {
                assert!(hashmap.insert_sync(k, k).is_ok());
            }
            let hashmap_clone = hashmap.clone();
            let thread_insert = spawn(move || {
                assert!(hashmap_clone.insert_sync(usize::MAX, usize::MAX).is_ok());
                assert!(hashmap_clone.read_sync(&fixed_point, |_, _| ()).is_some());
                drop(hashmap_clone);
            });
            assert!(hashmap.read_sync(&fixed_point, |_, _| ()).is_some());
            assert!(thread_insert.join().is_ok());
            assert_eq!(hashmap.capacity(), 128);

            for k in 0..max_key {
                assert!(hashmap.read_sync(&k, |_, _| ()).is_some());
            }
            assert!(hashmap.read_sync(&usize::MAX, |_, _| ()).is_some());
            assert_eq!(hashmap.len(), max_key + 1);

            drop(hashmap);
        });
    }
}

// Checks if the same key cannot be inserted twice.
#[test]
fn hashmap_key_uniqueness() {
    let _guard = SERIALIZER.lock().unwrap();

    let max_key = 58;
    let mut model_builder_key_uniqueness = Builder::new();
    model_builder_key_uniqueness.max_threads = 2;
    model_builder_key_uniqueness.max_branches = 1_048_576;
    model_builder_key_uniqueness.check(move || {
        let hashmap: Arc<HashMap<usize, usize, FnvBuildHasher>> = Arc::new(
            HashMap::with_capacity_and_hasher(48, FnvBuildHasher::default()),
        );
        let check = Arc::new(AtomicUsize::new(0));
        assert_eq!(hashmap.capacity(), 64);
        for k in 0..max_key {
            assert!(hashmap.insert_sync(k, k).is_ok());
        }
        let hashmap_clone = hashmap.clone();
        let check_clone = check.clone();
        let thread_insert = spawn(move || {
            if hashmap_clone.insert_sync(usize::MAX, usize::MAX).is_ok() {
                check_clone.fetch_add(1, Relaxed);
            }
            drop(hashmap_clone);
        });
        if hashmap.insert_sync(usize::MAX, usize::MAX).is_ok() {
            check.fetch_add(1, Relaxed);
        }
        assert!(thread_insert.join().is_ok());
        assert_eq!(hashmap.capacity(), 128);

        for k in 0..max_key {
            assert!(hashmap.read_sync(&k, |_, _| ()).is_some(), "{k} {max_key}");
        }
        assert!(hashmap.read_sync(&usize::MAX, |_, _| ()).is_some());
        assert_eq!(hashmap.len(), max_key + 1);
        assert_eq!(check.load(Relaxed), 1);

        drop(hashmap);
    });
}

// Checks if the key is visible when another thread is inserting a key.
#[test]
fn hashindex_key_visibility() {
    let _guard = SERIALIZER.lock().unwrap();

    let max_key = 58;
    for fixed_point in 0..max_key {
        let mut model_builder_key_visibility = Builder::new();
        model_builder_key_visibility.max_threads = 2;
        model_builder_key_visibility.max_branches = 1_048_576;
        model_builder_key_visibility.check(move || {
            let hashindex: Arc<HashIndex<usize, usize, FnvBuildHasher>> = Arc::new(
                HashIndex::with_capacity_and_hasher(48, FnvBuildHasher::default()),
            );
            assert_eq!(hashindex.capacity(), 64);
            for k in 0..max_key {
                assert!(hashindex.insert_sync(k, k).is_ok());
            }
            let hashindex_clone = hashindex.clone();
            let thread_insert = spawn(move || {
                assert!(hashindex_clone.insert_sync(usize::MAX, usize::MAX).is_ok());
                assert!(hashindex_clone.peek_with(&fixed_point, |_, _| ()).is_some());
                drop(hashindex_clone);
            });
            assert!(hashindex.peek_with(&fixed_point, |_, _| ()).is_some());
            assert!(thread_insert.join().is_ok());
            assert_eq!(hashindex.capacity(), 128);

            for k in 0..max_key {
                assert!(hashindex.peek_with(&k, |_, _| ()).is_some());
            }
            assert!(hashindex.peek_with(&usize::MAX, |_, _| ()).is_some());
            assert_eq!(hashindex.len(), max_key + 1);

            drop(hashindex);
        });
    }
}

// Checks if keys are visible while the leaf node is being split.
#[test]
fn tree_index_split_leaf_node() {
    let _guard = SERIALIZER.lock().unwrap();

    let keys = 15;
    let key_to_remove = 0;
    let mut model_builder_leaf_node = Builder::new();
    model_builder_leaf_node.max_branches = 1_048_576;
    model_builder_leaf_node.check(move || {
        let cnt = Arc::new(AtomicUsize::new(0));
        let tree_index = Arc::new(TreeIndex::<usize, A>::default());

        for k in 0..keys {
            assert!(tree_index.insert_sync(k, A::new(k, cnt.clone())).is_ok());
        }

        let cnt_clone = cnt.clone();
        let tree_index_clone = tree_index.clone();
        let thread_insert = spawn(move || {
            assert!(
                tree_index_clone
                    .insert_sync(keys, A::new(keys, cnt_clone))
                    .is_ok()
            );
        });

        let tree_index_clone = tree_index.clone();
        let thread_remove = spawn(move || {
            let key: usize = key_to_remove;
            assert_eq!(
                tree_index_clone
                    .peek_with(key.borrow(), |_key, value| value.0)
                    .unwrap(),
                key
            );
        });

        assert!(thread_insert.join().is_ok());
        assert!(thread_remove.join().is_ok());
        drop(tree_index);
        assert_eq!(cnt.load(Relaxed), 0);
    });
}

// Checks if keys are visible while the internal node is being split.
#[test]
fn tree_index_split_internal_node() {
    let _guard = SERIALIZER.lock().unwrap();

    let keys = 225; // Root split starts at this key.
    let key_to_remove = 0;
    let mut model_builder_new_internal_node = Builder::new();
    model_builder_new_internal_node.max_branches = 1_048_576 * 16;
    model_builder_new_internal_node.check(move || {
        let cnt = Arc::new(AtomicUsize::new(0));
        let tree_index = Arc::new(TreeIndex::<usize, A>::default());

        for k in 0..keys {
            assert!(tree_index.insert_sync(k, A::new(k, cnt.clone())).is_ok());
        }

        let cnt_clone = cnt.clone();
        let tree_index_clone = tree_index.clone();
        let thread_insert = spawn(move || {
            assert!(
                tree_index_clone
                    .insert_sync(keys, A::new(keys, cnt_clone))
                    .is_ok()
            );
        });

        let tree_index_clone = tree_index.clone();
        let thread_remove = spawn(move || {
            let key: usize = key_to_remove;
            assert_eq!(
                tree_index_clone
                    .peek_with(key.borrow(), |_key, value| value.0)
                    .unwrap(),
                key
            );
            assert!(tree_index_clone.remove_sync(key.borrow()));
        });

        assert!(thread_insert.join().is_ok());
        assert!(thread_remove.join().is_ok());
        drop(tree_index);
        assert_eq!(cnt.load(Relaxed), 0);
    });
}

// Checks if keys are visible while a leaf node is being removed.
#[test]
fn tree_index_remove_leaf_node() {
    let _guard = SERIALIZER.lock().unwrap();

    let keys = 16;
    let key_to_remove = 15;
    let mut model_builder_remove_leaf = Builder::new();
    model_builder_remove_leaf.max_branches = 1_048_576 * 16;
    model_builder_remove_leaf.check(move || {
        let cnt = Arc::new(AtomicUsize::new(0));
        let tree_index = Arc::new(TreeIndex::<usize, A>::default());

        for k in 0..keys {
            assert!(tree_index.insert_sync(k, A::new(k, cnt.clone())).is_ok());
        }

        for k in 0..keys - 3 {
            assert!(tree_index.remove_sync(k.borrow()));
        }

        let tree_index_clone = tree_index.clone();
        let thread_remove = spawn(move || {
            let key_to_remove = keys - 2;
            assert!(tree_index_clone.remove_sync(key_to_remove.borrow()));
        });

        let tree_index_clone = tree_index.clone();
        let thread_read = spawn(move || {
            let key = key_to_remove;
            assert_eq!(
                tree_index_clone
                    .peek_with(&key, |_key, value| value.0)
                    .unwrap(),
                key
            );
        });

        assert!(thread_remove.join().is_ok());
        assert!(thread_read.join().is_ok());
        drop(tree_index);
        assert_eq!(cnt.load(Relaxed), 0);
    });
}

// Check whether keys are visible while a node is being deallocated.
#[test]
fn tree_index_remove_internal_node() {
    let _guard = SERIALIZER.lock().unwrap();

    let keys = 226;
    let key_to_remove = 225;
    let mut model_builder_remove_node = Builder::new();
    model_builder_remove_node.max_branches = 1_048_576 * 16;
    model_builder_remove_node.check(move || {
        let cnt = Arc::new(AtomicUsize::new(0));
        let tree_index = Arc::new(TreeIndex::<usize, A>::default());

        for k in 0..keys {
            assert!(tree_index.insert_sync(k, A::new(k, cnt.clone())).is_ok());
        }

        for k in key_to_remove + 1..keys {
            assert!(tree_index.remove_sync(&k));
        }

        let tree_index_clone = tree_index.clone();
        let thread_read = spawn(move || {
            assert_eq!(
                tree_index_clone
                    .peek_with(&0, |_key, value| value.0)
                    .unwrap(),
                0
            );
        });

        let tree_index_clone = tree_index.clone();
        let thread_remove = spawn(move || {
            assert!(tree_index_clone.remove_sync(key_to_remove.borrow()));
        });

        assert!(thread_read.join().is_ok());
        assert!(thread_remove.join().is_ok());
        drop(tree_index);
        assert_eq!(cnt.load(Relaxed), 0);
    });
}
