use std::hash::{BuildHasher, Hash};
use std::sync::Arc;

use bustle::*;
use scc::hash_index::Entry;
use scc::{HashIndex, HashMap, TreeIndex};

use super::Value;

#[derive(Clone)]
pub struct SccHashMap<K: Eq + Hash + Sync + 'static, H: BuildHasher + 'static>(
    Arc<HashMap<K, Value, H>>,
);

impl<K, H> Collection for SccHashMap<K, H>
where
    K: Send + Sync + From<u64> + Copy + Hash + Ord + 'static,
    H: BuildHasher + Default + Send + Sync + Clone + 'static,
{
    type Handle = Self;

    fn with_capacity(capacity: usize) -> Self {
        Self(Arc::new(HashMap::with_capacity_and_hasher(
            capacity,
            H::default(),
        )))
    }

    fn pin(&self) -> Self::Handle {
        self.clone()
    }
}

impl<K, H> CollectionHandle for SccHashMap<K, H>
where
    K: Send + Sync + From<u64> + Copy + Hash + Ord + 'static,
    H: BuildHasher + Default + Send + Sync + Clone + 'static,
{
    type Key = K;

    fn get(&mut self, key: &Self::Key) -> bool {
        self.0.read_sync(key, |_, _| ()).is_some()
    }

    fn insert(&mut self, key: &Self::Key) -> bool {
        self.0.insert_sync(*key, 0).is_ok()
    }

    fn remove(&mut self, key: &Self::Key) -> bool {
        self.0.remove_sync(key).is_some()
    }

    fn update(&mut self, key: &Self::Key) -> bool {
        self.0.update_sync(key, |_, v| *v += 1).is_some()
    }
}

#[derive(Clone)]
pub struct SccHashIndex<K: Clone + Eq + Hash + Sync + 'static, H: BuildHasher + 'static>(
    Arc<HashIndex<K, Value, H>>,
);

impl<K, H> Collection for SccHashIndex<K, H>
where
    K: Send + Sync + From<u64> + Copy + Hash + Ord + 'static,
    H: BuildHasher + Default + Send + Sync + Clone + 'static,
{
    type Handle = Self;

    fn with_capacity(capacity: usize) -> Self {
        Self(Arc::new(HashIndex::with_capacity_and_hasher(
            capacity,
            H::default(),
        )))
    }

    fn pin(&self) -> Self::Handle {
        self.clone()
    }
}

impl<K, H> CollectionHandle for SccHashIndex<K, H>
where
    K: Send + Sync + From<u64> + Copy + Hash + Ord + 'static,
    H: BuildHasher + Default + Send + Sync + Clone + 'static,
{
    type Key = K;

    fn get(&mut self, key: &Self::Key) -> bool {
        self.0.peek_with(key, |_, _| ()).is_some()
    }

    fn insert(&mut self, key: &Self::Key) -> bool {
        self.0.insert_sync(*key, 0).is_ok()
    }

    fn remove(&mut self, key: &Self::Key) -> bool {
        self.0.remove_sync(key)
    }

    fn update(&mut self, key: &Self::Key) -> bool {
        if let Entry::Occupied(mut o) = self.0.entry_sync(*key) {
            let new_v = o.get() + 1;
            o.update(new_v);
            true
        } else {
            false
        }
    }
}

#[derive(Clone)]
pub struct SccTreeIndex<K: Clone + Eq + Ord + Send + Sync + 'static>(Arc<TreeIndex<K, Value>>);

impl<K> Collection for SccTreeIndex<K>
where
    K: Clone + Eq + Ord + Send + Sync + From<u64> + Copy + 'static,
{
    type Handle = Self;

    fn with_capacity(_capacity: usize) -> Self {
        Self(Arc::new(TreeIndex::new()))
    }

    fn pin(&self) -> Self::Handle {
        self.clone()
    }
}

impl<K> CollectionHandle for SccTreeIndex<K>
where
    K: Clone + Eq + Ord + Send + Sync + From<u64> + Copy + 'static,
{
    type Key = K;

    fn get(&mut self, key: &Self::Key) -> bool {
        self.0.peek_with(key, |_, _| ()).is_some()
    }

    fn insert(&mut self, key: &Self::Key) -> bool {
        self.0.insert_sync(*key, 0).is_ok()
    }

    fn remove(&mut self, key: &Self::Key) -> bool {
        self.0.remove_sync(key)
    }

    fn update(&mut self, key: &Self::Key) -> bool {
        while let Some(v) = self.0.peek_with(key, |_, v| *v) {
            self.0.remove_sync(key);
            if self.0.insert_sync(*key, v + 1).is_ok() {
                return true;
            }
        }
        false
    }
}
