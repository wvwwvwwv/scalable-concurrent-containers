pub mod bucket;
pub mod bucket_array;

use std::hash::{BuildHasher, Hash};
use std::mem::forget;
use std::ops::Deref;
use std::ptr::{self, NonNull};

#[cfg(not(feature = "loom"))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};

#[cfg(feature = "loom")]
use loom::sync::atomic::AtomicUsize;
use sdd::{AtomicRaw, Owned, RawPtr};

use super::data_block::DataBlock;
use super::exit_guard::ExitGuard;
use super::hash_table::bucket::Bucket;
use super::utils::{
    AsyncGuard, cold_path, deref_unchecked, get_owned, into_non_null, snapshot, unwrap_unchecked,
    yield_task,
};
use super::{Equivalent, Guard};
use bucket::{BUCKET_LEN, CACHE, EntryPtr, INDEX, LruList, Reader, RelocationState, Writer};
use bucket_array::BucketArray;

/// `HashTable` defines common functions for hash table implementations.
pub(super) trait HashTable<K, V, H, L: LruList, const TYPE: char>
where
    K: Eq + Hash,
    H: BuildHasher,
{
    /// Returns the hash value of the key.
    #[inline]
    fn hash<Q>(&self, key: &Q) -> u64
    where
        Q: Equivalent<K> + Hash + ?Sized,
    {
        self.hasher().hash_one(key)
    }

    /// Returns its [`BuildHasher`].
    fn hasher(&self) -> &H;

    /// Returns a reference to the [`BucketArray`] pointer.
    fn array_var(&self) -> &AtomicRaw<BucketArray<K, V, L, TYPE>>;

    /// Returns a reference to the current [`BucketArray`].
    #[inline]
    fn array<'g>(&self, guard: &'g Guard) -> Option<&'g BucketArray<K, V, L, TYPE>> {
        unsafe {
            self.array_var()
                .load(Acquire, guard)
                .into_ptr()
                .as_ref_unchecked()
        }
    }

    /// Passes the bucket array to the garbage collector associated with the hash table type.
    #[inline]
    fn defer_reclaim(&self, array: Owned<BucketArray<K, V, L, TYPE>>, guard: &Guard) {
        #[cfg(feature = "loom")]
        {
            unsafe {
                self.private_collector().collect_owned(array, guard);
            }
        }
        #[cfg(not(feature = "loom"))]
        {
            let _: &Guard = guard;
            drop(array);
        }
    }

    /// Returns its private collector.
    ///
    /// The private collector ensures that memory is reclaimed before the container is dropped.
    #[cfg(feature = "loom")]
    fn private_collector(&self) -> &sdd::PrivateCollector;

    /// Calculates the bucket index from the supplied key.
    #[inline]
    fn calculate_bucket_index(&self, hash: u64) -> usize {
        unsafe {
            self.array_var()
                .load(Acquire, &Guard::new())
                .into_ptr()
                .as_ref_unchecked()
                .map_or(0, |a| a.bucket_index(hash))
        }
    }

    /// Returns a reference to a variable containing the minimum allowed capacity.
    fn minimum_capacity_var(&self) -> &AtomicUsize;

    /// Returns the current minimum allowed capacity.
    #[inline]
    fn minimum_capacity(&self) -> usize {
        self.minimum_capacity_var().load(Relaxed)
    }

    /// Returns the maximum capacity.
    ///
    /// The maximum capacity must be a power of `2`.
    #[inline]
    fn maximum_capacity(&self) -> usize {
        MAXIMUM_CAPACITY_LIMIT
    }

    /// Reserves the specified capacity.
    ///
    /// Returns the additional reserved capacity, which may not be allocated immediately.
    /// Returns `0` if the sum of the current minimum capacity and the additional capacity exceeds
    /// [`Self::maximum_capacity`].
    fn reserve_capacity(&self, additional_capacity: usize) -> usize {
        let mut current_minimum_capacity = self.minimum_capacity_var().load(Relaxed);
        loop {
            if additional_capacity > self.maximum_capacity() - current_minimum_capacity {
                return 0;
            }
            match self.minimum_capacity_var().compare_exchange_weak(
                current_minimum_capacity,
                additional_capacity + current_minimum_capacity,
                Relaxed,
                Relaxed,
            ) {
                Ok(_) => {
                    let rollback = ExitGuard::new(additional_capacity, |additional| {
                        self.minimum_capacity_var().fetch_sub(additional, Relaxed);
                    });
                    {
                        let guard = Guard::new();
                        if let Some(current_array) = self.array(&guard) {
                            if !current_array.has_linked_array() {
                                self.try_resize(current_array, 0, &guard);
                            }
                        }
                    }
                    rollback.forget();
                    return additional_capacity;
                }
                Err(actual) => current_minimum_capacity = actual,
            }
        }
    }

    /// Returns a reference to the bucket array.
    ///
    /// Allocates a new one if no bucket array has been allocated.
    #[inline]
    fn get_or_create_array<'g>(&self, guard: &'g Guard) -> &'g BucketArray<K, V, L, TYPE> {
        if let Some(current_array) = self.array(guard) {
            current_array
        } else {
            cold_path();
            self.allocate_array(guard)
        }
    }

    /// Allocates a new bucket array.
    fn allocate_array<'g>(&self, guard: &'g Guard) -> &'g BucketArray<K, V, L, TYPE> {
        let capacity = self.minimum_capacity();
        let new_array = BucketArray::alloc(capacity, AtomicRaw::null());
        let new_array_ptr = new_array.into_raw();
        match self.array_var().compare_exchange(
            RawPtr::null(),
            new_array_ptr,
            AcqRel,
            Acquire,
            guard,
        ) {
            Ok(_) => unwrap_unchecked(deref_unchecked(new_array_ptr)),
            Err(ptr) => {
                drop(get_owned(new_array_ptr));
                unwrap_unchecked(deref_unchecked(ptr))
            }
        }
    }

    /// Returns the number of entry slots.
    #[inline]
    fn num_slots(&self, guard: &Guard) -> usize {
        if let Some(current_array) = self.array(guard) {
            current_array.num_slots()
        } else {
            0
        }
    }

    /// Returns the number of entries.
    ///
    /// In case there are more than `usize::MAX` entries, it returns `usize::MAX`.
    fn num_entries(&self, guard: &Guard) -> usize {
        let mut num_entries: usize = 0;
        if let Some(current_array) = self.array(guard) {
            if let Some(old_array) = current_array.linked_array(guard) {
                self.incremental_rehash_sync::<true>(current_array, guard);
                for i in 0..old_array.len() {
                    num_entries = num_entries.saturating_add(old_array.bucket(i).len());
                }
            }
            for i in 0..current_array.len() {
                num_entries = num_entries.saturating_add(current_array.bucket(i).len());
            }
            if num_entries == 0 && self.minimum_capacity() == 0 {
                self.try_resize(current_array, 0, guard);
            }
        }
        num_entries
    }

    /// Returns `true` if a valid entry is found.
    fn has_entry(&self, guard: &Guard) -> bool {
        if let Some(current_array) = self.array(guard) {
            if let Some(old_array) = current_array.linked_array(guard) {
                self.incremental_rehash_sync::<true>(current_array, guard);
                for i in 0..old_array.len() {
                    if old_array.bucket(i).len() != 0 {
                        return true;
                    }
                }
            }
            for i in 0..current_array.len() {
                if current_array.bucket(i).len() != 0 {
                    return true;
                }
            }
            if self.minimum_capacity() == 0 {
                self.try_resize(current_array, 0, guard);
            }
        }
        false
    }

    /// Peeks an entry from the [`HashTable`].
    #[inline]
    fn peek_entry<'g, Q>(&self, key: &Q, guard: &'g Guard) -> Option<(&'g K, &'g V)>
    where
        Q: Equivalent<K> + Hash + ?Sized,
    {
        debug_assert_eq!(TYPE, INDEX);

        let hash = self.hash(key);
        let mut current_array_ptr = self.array_var().load(Acquire, guard);
        while let Some(current_array) = deref_unchecked(current_array_ptr) {
            if let Some(old_array) = current_array.linked_array(guard) {
                self.incremental_rehash_sync::<true>(current_array, guard);
                let index = old_array.bucket_index(hash);
                if let Some(entry) =
                    old_array
                        .bucket(index)
                        .peek_entry(old_array.data_block(index), key, hash)
                {
                    return Some(entry);
                }
            }

            let index = current_array.bucket_index(hash);
            if let Some(entry) =
                current_array
                    .bucket(index)
                    .peek_entry(current_array.data_block(index), key, hash)
            {
                return Some(entry);
            }

            let new_current_array_ptr = self.array_var().load(Acquire, guard);
            if current_array_ptr == new_current_array_ptr {
                break;
            }
            current_array_ptr = new_current_array_ptr;
        }
        None
    }

    /// Tries to read an entry.
    #[inline]
    fn try_reader<Q, R, F: FnOnce(&K, &V) -> R>(
        &self,
        key: &Q,
        hash: u64,
        f: F,
    ) -> Result<Option<R>, F>
    where
        Q: Equivalent<K> + Hash + ?Sized,
    {
        let guard = Guard::new();
        let Some(current_array) = self.array(&guard) else {
            return Ok(None);
        };
        if !current_array.has_linked_array() {
            let index = current_array.bucket_index(hash);
            if let Ok(Some(reader)) = Reader::try_lock(current_array.bucket(index)) {
                return Ok(reader
                    .search_entry(current_array.data_block(index), key, hash)
                    .map(|entry| f(entry.0, entry.1)));
            }
        }
        Err(f)
    }

    /// Reads an entry asynchronously from the [`HashTable`] with a shared lock acquired on the
    /// bucket.
    #[inline]
    async fn reader_async<Q, R, F: FnOnce(&K, &V) -> R>(&self, key: &Q, f: F) -> Option<R>
    where
        Q: Equivalent<K> + Hash + ?Sized,
    {
        let hash = self.hash(key);
        let f = match self.try_reader(key, hash, f) {
            Ok(result) => return result,
            Err(f) => f,
        };
        let async_guard = AsyncGuard::default();
        while let Some(current_array) = async_guard.load_unchecked(self.array_var(), Acquire) {
            if current_array.has_linked_array()
                && (!self
                    .incremental_rehash_async(current_array, &async_guard)
                    .await
                    || !self
                        .dedup_bucket_async(
                            current_array,
                            current_array.bucket_index(hash),
                            &async_guard,
                        )
                        .await)
            {
                continue;
            }

            if let Some(reader) = Reader::lock_async(
                current_array.bucket(current_array.bucket_index(hash)),
                &async_guard,
            )
            .await
            {
                let bucket_index = current_array.bucket_index(hash);
                if let Some(entry) =
                    reader.search_entry(current_array.data_block(bucket_index), key, hash)
                {
                    return Some(f(entry.0, entry.1));
                }
                break;
            }
        }
        None
    }

    /// Reads an entry synchronously from the [`HashTable`] with a shared lock acquired on the
    /// bucket.
    #[inline]
    fn reader_sync<Q, R, F: FnOnce(&K, &V) -> R>(&self, key: &Q, f: F) -> Option<R>
    where
        Q: Equivalent<K> + Hash + ?Sized,
    {
        let hash = self.hash(key);
        let guard = Guard::new();
        while let Some(current_array) = self.array(&guard) {
            let index = current_array.bucket_index(hash);
            if let Some(old_array) = current_array.linked_array(&guard) {
                self.incremental_rehash_sync::<false>(current_array, &guard);
                self.dedup_bucket_sync::<false>(current_array, old_array, index);
            }

            let bucket = current_array.bucket(index);
            if let Some(reader) = Reader::lock_sync(bucket) {
                if let Some(entry) = reader.search_entry(current_array.data_block(index), key, hash)
                {
                    return Some(f(entry.0, entry.1));
                }
                break;
            }
        }
        None
    }

    /// Returns a [`LockedBucket`] for writing an entry asynchronously.
    ///
    /// If the container is empty, a new bucket array is allocated.
    #[inline]
    async fn writer_async(&self, hash: u64) -> LockedBucket<K, V, L, TYPE> {
        let async_guard = AsyncGuard::default();
        if let Some(locked_bucket) = self.try_optional_writer::<true>(hash, async_guard.guard()) {
            return locked_bucket;
        }
        loop {
            let current_array = self.get_or_create_array(async_guard.guard());
            if current_array.has_linked_array()
                && (!self
                    .incremental_rehash_async(current_array, &async_guard)
                    .await
                    || !self
                        .dedup_bucket_async(
                            current_array,
                            current_array.bucket_index(hash),
                            &async_guard,
                        )
                        .await)
            {
                continue;
            }

            let bucket_index = current_array.bucket_index(hash);
            let bucket = current_array.bucket(bucket_index);
            if TYPE == CACHE && current_array.num_slots() > self.maximum_capacity() {
                self.try_resize(current_array, bucket_index, async_guard.guard());
            } else if (TYPE != CACHE || current_array.num_slots() < self.maximum_capacity())
                && bucket.len() >= BUCKET_LEN - 1
                && current_array.initiate_sampling(hash)
            {
                self.try_enlarge(current_array, bucket_index, async_guard.guard());
            }
            if let Some(writer) = Writer::lock_async(
                current_array.bucket(current_array.bucket_index(hash)),
                &async_guard,
            )
            .await
            {
                let bucket_index = current_array.bucket_index(hash);
                return LockedBucket {
                    writer,
                    data_block: current_array.data_block(bucket_index),
                    bucket_index,
                    array: into_non_null(current_array),
                };
            }
        }
    }

    /// Returns a [`LockedBucket`] for writing an entry synchronously.
    ///
    /// If the container is empty, a new bucket array is allocated.
    #[inline]
    fn writer_sync(&self, hash: u64) -> LockedBucket<K, V, L, TYPE> {
        let guard = Guard::new();
        loop {
            let current_array = self.get_or_create_array(&guard);
            let bucket_index = current_array.bucket_index(hash);
            if let Some(old_array) = current_array.linked_array(&guard) {
                self.incremental_rehash_sync::<false>(current_array, &guard);
                self.dedup_bucket_sync::<false>(current_array, old_array, bucket_index);
            }

            let bucket = current_array.bucket(bucket_index);
            if TYPE == CACHE && current_array.num_slots() > self.maximum_capacity() {
                self.try_resize(current_array, bucket_index, &guard);
            } else if (TYPE != CACHE || current_array.num_slots() < self.maximum_capacity())
                && bucket.len() >= BUCKET_LEN - 1
                && current_array.initiate_sampling(hash)
            {
                self.try_enlarge(current_array, bucket_index, &guard);
            }

            if let Some(writer) = Writer::lock_sync(bucket) {
                return LockedBucket {
                    writer,
                    data_block: current_array.data_block(bucket_index),
                    bucket_index,
                    array: into_non_null(current_array),
                };
            }
        }
    }

    /// Returns a [`LockedBucket`] for writing an entry asynchronously.
    ///
    /// If the container is empty, `None` is returned.
    #[inline]
    async fn optional_writer_async(&self, hash: u64) -> Option<LockedBucket<K, V, L, TYPE>> {
        let async_guard = AsyncGuard::default();
        if let Some(locked_bucket) = self.try_optional_writer::<false>(hash, async_guard.guard()) {
            return Some(locked_bucket);
        }
        while let Some(current_array) = async_guard.load_unchecked(self.array_var(), Acquire) {
            if current_array.has_linked_array()
                && (!self
                    .incremental_rehash_async(current_array, &async_guard)
                    .await
                    || !self
                        .dedup_bucket_async(
                            current_array,
                            current_array.bucket_index(hash),
                            &async_guard,
                        )
                        .await)
            {
                continue;
            }

            if let Some(writer) = Writer::lock_async(
                current_array.bucket(current_array.bucket_index(hash)),
                &async_guard,
            )
            .await
            {
                let bucket_index = current_array.bucket_index(hash);
                return Some(LockedBucket {
                    writer,
                    data_block: current_array.data_block(bucket_index),
                    bucket_index,
                    array: into_non_null(current_array),
                });
            }
        }
        None
    }

    /// Returns a [`LockedBucket`] for writing an entry synchronously.
    ///
    /// If the container is empty, `None` is returned.
    #[inline]
    fn optional_writer_sync(&self, hash: u64) -> Option<LockedBucket<K, V, L, TYPE>> {
        let guard = Guard::new();
        while let Some(current_array) = self.array(&guard) {
            let bucket_index = current_array.bucket_index(hash);
            if let Some(old_array) = current_array.linked_array(&guard) {
                self.incremental_rehash_sync::<false>(current_array, &guard);
                self.dedup_bucket_sync::<false>(current_array, old_array, bucket_index);
            }

            let bucket = current_array.bucket(bucket_index);
            if let Some(writer) = Writer::lock_sync(bucket) {
                return Some(LockedBucket {
                    writer,
                    data_block: current_array.data_block(bucket_index),
                    bucket_index,
                    array: into_non_null(current_array),
                });
            }
        }
        None
    }

    /// Tries to return a [`LockedBucket`] for writing an entry.
    #[inline]
    fn try_optional_writer<const CHECK_SIZE: bool>(
        &self,
        hash: u64,
        guard: &Guard,
    ) -> Option<LockedBucket<K, V, L, TYPE>> {
        if let Some(current_array) = self.array(guard) {
            if current_array.has_linked_array()
                || (TYPE == CACHE && current_array.num_slots() > self.maximum_capacity())
            {
                return None;
            }
            let bucket_index = current_array.bucket_index(hash);
            let bucket = current_array.bucket(bucket_index);
            if CHECK_SIZE && bucket.len() >= BUCKET_LEN {
                return None;
            }
            if let Ok(Some(writer)) = Writer::try_lock(bucket) {
                return Some(LockedBucket {
                    writer,
                    data_block: current_array.data_block(bucket_index),
                    bucket_index,
                    array: into_non_null(current_array),
                });
            }
        }
        None
    }

    /// Iterates over all the buckets in the [`HashTable`] asynchronously.
    ///
    /// This method returns `false` if the closure stops iteration, and `true` otherwise.
    #[inline]
    async fn for_each_reader_async<F>(&self, mut f: F) -> bool
    where
        F: FnMut(Reader<K, V, L, TYPE>, NonNull<DataBlock<K, V, BUCKET_LEN>>) -> bool,
    {
        let async_guard = AsyncGuard::default();
        let mut start_index = 0;
        let mut prev_len = 0;
        while let Some(current_array) = async_guard.load_unchecked(self.array_var(), Acquire) {
            // In case the method is repeating the routine, iterate over entries from the middle of
            // the array.
            start_index = if prev_len == 0 || prev_len == current_array.len() {
                start_index
            } else {
                from_index_to_range(prev_len, current_array.len(), start_index).0
            };
            prev_len = current_array.len();

            while start_index < current_array.len() {
                if current_array.has_linked_array()
                    && (!self
                        .incremental_rehash_async(current_array, &async_guard)
                        .await
                        || !self
                            .dedup_bucket_async(current_array, start_index, &async_guard)
                            .await)
                {
                    // Retry the operation since there is a possibility that the current bucket
                    // array was replaced by a new one.
                    break;
                }

                if let Some(reader) =
                    Reader::lock_async(current_array.bucket(start_index), &async_guard).await
                {
                    if should_refresh_guard(start_index) {
                        // Reset the guard for the global epoch to advance.
                        async_guard.reset();
                    }
                    if !async_guard.check_ref(self.array_var(), current_array, Acquire) {
                        // `current_array` is no longer the current one.
                        break;
                    }
                    let data_block = current_array.data_block(start_index);
                    if !f(reader, data_block) {
                        return false;
                    }
                } else {
                    // `current_array` is no longer the current one.
                    break;
                }

                start_index += 1;
            }

            if start_index == current_array.len() {
                break;
            }
        }
        true
    }

    /// Iterates over all the buckets in the [`HashTable`] synchronously.
    ///
    /// This method stops iterating when the closure returns `false`.
    #[inline]
    fn for_each_reader_sync<F>(&self, mut f: F)
    where
        F: FnMut(Reader<K, V, L, TYPE>, NonNull<DataBlock<K, V, BUCKET_LEN>>) -> bool,
    {
        let guard = Guard::new();
        let mut start_index = 0;
        let mut prev_len = 0;
        while let Some(current_array) = self.array(&guard) {
            // In case the method is repeating the routine, iterate over entries from the middle of
            // the array.
            start_index = if prev_len == 0 || prev_len == current_array.len() {
                start_index
            } else {
                from_index_to_range(prev_len, current_array.len(), start_index).0
            };
            prev_len = current_array.len();

            while start_index < current_array.len() {
                let index = start_index;
                if let Some(old_array) = current_array.linked_array(&guard) {
                    self.incremental_rehash_sync::<false>(current_array, &guard);
                    self.dedup_bucket_sync::<false>(current_array, old_array, index);
                }

                let bucket = current_array.bucket(index);
                if let Some(reader) = Reader::lock_sync(bucket) {
                    if should_refresh_guard(start_index) {
                        // Reset the guard for the global epoch to advance.
                        drop(snapshot(&guard));
                        forget(Guard::new());
                    }
                    let data_block = current_array.data_block(index);
                    if !f(reader, data_block) {
                        return;
                    }
                } else {
                    // `current_array` is no longer the current one.
                    break;
                }
                start_index += 1;
            }

            if start_index == current_array.len() {
                break;
            }
        }
    }

    /// Iterates over all the buckets in the [`HashTable`].
    ///
    /// This method stops iterating when the closure returns `false`.
    #[inline]
    async fn for_each_writer_async<F>(
        &self,
        mut start_index: usize,
        expected_array_len: usize,
        mut f: F,
    ) where
        F: FnMut(LockedBucket<K, V, L, TYPE>, &mut bool, &Guard) -> bool,
    {
        let async_guard = AsyncGuard::default();
        let mut prev_len = expected_array_len;
        let mut removed = false;
        while let Some(current_array) = async_guard.load_unchecked(self.array_var(), Acquire) {
            // In case the method is repeating the routine, iterate over entries from the middle of
            // the array.
            start_index = if prev_len == 0 || prev_len == current_array.len() {
                start_index
            } else {
                from_index_to_range(prev_len, current_array.len(), start_index).0
            };
            prev_len = current_array.len();

            while start_index < prev_len {
                if current_array.has_linked_array()
                    && (!self
                        .incremental_rehash_async(current_array, &async_guard)
                        .await
                        || !self
                            .dedup_bucket_async(current_array, start_index, &async_guard)
                            .await)
                {
                    // Retry the operation since there is a possibility that the current bucket
                    // array was replaced by a new one.
                    break;
                }

                if let Some(writer) =
                    Writer::lock_async(current_array.bucket(start_index), &async_guard).await
                {
                    if should_refresh_guard(start_index) {
                        // Reset the guard for the global epoch to advance.
                        async_guard.reset();
                    }
                    if !async_guard.check_ref(self.array_var(), current_array, Acquire) {
                        // `current_array` is no longer the current one.
                        break;
                    }
                    let locked_bucket = LockedBucket {
                        writer,
                        data_block: current_array.data_block(start_index),
                        bucket_index: start_index,
                        array: into_non_null(current_array),
                    };
                    if !f(locked_bucket, &mut removed, async_guard.guard()) {
                        // Stop iterating over buckets.
                        start_index = prev_len;
                        break;
                    }
                } else {
                    // `current_array` is no longer the current one.
                    break;
                }
                start_index += 1;
            }

            if start_index == prev_len {
                break;
            }
        }

        if removed {
            if TYPE == INDEX {
                async_guard.guard().accelerate();
            }
            if let Some(current_array) = self.array(async_guard.guard()) {
                self.try_shrink(current_array, 0, async_guard.guard());
            }
        }
    }

    /// Iterates over all the buckets in the [`HashTable`].
    ///
    /// This method stops iterating when the closure returns `false`.
    #[inline]
    fn for_each_writer_sync<F>(&self, mut start_index: usize, expected_array_len: usize, mut f: F)
    where
        F: FnMut(LockedBucket<K, V, L, TYPE>, &mut bool, &Guard) -> bool,
    {
        let guard = Guard::new();
        let mut prev_len = expected_array_len;
        let mut removed = false;
        while let Some(current_array) = self.array(&guard) {
            // In case the method is repeating the routine, iterate over entries from the middle of
            // the array.
            let current_array_len = current_array.len();
            start_index = if prev_len == 0 || prev_len == current_array_len {
                start_index
            } else {
                from_index_to_range(prev_len, current_array_len, start_index).0
            };
            prev_len = current_array_len;

            while start_index < current_array_len {
                let bucket_index = start_index;
                if let Some(old_array) = current_array.linked_array(&guard) {
                    self.incremental_rehash_sync::<false>(current_array, &guard);
                    self.dedup_bucket_sync::<false>(current_array, old_array, bucket_index);
                }

                let bucket = current_array.bucket(bucket_index);
                if let Some(writer) = Writer::lock_sync(bucket) {
                    if should_refresh_guard(start_index) {
                        // Reset the guard for the global epoch to advance.
                        drop(snapshot(&guard));
                        forget(Guard::new());
                    }
                    let locked_bucket = LockedBucket {
                        writer,
                        data_block: current_array.data_block(bucket_index),
                        bucket_index,
                        array: into_non_null(current_array),
                    };
                    if !f(locked_bucket, &mut removed, &guard) {
                        // Stop iterating over buckets.
                        start_index = current_array_len;
                        break;
                    }
                } else {
                    // `current_array` is no longer the current one.
                    break;
                }
                start_index += 1;
            }

            if start_index == current_array_len {
                break;
            }
        }

        if removed {
            if TYPE == INDEX {
                guard.accelerate();
            }
            if let Some(current_array) = self.array(&guard) {
                self.try_shrink(current_array, 0, &guard);
            }
        }
    }

    /// Tries to reserve a [`Bucket`] and returns a [`LockedBucket`].
    #[inline]
    fn try_reserve_bucket(&self, hash: u64, guard: &Guard) -> Option<LockedBucket<K, V, L, TYPE>> {
        loop {
            let current_array = self.get_or_create_array(guard);
            let bucket_index = current_array.bucket_index(hash);
            if let Some(old_array) = current_array.linked_array(guard) {
                self.incremental_rehash_sync::<true>(current_array, guard);
                if !self.dedup_bucket_sync::<true>(current_array, old_array, bucket_index) {
                    return None;
                }
            }

            let mut bucket = current_array.bucket(bucket_index);
            if TYPE == CACHE && current_array.num_slots() > self.maximum_capacity() {
                self.try_resize(current_array, bucket_index, guard);
            } else if (TYPE != CACHE || current_array.num_slots() < self.maximum_capacity())
                && bucket.len() >= BUCKET_LEN - 1
                && current_array.initiate_sampling(hash)
            {
                self.try_enlarge(current_array, bucket_index, guard);
                bucket = current_array.bucket(bucket_index);
            }

            let Ok(writer) = Writer::try_lock(bucket) else {
                return None;
            };
            if let Some(writer) = writer {
                return Some(LockedBucket {
                    writer,
                    data_block: current_array.data_block(bucket_index),
                    bucket_index,
                    array: into_non_null(current_array),
                });
            }
        }
    }

    /// Deduplicates buckets that may share the same hash values asynchronously.
    ///
    /// Returns `false` if the old buckets may remain in the old bucket array, or the whole
    /// operation has to be retried due to an ABA problem.
    ///
    /// # Note
    ///
    /// There is a possibility of an ABA problem where the bucket array was deallocated and a new
    /// bucket array of a different size has been allocated in the same memory region. To avoid
    /// this problem, the method returns `false` if it finds a killed bucket and the task was
    /// suspended.
    async fn dedup_bucket_async<'g>(
        &self,
        current_array: &'g BucketArray<K, V, L, TYPE>,
        index: usize,
        async_guard: &'g AsyncGuard,
    ) -> bool {
        if !async_guard.check_ref(self.array_var(), current_array, Acquire) {
            // A new bucket array was created in the meantime.
            return false;
        }

        if let Some(old_array) =
            async_guard.load_unchecked(current_array.linked_array_var(), Acquire)
        {
            let (mut old_index, end_old_index) =
                from_index_to_range(current_array.len(), old_array.len(), index);
            while old_index < end_old_index {
                let writer = Writer::lock_async(old_array.bucket(old_index), async_guard).await;
                if let Some(writer) = writer {
                    self.relocate_bucket_async(
                        current_array,
                        old_array,
                        old_index,
                        writer,
                        async_guard,
                    )
                    .await;
                } else if !async_guard.has_guard() {
                    // The bucket was killed and the guard has been invalidated. Validating the
                    // reference is not sufficient in this case since the current bucket array could
                    // have been replaced with a new one.
                    return false;
                }

                // The old bucket array was removed, no point in trying to move entries from it.
                if !current_array.has_linked_array() {
                    break;
                }
                old_index += 1;
            }
        }

        true
    }

    /// Deduplicates buckets that may share the same hash values synchronously.
    ///
    /// Returns `true` if the corresponding entries were successfully moved.
    fn dedup_bucket_sync<'g, const TRY_LOCK: bool>(
        &self,
        current_array: &'g BucketArray<K, V, L, TYPE>,
        old_array: &'g BucketArray<K, V, L, TYPE>,
        index: usize,
    ) -> bool {
        let range = from_index_to_range(current_array.len(), old_array.len(), index);
        for old_index in range.0..range.1 {
            let bucket = old_array.bucket(old_index);
            let writer = if TRY_LOCK {
                let Ok(writer) = Writer::try_lock(bucket) else {
                    return false;
                };
                writer
            } else {
                Writer::lock_sync(bucket)
            };
            if let Some(writer) = writer {
                if !self.relocate_bucket_sync::<TRY_LOCK>(
                    current_array,
                    old_array,
                    old_index,
                    writer,
                ) {
                    return false;
                }
            }
        }
        true
    }

    /// Relocates the bucket to the current bucket array.
    async fn relocate_bucket_async<'g>(
        &self,
        current_array: &'g BucketArray<K, V, L, TYPE>,
        old_array: &'g BucketArray<K, V, L, TYPE>,
        old_index: usize,
        old_writer: Writer<K, V, L, TYPE>,
        async_guard: &'g AsyncGuard,
    ) {
        if old_writer.len() == 0 {
            // Instantiate a guard while the lock is held to ensure that the bucket arrays are not
            // dropped.
            async_guard.guard();
            old_writer.kill();
            return;
        }

        // Lock the target buckets.
        let (target_index, end_target_index) =
            from_index_to_range(old_array.len(), current_array.len(), old_index);
        let mut unlock = ExitGuard::new(
            (current_array, target_index, target_index),
            #[inline]
            |(current_array, target_index, end_target_index)| {
                // Keep the array alive while releasing the acquired locks, including on cancellation.
                async_guard.guard();
                for i in target_index..end_target_index {
                    let writer = Writer::from_bucket(current_array.bucket(i));
                    drop(writer);
                }
            },
        );
        while unlock.2 < end_target_index {
            let writer =
                unwrap_unchecked(Writer::lock_async(unlock.0.bucket(unlock.2), async_guard).await);
            unlock.2 += 1;
            forget(writer);
        }

        // Reload the old array after awaiting, since the async guard may have been reset.
        let Some(old_array) = current_array.linked_array(async_guard.guard()) else {
            return;
        };

        // The reload above instantiated a guard. Keep it and all target locks through the
        // allocation-free ownership commit; there is no suspension point after staging starts.
        self.relocate_bucket(unlock.0, unlock.1, old_array, old_index, &old_writer);
        old_writer.kill();
        drop(unlock);
    }

    /// Relocates the bucket to the current bucket array.
    ///
    /// Returns `false` if locking failed.
    fn relocate_bucket_sync<'g, const TRY_LOCK: bool>(
        &self,
        current_array: &'g BucketArray<K, V, L, TYPE>,
        old_array: &'g BucketArray<K, V, L, TYPE>,
        old_index: usize,
        old_writer: Writer<K, V, L, TYPE>,
    ) -> bool {
        if old_writer.len() == 0 {
            old_writer.kill();
            return true;
        }

        let (target_index, end_target_index) =
            from_index_to_range(old_array.len(), current_array.len(), old_index);

        // Lock the target buckets.
        for i in target_index..end_target_index {
            let writer = if TRY_LOCK {
                let Ok(Some(writer)) = Writer::try_lock(current_array.bucket(i)) else {
                    for j in target_index..i {
                        let writer = Writer::from_bucket(current_array.bucket(j));
                        drop(writer);
                    }
                    return false;
                };
                writer
            } else {
                unwrap_unchecked(Writer::lock_sync(current_array.bucket(i)))
            };
            forget(writer);
        }
        let unlock = ExitGuard::new(
            (),
            #[inline]
            |()| {
                for i in target_index..end_target_index {
                    let writer = Writer::from_bucket(current_array.bucket(i));
                    drop(writer);
                }
            },
        );

        self.relocate_bucket(
            current_array,
            target_index,
            old_array,
            old_index,
            &old_writer,
        );
        old_writer.kill();
        drop(unlock);
        true
    }

    /// Relocates entries from the old bucket to the corresponding buckets in the current bucket
    /// array.
    ///
    /// This assumes that all the target buckets are locked.
    fn relocate_bucket(
        &self,
        current_array: &BucketArray<K, V, L, TYPE>,
        target_index: usize,
        old_array: &BucketArray<K, V, L, TYPE>,
        old_index: usize,
        old_writer: &Writer<K, V, L, TYPE>,
    ) {
        let end_target_index = target_index + (current_array.len() / old_array.len()).max(1);
        let growing = current_array.len() >= old_array.len();

        // Growth ranges are disjoint.
        debug_assert!(
            !growing
                || (target_index..end_target_index)
                    .map(|i| current_array.bucket(i).len())
                    .sum::<usize>()
                    == 0
        );

        let relocation_state = if TYPE == INDEX || growing {
            RelocationState::empty()
        } else {
            current_array.bucket(target_index).begin_relocation()
        };
        let rollback = ExitGuard::new(
            relocation_state,
            #[cold]
            |state| {
                for index in target_index..end_target_index {
                    let bucket = current_array.bucket(index);
                    if TYPE == INDEX {
                        bucket.discard_staged();
                    } else {
                        bucket.discard_relocated(&state);
                    }
                }
            },
        );
        let old_data_block = old_array.data_block(old_index);
        let mut entry_ptr = EntryPtr::null();
        while entry_ptr.find_next(old_writer) {
            let (index, hash) = if old_array.len() >= current_array.len() {
                (
                    target_index,
                    u64::from(entry_ptr.partial_hash(&**old_writer)),
                )
            } else {
                let hash = self.hash(unsafe { entry_ptr.key_ptr(old_data_block).as_ref() });
                let index = current_array.bucket_index(hash);
                debug_assert!(index >= target_index && index < end_target_index);
                (index, hash)
            };
            let bucket = current_array.bucket(index);
            bucket.insert_from(
                current_array.data_block(index),
                hash,
                old_data_block,
                &entry_ptr,
            );
        }

        if TYPE == INDEX {
            for index in target_index..end_target_index {
                current_array.bucket(index).publish_staged();
            }
        }
        rollback.forget();
    }

    /// Starts incremental rehashing.
    #[inline]
    fn start_incremental_rehash(old_array: &BucketArray<K, V, L, TYPE>) -> Option<usize> {
        // Assign itself a range of `Bucket` instances to rehash.
        //
        // Aside from the range, it increments the implicit reference counting field in
        // `old_array.rehashing`.
        let rehashing_metadata = old_array.rehashing_metadata();
        let mut current = rehashing_metadata.load(Relaxed);
        loop {
            let index = (current >> REF_COUNT_BITS) * REHASHING_UNIT_LEN;
            if index >= old_array.len()
                || (current & REHASHING_CONCURRENCY) == REHASHING_CONCURRENCY
            {
                return None;
            }

            // `REHASHING_CONCURRENCY + 2` == `(1 << REF_COUNT_BITS) + 1`: this addition
            // simultaneously advances the rehashing position by one unit and increments the
            // reference count field by one.
            match rehashing_metadata.compare_exchange_weak(
                current,
                current + REHASHING_CONCURRENCY + 2,
                Acquire,
                Relaxed,
            ) {
                Ok(_) => {
                    current &= !REHASHING_CONCURRENCY;
                    return Some(current);
                }
                Err(result) => current = result,
            }
        }
    }

    /// Ends incremental rehashing.
    #[inline]
    fn end_incremental_rehash(
        old_array: &BucketArray<K, V, L, TYPE>,
        prev: usize,
        success: bool,
    ) -> bool {
        let rehashing_metadata = old_array.rehashing_metadata();
        if success {
            // Keep the index as it is.
            let metadata = rehashing_metadata.fetch_sub(1, Release) - 1;
            let index = (metadata >> REF_COUNT_BITS) * REHASHING_UNIT_LEN;
            (metadata & REHASHING_CONCURRENCY == 0) && index >= old_array.len()
        } else {
            // On failure, `rehashing` reverts to its previous state.
            let mut current = rehashing_metadata.load(Relaxed);
            loop {
                let new = if current <= prev {
                    current - 1
                } else {
                    let refs = current & REHASHING_CONCURRENCY;
                    prev | (refs - 1)
                };
                match rehashing_metadata.compare_exchange_weak(current, new, Release, Relaxed) {
                    Ok(_) => break,
                    Err(actual) => current = actual,
                }
            }
            false
        }
    }

    /// Relocates a fixed number of buckets from the old bucket array to the current array
    /// asynchronously.
    ///
    /// Once this method has successfully started rehashing, there is no possibility that the bucket
    /// array is deallocated.
    ///
    /// Returns `false` if the whole operation has to be retried due to an ABA problem.
    async fn incremental_rehash_async<'g>(
        &self,
        current_array: &'g BucketArray<K, V, L, TYPE>,
        async_guard: &'g AsyncGuard,
    ) -> bool {
        if let Some(old_array) =
            async_guard.load_unchecked(current_array.linked_array_var(), Acquire)
        {
            if let Some(current) = Self::start_incremental_rehash(old_array) {
                let rehashing_guard = ExitGuard::new(
                    (old_array, current),
                    #[inline]
                    |(old_array, prev)| {
                        Self::end_incremental_rehash(old_array, prev, false);
                    },
                );

                let mut bucket_index = (rehashing_guard.1 >> REF_COUNT_BITS) * REHASHING_UNIT_LEN;
                while bucket_index
                    < (((rehashing_guard.1 >> REF_COUNT_BITS) + 1) * REHASHING_UNIT_LEN)
                        .min(rehashing_guard.0.len())
                {
                    let writer =
                        Writer::lock_async(rehashing_guard.0.bucket(bucket_index), async_guard)
                            .await;
                    if let Some(writer) = writer {
                        self.relocate_bucket_async(
                            current_array,
                            rehashing_guard.0,
                            bucket_index,
                            writer,
                            async_guard,
                        )
                        .await;
                    }
                    debug_assert!(current_array.has_linked_array());
                    bucket_index += 1;
                }

                // Instantiate a guard before marking this incremental rehash operation as completed.
                async_guard.guard();

                if Self::end_incremental_rehash(rehashing_guard.0, rehashing_guard.1, true) {
                    if let Some(array) = get_owned(current_array.linked_array_var().swap(
                        RawPtr::null(),
                        Release,
                        async_guard.guard(),
                    )) {
                        self.defer_reclaim(array, async_guard.guard());
                    }
                }
                rehashing_guard.forget();
            } else {
                let array_size = current_array.len();
                async_guard.reset();
                yield_task().await;

                // Recheck the length of the current array again to prevent a subsequent call to
                // `dedup_bucket_async` from seeing an outdated state of the current array.
                return async_guard
                    .load_unchecked(self.array_var(), Acquire)
                    .is_some_and(|array| array.len() == array_size);
            }
        }
        true
    }

    /// Relocates a fixed number of buckets from the old array to the current array synchronously.
    fn incremental_rehash_sync<'g, const TRY_LOCK: bool>(
        &self,
        current_array: &'g BucketArray<K, V, L, TYPE>,
        guard: &'g Guard,
    ) {
        if let Some(old_array) = current_array.linked_array(guard) {
            if let Some(current) = Self::start_incremental_rehash(old_array) {
                let rehashing_guard = ExitGuard::new(
                    (old_array, current),
                    #[inline]
                    |(old_array, prev)| {
                        Self::end_incremental_rehash(old_array, prev, false);
                    },
                );

                let index = (rehashing_guard.1 >> REF_COUNT_BITS) * REHASHING_UNIT_LEN;
                for bucket_index in index..(index + REHASHING_UNIT_LEN).min(old_array.len()) {
                    let old_bucket = rehashing_guard.0.bucket(bucket_index);
                    let writer = if TRY_LOCK {
                        let Ok(writer) = Writer::try_lock(old_bucket) else {
                            return;
                        };
                        writer
                    } else {
                        Writer::lock_sync(old_bucket)
                    };
                    if let Some(writer) = writer {
                        if !self.relocate_bucket_sync::<TRY_LOCK>(
                            current_array,
                            rehashing_guard.0,
                            bucket_index,
                            writer,
                        ) {
                            return;
                        }
                    }
                }

                if Self::end_incremental_rehash(rehashing_guard.0, rehashing_guard.1, true) {
                    if let Some(array) = get_owned(current_array.linked_array_var().swap(
                        RawPtr::null(),
                        Release,
                        guard,
                    )) {
                        self.defer_reclaim(array, guard);
                    }
                }
                rehashing_guard.forget();
            }
        }
    }

    /// Tries to enlarge [`HashTable`].
    fn try_enlarge(&self, current_array: &BucketArray<K, V, L, TYPE>, index: usize, guard: &Guard) {
        if !current_array.has_linked_array() {
            let sample_size = current_array.small_sample_size();
            let sample_capacity = sample_size * BUCKET_LEN;
            let mut num_entries = 0;
            let start_index = index & !(sample_size - 1);
            for i in start_index..start_index + sample_size {
                num_entries += current_array.bucket(i).len();
                if BucketArray::<K, V, L, TYPE>::need_enlarge(sample_capacity, num_entries) {
                    self.try_resize(current_array, index, guard);
                    break;
                }
            }
        }
    }

    /// Tries to shrink the [`HashTable`] to fit.
    fn try_shrink(&self, current_array: &BucketArray<K, V, L, TYPE>, index: usize, guard: &Guard) {
        if !current_array.has_linked_array() && current_array.num_slots() > self.minimum_capacity()
        {
            let sample_size = current_array.small_sample_size();
            let sample_capacity = sample_size * BUCKET_LEN;
            let mut num_entries = 0;
            let start_index = index & !(sample_size - 1);
            for i in start_index..start_index + sample_size {
                num_entries += current_array.bucket(i).len();
                if !BucketArray::<K, V, L, TYPE>::need_shrink(sample_capacity, num_entries) {
                    return;
                }
            }
            self.try_resize(current_array, index, guard);
        }
    }

    /// Tries to resize the array.
    ///
    /// Preliminary checks in `try_enlarge` and `try_shrink` sample a small consecutive block. A
    /// larger consecutive sample is taken before acquiring the resize lock. Mixed-zone sampling
    /// then confirms sizing under the lock and rechecks in case of shrinking after allocation.
    #[allow(clippy::too_many_lines)] // Keep the pre-lock estimate inline with the resize logic.
    #[allow(deprecated)] // `try_update` is not available in `Rust 1.85`.
    fn try_resize(&self, sampled_array: &BucketArray<K, V, L, TYPE>, seed: usize, guard: &Guard) {
        let current_array_ptr = self.array_var().load(Acquire, guard);
        let Some(current_array) = deref_unchecked(current_array_ptr) else {
            // The hash table is empty.
            return;
        };
        if !ptr::eq(current_array, sampled_array)
            || current_array.has_linked_array()
            || current_array.rehashing_metadata().load(Relaxed) != 0
        {
            // The pointer changed, there is a bucket array linked to it, or being resized.
            return;
        }

        let minimum_capacity = self.minimum_capacity();
        let maximum_capacity = self.maximum_capacity();
        let sample_size = current_array.large_sample_size();
        let start_index = seed & (current_array.len() - sample_size);
        let estimation = (start_index..start_index + sample_size)
            .fold(0_usize, |sum, i| {
                sum.saturating_add(current_array.bucket(i).len())
            })
            .saturating_mul(current_array.len() / sample_size);
        let capacity = current_array.num_slots();

        let try_resize = capacity < minimum_capacity
            || capacity > maximum_capacity
            || BucketArray::<K, V, L, TYPE>::need_enlarge(capacity, estimation)
            || BucketArray::<K, V, L, TYPE>::need_shrink(capacity, estimation);
        let try_drop_table =
            estimation == 0 && minimum_capacity == 0 && capacity <= maximum_capacity;
        if !try_resize && !try_drop_table {
            // Nothing to do.
            return;
        }

        if current_array
            .rehashing_metadata()
            .fetch_update(AcqRel, Acquire, |rehashing| {
                (rehashing == 0).then_some(REHASHING_CONCURRENCY)
            })
            .is_err()
        {
            // The bucket array is being replaced with a new one.
            return;
        }
        let _lock_guard = ExitGuard::new((), |()| {
            current_array.rehashing_metadata().store(0, Release);
        });

        if self.array_var().load(Acquire, guard) != current_array_ptr {
            // Resized in the meantime.
            return;
        }

        if try_drop_table {
            // Try to drop the hash table with all the buckets locked.
            let mut writer_guard = ExitGuard::new((0, false), |(len, success): (usize, bool)| {
                for i in 0..len {
                    let writer = Writer::from_bucket(current_array.bucket(i));
                    if success {
                        writer.kill();
                    }
                }
            });

            for i in 0..current_array.len() {
                let Ok(Some(writer)) = Writer::try_lock(current_array.bucket(i)) else {
                    return;
                };
                if writer.len() != 0 {
                    break;
                }
                // The bucket will be unlocked later.
                writer_guard.0 = i + 1;
                forget(writer);
            }
            if writer_guard.0 == current_array.len() {
                // All the buckets are empty and locked.
                writer_guard.1 = true;
                if let Some(array) =
                    get_owned(self.array_var().swap(RawPtr::null(), Release, guard))
                {
                    self.defer_reclaim(array, guard);
                }
                return;
            }
        }
        if try_resize {
            // Recheck the sampling result before allocating a new bucket array.
            let estimation = current_array.estimate(seed, current_array.full_sample_size());
            let new_capacity = BucketArray::<K, V, L, TYPE>::optimal_capacity(
                capacity,
                estimation,
                minimum_capacity,
                maximum_capacity,
            );
            if new_capacity != capacity {
                let array = BucketArray::<K, V, L, TYPE>::alloc(
                    new_capacity,
                    AtomicRaw::new(current_array_ptr),
                );

                // Recheck the optimal capacity if the hash table is shrunk.
                if new_capacity < capacity
                    && new_capacity
                        < BucketArray::<K, V, L, TYPE>::optimal_capacity(
                            capacity,
                            current_array
                                .estimate(seed.wrapping_add(1), current_array.large_sample_size()),
                            minimum_capacity,
                            maximum_capacity,
                        )
                {
                    array.linked_array_var().store(RawPtr::null(), Relaxed);
                    array.rehashing_metadata().store(usize::MAX, Relaxed);
                    return;
                }

                self.array_var().store(array.into_raw(), Release);
            }
        }
    }
}

/// Hard limit of the capacity encoded by [`HashTable`] rehashing metadata.
///
/// Individual allocation sizes are also checked against [`std::alloc::Layout`] limits.
/// The value is determined as follows.
///
/// * UM = Maximum power of two that `usize` can represent: `1_usize << (usize::BITS - 1)`.
/// * RU = Maximum power-of-two rehashing-unit count: `UM / (1 << REF_COUNT_BITS)`
///   (64-bit: `2^52`, 32-bit: `2^20`).
/// * MB = Maximum bucket capacity: `RU * REHASHING_UNIT_LEN` (64-bit: `2^58`, 32-bit: `2^26`).
/// * M = Maximum capacity: `MB * BUCKET_LEN` (64-bit: `2^63`, 32-bit: `2^31`).
///
/// The completed unit count shifted by `REF_COUNT_BITS` must still fit in `usize`.
pub(super) const MAXIMUM_CAPACITY_LIMIT: usize =
    (1_usize << (usize::BITS - REF_COUNT_BITS - 1)) * REHASHING_UNIT_LEN * BUCKET_LEN;

/// Number of buckets to rehash per [`HashTable::incremental_rehash_sync`] or
/// [`HashTable::incremental_rehash_async`] call.
pub(super) const REHASHING_UNIT_LEN: usize = BUCKET_LEN * 2;

/// Number of bits to use for the reference count part.
pub(super) const REF_COUNT_BITS: u32 = 11;

/// Maximum number of tasks/threads to rehash in parallel.
///
/// At most `2047` concurrent tasks/threads can rehash at the same time.
const REHASHING_CONCURRENCY: usize = (1_usize << REF_COUNT_BITS) - 1;

/// [`LockedBucket`] has exclusive access to a [`Bucket`].
pub(crate) struct LockedBucket<K, V, L: LruList, const TYPE: char> {
    /// Holds an exclusive lock on the [`Bucket`].
    pub writer: Writer<K, V, L, TYPE>,
    /// Corresponding [`DataBlock`].
    pub data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
    /// The index of the [`Bucket`] within the [`BucketArray`].
    pub bucket_index: usize,
    /// Corresponding [`BucketArray`].
    ///
    /// The [`BucketArray`] is not dropped as long as it holds an exclusive lock on the [`Bucket`].
    pub array: NonNull<BucketArray<K, V, L, TYPE>>,
}

impl<K, V, L: LruList, const TYPE: char> LockedBucket<K, V, L, TYPE> {
    /// Returns a reference to the [`BucketArray`] that contains this [`LockedBucket`].
    #[inline]
    pub(crate) const fn array(&self) -> &BucketArray<K, V, L, TYPE> {
        unsafe { self.array.as_ref() }
    }

    /// Gets a mutable reference to the entry.
    #[inline]
    pub(crate) const fn entry(&self, entry_ptr: &EntryPtr<K, V, TYPE>) -> (&K, &V) {
        unsafe {
            (
                entry_ptr.key_ptr(self.data_block).as_ref(),
                entry_ptr.val_ptr(self.data_block).as_ref(),
            )
        }
    }

    /// Gets a mutable reference to the entry.
    #[inline]
    pub(crate) const fn entry_mut<'b>(
        &'b mut self,
        entry_ptr: &'b mut EntryPtr<K, V, TYPE>,
    ) -> (&'b mut K, &'b mut V) {
        unsafe {
            (
                entry_ptr.key_ptr(self.data_block).as_mut(),
                entry_ptr.val_ptr(self.data_block).as_mut(),
            )
        }
    }

    /// Inserts a new entry with the supplied constructor function.
    #[inline]
    pub(crate) fn insert(&self, hash: u64, entry: (K, V)) -> EntryPtr<K, V, TYPE> {
        self.writer.insert(self.data_block, hash, entry)
    }
}

impl<K: Eq + Hash, V, L: LruList, const TYPE: char> LockedBucket<K, V, L, TYPE> {
    /// Searches for an entry with the given key.
    #[inline]
    pub(crate) fn search<Q>(&self, key: &Q, hash: u64) -> EntryPtr<K, V, TYPE>
    where
        Q: Equivalent<K> + ?Sized,
    {
        (*self.writer).get_entry_ptr(self.data_block, key, hash)
    }

    /// Removes the entry and tries to shrink the container.
    #[inline]
    pub(crate) fn remove<H, T: HashTable<K, V, H, L, TYPE>>(
        self,
        hash_table: &T,
        entry_ptr: &mut EntryPtr<K, V, TYPE>,
    ) -> (K, V)
    where
        H: BuildHasher,
    {
        let removed = self.writer.remove(self.data_block, entry_ptr);
        if self.len() == 0 {
            self.try_shrink(hash_table, &Guard::new());
        }
        removed
    }

    /// Removes the entry and tries to shrink the container.
    #[inline]
    pub(crate) fn mark_removed<H, T: HashTable<K, V, H, L, TYPE>>(
        self,
        hash_table: &T,
        entry_ptr: &mut EntryPtr<K, V, TYPE>,
    ) where
        H: BuildHasher,
    {
        debug_assert_eq!(TYPE, INDEX);

        let guard = Guard::new();
        self.writer
            .mark_removed(entry_ptr, self.array().len(), &guard);
        if self.writer.len() == 0 {
            self.try_shrink(hash_table, &guard);
        }
    }

    /// Tries to shrink the container.
    #[inline]
    pub(crate) fn try_shrink<H, T: HashTable<K, V, H, L, TYPE>>(self, hash_table: &T, guard: &Guard)
    where
        H: BuildHasher,
    {
        if let Some(current_array) = hash_table.array(guard) {
            if ptr::eq(current_array, self.array()) {
                let bucket_index = self.bucket_index;
                drop(self);

                // Tries to shrink the container after unlocking the bucket.
                hash_table.try_shrink(current_array, bucket_index, guard);
            }
        }
    }

    /// Returns a [`LockedBucket`] owning the next bucket asynchronously.
    #[inline]
    pub(super) async fn next_async<H, T: HashTable<K, V, H, L, TYPE>>(
        self,
        hash_table: &T,
        entry_ptr: &mut EntryPtr<K, V, TYPE>,
    ) -> Option<LockedBucket<K, V, L, TYPE>>
    where
        H: BuildHasher,
    {
        if entry_ptr.find_next(&self.writer) {
            return Some(self);
        }

        let next_index = self.bucket_index + 1;
        let len = self.array().len();

        if self.writer.len() == 0 {
            self.try_shrink(hash_table, &Guard::new());
        } else {
            drop(self);
        }

        if next_index == len {
            return None;
        }

        let mut next_entry = None;
        hash_table
            .for_each_writer_async(next_index, len, |locked_bucket, _, _| {
                *entry_ptr = EntryPtr::null();
                if entry_ptr.find_next(&locked_bucket.writer) {
                    next_entry = Some(locked_bucket);
                    return false;
                }
                true
            })
            .await;

        next_entry
    }

    /// Returns a [`LockedBucket`] owning the next bucket synchronously.
    #[inline]
    pub(super) fn next_sync<H, T: HashTable<K, V, H, L, TYPE>>(
        self,
        hash_table: &T,
        entry_ptr: &mut EntryPtr<K, V, TYPE>,
    ) -> Option<Self>
    where
        H: BuildHasher,
    {
        if entry_ptr.find_next(&self.writer) {
            return Some(self);
        }

        let next_index = self.bucket_index + 1;
        let len = self.array().len();

        if self.writer.len() == 0 {
            self.try_shrink(hash_table, &Guard::new());
        } else {
            drop(self);
        }

        if next_index == len {
            return None;
        }

        let mut next_entry = None;
        hash_table.for_each_writer_sync(next_index, len, |locked_bucket, _, _| {
            *entry_ptr = EntryPtr::null();
            if entry_ptr.find_next(&locked_bucket.writer) {
                next_entry = Some(locked_bucket);
                return false;
            }
            true
        });

        next_entry
    }
}

impl<K, V, L: LruList, const TYPE: char> Deref for LockedBucket<K, V, L, TYPE> {
    type Target = Bucket<K, V, L, TYPE>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.writer
    }
}

unsafe impl<K: Send, V: Send, L: LruList, const TYPE: char> Send for LockedBucket<K, V, L, TYPE> {}
unsafe impl<K: Send + Sync, V: Send + Sync, L: LruList, const TYPE: char> Sync
    for LockedBucket<K, V, L, TYPE>
{
}

/// Returns the expected number of entries from the given hint.
#[inline]
pub(super) fn num_entries_from_hint(size_hint: (usize, Option<usize>)) -> usize {
    size_hint.1.unwrap_or(size_hint.0)
}

/// Calculates the hash table capacity to store the specified number of entries, taking the maximum
/// load factor into account.
#[inline]
pub(super) fn table_capacity_from_num_entries(num_entries: usize) -> usize {
    // A resize can be triggered when the load factor reaches ~80%.
    // Clamp the scaled capacity before rounding to avoid overflow at the limit.
    ((num_entries.min(MAXIMUM_CAPACITY_LIMIT) / 4) * 5)
        .min(MAXIMUM_CAPACITY_LIMIT)
        .next_power_of_two()
}

/// Returns `true` at the end of each group of twice the bucket length.
#[inline]
const fn should_refresh_guard(bucket_index: usize) -> bool {
    bucket_index % (BUCKET_LEN * 2) == BUCKET_LEN * 2 - 1
}

/// For the given index in the current array, calculate the respective range in the old array.
#[inline]
const fn from_index_to_range(from_len: usize, to_len: usize, from_index: usize) -> (usize, usize) {
    debug_assert!(from_len.is_power_of_two() && to_len.is_power_of_two());
    if from_len < to_len {
        let ratio = to_len / from_len;
        let start_index = from_index * ratio;
        debug_assert!(start_index + ratio <= to_len,);
        (start_index, start_index + ratio)
    } else {
        let ratio = from_len / to_len;
        let start_index = from_index / ratio;
        debug_assert!(start_index < to_len,);
        (start_index, start_index + 1)
    }
}

#[cfg(not(feature = "loom"))]
#[cfg(test)]
mod tests {
    use std::hash::BuildHasher;
    use std::sync::atomic::Ordering::Relaxed;
    use std::task::Poll;

    use futures::executor::block_on;
    use futures::poll;
    use static_assertions::const_assert_eq;

    use super::bucket::{CACHE, DoublyLinkedList, INDEX, LruList, MAP, Writer};
    use super::{HashTable, MAXIMUM_CAPACITY_LIMIT};
    use crate::{Guard, HashCache, HashIndex, HashMap};

    const_assert_eq!(MAXIMUM_CAPACITY_LIMIT, 1_usize << (usize::BITS - 1));

    #[test]
    fn sparse_tail_shrink() {
        check_sparse_tail::<_, _, (), MAP>(&HashMap::<usize, usize>::with_capacity(8192));
        check_sparse_tail::<_, _, (), INDEX>(&HashIndex::<usize, usize>::with_capacity(8192));
        check_sparse_tail::<_, _, DoublyLinkedList, CACHE>(
            &HashCache::<usize, usize>::with_capacity(16384, 16384),
        );
    }

    fn check_sparse_tail<T, H, L: LruList, const TYPE: char>(table: &T)
    where
        T: HashTable<usize, usize, H, L, TYPE>,
        H: BuildHasher,
    {
        let guard = Guard::new();
        let array = table.get_or_create_array(&guard);
        assert_eq!(array.len(), 512);
        let key = (0..1_000_000_usize)
            .find(|key| array.bucket_index(table.hash(key)) == 500)
            .unwrap();
        let hash = table.hash(&key);
        let writer = Writer::lock_sync(array.bucket(500)).unwrap();
        writer.insert(array.data_block(500), hash, (key, 2));
        drop(writer);
        assert!((0..array.large_sample_size()).all(|i| array.bucket(i).len() == 0));
        assert_eq!(array.estimate(0, array.full_sample_size()), 2);
        table.minimum_capacity_var().store(0, Relaxed);

        let writer = Writer::lock_sync(array.bucket(100)).unwrap();
        table.try_resize(array, 0, &guard);
        assert_eq!(table.num_slots(&guard), 16384);
        drop(writer);
        assert!(Writer::try_lock(array.bucket(0)).unwrap().is_some());

        table.try_resize(array, 0, &guard);
        assert_eq!(table.num_slots(&guard), 64);
        assert_eq!(table.num_entries(&guard), 1);
        assert!(table.has_entry(&guard));
        let current = table.array(&guard).unwrap();
        let index = current.bucket_index(hash);
        if let Some(old) = current.linked_array(&guard) {
            assert!(table.dedup_bucket_sync::<true>(current, old, index));
        }
        let writer = Writer::lock_sync(current.bucket(index)).unwrap();
        assert_eq!(
            writer.search_entry(current.data_block(index), &key, hash),
            Some((&key, &2)),
        );
        drop(writer);
        for i in 0..current.len() {
            assert!(Writer::try_lock(current.bucket(i)).unwrap().is_some());
        }
    }

    #[test]
    fn empty_sample_drop() {
        let table = HashMap::<usize, usize>::with_capacity(16384);
        let guard = Guard::new();
        let array = table.get_or_create_array(&guard);
        table.minimum_capacity_var().store(0, Relaxed);
        table.try_resize(array, usize::MAX, &guard);
        assert_eq!(table.num_slots(&guard), 0);
    }

    #[test]
    fn async_reader_slow_path_and_cancellation() {
        block_on(async {
            let map = HashMap::<usize, usize>::with_capacity(64);
            assert!(map.insert_sync(0, 7).is_ok());
            check_reader_slow::<_, _, (), MAP>(&map).await;
            let index = HashIndex::<usize, usize>::with_capacity(64);
            assert!(index.insert_sync(0, 7).is_ok());
            check_reader_slow::<_, _, (), INDEX>(&index).await;
            let cache = HashCache::<usize, usize>::with_capacity(64, 64);
            assert!(cache.put_sync(0, 7).is_ok());
            check_reader_slow::<_, _, DoublyLinkedList, CACHE>(&cache).await;
        });
    }

    async fn check_reader_slow<T, H, L: LruList, const TYPE: char>(table: &T)
    where
        T: HashTable<usize, usize, H, L, TYPE>,
        H: BuildHasher,
    {
        let guard = Guard::new();
        let array = table.get_or_create_array(&guard);
        let bucket = array.bucket(array.bucket_index(table.hash(&0_usize)));
        let writer = Writer::lock_sync(bucket).unwrap();
        let mut cancelled = Box::pin(table.reader_async(&0, |_, v| *v));
        assert!(matches!(poll!(&mut cancelled), Poll::Pending));
        drop(cancelled);
        let mut waiting = Box::pin(table.reader_async(&0, |_, v| *v));
        assert!(matches!(poll!(&mut waiting), Poll::Pending));
        drop(writer);
        assert_eq!(waiting.await, Some(7));
        let writer = Writer::try_lock(bucket).unwrap().unwrap();
        drop(writer);
        assert_eq!(table.reader_async(&0, |_, v| *v).await, Some(7));
    }
}
