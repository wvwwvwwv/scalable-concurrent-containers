use std::cell::UnsafeCell;
use std::future::Future;
use std::mem::{forget, needs_drop, replace, size_of};
use std::ops::Deref;
use std::ptr::{self, NonNull};
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::sync::atomic::{AtomicPtr, AtomicU32, AtomicUsize, Ordering};

use saa::{Lock, TryLockError};
use sdd::{AtomicRaw, Epoch, Owned, RawPtr, Tag};

use crate::data_block::DataBlock;
use crate::utils::{
    AsyncGuard, deref_unchecked, fake_ref, get_owned, into_non_null, likely, map_future,
};
use crate::{Equivalent, Guard};

/// [`Bucket`] is a lock-protected fixed-size entry array.
///
/// In case the fixed-size entry array overflows, additional entries can be stored in a linked list
/// of [`LinkedBucket`].
#[repr(align(64))]
pub struct Bucket<K, V, L: LruList, const TYPE: char> {
    /// Number of entries in the [`Bucket`].
    ///
    /// The highest bit is used to denote that there is a removed entry when `TYPE` is [`INDEX`].
    len: AtomicUsize,
    /// Reader-writer lock.
    rw_lock: Lock,
    /// [`Bucket`] metadata.
    metadata: Metadata<K, V, BUCKET_LEN>,
    /// The LRU list of the [`Bucket`].
    lru_list: L,
}

/// The type of [`Bucket`] that requires lock-protected access.
pub const MAP: char = 'S';

/// The type of [`Bucket`] that allows lock-free read access.
pub const INDEX: char = 'O';

/// The type of [`Bucket`] that acts as an LRU cache.
pub const CACHE: char = 'C';

/// The size of the fixed-size entry array in a [`Bucket`].
pub const BUCKET_LEN: usize = u32::BITS as usize;

/// [`Writer`] holds an exclusive lock on a [`Bucket`].
pub struct Writer<K, V, L: LruList, const TYPE: char> {
    bucket_ptr: NonNull<Bucket<K, V, L, TYPE>>,
}

/// [`Reader`] holds a shared lock on a [`Bucket`].
pub struct Reader<K, V, L: LruList, const TYPE: char> {
    bucket_ptr: NonNull<Bucket<K, V, L, TYPE>>,
}

/// [`EntryPtr`] points to an entry slot in a [`Bucket`].
pub struct EntryPtr<K, V, const TYPE: char> {
    /// Pointer to a [`LinkedBucket`].
    link_ptr: *const LinkedBucket<K, V>,
    /// Position in the data block.
    pos: u8,
}

/// Doubly-linked list interfaces to efficiently manage least-recently-used entries.
pub trait LruList: Default {
    /// Evicts an entry.
    #[inline]
    fn evict(&self, _tail: u32) -> Option<(u8, u32)> {
        None
    }

    /// Removes an entry.
    #[inline]
    fn remove(&self, _tail: u32, _entry: u8) -> Option<u32> {
        None
    }

    /// Promotes the entry.
    #[inline]
    fn promote(&self, _tail: u32, _entry: u8) -> Option<u32> {
        None
    }

    /// Resets the linked list.
    #[inline]
    fn reset(&self) {}
}

/// [`DoublyLinkedList`] is an array of `(u8, u8)` implementing [`LruList`].
#[derive(Default)]
pub struct DoublyLinkedList([UnsafeCell<(u8, u8)>; BUCKET_LEN]);

/// Original destination state for one bucket migration.
///
/// Migration only modifies primary slots, the original overflow head, and newly prepended overflow
/// buckets. Used for rolling back a bucket migration.
pub(crate) struct RelocationState<K, V> {
    head: *const LinkedBucket<K, V>,
    occupied: u32,
    head_occupied: u32,
}

/// Number of partial hash bytes in one atomic word.
const WORD_LEN: usize = size_of::<usize>();

/// The size of the linked data block.
const LINKED_BUCKET_LEN: usize = BUCKET_LEN / 4;

/// Represents an invalid state of [`EntryPtr`].
const INVALID: u8 = 32;

/// Denotes that a [`Bucket`] contains a removed entry that still occupies a slot.
const UNREACHABLE: usize = 1 << (usize::BITS - 1);

/// [`Metadata`] is a collection of metadata fields of [`Bucket`] and [`LinkedBucket`].
struct Metadata<K, V, const LEN: usize> {
    /// Occupied slot bitmap.
    occupied_bitmap: AtomicU32,
    /// Removed slot bitmap, or the 1-based index of the most recently used entry where `0`
    /// represents `nil` if `TYPE = CACHE`.
    removed_bitmap: AtomicU32,
    /// Partial hash array for fast hash lookup.
    partial_hash_array: PartialHashArray<LEN>,
    /// Linked list of entries.
    ///
    /// Tag bits record its latest removal epoch modulo four.
    link: AtomicRaw<LinkedBucket<K, V>>,
}

/// [`LinkedBucket`] is a smaller [`Bucket`] that is attached to a [`Bucket`] as a linked list.
struct LinkedBucket<K, V> {
    /// [`LinkedBucket`] metadata.
    metadata: Metadata<K, V, LINKED_BUCKET_LEN>,
    /// Previous [`LinkedBucket`].
    prev_link: AtomicPtr<LinkedBucket<K, V>>,
    /// Own data block.
    data_block: DataBlock<K, V, LINKED_BUCKET_LEN>,
}

/// Partial hash storage for atomic access in [`INDEX`] buckets.
///
/// The zero-length atomic array supplies native word alignment without extra storage. Other bucket
/// types access the bytes directly while holding the bucket lock.
#[repr(C)]
struct PartialHashArray<const LEN: usize>([AtomicUsize; 0], UnsafeCell<[u8; LEN]>);

impl<K, V, L: LruList, const TYPE: char> Bucket<K, V, L, TYPE> {
    /// Creates a new [`Bucket`].
    #[cfg(any(test, feature = "loom"))]
    pub fn new() -> Self {
        Self {
            len: AtomicUsize::new(0),
            rw_lock: Lock::default(),
            metadata: Metadata {
                occupied_bitmap: AtomicU32::default(),
                removed_bitmap: AtomicU32::default(),
                partial_hash_array: PartialHashArray([], UnsafeCell::new(Default::default())),
                link: AtomicRaw::null(),
            },
            lru_list: L::default(),
        }
    }

    /// Returns the number of occupied and reachable slots in the [`Bucket`].
    #[inline]
    pub(crate) fn len(&self) -> usize {
        let len = self.len.load(Relaxed);
        if TYPE == INDEX {
            len & !UNREACHABLE
        } else {
            len
        }
    }

    /// Returns `true` if the [`Bucket`] contains a removed entry still occupying a slot.
    #[inline]
    fn has_unreachable(&self) -> bool {
        self.len.load(Relaxed) & UNREACHABLE != 0
    }

    /// Reserves memory for insertion and then constructs the key-value pair in place.
    #[inline]
    pub(crate) fn insert(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        hash: u64,
        entry: (K, V),
    ) -> EntryPtr<K, V, TYPE> {
        let partial_hash = partial_hash(hash);
        let mut occupied_bitmap = self.metadata.occupied_bitmap.load(Relaxed);
        if TYPE == INDEX && self.has_unreachable() {
            occupied_bitmap = self.clear_unreachable_entries(data_block_ref(data_block));
        }
        let free_pos = free_slot(occupied_bitmap);
        if free_pos as usize == BUCKET_LEN {
            return self.insert_overflow(partial_hash, entry);
        }

        self.insert_entry(
            &self.metadata,
            data_block_ref(data_block),
            free_pos,
            partial_hash,
            occupied_bitmap,
            entry,
        );
        EntryPtr {
            link_ptr: ptr::null(),
            pos: free_pos,
        }
    }

    /// Updates an entry by inserting the supplied key-value pair and marking the existing one
    /// removed.
    #[inline]
    pub(crate) fn update(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        entry_ptr: &mut EntryPtr<K, V, TYPE>,
        entry: (K, V),
        array_len: usize,
        guard: &Guard,
    ) {
        debug_assert_eq!(TYPE, INDEX);

        let partial_hash = partial_hash(u64::from(entry_ptr.partial_hash(self)));
        let mut link_ptr = entry_ptr.link_ptr;
        let replacement = 'insert: {
            if link_ptr.is_null() {
                let mut occupied_bitmap = self.metadata.occupied_bitmap.load(Relaxed);
                if self.has_unreachable() {
                    occupied_bitmap = self.clear_unreachable_entries(data_block_ref(data_block));
                }
                let free_pos = free_slot(occupied_bitmap);
                if free_pos as usize != BUCKET_LEN {
                    self.insert_entry(
                        &self.metadata,
                        data_block_ref(data_block),
                        free_pos,
                        partial_hash,
                        occupied_bitmap,
                        entry,
                    );
                    break 'insert EntryPtr {
                        link_ptr: ptr::null(),
                        pos: free_pos,
                    };
                }
                link_ptr = self.metadata.load_link();
            } else if self.has_unreachable() {
                self.clear_unreachable_entries(data_block_ref(data_block));
            }

            // Only search the current bucket and buckets later in the chain.
            let mut prev_link_ptr = ptr::null();
            while let Some(link) = link_ref(link_ptr) {
                let occupied_bitmap = link.metadata.occupied_bitmap.load(Relaxed);
                let free_pos = free_slot(occupied_bitmap);
                if free_pos as usize != LINKED_BUCKET_LEN {
                    debug_assert!((free_pos as usize) < LINKED_BUCKET_LEN);
                    self.insert_entry(
                        &link.metadata,
                        &link.data_block,
                        free_pos,
                        partial_hash,
                        occupied_bitmap,
                        entry,
                    );
                    break 'insert EntryPtr {
                        link_ptr,
                        pos: free_pos,
                    };
                }
                prev_link_ptr = link_ptr;
                link_ptr = link.metadata.load_link();
            }

            // Append a new `LinkedBucket`.
            let link = LinkedBucket::new();
            self.insert_entry(&link.metadata, &link.data_block, 0, partial_hash, 1, entry);
            link.prev_link.store(prev_link_ptr.cast_mut(), Relaxed);
            link_ptr = link.as_ptr();
            if let Some(prev) = link_ref(prev_link_ptr) {
                prev.metadata.store_link::<TYPE>(link.into_raw(), Release);
            } else {
                self.metadata.store_link::<TYPE>(link.into_raw(), Release);
            }
            EntryPtr { link_ptr, pos: 0 }
        };
        self.mark_removed(entry_ptr, array_len, guard);
        *entry_ptr = replacement;
    }

    /// Removes the entry pointed to by the supplied [`EntryPtr`].
    #[inline]
    pub(crate) fn remove(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        entry_ptr: &mut EntryPtr<K, V, TYPE>,
    ) -> (K, V) {
        debug_assert_ne!(TYPE, INDEX);
        debug_assert_ne!(entry_ptr.pos, INVALID);
        debug_assert_ne!(entry_ptr.pos as usize, BUCKET_LEN);

        self.len.store(self.len.load(Relaxed) - 1, Relaxed);

        if let Some(link) = link_ref(entry_ptr.link_ptr) {
            let mut occupied_bitmap = link.metadata.occupied_bitmap.load(Relaxed);
            debug_assert_ne!(occupied_bitmap & (1_u32 << entry_ptr.pos), 0);

            occupied_bitmap &= !(1_u32 << entry_ptr.pos);
            link.metadata
                .occupied_bitmap
                .store(occupied_bitmap, Relaxed);
            let removed = link.data_block.read(entry_ptr.pos as usize);
            if occupied_bitmap == 0 && (TYPE != INDEX || !needs_drop::<(K, V)>()) {
                entry_ptr.unlink(&self.metadata);
            }
            removed
        } else {
            let occupied_bitmap = self.metadata.occupied_bitmap.load(Relaxed);
            debug_assert_ne!(occupied_bitmap & (1_u32 << entry_ptr.pos), 0);

            if TYPE == CACHE {
                self.remove_from_lru_list(entry_ptr);
            }

            self.metadata
                .occupied_bitmap
                .store(occupied_bitmap & !(1_u32 << entry_ptr.pos), Relaxed);
            data_block_ref(data_block).read(entry_ptr.pos as usize)
        }
    }

    /// Marks the entry removed without dropping the entry.
    #[inline]
    pub(crate) fn mark_removed(
        &self,
        entry_ptr: &mut EntryPtr<K, V, TYPE>,
        array_len: usize,
        guard: &Guard,
    ) {
        debug_assert_eq!(TYPE, INDEX);
        debug_assert_ne!(entry_ptr.pos, INVALID);
        debug_assert_ne!(entry_ptr.pos as usize, BUCKET_LEN);

        self.len
            .store((self.len.load(Relaxed) - 1) | UNREACHABLE, Relaxed);

        // Record the removal epoch on the block containing the retired entry.
        let epoch_tag = Tag::try_from(u8::from(guard.epoch()) & 3).unwrap();
        let partial_hash = if let Some(link) = link_ref(entry_ptr.link_ptr) {
            let next = link.metadata.link.load(Relaxed, guard).with_tag(epoch_tag);
            link.metadata.link.store(next, Release);
            link.metadata.mark_removed::<TYPE>(entry_ptr.pos)
        } else {
            let next = self.metadata.link.load(Relaxed, guard).with_tag(epoch_tag);
            self.metadata.link.store(next, Release);
            self.metadata.mark_removed::<TYPE>(entry_ptr.pos)
        };

        // `array_len` counts buckets, not slots: 2..=4 -> 1, 8..=16 -> 3, 32..=256 -> 7, and >=512
        // -> 15.
        let sampling_mask = array_len
            .trailing_zeros()
            .next_power_of_two()
            .clamp(2, u32::try_from(BUCKET_LEN / 2).unwrap_or(16))
            - 1;
        if u32::from(partial_hash) & sampling_mask == 0 {
            guard.set_has_garbage();
        }
    }

    /// Evicts the least recently used entry if the [`Bucket`] is full.
    #[inline]
    pub(crate) fn evict_lru_head(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
    ) -> Option<(K, V)> {
        debug_assert_eq!(TYPE, CACHE);

        let occupied_bitmap = self.metadata.occupied_bitmap.load(Relaxed);
        if occupied_bitmap == u32::MAX {
            self.len.store(self.len.load(Relaxed) - 1, Relaxed);

            let tail = self.metadata.removed_bitmap.load(Relaxed);
            let evicted = if let Some((evicted, new_tail)) = self.lru_list.evict(tail) {
                self.metadata.removed_bitmap.store(new_tail, Relaxed);
                u32::from(evicted)
            } else {
                // Evict the first occupied entry.
                0
            };
            debug_assert_ne!(occupied_bitmap & (1_u32 << evicted), 0);

            self.metadata
                .occupied_bitmap
                .store(occupied_bitmap & !(1_u32 << evicted), Relaxed);
            return Some(data_block_ref(data_block).read(evicted as usize));
        }

        None
    }

    /// Sets the entry as having been just accessed.
    #[inline]
    pub(crate) fn update_lru_tail(&self, entry_ptr: &EntryPtr<K, V, TYPE>) {
        debug_assert_eq!(TYPE, CACHE);
        debug_assert_ne!(entry_ptr.pos, INVALID);
        debug_assert_ne!(entry_ptr.pos as usize, BUCKET_LEN);

        if entry_ptr.link_ptr.is_null() {
            let entry = entry_ptr.pos;
            let tail = self.metadata.removed_bitmap.load(Relaxed);
            if let Some(new_tail) = self.lru_list.promote(tail, entry) {
                self.metadata.removed_bitmap.store(new_tail, Relaxed);
            }
        }
    }

    /// Inserts a source-owned copy while both buckets are exclusively locked.
    #[inline]
    pub(crate) fn insert_from(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        hash: u64,
        from_data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        from_entry_ptr: &EntryPtr<K, V, TYPE>,
    ) {
        debug_assert!(self.rw_lock.is_locked(Relaxed));

        let partial_hash = partial_hash(hash);
        let mut reserved = self.metadata.occupied_bitmap.load(Relaxed);
        if TYPE == INDEX {
            reserved |= self.metadata.removed_bitmap.load(Relaxed);
        }
        let free_pos = free_slot(reserved);
        if (free_pos as usize) < BUCKET_LEN {
            self.insert_copied_entry(
                &self.metadata,
                data_block_ref(data_block),
                free_pos,
                partial_hash,
                from_data_block,
                from_entry_ptr,
            );
            return;
        }

        // Only use the current head; older nodes may belong to previous migrations during
        // shrinking.
        let link_ptr = self.metadata.load_link();
        if let Some(link) = link_ref(link_ptr) {
            let mut reserved = link.metadata.occupied_bitmap.load(Relaxed);
            if TYPE == INDEX {
                reserved |= link.metadata.removed_bitmap.load(Relaxed);
            }
            let free_pos = free_slot(reserved);
            if (free_pos as usize) < LINKED_BUCKET_LEN {
                self.insert_copied_entry(
                    &link.metadata,
                    &link.data_block,
                    free_pos,
                    partial_hash,
                    from_data_block,
                    from_entry_ptr,
                );
                return;
            }
        }

        // Allocate before copying.
        let link = LinkedBucket::new();
        self.insert_copied_entry(
            &link.metadata,
            &link.data_block,
            0,
            partial_hash,
            from_data_block,
            from_entry_ptr,
        );
        let head_ptr = self.metadata.link.load(Relaxed, fake_ref(self));
        link.metadata.store_link::<TYPE>(head_ptr, Relaxed);
        if let Some(head) = deref_unchecked(head_ptr.without_tag()) {
            head.prev_link.store(link.as_ptr().cast_mut(), Relaxed);
        }
        self.metadata.store_link::<TYPE>(link.into_raw(), Release);
    }

    /// Captures the pre-existing occupied slots and overflow boundary.
    #[inline]
    pub(crate) fn begin_relocation(&self) -> RelocationState<K, V> {
        debug_assert!(self.rw_lock.is_locked(Relaxed));

        let head = self.metadata.load_link();
        RelocationState {
            head,
            occupied: self.metadata.occupied_bitmap.load(Relaxed),
            head_occupied: link_ref(head)
                .map_or(0, |link| link.metadata.occupied_bitmap.load(Relaxed)),
        }
    }

    /// Discards relocated entries.
    #[cold]
    pub(crate) fn discard_relocated(&self, state: &RelocationState<K, V>) {
        debug_assert_ne!(TYPE, INDEX);
        debug_assert!(self.rw_lock.is_locked(Relaxed));

        let added = self.metadata.occupied_bitmap.load(Relaxed) & !state.occupied;
        let mut discarded = added.count_ones() as usize;
        if TYPE == CACHE {
            self.lru_list.reset();
            self.metadata.removed_bitmap.store(0, Relaxed);
        }
        self.metadata.occupied_bitmap.store(state.occupied, Relaxed);

        // No pre-existing nodes are unlinked.
        let mut head = self.metadata.load_link();
        while head != state.head {
            let link = link_ref(head).unwrap();
            discarded += link.metadata.occupied_bitmap.load(Relaxed).count_ones() as usize;
            link.metadata.occupied_bitmap.store(0, Relaxed);
            let mut entry = EntryPtr::<K, V, TYPE> {
                link_ptr: head,
                pos: INVALID,
            };
            entry.unlink(&self.metadata);
            head = self.metadata.load_link();
        }
        if let Some(link) = link_ref(state.head) {
            let occupied = link.metadata.occupied_bitmap.load(Relaxed);
            discarded += (occupied & !state.head_occupied).count_ones() as usize;
            link.metadata
                .occupied_bitmap
                .store(state.head_occupied, Relaxed);
        }
        self.len.store(self.len() - discarded, Relaxed);
    }

    /// Publishes staged entries, without allocation, reclamation, or user code.
    #[inline]
    pub(crate) fn publish_staged(&self) {
        debug_assert_eq!(TYPE, INDEX);

        let mut additional = self.metadata.publish_staged();
        let mut link_ptr = self.metadata.load_link();
        while let Some(link) = link_ref(link_ptr) {
            additional += link.metadata.publish_staged();
            link_ptr = link.metadata.load_link();
        }
        self.len.store(self.len.load(Relaxed) + additional, Relaxed);
    }

    /// Discards unpublished copies without dropping them.
    #[cold]
    pub(crate) fn discard_staged(&self) {
        debug_assert_eq!(TYPE, INDEX);

        self.metadata.discard_staged();
        let mut link_ptr = self.metadata.load_link();
        while let Some(link) = link_ref(link_ptr) {
            link.metadata.discard_staged();
            let next_link_ptr = link.metadata.load_link();
            if link.metadata.occupied_bitmap.load(Relaxed) == 0 {
                EntryPtr::<K, V, TYPE> {
                    link_ptr,
                    pos: INVALID,
                }
                .unlink(&self.metadata);
            }
            link_ptr = next_link_ptr;
        }
    }

    /// Drops entries in the [`DataBlock`] when the bucket array is being dropped.
    ///
    /// The [`Bucket`] and the [`DataBlock`] should never be used afterward.
    pub(super) fn drop_entries(&self, data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>) {
        if !self.metadata.link.is_null(Relaxed) {
            let mut link_ptr = self.metadata.link.load(Acquire, fake_ref(self));
            while let Some(current) = deref_unchecked(link_ptr.without_tag()) {
                let next_link_ptr = current.metadata.link.load(Acquire, fake_ref(self));
                if let Some(link) = get_owned(link_ptr) {
                    unsafe {
                        link.drop_in_place();
                    }
                }
                link_ptr = next_link_ptr;
            }
        }
        if needs_drop::<(K, V)>() {
            let mut occupied_bitmap = self.metadata.occupied_bitmap.load(Relaxed);
            while occupied_bitmap != 0 {
                let pos = first_slot(occupied_bitmap);
                data_block_ref(data_block).drop_in_place(pos as usize);
                occupied_bitmap &= occupied_bitmap - 1;
            }
        }
    }

    /// Inserts the copied entry into a prepared slot.
    #[inline]
    fn insert_copied_entry<const LEN: usize>(
        &self,
        metadata: &Metadata<K, V, LEN>,
        data_block: &DataBlock<K, V, LEN>,
        pos: u8,
        partial_hash: u8,
        from_data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        from_entry_ptr: &EntryPtr<K, V, TYPE>,
    ) {
        let occupied = metadata.occupied_bitmap.load(Relaxed);
        metadata.update_partial_hash::<TYPE>(pos, partial_hash);

        debug_assert!((pos as usize) < LEN);
        debug_assert_eq!(occupied & (1_u32 << pos), 0);

        if TYPE == INDEX {
            // `occupied = unset && removed = set` means the entry is staged.
            let removed = metadata.removed_bitmap.load(Relaxed);
            debug_assert_eq!(removed & (1_u32 << pos), 0);

            metadata
                .removed_bitmap
                .store(removed | (1_u32 << pos), Relaxed);
        }

        // Copy through references without moving values for `Miri`.
        data_block.write_snapshot(
            pos as usize,
            from_entry_ptr.key(from_data_block),
            from_entry_ptr.val(from_data_block),
        );
        if TYPE != INDEX {
            metadata
                .occupied_bitmap
                .store(occupied | (1_u32 << pos), Relaxed);
            self.len.store(self.len.load(Relaxed) + 1, Relaxed);
            if TYPE == CACHE && LEN == BUCKET_LEN {
                self.update_lru_tail(&EntryPtr {
                    link_ptr: ptr::null(),
                    pos,
                });
            }
        }
    }

    /// Inserts an entry into an overflow bucket.
    fn insert_overflow(&self, partial_hash: u8, entry: (K, V)) -> EntryPtr<K, V, TYPE> {
        let mut link_ptr = self.metadata.load_link();
        while let Some(link) = link_ref(link_ptr) {
            let occupied_bitmap = link.metadata.occupied_bitmap.load(Relaxed);
            let free_pos = free_slot(occupied_bitmap);
            if free_pos as usize != LINKED_BUCKET_LEN {
                debug_assert!((free_pos as usize) < LINKED_BUCKET_LEN);
                self.insert_entry(
                    &link.metadata,
                    &link.data_block,
                    free_pos,
                    partial_hash,
                    occupied_bitmap,
                    entry,
                );
                return EntryPtr {
                    link_ptr,
                    pos: free_pos,
                };
            }
            link_ptr = link.metadata.load_link();
        }

        // Insert a new `LinkedBucket` at the linked list head.
        let link = LinkedBucket::new();
        let head_ptr = self.metadata.link.load(Relaxed, fake_ref(self));
        link.metadata.store_link::<TYPE>(head_ptr, Relaxed);
        self.insert_entry(&link.metadata, &link.data_block, 0, partial_hash, 1, entry);
        if let Some(head) = deref_unchecked(head_ptr.without_tag()) {
            head.prev_link.store(link.as_ptr().cast_mut(), Relaxed);
        }
        link_ptr = link.as_ptr();
        self.metadata.store_link::<TYPE>(link.into_raw(), Release);

        EntryPtr { link_ptr, pos: 0 }
    }

    /// Inserts a key-value pair in the slot.
    #[inline]
    fn insert_entry<const LEN: usize>(
        &self,
        metadata: &Metadata<K, V, LEN>,
        data_block: &DataBlock<K, V, LEN>,
        pos: u8,
        partial_hash: u8,
        occupied_bitmap: u32,
        entry: (K, V),
    ) {
        debug_assert!((pos as usize) < LEN);
        debug_assert_eq!(metadata.occupied_bitmap.load(Relaxed) & (1_u32 << pos), 0);

        data_block.write(pos as usize, entry.0, entry.1);
        metadata.update_partial_hash::<TYPE>(pos, partial_hash);
        metadata.occupied_bitmap.store(
            occupied_bitmap | (1_u32 << pos),
            if TYPE == INDEX { Release } else { Relaxed },
        );
        self.len.store(self.len.load(Relaxed) + 1, Relaxed);
    }

    /// Clears unreachable entries.
    fn clear_unreachable_entries(&self, data_block: &DataBlock<K, V, BUCKET_LEN>) -> u32 {
        debug_assert_eq!(TYPE, INDEX);

        let guard = Guard::new();
        let epoch = guard.epoch();
        let mut pending = false;
        let mut link_ptr = self.metadata.load_link();
        while let Some(link) = link_ref(link_ptr) {
            let next = link.metadata.load_link();
            let (occupied, has_unreachable) =
                Self::clear_unreachable_block(&link.metadata, &link.data_block, epoch);
            pending |= has_unreachable;
            if occupied == 0 {
                EntryPtr::<K, V, TYPE> {
                    link_ptr,
                    pos: INVALID,
                }
                .unlink(&self.metadata);
            }
            link_ptr = next;
        }

        let (occupied, has_unreachable) =
            Self::clear_unreachable_block(&self.metadata, data_block, epoch);
        if pending || has_unreachable {
            // Try to advance the epoch.
            guard.set_has_garbage();
        } else {
            // Clear the `UNREACHABLE` flag.
            self.len.store(self.len(), Relaxed);
        }
        occupied
    }

    /// Clears one block according to its own latest removal epoch.
    fn clear_unreachable_block<const LEN: usize>(
        metadata: &Metadata<K, V, LEN>,
        data_block: &DataBlock<K, V, LEN>,
        epoch: Epoch,
    ) -> (u32, bool) {
        debug_assert_eq!(TYPE, INDEX);

        let occupied = metadata.occupied_bitmap.load(Relaxed);
        let mut removed = metadata.removed_bitmap.load(Relaxed);
        if removed == 0 {
            return (occupied, false);
        }

        // The latest removal in this block must be at least three epoch advances old.
        let removed_epoch = u8::from(metadata.link.tag(Relaxed));
        if u8::from(epoch) & 3 != removed_epoch.wrapping_sub(1) & 3 {
            return (occupied, true);
        }

        // Store order: `occupied_bitmap` -> `release` -> `removed_bitmap`.
        let occupied = occupied & !removed;
        metadata.occupied_bitmap.store(occupied, Release);
        metadata.removed_bitmap.store(0, Release);

        if needs_drop::<(K, V)>() {
            while removed != 0 {
                let pos = first_slot(removed);
                data_block.drop_in_place(pos as usize);
                removed &= removed - 1;
            }
        }

        (occupied, false)
    }

    /// Removes the entry from the LRU linked list.
    #[inline]
    fn remove_from_lru_list(&self, entry_ptr: &EntryPtr<K, V, TYPE>) {
        debug_assert_eq!(TYPE, CACHE);
        debug_assert_ne!(entry_ptr.pos, INVALID);
        debug_assert_ne!(entry_ptr.pos as usize, BUCKET_LEN);

        if entry_ptr.link_ptr.is_null() {
            let entry = entry_ptr.pos;
            let tail = self.metadata.removed_bitmap.load(Relaxed);
            if let Some(new_tail) = self.lru_list.remove(tail, entry) {
                self.metadata.removed_bitmap.store(new_tail, Relaxed);
            }
        }
    }
}

impl<K: Eq, V, L: LruList, const TYPE: char> Bucket<K, V, L, TYPE> {
    /// Gets an [`EntryPtr`] pointing to the slot containing the key.
    ///
    /// Returns an invalid [`EntryPtr`] if the key is not present.
    #[inline]
    pub(crate) fn get_entry_ptr<Q>(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        key: &Q,
        hash: u64,
    ) -> EntryPtr<K, V, TYPE>
    where
        Q: Equivalent<K> + ?Sized,
    {
        if self.len() != 0 {
            let partial_hash = partial_hash(hash);
            if let Some((_, pos)) = Self::search_data_block::<Q, BUCKET_LEN, true>(
                &self.metadata,
                data_block_ref(data_block),
                key,
                partial_hash,
            ) {
                return EntryPtr {
                    link_ptr: ptr::null(),
                    pos,
                };
            }

            let mut current_link_ptr = self.metadata.load_link();
            while let Some(link) = link_ref(current_link_ptr) {
                if let Some((_, pos)) = Self::search_data_block::<Q, LINKED_BUCKET_LEN, true>(
                    &link.metadata,
                    &link.data_block,
                    key,
                    partial_hash,
                ) {
                    return EntryPtr {
                        link_ptr: current_link_ptr,
                        pos,
                    };
                }
                current_link_ptr = link.metadata.load_link();
            }
        }
        EntryPtr::null()
    }

    /// Searches for an entry containing the key.
    ///
    /// Returns `None` if the key is not present.
    #[inline]
    pub(super) fn search_entry<'g, Q>(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        key: &Q,
        hash: u64,
    ) -> Option<(&'g K, &'g V)>
    where
        Q: Equivalent<K> + ?Sized,
    {
        if self.len() != 0 {
            // `peek_entry` cannot rely on `self.len()` since the length field is not properly
            // synchronized.
            return self.find_entry::<Q, true>(data_block, key, hash);
        }
        None
    }

    /// Peeks an entry containing the key.
    ///
    /// Returns `None` if the key is not present.
    #[inline]
    pub(super) fn peek_entry<'g, Q>(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        key: &Q,
        hash: u64,
    ) -> Option<(&'g K, &'g V)>
    where
        Q: Equivalent<K> + ?Sized,
    {
        self.find_entry::<Q, false>(data_block, key, hash)
    }

    /// Searches for an entry containing the key.
    #[inline]
    fn find_entry<'g, Q, const LOCKED: bool>(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
        key: &Q,
        hash: u64,
    ) -> Option<(&'g K, &'g V)>
    where
        Q: Equivalent<K> + ?Sized,
    {
        let partial_hash = partial_hash(hash);
        if let Some((k, pos)) = Self::search_data_block::<Q, BUCKET_LEN, LOCKED>(
            &self.metadata,
            data_block_ref(data_block),
            key,
            partial_hash,
        ) {
            let v = unsafe { &*data_block_ref(data_block).val_ptr(pos as usize) };
            return Some((k, v));
        }

        let mut link_ptr = self.metadata.load_link();
        while let Some(link) = link_ref(link_ptr) {
            if let Some((k, pos)) = Self::search_data_block::<Q, LINKED_BUCKET_LEN, LOCKED>(
                &link.metadata,
                &link.data_block,
                key,
                partial_hash,
            ) {
                let v = unsafe { &*link.data_block.val_ptr(pos as usize) };
                return Some((k, v));
            }
            link_ptr = link.metadata.load_link();
        }
        None
    }

    /// Searches the supplied data block for the entry containing the key.
    #[allow(clippy::inline_always)] // It is a performance-critical function.
    #[inline(always)]
    fn search_data_block<'g, Q, const LEN: usize, const LOCKED: bool>(
        metadata: &Metadata<K, V, LEN>,
        data_block: &'g DataBlock<K, V, LEN>,
        key: &Q,
        partial_hash: u8,
    ) -> Option<(&'g K, u8)>
    where
        Q: Equivalent<K> + ?Sized,
    {
        let mut bitmap = metadata.bitmap::<TYPE>();

        if TYPE == INDEX && !LOCKED {
            // Lock-free readers must use atomic loads.
            let partial_hash_array = metadata.partial_hash_snapshot();
            bitmap &= match_partial_hash::<LEN>(&partial_hash_array, partial_hash);
        } else {
            let partial_hash_array = unsafe { &*metadata.partial_hash_array.get() };
            bitmap &= match_partial_hash::<LEN>(partial_hash_array, partial_hash);
        }

        let mut pos = first_slot(bitmap);
        while u32::from(pos) != u32::BITS {
            let k = unsafe { &*data_block.key_ptr(pos as usize) };
            if key.equivalent(k) {
                return Some((k, pos));
            }
            bitmap &= bitmap - 1;
            pos = first_slot(bitmap);
        }

        None
    }
}

impl<K, V, L: LruList, const TYPE: char> Writer<K, V, L, TYPE> {
    /// Creates a new [`Writer`] from a [`Bucket`].
    #[inline]
    pub(crate) const fn from_bucket(bucket: &Bucket<K, V, L, TYPE>) -> Writer<K, V, L, TYPE> {
        Writer {
            bucket_ptr: into_non_null(bucket),
        }
    }

    /// Locks the [`Bucket`] asynchronously.
    #[inline]
    pub(crate) fn lock_async<'g>(
        bucket: &'g Bucket<K, V, L, TYPE>,
        async_guard: &'g AsyncGuard,
    ) -> impl Future<Output = Option<Writer<K, V, L, TYPE>>> {
        map_future(
            bucket.rw_lock.lock_async_with(|| async_guard.reset()),
            move |acquired| {
                if likely(acquired) {
                    // The bucket and its array survive while the Writer holds the lock.
                    Some(Self::from_bucket(bucket))
                } else {
                    None
                }
            },
        )
    }

    /// Locks the [`Bucket`] synchronously.
    #[inline]
    pub(crate) fn lock_sync(bucket: &Bucket<K, V, L, TYPE>) -> Option<Writer<K, V, L, TYPE>> {
        if let Ok(result) = Self::try_lock(bucket) {
            return result;
        }
        Self::lock_sync_wait(bucket)
    }

    /// Tries to lock the [`Bucket`].
    #[inline]
    pub(crate) fn try_lock(
        bucket: &Bucket<K, V, L, TYPE>,
    ) -> Result<Option<Writer<K, V, L, TYPE>>, ()> {
        let result = bucket.rw_lock.try_lock();
        if likely(result.is_ok()) {
            Ok(Some(Self::from_bucket(bucket)))
        } else if result == Err(TryLockError::Poisoned) {
            Ok(None)
        } else {
            Err(())
        }
    }

    /// Marks the [`Bucket`] killed, giving up ownership of entries relocated to target buckets.
    ///
    /// All live entries must already have been transferred, or the bucket must be empty.
    /// Preexisting INDEX tombstones retain their ownership for eventual destruction.
    #[inline]
    pub(super) fn kill(self) {
        debug_assert!(self.rw_lock.is_locked(Relaxed));

        self.metadata.clear_relocated::<TYPE>();
        let mut link_ptr = self.metadata.load_link();
        while let Some(link) = link_ref(link_ptr) {
            link.metadata.clear_relocated::<TYPE>();
            link_ptr = link.metadata.load_link();
        }
        self.len.store(0, Relaxed);

        let poisoned = self.rw_lock.poison_lock();
        debug_assert!(poisoned);

        if (TYPE != INDEX || !needs_drop::<(K, V)>()) && !self.metadata.link.is_null(Relaxed) {
            // In case `TYPE == INDEX`, `(K, V)` that need `drop` should be dropped in
            // `drop_entries` to make sure that they are dropped before the container is dropped;
            // they should never be passed to the garbage collector.
            let mut link_ptr = self.metadata.link.load(Acquire, fake_ref(&self));
            self.metadata.store_link::<TYPE>(RawPtr::null(), Release);
            while let Some(link) = deref_unchecked(link_ptr.without_tag()) {
                let next_link_ptr = link.metadata.link.load(Acquire, fake_ref(&self));
                if let Some(link) = get_owned(link_ptr) {
                    if TYPE != INDEX {
                        unsafe { link.drop_in_place() }
                    }
                }
                link_ptr = next_link_ptr;
            }
        }

        forget(self);
    }

    /// Locks the [`Bucket`] synchronously, possibly after blocking the thread.
    #[cold]
    fn lock_sync_wait(bucket: &Bucket<K, V, L, TYPE>) -> Option<Writer<K, V, L, TYPE>> {
        if likely(bucket.rw_lock.lock_sync()) {
            Some(Self::from_bucket(bucket))
        } else {
            None
        }
    }
}

impl<K, V, L: LruList, const TYPE: char> Deref for Writer<K, V, L, TYPE> {
    type Target = Bucket<K, V, L, TYPE>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        unsafe { self.bucket_ptr.as_ref() }
    }
}

impl<K, V, L: LruList, const TYPE: char> Drop for Writer<K, V, L, TYPE> {
    #[inline]
    fn drop(&mut self) {
        self.rw_lock.release_lock();
    }
}

unsafe impl<K: Send, V: Send, L: LruList, const TYPE: char> Send for Writer<K, V, L, TYPE> {}
unsafe impl<K: Send + Sync, V: Send + Sync, L: LruList, const TYPE: char> Sync
    for Writer<K, V, L, TYPE>
{
}

impl<'g, K, V, L: LruList, const TYPE: char> Reader<K, V, L, TYPE> {
    /// Tries to acquire a shared lock without suspending the task.
    #[inline]
    pub(crate) fn try_lock(
        bucket: &Bucket<K, V, L, TYPE>,
    ) -> Result<Option<Reader<K, V, L, TYPE>>, ()> {
        match bucket.rw_lock.try_share() {
            Ok(()) => Ok(Some(Reader {
                bucket_ptr: into_non_null(bucket),
            })),
            Err(TryLockError::Poisoned) => Ok(None),
            Err(TryLockError::WouldBlock) => Err(()),
        }
    }

    /// Locks the [`Bucket`] asynchronously.
    #[inline]
    pub(crate) fn lock_async(
        bucket: &'g Bucket<K, V, L, TYPE>,
        async_guard: &AsyncGuard,
    ) -> impl Future<Output = Option<Reader<K, V, L, TYPE>>> {
        map_future(
            bucket.rw_lock.share_async_with(|| async_guard.reset()),
            move |acquired| {
                if likely(acquired) {
                    // The bucket and its array survive while the Reader holds the lock.
                    Some(Reader {
                        bucket_ptr: into_non_null(bucket),
                    })
                } else {
                    None
                }
            },
        )
    }

    /// Locks the [`Bucket`] synchronously.
    ///
    /// Returns `None` if the [`Bucket`] has been killed or is empty.
    #[inline]
    pub(crate) fn lock_sync(bucket: &Bucket<K, V, L, TYPE>) -> Option<Reader<K, V, L, TYPE>> {
        if likely(bucket.rw_lock.share_sync()) {
            Some(Reader {
                bucket_ptr: into_non_null(bucket),
            })
        } else {
            None
        }
    }
}

impl<K, V, L: LruList, const TYPE: char> Deref for Reader<K, V, L, TYPE> {
    type Target = Bucket<K, V, L, TYPE>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        unsafe { self.bucket_ptr.as_ref() }
    }
}

impl<K, V, L: LruList, const TYPE: char> Drop for Reader<K, V, L, TYPE> {
    #[inline]
    fn drop(&mut self) {
        self.rw_lock.release_share();
    }
}

unsafe impl<K: Send, V: Send, L: LruList, const TYPE: char> Send for Reader<K, V, L, TYPE> {}
unsafe impl<K: Send + Sync, V: Send + Sync, L: LruList, const TYPE: char> Sync
    for Reader<K, V, L, TYPE>
{
}

impl<K, V, const TYPE: char> EntryPtr<K, V, TYPE> {
    /// Creates a new invalid [`EntryPtr`].
    #[inline]
    pub(crate) const fn null() -> Self {
        Self {
            link_ptr: ptr::null(),
            pos: INVALID,
        }
    }

    #[inline]
    pub(crate) const fn clone(&self) -> Self {
        Self {
            link_ptr: self.link_ptr,
            pos: self.pos,
        }
    }

    /// Returns `true` if the [`EntryPtr`] points to, or has pointed to, an occupied entry.
    #[inline]
    pub(crate) const fn is_valid(&self) -> bool {
        self.pos != INVALID
    }

    /// Returns the current position.
    #[inline]
    pub(crate) const fn pos(&self) -> u8 {
        self.pos
    }

    /// Gets the partial hash value of the entry.
    ///
    /// The [`EntryPtr`] must point to a valid entry.
    #[inline]
    pub(crate) fn partial_hash<L: LruList>(&self, bucket: &Bucket<K, V, L, TYPE>) -> u8 {
        if let Some(link) = link_ref(self.link_ptr) {
            link.metadata.read_partial_hash::<TYPE>(self.pos)
        } else {
            bucket.metadata.read_partial_hash::<TYPE>(self.pos)
        }
    }

    /// Returns a reference to the key.
    ///
    /// The [`EntryPtr`] must point to a valid entry.
    #[inline]
    pub(crate) const fn key<'k>(&self, data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>) -> &'k K {
        unsafe { self.key_ptr(data_block).as_ref() }
    }

    /// Returns a pointer to the key.
    ///
    /// The [`EntryPtr`] must point to a valid entry.
    #[inline]
    pub(crate) const fn key_ptr(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
    ) -> NonNull<K> {
        let key_ptr = if let Some(link) = link_ref(self.link_ptr) {
            link.data_block.key_ptr(self.pos as usize)
        } else {
            data_block_ref(data_block).key_ptr(self.pos as usize)
        };
        unsafe { NonNull::new_unchecked(key_ptr.cast_mut()) }
    }

    /// Returns a reference to the value.
    ///
    /// The [`EntryPtr`] must point to a valid entry.
    #[inline]
    pub(crate) const fn val<'v>(&self, data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>) -> &'v V {
        unsafe { self.val_ptr(data_block).as_ref() }
    }

    /// Returns a pointer to the value.
    ///
    /// The [`EntryPtr`] must point to a valid entry.
    #[inline]
    pub(crate) const fn val_ptr(
        &self,
        data_block: NonNull<DataBlock<K, V, BUCKET_LEN>>,
    ) -> NonNull<V> {
        let val_ptr = if let Some(link) = link_ref(self.link_ptr) {
            link.data_block.val_ptr(self.pos as usize)
        } else {
            data_block_ref(data_block).val_ptr(self.pos as usize)
        };
        unsafe { NonNull::new_unchecked(val_ptr.cast_mut()) }
    }

    /// Moves the [`EntryPtr`] to point to the next occupied entry.
    ///
    /// Returns `true` if it successfully found the next occupied entry.
    #[inline]
    pub(crate) fn find_next<L: LruList>(&mut self, bucket: &Bucket<K, V, L, TYPE>) -> bool {
        if self.link_ptr.is_null() && self.next_entry::<L, BUCKET_LEN>(&bucket.metadata) {
            return true;
        }
        while let Some(link) = link_ref(self.link_ptr) {
            if self.next_entry::<L, LINKED_BUCKET_LEN>(&link.metadata) {
                return true;
            }
        }
        false
    }

    /// Unlinks the [`LinkedBucket`] currently pointed to by this [`EntryPtr`] from the linked list.
    ///
    /// The associated [`Bucket`] must be locked.
    fn unlink(&mut self, link_head: &Metadata<K, V, BUCKET_LEN>) {
        let prev_link_ptr =
            link_ref(self.link_ptr).map_or(ptr::null_mut(), |link| link.prev_link.load(Acquire));
        let next_link = link_ref(self.link_ptr)
            .and_then(|link| get_owned(link.metadata.link.load(Acquire, fake_ref(self))));
        let next_link_ptr = if let Some(next) = next_link {
            // Move the pointer to the next `Link`.
            next.prev_link.store(prev_link_ptr, Relaxed);
            self.link_ptr = next.as_ptr();
            self.pos = INVALID;
            next.into_raw()
        } else {
            // Move the pointer to the previous `Link`.
            self.link_ptr = prev_link_ptr;
            self.pos = INVALID - 1;
            RawPtr::null()
        };

        let unlinked = if let Some(prev) = link_ref(prev_link_ptr) {
            let unlinked = prev.metadata.link.load(Acquire, fake_ref(self));
            prev.metadata.store_link::<TYPE>(next_link_ptr, Release);
            unlinked
        } else {
            let unlinked = link_head.link.load(Acquire, fake_ref(self));
            link_head.store_link::<TYPE>(next_link_ptr, Release);
            unlinked
        };
        drop(get_owned(unlinked));
    }

    /// Moves this [`EntryPtr`] to the next occupied entry in the [`Bucket`].
    ///
    /// Returns `false` if this currently points to the last entry.
    #[inline]
    fn next_entry<L: LruList, const LEN: usize>(&mut self, metadata: &Metadata<K, V, LEN>) -> bool {
        // Search for the next occupied entry.
        let current_pos = if likely(self.pos != INVALID) {
            self.pos + 1
        } else {
            0
        };

        if (current_pos as usize) < LEN {
            let bitmap = metadata.bitmap::<TYPE>() & (!((1_u32 << current_pos) - 1));
            let next_pos = first_slot(bitmap);
            if (next_pos as usize) < LEN {
                self.pos = next_pos;
                return true;
            }
        }

        self.link_ptr = metadata.load_link();
        self.pos = INVALID;

        false
    }
}

unsafe impl<K: Send, V: Send, const TYPE: char> Send for EntryPtr<K, V, TYPE> {}
unsafe impl<K: Send + Sync, V: Send + Sync, const TYPE: char> Sync for EntryPtr<K, V, TYPE> {}

impl LruList for () {}

impl DoublyLinkedList {
    /// Reads the slot.
    #[inline]
    fn read(&self, pos: u32) -> (u8, u8) {
        unsafe { *self.0.get_unchecked(pos as usize).get() }
    }

    /// Writes the slot.
    #[inline]
    fn write<R, F: FnOnce(&mut (u8, u8)) -> R>(&self, pos: u32, f: F) -> R {
        unsafe { f(&mut *self.0.get_unchecked(pos as usize).get()) }
    }
}

impl LruList for DoublyLinkedList {
    #[inline]
    fn evict(&self, tail: u32) -> Option<(u8, u32)> {
        if tail == 0 {
            None
        } else {
            let lru = self.read(tail - 1).0;
            let new_tail = if tail - 1 == u32::from(lru) {
                // Reset the linked list.
                0
            } else {
                let new_lru = self.read(u32::from(lru)).0;
                {
                    #![allow(clippy::cast_possible_truncation)]
                    self.write(u32::from(new_lru), |v| {
                        v.1 = tail as u8 - 1;
                    });
                }
                self.write(tail - 1, |v| {
                    v.0 = new_lru;
                });
                tail
            };
            self.write(u32::from(lru), |v| {
                *v = (0, 0);
            });
            Some((lru, new_tail))
        }
    }

    #[inline]
    fn remove(&self, tail: u32, entry: u8) -> Option<u32> {
        if tail == 0
            || (self.read(u32::from(entry)) == (0, 0)
                && (self.read(0) != (entry, entry) || (tail != 1 && tail != u32::from(entry) + 1)))
        {
            // The linked list is empty, or the entry is not a part of the linked list.
            return None;
        }

        if self.read(u32::from(entry)).0 == entry {
            // It is the head and the only entry of the linked list.
            debug_assert_eq!(tail, u32::from(entry) + 1);
            self.write(u32::from(entry), |v| {
                *v = (0, 0);
            });
            return Some(0);
        }

        // Adjust `prev -> current`.
        let (prev, next) = self.read(u32::from(entry));
        debug_assert_eq!(self.read(u32::from(prev)).1, entry);
        self.write(u32::from(prev), |v| {
            v.1 = next;
        });

        // Adjust `next -> current`.
        debug_assert_eq!(self.read(u32::from(next)).0, entry);
        self.write(u32::from(next), |v| {
            v.0 = prev;
        });

        let new_tail = if tail == u32::from(entry) + 1 {
            // Update `head`.
            Some(u32::from(next) + 1)
        } else {
            None
        };
        self.write(u32::from(entry), |v| {
            *v = (0, 0);
        });

        new_tail
    }

    #[inline]
    fn promote(&self, tail: u32, entry: u8) -> Option<u32> {
        if tail == u32::from(entry) + 1 {
            // Nothing to do.
            return None;
        } else if tail == 0 {
            // The linked list is empty.
            self.write(u32::from(entry), |v| {
                *v = (entry, entry);
            });
            return Some(u32::from(entry) + 1);
        }

        // Remove the entry from the linked list only if it is a part of it.
        if self.read(u32::from(entry)) != (0, 0) || (self.read(0) == (entry, entry) && tail == 1) {
            // Adjust `prev -> current`.
            let (prev, next) = self.read(u32::from(entry));
            debug_assert_eq!(self.read(u32::from(prev)).1, entry);
            self.write(u32::from(prev), |v| {
                v.1 = next;
            });

            // Adjust `next -> current`.
            debug_assert_eq!(self.read(u32::from(next)).0, entry);
            self.write(u32::from(next), |v| {
                v.0 = prev;
            });
        }

        // Adjust `oldest -> head`.
        let oldest = self.read(tail - 1).0;
        debug_assert_eq!(u32::from(self.read(u32::from(oldest)).1) + 1, tail);
        self.write(u32::from(oldest), |v| {
            v.1 = entry;
        });
        self.write(u32::from(entry), |v| {
            v.0 = oldest;
        });

        // Adjust `head -> new head`
        self.write(tail - 1, |v| {
            v.0 = entry;
        });
        {
            #![allow(clippy::cast_possible_truncation)]
            self.write(u32::from(entry), |v| {
                v.1 = tail as u8 - 1;
            });
        }

        // Update `head`.
        Some(u32::from(entry) + 1)
    }

    #[inline]
    fn reset(&self) {
        for entry in &self.0 {
            unsafe { entry.get().write((0, 0)) };
        }
    }
}

unsafe impl Send for DoublyLinkedList {}
unsafe impl Sync for DoublyLinkedList {}

impl<K, V> RelocationState<K, V> {
    /// Represents an empty growth destination.
    #[inline]
    pub(crate) const fn empty() -> Self {
        Self {
            head: ptr::null(),
            occupied: 0,
            head_occupied: 0,
        }
    }
}

impl<K, V, const LEN: usize> Metadata<K, V, LEN> {
    /// Marks the entry removed.
    #[inline]
    fn mark_removed<const TYPE: char>(&self, pos: u8) -> u8 {
        debug_assert_eq!(TYPE, INDEX);

        let partial_hash = self.read_partial_hash::<INDEX>(pos);
        let removed = self.removed_bitmap.load(Relaxed);
        debug_assert_eq!(removed & (1_u32 << pos), 0);

        self.removed_bitmap.store(removed | (1_u32 << pos), Release);
        partial_hash
    }

    /// Updates the next pointer without resetting the epoch tag.
    #[inline]
    fn store_link<const TYPE: char>(&self, link: RawPtr<'_, LinkedBucket<K, V>>, order: Ordering) {
        let link = if TYPE == INDEX {
            link.with_tag(self.link.tag(Relaxed))
        } else {
            link
        };
        self.link.store(link, order);
    }

    /// Makes staged copies visible.
    #[inline]
    fn publish_staged(&self) -> usize {
        let occupied = self.occupied_bitmap.load(Relaxed);
        let removed = self.removed_bitmap.load(Relaxed);
        let staged = removed & !occupied;
        if staged == 0 {
            return 0;
        }
        self.occupied_bitmap.store(occupied | staged, Release);
        self.removed_bitmap.store(removed & !staged, Release);
        staged.count_ones() as usize
    }

    /// Discards staged copies.
    #[inline]
    fn discard_staged(&self) {
        self.removed_bitmap.store(
            self.removed_bitmap.load(Relaxed) & self.occupied_bitmap.load(Relaxed),
            Release,
        );
    }

    /// Gives up ownership of relocated live entries.
    #[inline]
    fn clear_relocated<const TYPE: char>(&self) {
        let occupied = if TYPE == INDEX {
            self.occupied_bitmap.load(Relaxed) & self.removed_bitmap.load(Relaxed)
        } else {
            0
        };
        self.occupied_bitmap
            .store(occupied, if TYPE == INDEX { Release } else { Relaxed });
    }

    /// Returns the partial hash at the given position.
    #[inline]
    fn read_partial_hash<const TYPE: char>(&self, pos: u8) -> u8 {
        if TYPE == INDEX {
            self.partial_hash_array
                .word(pos as usize / WORD_LEN)
                .load(Relaxed)
                .to_ne_bytes()[pos as usize % WORD_LEN]
        } else {
            unsafe {
                self.partial_hash_array
                    .get()
                    .cast::<u8>()
                    .add(pos as usize)
                    .read()
            }
        }
    }

    /// Updates the partial hash at the given position.
    #[inline]
    fn update_partial_hash<const TYPE: char>(&self, pos: u8, partial_hash: u8) -> u8 {
        if TYPE == INDEX {
            let word = self.partial_hash_array.word(pos as usize / WORD_LEN);
            let mut bytes = word.load(Relaxed).to_ne_bytes();
            let previous = replace(&mut bytes[pos as usize % WORD_LEN], partial_hash);
            word.store(usize::from_ne_bytes(bytes), Relaxed);
            previous
        } else {
            unsafe {
                self.partial_hash_array
                    .get()
                    .cast::<u8>()
                    .add(pos as usize)
                    .replace(partial_hash)
            }
        }
    }

    /// Takes a partial hash array snapshot for SIMD filtering by [`INDEX`] readers.
    #[inline]
    fn partial_hash_snapshot(&self) -> [u8; LEN] {
        let mut snapshot = [0; LEN];
        for (index, bytes) in snapshot.chunks_exact_mut(WORD_LEN).enumerate() {
            let word = self.partial_hash_array.word(index).load(Relaxed);
            bytes.copy_from_slice(&word.to_ne_bytes());
        }
        snapshot
    }

    /// Returns a bitmap representing valid entries.
    #[inline]
    fn bitmap<const TYPE: char>(&self) -> u32 {
        if TYPE == INDEX {
            // Load order: `removed_bitmap` -> `acquire` -> `occupied_bitmap`.
            !self.removed_bitmap.load(Acquire) & self.occupied_bitmap.load(Acquire)
        } else {
            self.occupied_bitmap.load(Relaxed)
        }
    }

    /// Loads the linked bucket pointer.
    #[inline]
    fn load_link(&self) -> *const LinkedBucket<K, V> {
        unsafe { self.link.load(Acquire, fake_ref(&self)).into_ptr().as_ptr() }
    }
}

unsafe impl<K: Send, V: Send, const LEN: usize> Send for Metadata<K, V, LEN> {}
unsafe impl<K: Send + Sync, V: Send + Sync, const LEN: usize> Sync for Metadata<K, V, LEN> {}

impl<K, V> LinkedBucket<K, V> {
    /// Creates an empty [`LinkedBucket`].
    #[inline]
    fn new() -> Owned<Self> {
        #[cfg(all(test, not(feature = "loom")))]
        crate::tests::unit_tests::emulate_panic();

        unsafe {
            Owned::new_with_unchecked(|| Self {
                metadata: Metadata {
                    occupied_bitmap: AtomicU32::default(),
                    removed_bitmap: AtomicU32::default(),
                    partial_hash_array: PartialHashArray([], UnsafeCell::new(Default::default())),
                    link: AtomicRaw::default(),
                },
                prev_link: AtomicPtr::default(),
                data_block: DataBlock::new(),
            })
        }
    }
}

impl<K, V> Drop for LinkedBucket<K, V> {
    #[inline]
    fn drop(&mut self) {
        if needs_drop::<(K, V)>() {
            let mut occupied_bitmap = self.metadata.occupied_bitmap.load(Relaxed);
            while occupied_bitmap != 0 {
                let pos = first_slot(occupied_bitmap);
                self.data_block.drop_in_place(pos as usize);
                occupied_bitmap &= occupied_bitmap - 1;
            }
        }
    }
}

impl<const LEN: usize> PartialHashArray<LEN> {
    #[inline]
    const fn get(&self) -> *mut [u8; LEN] {
        self.1.get()
    }

    /// Lock-free [`INDEX`] readers and partial hash updates use whole atomic words.
    #[inline]
    const fn word(&self, index: usize) -> &AtomicUsize {
        debug_assert!(index < LEN / WORD_LEN);
        unsafe { AtomicUsize::from_ptr(self.get().cast::<usize>().add(index)) }
    }
}

/// Returns the partial hash value of the given hash.
#[allow(clippy::cast_possible_truncation)]
#[inline]
const fn partial_hash(hash: u64) -> u8 {
    hash as u8
}

/// Returns a reference to the data block.
#[inline]
const fn data_block_ref<'l, K, V, const LEN: usize>(
    data_block_ptr: NonNull<DataBlock<K, V, LEN>>,
) -> &'l DataBlock<K, V, LEN> {
    unsafe { data_block_ptr.as_ref() }
}

/// Returns a free slot position in a bitmap.
#[allow(clippy::cast_possible_truncation)]
#[inline]
const fn free_slot(bitmap: u32) -> u8 {
    bitmap.trailing_ones() as u8
}

/// Returns the first occupied slot in a bitmap.
#[allow(clippy::cast_possible_truncation)]
#[inline]
const fn first_slot(bitmap: u32) -> u8 {
    bitmap.trailing_zeros() as u8
}

/// Returns a reference to the linked bucket that the pointer might point to.
#[inline]
const fn link_ref<'l, K, V>(ptr: *const LinkedBucket<K, V>) -> Option<&'l LinkedBucket<K, V>> {
    unsafe { ptr.as_ref() }
}

/// Returns matching partial hash bits.
#[allow(clippy::inline_always)] // It is a performance-critical function.
#[inline]
fn match_partial_hash<const LEN: usize>(partial_hash_array: &[u8; LEN], partial_hash: u8) -> u32 {
    #[cfg(not(miri))]
    if LEN == LINKED_BUCKET_LEN {
        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        {
            return match_partial_hash_neon::<LEN>(partial_hash_array.as_ptr(), partial_hash);
        }
        #[cfg(all(target_arch = "x86_64", target_feature = "sse2"))]
        {
            return match_partial_hash_sse2::<LEN>(partial_hash_array.as_ptr(), partial_hash);
        }
    }

    #[cfg(not(miri))]
    if LEN == BUCKET_LEN {
        #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
        {
            return match_partial_hash_neon::<LEN>(partial_hash_array.as_ptr(), partial_hash);
        }
        #[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
        {
            return match_partial_hash_avx2(partial_hash_array.as_ptr(), partial_hash);
        }
        #[cfg(all(
            target_arch = "x86_64",
            target_feature = "sse2",
            not(target_feature = "avx2")
        ))]
        {
            return match_partial_hash_sse2::<LEN>(partial_hash_array.as_ptr(), partial_hash);
        }
    }

    // Fall back to compiler optimization.
    //
    // The loop is expected to be vectorized by the compiler (https://godbolt.org/z/bcWYsaPbY).
    let mut bitmap = 0_u32;
    (0..LEN).for_each(|i| {
        if partial_hash_array[i] == partial_hash {
            bitmap |= 1_u32 << i;
        }
    });
    bitmap
}

/// NEON implementation of [`match_partial_hash`].
#[cfg(all(target_arch = "aarch64", target_feature = "neon", not(miri)))]
#[inline]
fn match_partial_hash_neon<const LEN: usize>(ptr: *const u8, partial_hash: u8) -> u32 {
    debug_assert!(LEN == BUCKET_LEN || LEN == LINKED_BUCKET_LEN);
    unsafe {
        if LEN == LINKED_BUCKET_LEN {
            // Load exactly eight bytes; overflow arrays cannot be read as 16B vectors.
            let bytes = std::arch::aarch64::vld1_u8(ptr);
            let hash = std::arch::aarch64::vdup_n_u8(partial_hash);
            let matched = std::arch::aarch64::vceq_u8(bytes, hash);
            let weights = std::arch::aarch64::vld1_u8([1, 2, 4, 8, 16, 32, 64, 128].as_ptr());
            return u32::from(std::arch::aarch64::vaddv_u8(std::arch::aarch64::vand_u8(
                matched, weights,
            )));
        }

        // Compare 16 bytes at a time, producing `0xFF` for matching lanes.
        let partial_hash = std::arch::aarch64::vdupq_n_u8(partial_hash);
        let bytes_lo = std::arch::aarch64::vld1q_u8(ptr);
        let bytes_hi = std::arch::aarch64::vld1q_u8(ptr.add(16));
        let eq_lo = std::arch::aarch64::vceqq_u8(bytes_lo, partial_hash);
        let eq_hi = std::arch::aarch64::vceqq_u8(bytes_hi, partial_hash);

        // NEON has no direct `movemask`, so weight each lane by its bit position and horizontally
        // add each 8-lane half to gather one byte of the result mask at a time.
        let weights: std::arch::aarch64::uint8x16_t =
            std::mem::transmute::<[u8; 16], std::arch::aarch64::uint8x16_t>([
                1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128,
            ]);
        let wl = std::arch::aarch64::vandq_u8(eq_lo, weights);
        let wh = std::arch::aarch64::vandq_u8(eq_hi, weights);
        #[cfg(target_endian = "little")]
        {
            let pairs = std::arch::aarch64::vpaddq_u8(wl, wh);
            let quads = std::arch::aarch64::vpaddq_u8(pairs, pairs);
            let octets = std::arch::aarch64::vpaddq_u8(quads, quads);
            std::arch::aarch64::vgetq_lane_u32::<0>(std::arch::aarch64::vreinterpretq_u32_u8(
                octets,
            ))
        }
        #[cfg(target_endian = "big")]
        {
            let b0 = u32::from(std::arch::aarch64::vaddv_u8(
                std::arch::aarch64::vget_low_u8(wl),
            ));
            let b1 = u32::from(std::arch::aarch64::vaddv_u8(
                std::arch::aarch64::vget_high_u8(wl),
            ));
            let b2 = u32::from(std::arch::aarch64::vaddv_u8(
                std::arch::aarch64::vget_low_u8(wh),
            ));
            let b3 = u32::from(std::arch::aarch64::vaddv_u8(
                std::arch::aarch64::vget_high_u8(wh),
            ));
            b0 | (b1 << 8) | (b2 << 16) | (b3 << 24)
        }
    }
}

/// SSE2 implementation of [`match_partial_hash`].
#[allow(clippy::cast_possible_wrap, clippy::cast_sign_loss)]
#[cfg(all(target_arch = "x86_64", target_feature = "sse2", not(miri)))]
#[inline]
fn match_partial_hash_sse2<const LEN: usize>(ptr: *const u8, partial_hash: u8) -> u32 {
    debug_assert!(LEN == BUCKET_LEN || LEN == LINKED_BUCKET_LEN);
    unsafe {
        let partial_hash = std::arch::x86_64::_mm_set1_epi8(partial_hash as i8);
        if LEN == LINKED_BUCKET_LEN {
            // The upper lanes are zero-filled, not part of the 8B partial hash array.
            let bytes = std::arch::x86_64::_mm_loadl_epi64(ptr.cast());
            let matched = std::arch::x86_64::_mm_cmpeq_epi8(bytes, partial_hash);
            return std::arch::x86_64::_mm_movemask_epi8(matched) as u32 & 0xff;
        }
        let bytes_lo = std::arch::x86_64::_mm_loadu_si128(ptr.cast());
        let bytes_hi = std::arch::x86_64::_mm_loadu_si128(ptr.add(16).cast());
        let eq_lo = std::arch::x86_64::_mm_cmpeq_epi8(bytes_lo, partial_hash);
        let eq_hi = std::arch::x86_64::_mm_cmpeq_epi8(bytes_hi, partial_hash);
        let lo = std::arch::x86_64::_mm_movemask_epi8(eq_lo) as u32;
        let hi = std::arch::x86_64::_mm_movemask_epi8(eq_hi) as u32;
        lo | (hi << 16)
    }
}

/// AVX2 implementation of [`match_partial_hash`].
#[allow(clippy::cast_possible_wrap, clippy::cast_sign_loss)]
#[cfg(all(target_arch = "x86_64", target_feature = "avx2", not(miri)))]
#[inline]
fn match_partial_hash_avx2(ptr: *const u8, partial_hash: u8) -> u32 {
    unsafe {
        let partial_hash = std::arch::x86_64::_mm256_set1_epi8(partial_hash as i8);
        let bytes = std::arch::x86_64::_mm256_loadu_si256(ptr.cast());
        let eq = std::arch::x86_64::_mm256_cmpeq_epi8(bytes, partial_hash);
        std::arch::x86_64::_mm256_movemask_epi8(eq) as u32
    }
}

#[cfg(not(feature = "loom"))]
#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering::Relaxed;
    use std::sync::atomic::{AtomicPtr, AtomicUsize};
    use std::thread;

    use futures::future::join_all;
    use proptest::prelude::*;
    use tokio::sync::Barrier;
    use tokio::task::spawn;

    use super::*;

    #[cfg(not(miri))]
    static_assertions::assert_eq_size!(Bucket<String, String, (), MAP>, [u8; BUCKET_LEN * 2]);
    #[cfg(not(miri))]
    static_assertions::assert_eq_size!(Bucket<String, String, (), INDEX>, [u8; BUCKET_LEN * 2]);
    #[cfg(not(miri))]
    static_assertions::assert_eq_size!(Metadata<String, String, BUCKET_LEN>, [u8; BUCKET_LEN + 8 + size_of::<usize>()]);
    #[cfg(not(miri))]
    static_assertions::assert_eq_size!(Metadata<String, String, LINKED_BUCKET_LEN>, [u8; LINKED_BUCKET_LEN + 8 + size_of::<usize>()]);
    #[cfg(not(miri))]
    static_assertions::assert_eq_size!(Bucket<String, String, DoublyLinkedList, CACHE>, [u8; BUCKET_LEN * 4]);

    #[test]
    fn discard_staged_unlinks_empty_buckets() {
        let source: Bucket<usize, String, (), INDEX> = Bucket::new();
        let target: Bucket<usize, String, (), INDEX> = Bucket::new();
        let source_data = DataBlock::new();
        let target_data = DataBlock::new();
        {
            let source_writer = Writer::lock_sync(&source).unwrap();
            let target_writer = Writer::lock_sync(&target).unwrap();
            target
                .metadata
                .link
                .store(RawPtr::null().with_tag(Tag::Both), Relaxed);
            for key in 0..64 {
                source_writer.insert(into_non_null(&source_data), 0, (key, key.to_string()));
            }
            for key in 100..141 {
                target_writer.insert(into_non_null(&target_data), 0, (key, key.to_string()));
            }
            let old_head = link_ref(target.metadata.load_link()).unwrap();
            let old_tail = link_ref(old_head.metadata.load_link()).unwrap();
            assert_eq!(target.metadata.link.tag(Relaxed), Tag::Both);
            assert_eq!(old_head.metadata.link.tag(Relaxed), Tag::None);
            assert_eq!(old_tail.metadata.link.tag(Relaxed), Tag::None);
            old_head.metadata.link.store(
                old_head
                    .metadata
                    .link
                    .load(Relaxed, fake_ref(&target))
                    .with_tag(Tag::First),
                Relaxed,
            );
            old_tail
                .metadata
                .link
                .store(RawPtr::null().with_tag(Tag::Second), Relaxed);
            let mut entry = EntryPtr::null();
            while entry.find_next(&source_writer) {
                target_writer.insert_from(
                    into_non_null(&target_data),
                    0,
                    into_non_null(&source_data),
                    &entry,
                );
            }
            target_writer.discard_staged();
            assert_eq!(target.metadata.link.tag(Relaxed), Tag::Both);
            assert_eq!(old_head.metadata.link.tag(Relaxed), Tag::First);
            assert_eq!(old_tail.metadata.link.tag(Relaxed), Tag::Second);
            assert!(old_tail.metadata.link.is_null(Relaxed));
            assert_eq!(target_writer.len(), 41);
            let mut links = 0;
            let mut prev = ptr::null();
            let mut link_ptr = target.metadata.load_link();
            while let Some(link) = link_ref(link_ptr) {
                assert_ne!(link.metadata.occupied_bitmap.load(Relaxed), 0);
                assert_eq!(link.prev_link.load(Relaxed).cast_const(), prev);
                prev = link_ptr;
                link_ptr = link.metadata.load_link();
                links += 1;
            }
            assert_eq!(links, 2);
            for key in 100..141 {
                assert!(
                    target_writer
                        .get_entry_ptr(into_non_null(&target_data), &key, 0)
                        .is_valid()
                );
            }
        }
        source.drop_entries(into_non_null(&source_data));
        target.drop_entries(into_non_null(&target_data));
    }

    #[test]
    fn garbage_sampling() {
        for (array_len, divisor) in [
            (2, 2),
            (4, 2),
            (8, 4),
            (16, 4),
            (32, 8),
            (256, 8),
            (512, 16),
            (1024, 16),
        ] {
            for partial_hash in [0_u8, 1, 2, 4, 8, 16, 128, 129, 255] {
                thread::spawn(move || {
                    let bucket: Bucket<usize, usize, (), INDEX> = Bucket::new();
                    let data_block: DataBlock<usize, usize, BUCKET_LEN> = DataBlock::new();
                    let writer = Writer::lock_sync(&bucket).unwrap();
                    let mut entry_ptr =
                        writer.insert(into_non_null(&data_block), u64::from(partial_hash), (0, 0));
                    let guard = Guard::new();
                    assert!(!guard.has_garbage());
                    let epoch_before = u8::from(guard.epoch()) & 3;
                    writer.mark_removed(&mut entry_ptr, array_len, &guard);
                    let epoch_after = u8::from(guard.epoch()) & 3;
                    let stored = u8::from(bucket.metadata.link.tag(Relaxed));
                    assert!(stored == epoch_before || stored == epoch_after);
                    assert_eq!(entry_ptr.partial_hash(&bucket), partial_hash);
                    assert!(bucket.metadata.link.is_null(Relaxed));
                    assert_eq!(guard.has_garbage(), partial_hash % divisor == 0);
                })
                .join()
                .unwrap();
            }
        }
    }

    #[cfg_attr(miri, ignore)]
    #[test]
    fn partial_hash_match() {
        for hash in 0..=u64::from(u8::MAX) {
            let h = partial_hash(hash);
            for mask in 0..256_u32 {
                // Offset the array to exercise unaligned eight-byte loads.
                let mut bytes = [!h; LINKED_BUCKET_LEN + 1];
                for (i, byte) in bytes[1..].iter_mut().enumerate() {
                    if mask & (1 << i) != 0 {
                        *byte = h;
                    }
                }
                let array: &[u8; LINKED_BUCKET_LEN] = bytes[1..].try_into().unwrap();
                assert_eq!(match_partial_hash::<LINKED_BUCKET_LEN>(array, h), mask);
            }
            let mut array = [!h; BUCKET_LEN];
            array[0] = h;
            array[31] = h;
            assert_eq!(
                match_partial_hash::<BUCKET_LEN>(&array, h),
                (1_u32 << 0) | (1_u32 << 31),
            );
        }
    }

    proptest! {
        #[cfg_attr(miri, ignore)]
        #[test]
        fn evict_untracked(xs in 0..BUCKET_LEN * 2) {
            let data_block: DataBlock<usize, usize, BUCKET_LEN> = DataBlock::new();
            let data_block_ptr = into_non_null(&data_block);
            let bucket: Bucket<usize, usize, DoublyLinkedList, CACHE> = Bucket::new();
            for v in 0..xs {
                let writer = Writer::lock_sync(&bucket).unwrap();
                let evicted = writer.evict_lru_head(data_block_ptr);
                assert_eq!(v >= BUCKET_LEN, evicted.is_some());
                writer.insert(data_block_ptr, 0, (v, v));
                assert_eq!(writer.metadata.removed_bitmap.load(Relaxed), 0);
            }
        }

        #[cfg_attr(miri, ignore)]
        #[test]
        fn evict_overflowed(xs in 1..BUCKET_LEN * 2) {
            let data_block: DataBlock<usize, usize, BUCKET_LEN> = DataBlock::new();
            let data_block_ptr = into_non_null(&data_block);
            let bucket: Bucket<usize, usize, DoublyLinkedList, CACHE> = Bucket::new();
            let writer = Writer::lock_sync(&bucket).unwrap();
            for _ in 0..3 {
                for v in 0..xs {
                    let entry_ptr = writer.insert(data_block_ptr, 0, (v, v));
                    writer.update_lru_tail(&entry_ptr);
                    if v < BUCKET_LEN {
                        assert_eq!(
                            writer.metadata.removed_bitmap.load(Relaxed) as usize,
                            v + 1
                        );
                    }
                    assert_eq!(
                        writer.lru_list.read
                            (writer.metadata.removed_bitmap.load(Relaxed) - 1)
                            .0,
                        0
                    );
                }

                let mut evicted_key = None;
                if xs >= BUCKET_LEN {
                    let evicted = writer.evict_lru_head(data_block_ptr);
                    assert!(evicted.is_some());
                    evicted_key = evicted.map(|(k, _)| k);
                }
                assert_ne!(writer.metadata.removed_bitmap.load(Relaxed), 0);

                for v in 0..xs {
                    let mut entry_ptr = writer.get_entry_ptr(data_block_ptr, &v, 0);
                    if entry_ptr.is_valid() {
                        let _erased = writer.remove(data_block_ptr, &mut entry_ptr);
                    } else {
                        assert_eq!(v, evicted_key.unwrap());
                    }
                }
                assert_eq!(writer.metadata.removed_bitmap.load(Relaxed), 0);
            }
        }

        #[cfg_attr(miri, ignore)]
        #[test]
        fn evict_tracked(xs in 0..BUCKET_LEN * 2) {
            let data_block: DataBlock<usize, usize, BUCKET_LEN> = DataBlock::new();
            let data_block_ptr = into_non_null(&data_block);
            let bucket: Bucket<usize, usize, DoublyLinkedList, CACHE> = Bucket::new();
            for v in 0..xs {
                let writer = Writer::lock_sync(&bucket).unwrap();
                let evicted = writer.evict_lru_head(data_block_ptr);
                assert_eq!(v >= BUCKET_LEN, evicted.is_some());
                let mut entry_ptr = writer.insert(data_block_ptr, 0, (v, v));
                writer.update_lru_tail(&entry_ptr);
                assert_eq!(
                    writer.metadata.removed_bitmap.load(Relaxed),
                    u32::from(entry_ptr.pos) + 1
                );
                if v >= BUCKET_LEN {
                    entry_ptr.pos = u8::try_from(xs % BUCKET_LEN).unwrap_or(0);
                    writer.update_lru_tail(&entry_ptr);
                    assert_eq!(
                        writer.metadata.removed_bitmap.load(Relaxed),
                        u32::from(entry_ptr.pos) + 1
                    );
                    let mut iterated = 1;
                    let mut i = u32::from(writer.lru_list.read(u32::from(entry_ptr.pos)).1);
                    while i != u32::from(entry_ptr.pos) {
                        iterated += 1;
                        i = u32::from(writer.lru_list.read(i).1);
                    }
                    assert_eq!(iterated, BUCKET_LEN);
                    iterated = 1;
                    i = u32::from(writer.lru_list.read(u32::from(entry_ptr.pos)).0);
                    while i != u32::from(entry_ptr.pos) {
                        iterated += 1;
                        i = u32::from(writer.lru_list.read(i).0);
                    }
                    assert_eq!(iterated, BUCKET_LEN);
                }
            }
        }

        #[cfg_attr(miri, ignore)]
        #[test]
        fn removed(xs in 0..BUCKET_LEN) {
            let data_block: DataBlock<usize, usize, BUCKET_LEN> = DataBlock::new();
            let data_block_ptr = into_non_null(&data_block);
            let bucket: Bucket<usize, usize, DoublyLinkedList, CACHE> = Bucket::new();
            for v in 0..xs {
                let writer = Writer::lock_sync(&bucket).unwrap();
                let entry_ptr = writer.insert(data_block_ptr, 0, (v, v));
                writer.update_lru_tail(&entry_ptr);
                let mut iterated = 1;
                let mut i = u32::from(writer.lru_list.read(u32::from(entry_ptr.pos)).1);
                while i != u32::from(entry_ptr.pos) {
                    iterated += 1;
                    i = u32::from(writer.lru_list.read(i).1);
                }
                assert_eq!(iterated, v + 1);
            }
            for v in 0..xs {
                let writer = Writer::lock_sync(&bucket).unwrap();
                let data_block_ptr = into_non_null(&data_block);
                let entry_ptr = writer.get_entry_ptr(data_block_ptr, &v, 0);
                let mut iterated = 1;
                let mut i = u32::from(writer.lru_list.read(u32::from(entry_ptr.pos)).1);
                while i != u32::from(entry_ptr.pos) {
                    iterated += 1;
                    i = u32::from(writer.lru_list.read(i).1);
                }
                assert_eq!(iterated, xs - v);
                writer.remove_from_lru_list(&entry_ptr);
            }
            assert_eq!(bucket.metadata.removed_bitmap.load(Relaxed), 0);
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn bucket_lock_sync() {
        let num_tasks = BUCKET_LEN + 2;
        let barrier = Arc::new(Barrier::new(num_tasks));
        let data_block: Arc<DataBlock<usize, usize, BUCKET_LEN>> = Arc::new(DataBlock::new());
        let bucket: Arc<Bucket<usize, usize, (), MAP>> = Arc::new(Bucket::new());
        let mut data: [u64; 128] = [0; 128];
        let mut task_handles = Vec::with_capacity(num_tasks);
        for task_id in 0..num_tasks {
            let barrier_clone = barrier.clone();
            let data_block_clone = data_block.clone();
            let bucket_clone = bucket.clone();
            let data_ptr = AtomicPtr::new(&raw mut data);
            task_handles.push(spawn(async move {
                barrier_clone.wait().await;
                let partial_hash = (task_id % BUCKET_LEN).try_into().unwrap();
                for i in 0..2048 {
                    let writer = Writer::lock_sync(&bucket_clone).unwrap();
                    let mut sum: u64 = 0;
                    for j in 0..128 {
                        unsafe {
                            sum += (*data_ptr.load(Relaxed))[j];
                            (*data_ptr.load(Relaxed))[j] = if i % 4 == 0 { 2 } else { 4 }
                        };
                    }
                    assert_eq!(sum % 256, 0);
                    let data_block_ptr = unsafe {
                        NonNull::new_unchecked(Arc::as_ptr(&data_block_clone).cast_mut())
                    };
                    if i == 0 {
                        assert!(
                            writer
                                .insert(data_block_ptr, partial_hash, (task_id, 0))
                                .is_valid()
                        );
                    } else {
                        assert_eq!(
                            writer
                                .search_entry(data_block_ptr, &task_id, partial_hash)
                                .unwrap(),
                            (&task_id, &0_usize)
                        );
                    }
                    drop(writer);

                    let reader = Reader::lock_sync(&*bucket_clone).unwrap();
                    assert_eq!(
                        reader
                            .search_entry(data_block_ptr, &task_id, partial_hash)
                            .unwrap(),
                        (&task_id, &0_usize)
                    );
                }
            }));
        }
        for r in join_all(task_handles).await {
            assert!(r.is_ok());
        }

        let sum: u64 = data.iter().sum();
        assert_eq!(sum % 256, 0);
        assert_eq!(bucket.len(), num_tasks);

        let data_block_ptr = unsafe { NonNull::new_unchecked(Arc::as_ptr(&data_block).cast_mut()) };
        for task_id in 0..num_tasks {
            assert_eq!(
                bucket.search_entry(
                    data_block_ptr,
                    &task_id,
                    (task_id % BUCKET_LEN).try_into().unwrap(),
                ),
                Some((&task_id, &0))
            );
        }

        let mut count = 0;
        let mut entry_ptr = EntryPtr::null();
        while entry_ptr.find_next(&bucket) {
            count += 1;
        }
        assert_eq!(bucket.len(), count);

        entry_ptr = EntryPtr::null();
        let writer = Writer::lock_sync(&bucket).unwrap();
        while entry_ptr.find_next(&writer) {
            writer.remove(
                unsafe { NonNull::new_unchecked(Arc::as_ptr(&data_block).cast_mut()) },
                &mut entry_ptr,
            );
        }
        assert_eq!(writer.len(), 0);
        writer.kill();

        assert_eq!(bucket.len(), 0);
        assert!(bucket.rw_lock.is_poisoned(Acquire));
    }

    #[cfg_attr(miri, ignore)]
    #[test]
    fn reclaim_removed_slots() {
        check_reclamation::<BUCKET_LEN>();
        check_reclamation::<LINKED_BUCKET_LEN>();
    }

    fn check_reclamation<const LEN: usize>() {
        struct Value<'a>(&'a AtomicUsize);
        impl Drop for Value<'_> {
            fn drop(&mut self) {
                self.0.fetch_add(1, Relaxed);
            }
        }
        let valid = u32::MAX >> (32 - LEN);
        let guard = Guard::new();
        for raw in 0_u8..64 {
            for removed in [0, 1, valid, valid / 3, 1 << (LEN - 1), 0xDEAD_BEEF & valid] {
                let drops = AtomicUsize::new(0);
                let bucket = Bucket::<usize, Value<'_>, (), INDEX>::new();
                let data = DataBlock::new();
                let writer = Writer::lock_sync(&bucket).unwrap();
                let offset = if LEN == BUCKET_LEN { 0 } else { BUCKET_LEN };
                for pos in 0..offset + LEN {
                    let mut entry = writer.insert(
                        into_non_null(&data),
                        u64::from(raw.wrapping_add(u8::try_from(pos).unwrap())),
                        (pos, Value(&drops)),
                    );
                    if pos >= offset && removed & (1 << (pos - offset)) != 0 {
                        let epoch_before = u8::from(guard.epoch()) & 3;
                        writer.mark_removed(&mut entry, 2, &guard);
                        let epoch_after = u8::from(guard.epoch()) & 3;
                        let metadata = link_ref(entry.link_ptr)
                            .map_or(&bucket.metadata.link, |link| &link.metadata.link);
                        let stored = u8::from(metadata.tag(Relaxed));
                        assert!(stored == epoch_before || stored == epoch_after);
                    }
                }
                let link_ptr = bucket.metadata.load_link();
                let snapshot = || {
                    if LEN == BUCKET_LEN {
                        (
                            bucket.metadata.occupied_bitmap.load(Relaxed),
                            bucket.metadata.removed_bitmap.load(Relaxed),
                            bucket.metadata.partial_hash_snapshot().to_vec(),
                        )
                    } else {
                        let metadata = &link_ref(link_ptr).unwrap().metadata;
                        assert_eq!(bucket.metadata.link.tag(Relaxed), Tag::None);
                        (
                            metadata.occupied_bitmap.load(Relaxed),
                            metadata.removed_bitmap.load(Relaxed),
                            metadata.partial_hash_snapshot().to_vec(),
                        )
                    }
                };
                let partial_hash_snapshot = snapshot().2;
                let epoch_link = if LEN == BUCKET_LEN {
                    &bucket.metadata.link
                } else {
                    &link_ref(link_ptr).unwrap().metadata.link
                };
                let link = epoch_link.load(Relaxed, &guard);
                epoch_link.store(link.with_tag(Tag::try_from(raw & 3).unwrap()), Release);
                let expected = |epoch| {
                    if epoch & 3 == raw.wrapping_sub(1) & 3 {
                        removed
                    } else {
                        0
                    }
                };
                let epoch_before = u8::from(guard.epoch());
                if LEN == BUCKET_LEN {
                    Bucket::<usize, Value<'_>, (), INDEX>::clear_unreachable_block(
                        &bucket.metadata,
                        &data,
                        guard.epoch(),
                    );
                } else {
                    let link = link_ref(link_ptr).unwrap();
                    Bucket::<usize, Value<'_>, (), INDEX>::clear_unreachable_block(
                        &link.metadata,
                        &link.data_block,
                        guard.epoch(),
                    );
                }
                let epoch_after = u8::from(guard.epoch());
                let (occupied, remaining, current_partial_hash_snapshot) = snapshot();
                let dropped = valid & !occupied;
                assert!(dropped == expected(epoch_before) || dropped == expected(epoch_after));
                assert_eq!(current_partial_hash_snapshot, partial_hash_snapshot);
                assert_eq!(remaining, removed & !dropped);
                assert_eq!(drops.load(Relaxed), dropped.count_ones() as usize);
                bucket.drop_entries(into_non_null(&data));
                assert_eq!(drops.load(Relaxed), offset + LEN);
            }
        }
    }
}
