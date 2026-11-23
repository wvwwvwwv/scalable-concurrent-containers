use std::alloc::{Layout, alloc, alloc_zeroed, dealloc};
use std::mem::{align_of, needs_drop, size_of};
use std::panic::UnwindSafe;
use std::ptr::NonNull;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::{Acquire, Relaxed};

use sdd::{AtomicRaw, Owned, RawPtr};

use super::bucket::{BUCKET_LEN, Bucket, INDEX, LruList};
use crate::Guard;
use crate::data_block::DataBlock;
use crate::exit_guard::ExitGuard;
use crate::hash_table::{MAXIMUM_CAPACITY_LIMIT, REF_COUNT_BITS, REHASHING_UNIT_LEN};
use crate::utils::{fake_ref, get_owned};

/// [`BucketArray`] is a special-purpose array to manage [`Bucket`] and [`DataBlock`].
pub struct BucketArray<K, V, L: LruList, const TYPE: char> {
    buckets: NonNull<Bucket<K, V, L, TYPE>>,
    data_blocks: NonNull<DataBlock<K, V, BUCKET_LEN>>,
    array_len: usize,
    hash_offset: u8,
    /// Trigger frequency is independent of the large and full estimation budgets.
    sample_size: u8,
    bucket_ptr_offset: u16,
    linked_array: AtomicRaw<BucketArray<K, V, L, TYPE>>,
    rehashing_metadata: AtomicUsize,
}

impl<K, V, L: LruList, const TYPE: char> BucketArray<K, V, L, TYPE> {
    /// Allocates a new [`BucketArray`] of the given capacity.
    ///
    /// `capacity` is the desired number of entries, not the length of the bucket array.
    pub(crate) fn alloc(
        capacity: usize,
        linked_array: AtomicRaw<BucketArray<K, V, L, TYPE>>,
    ) -> Owned<Self> {
        let adjusted_capacity = capacity
            .min(MAXIMUM_CAPACITY_LIMIT)
            .next_power_of_two()
            .max(Self::minimum_capacity());
        let array_len = adjusted_capacity / BUCKET_LEN;
        let log2_array_len = u8::try_from(array_len.trailing_zeros()).unwrap_or(0);
        assert_eq!(1_usize << log2_array_len, array_len);

        let sample_size = log2_array_len.next_power_of_two();
        let alignment = align_of::<Bucket<K, V, L, TYPE>>();
        let layout = Self::bucket_array_layout(array_len);
        let data_block_layout = Self::data_block_layout(array_len);

        #[cfg(all(test, not(feature = "loom")))]
        crate::tests::unit_tests::emulate_panic();
        unsafe {
            let Some(unaligned_bucket_array_ptr) = NonNull::new(alloc_zeroed(layout)) else {
                panic!("Memory allocation failed: {layout:?}");
            };
            let bucket_array_ptr_offset = unaligned_bucket_array_ptr.align_offset(alignment);
            assert_eq!(
                (unaligned_bucket_array_ptr.addr().get() + bucket_array_ptr_offset) % alignment,
                0
            );

            #[allow(clippy::cast_ptr_alignment)] // The alignment was just asserted.
            let buckets = unaligned_bucket_array_ptr
                .add(bucket_array_ptr_offset)
                .cast::<Bucket<K, V, L, TYPE>>();
            let bucket_array_ptr_offset = u16::try_from(bucket_array_ptr_offset).unwrap_or(0);

            // In case the below data block allocation fails, deallocate the bucket array.
            let alloc_guard = ExitGuard::new((), |()| {
                dealloc(unaligned_bucket_array_ptr.cast::<u8>().as_ptr(), layout);
            });

            #[cfg(all(test, not(feature = "loom")))]
            crate::tests::unit_tests::emulate_panic();

            let Some(data_blocks) =
                NonNull::new(alloc(data_block_layout).cast::<DataBlock<K, V, BUCKET_LEN>>())
            else {
                panic!("Memory allocation failed: {data_block_layout:?}");
            };
            let data_alloc_guard = ExitGuard::new((), |()| {
                dealloc(data_blocks.cast::<u8>().as_ptr(), data_block_layout);
            });

            #[cfg(feature = "loom")]
            for i in 0..array_len {
                // `loom` types need proper initialization.
                buckets.add(i).write(Bucket::new());
            }

            #[cfg(all(test, not(feature = "loom")))]
            crate::tests::unit_tests::emulate_panic();

            let array = Owned::new_with_unchecked(|| Self {
                buckets,
                data_blocks,
                array_len,
                hash_offset: u8::try_from(u64::BITS).unwrap_or(64) - log2_array_len,
                sample_size,
                bucket_ptr_offset: bucket_array_ptr_offset,
                linked_array,
                rehashing_metadata: AtomicUsize::new(0),
            });
            data_alloc_guard.forget();
            alloc_guard.forget();
            array
        }
    }

    /// Returns the number of [`Bucket`] instances in the [`BucketArray`].
    #[inline]
    pub(crate) const fn len(&self) -> usize {
        self.array_len
    }

    /// Returns the number of entry slots in the bucket array.
    #[inline]
    pub(crate) const fn num_slots(&self) -> usize {
        self.array_len * BUCKET_LEN
    }

    /// Calculates the [`Bucket`] index for the hash value.
    #[allow(clippy::cast_possible_truncation)] // Intended truncation.
    #[inline]
    pub(crate) const fn bucket_index(&self, hash: u64) -> usize {
        // Take the upper n-bits to make sure that a single bucket is spread across a few adjacent
        // buckets when the hash table is resized.
        (hash >> self.hash_offset) as usize
    }

    /// Returns the minimum capacity.
    #[inline]
    pub(crate) const fn minimum_capacity() -> usize {
        BUCKET_LEN << 1
    }

    /// Returns `true` if the bucket array needs to be enlarged.
    pub(crate) const fn need_enlarge(capacity: usize, num_entries: usize) -> bool {
        // When the load factor is greater than `13/16`, `~10%` of buckets are expected to have
        // overflow buckets.
        num_entries > (capacity / 16) * 13
    }

    /// Returns `true` if the bucket array needs to be shrunk.
    pub(crate) const fn need_shrink(capacity: usize, num_entries: usize) -> bool {
        // When the load factor is less than `1/8`.
        num_entries < capacity / 8
    }

    /// Returns the optimal capacity.
    #[inline]
    pub(crate) const fn optimal_capacity(
        capacity: usize,
        num_entries: usize,
        minimum_capacity: usize,
        maximum_capacity: usize,
    ) -> usize {
        if capacity > maximum_capacity {
            maximum_capacity
        } else if capacity < minimum_capacity || Self::need_enlarge(capacity, num_entries) {
            if capacity >= maximum_capacity {
                capacity
            } else {
                let mut new_capacity = minimum_capacity.next_power_of_two();
                new_capacity = if capacity < new_capacity {
                    new_capacity
                } else {
                    capacity
                };
                new_capacity = if maximum_capacity < new_capacity {
                    maximum_capacity
                } else {
                    new_capacity
                };
                while new_capacity / 2 < num_entries {
                    if new_capacity >= maximum_capacity {
                        break;
                    }
                    new_capacity *= 2;
                }
                new_capacity
            }
        } else if Self::need_shrink(capacity, num_entries) {
            let mut new_capacity = num_entries * 2;
            new_capacity = if minimum_capacity < new_capacity {
                new_capacity
            } else {
                minimum_capacity
            };
            new_capacity = if Self::minimum_capacity() < new_capacity {
                new_capacity
            } else {
                Self::minimum_capacity()
            };
            new_capacity.next_power_of_two()
        } else {
            capacity
        }
    }

    /// Returns a reference to its rehashing metadata.
    #[inline]
    pub(crate) const fn rehashing_metadata(&self) -> &AtomicUsize {
        &self.rehashing_metadata
    }

    /// Checks if the key is eligible to initiate sampling.
    #[allow(clippy::cast_possible_truncation)] // Intended truncation.
    #[inline]
    pub(crate) const fn initiate_sampling(&self, hash: u64) -> bool {
        (hash as u8 & (self.sample_size - 1)) == 0
    }

    /// Returns the recommended sampling size for preliminary estimation.
    #[inline]
    pub(crate) const fn small_sample_size(&self) -> usize {
        // `1 + Log2(next_power_of_two(Log2(len)))`, rounded up to a power of two:
        // a cheap preliminary resize check.
        //
        // `2 -> 1`, `4-> 2`, `8 -> 4`, `1024 -> 8`, `1048576 -> 8`, and `2^58 -> 8`.
        (1 + self.sample_size.trailing_zeros()).next_power_of_two() as usize
    }

    /// Returns a power-of-two sample count capped at the number of buckets.
    #[inline]
    pub(crate) const fn large_sample_size(&self) -> usize {
        if self.array_len < 64 {
            self.array_len
        } else {
            64
        }
    }

    /// Returns a power-of-two sample count capped at the number of buckets.
    #[inline]
    pub(crate) const fn full_sample_size(&self) -> usize {
        if self.array_len < 256 {
            self.array_len
        } else {
            256
        }
    }

    /// Estimates the entry count using mixed, aligned blocks in dynamically sized zones.
    ///
    /// Sampling is deterministic; sparse or clustered populations can yield inaccurate estimates.
    pub(crate) fn estimate(&self, seed: usize, sample_size: usize) -> usize {
        debug_assert!(sample_size >= 2 && sample_size <= self.array_len);
        debug_assert!(sample_size.is_power_of_two());
        let multiplier = self.array_len / sample_size;
        let num_entries = if multiplier == 1 {
            // Exhaustive scans need neither zoning nor seed mixing.
            (0..self.array_len).fold(0_usize, |sum, i| sum.saturating_add(self.bucket(i).len()))
        } else if multiplier >= 4 && sample_size >= 4 {
            self.sample_zones::<4>(seed, sample_size)
        } else {
            self.sample_zones::<2>(seed, sample_size)
        };
        num_entries.saturating_mul(multiplier)
    }

    /// Returns a reference to a [`Bucket`] at the given position.
    #[inline]
    pub(crate) const fn bucket(&self, index: usize) -> &Bucket<K, V, L, TYPE> {
        debug_assert!(index < self.len());
        unsafe { self.buckets.add(index).as_ref() }
    }

    /// Returns a pointer to a [`DataBlock`] at the given position.
    #[inline]
    pub(crate) const fn data_block(&self, index: usize) -> NonNull<DataBlock<K, V, BUCKET_LEN>> {
        debug_assert!(index < self.len());
        unsafe { self.data_blocks.add(index) }
    }

    /// Returns a reference to the linked bucket array pointer.
    #[inline]
    pub(crate) const fn linked_array_var(&self) -> &AtomicRaw<BucketArray<K, V, L, TYPE>> {
        &self.linked_array
    }

    /// Returns `true` if a linked bucket array exists.
    #[inline]
    pub(crate) fn has_linked_array(&self) -> bool {
        self.linked_array.load(Acquire, fake_ref(self)) != RawPtr::null()
    }

    /// Returns a reference to the linked bucket array.
    #[inline]
    pub(crate) fn linked_array<'g>(
        &self,
        guard: &'g Guard,
    ) -> Option<&'g BucketArray<K, V, L, TYPE>> {
        unsafe {
            self.linked_array
                .load(Acquire, guard)
                .into_ptr()
                .as_ref_unchecked()
        }
    }

    /// Samples one aligned block per zone; mixed offsets avoid lockstep zone positions.
    #[allow(clippy::cast_possible_truncation)] // Only the masked low bits are used.
    fn sample_zones<const BLOCK_SIZE: usize>(&self, seed: usize, sample_size: usize) -> usize {
        let zone_count = sample_size / BLOCK_SIZE;
        let zone_size = self.array_len / zone_count;
        let offset_mask = (zone_size - 1) & !(BLOCK_SIZE - 1);
        // Fold high seed bits once, outside the zone loop.
        let seed = ((seed as u64) ^ ((seed as u64) >> 32)) as usize;
        let mut num_entries = 0_usize;
        for zone in 0..zone_count {
            let mut mixed_seed = (seed.wrapping_add(zone).wrapping_add(1) as u64)
                .wrapping_mul(0x9E37_79B1_85EB_CA87);
            mixed_seed ^= mixed_seed >> 32;
            let start_index = zone * zone_size + (mixed_seed as usize & offset_mask);
            num_entries = num_entries.saturating_add(self.bucket(start_index).len());
            num_entries = num_entries.saturating_add(self.bucket(start_index + 1).len());
            if BLOCK_SIZE == 4 {
                num_entries = num_entries.saturating_add(self.bucket(start_index + 2).len());
                num_entries = num_entries.saturating_add(self.bucket(start_index + 3).len());
            }
        }
        num_entries
    }

    /// Calculates the layout of the memory block for an array of [`Bucket`] instances.
    #[inline]
    fn bucket_array_layout(array_len: usize) -> Layout {
        let allocation_size = array_len
            .checked_add(1)
            .and_then(|len| len.checked_mul(size_of::<Bucket<K, V, L, TYPE>>()))
            .expect("Bucket array capacity overflow");
        // Intentionally misaligned in order to take full advantage of demand paging.
        Layout::from_size_align(allocation_size, 1).expect("Bucket array layout overflow")
    }

    /// Returns the layout of the data array.
    #[inline]
    fn data_block_layout(array_len: usize) -> Layout {
        let allocation_size = size_of::<DataBlock<K, V, BUCKET_LEN>>()
            .checked_mul(array_len)
            .expect("Data block capacity overflow")
            .max(1); // A nonzero size is needed, including for zero-sized entries.
        Layout::from_size_align(allocation_size, align_of::<DataBlock<K, V, BUCKET_LEN>>())
            .expect("Data block layout overflow")
    }
}

impl<K, V, L: LruList, const TYPE: char> Drop for BucketArray<K, V, L, TYPE> {
    fn drop(&mut self) {
        if let Some(bucket_array) = get_owned(self.linked_array.load(Relaxed, fake_ref(self))) {
            unsafe {
                bucket_array.drop_in_place();
            }
        }

        let num_cleared_buckets = if TYPE == INDEX && needs_drop::<(K, V)>() {
            // Removed entries in non-overflow buckets are neither relocated nor dropped.
            0
        } else {
            (self.rehashing_metadata.load(Relaxed) >> REF_COUNT_BITS) * REHASHING_UNIT_LEN
        };
        (num_cleared_buckets..self.array_len).for_each(|i| {
            self.bucket(i).drop_entries(self.data_block(i));
        });

        #[cfg(feature = "loom")]
        for i in 0..self.array_len {
            // `loom` types need proper cleanup.
            drop(unsafe { self.buckets.add(i).read() });
        }

        unsafe {
            dealloc(
                self.buckets
                    .cast::<u8>()
                    .sub(self.bucket_ptr_offset as usize)
                    .as_ptr(),
                Self::bucket_array_layout(self.array_len),
            );
            dealloc(
                self.data_blocks.cast::<u8>().as_ptr(),
                Self::data_block_layout(self.array_len),
            );
        }
    }
}

unsafe impl<K: Send, V: Send, L: LruList, const TYPE: char> Send for BucketArray<K, V, L, TYPE> {}

unsafe impl<K: Send + Sync, V: Send + Sync, L: LruList, const TYPE: char> Sync
    for BucketArray<K, V, L, TYPE>
{
}

impl<K: UnwindSafe, V: UnwindSafe, L: LruList, const TYPE: char> UnwindSafe
    for BucketArray<K, V, L, TYPE>
{
}

#[cfg(not(feature = "loom"))]
#[cfg(test)]
mod tests {
    use std::mem::{align_of, size_of};
    use std::panic::catch_unwind;

    use super::*;
    use crate::hash_table::bucket::{
        BUCKET_LEN, Bucket, CACHE, DoublyLinkedList, INDEX, MAP, Writer,
    };
    use crate::hash_table::table_capacity_from_num_entries;

    #[cfg_attr(miri, ignore)]
    #[test]
    fn mixed_zone_sampling() {
        check_sampling::<(), MAP>();
        check_sampling::<(), INDEX>();
        check_sampling::<DoublyLinkedList, CACHE>();
    }

    fn check_sampling<L: LruList, const TYPE: char>() {
        for exponent in 1..=11 {
            let len = 1_usize << exponent;
            let array =
                BucketArray::<usize, usize, L, TYPE>::alloc(len * BUCKET_LEN, AtomicRaw::null());
            assert_eq!(array.large_sample_size(), len.min(64));
            assert_eq!(array.full_sample_size(), len.min(256));
            for i in 0..len {
                let writer = Writer::lock_sync(array.bucket(i)).unwrap();
                for j in 0..(i * 17 % 47) {
                    writer.insert(array.data_block(i), 0, (i, j));
                }
            }
            for sample_exponent in 1..=exponent {
                let sample_size = 1_usize << sample_exponent;
                for seed in [
                    0,
                    1,
                    37,
                    len - 1,
                    (u32::MAX as usize).saturating_sub(1),
                    u32::MAX as usize,
                    usize::try_from(1_u64 << 40).unwrap_or(usize::MAX),
                    usize::MAX,
                    usize::MAX / 2,
                ] {
                    let block_size = if len == sample_size {
                        1
                    } else if len / sample_size >= 4 && sample_size >= 4 {
                        4
                    } else {
                        2
                    };
                    let zones = sample_size / block_size;
                    let width = len / zones;
                    let folded_seed =
                        usize::try_from((seed as u64) ^ ((seed as u64) >> 32)).unwrap();
                    let mut selected = vec![false; len];
                    let mut sum = 0_usize;
                    for zone in 0..zones {
                        let offset = if block_size == 1 {
                            0
                        } else {
                            let product = (folded_seed.wrapping_add(zone).wrapping_add(1) as u64)
                                .wrapping_mul(0x9E37_79B1_85EB_CA87);
                            usize::try_from(
                                (product ^ (product >> 32)) & ((width - block_size) as u64),
                            )
                            .unwrap()
                        };
                        for (i, chosen) in selected
                            .iter_mut()
                            .enumerate()
                            .skip(zone * width + offset)
                            .take(block_size)
                        {
                            assert!(!*chosen);
                            *chosen = true;
                            sum += i * 17 % 47;
                        }
                    }
                    assert_eq!(
                        selected.iter().filter(|&&chosen| chosen).count(),
                        sample_size
                    );
                    assert_eq!(array.estimate(seed, sample_size), sum * (len / sample_size));
                }
            }
        }
    }

    #[test]
    fn layout() {
        for len in [0, 1, 2, 16] {
            let buckets = BucketArray::<u64, u64, (), MAP>::bucket_array_layout(len);
            assert_eq!(
                buckets.size(),
                (len + 1) * size_of::<Bucket<u64, u64, (), MAP>>()
            );
            assert_eq!(buckets.align(), 1);
            let data = BucketArray::<u64, u64, (), MAP>::data_block_layout(len);
            assert_eq!(
                data.size(),
                (len * size_of::<DataBlock<u64, u64, BUCKET_LEN>>()).max(1)
            );
            assert_eq!(data.align(), align_of::<DataBlock<u64, u64, BUCKET_LEN>>());
        }
        let zero_sized = BucketArray::<(), (), (), MAP>::data_block_layout(usize::MAX);
        assert_eq!(zero_sized.size(), 1);
        assert_eq!(
            zero_sized.align(),
            align_of::<DataBlock<(), (), BUCKET_LEN>>()
        );
    }

    #[test]
    fn reject_overflow() {
        for (entries, capacity) in [(0, 1), (3, 1), (4, 8), (31, 64), (64, 128), (800, 1024)] {
            assert_eq!(table_capacity_from_num_entries(entries), capacity);
        }
        for entries in [
            MAXIMUM_CAPACITY_LIMIT / 2,
            MAXIMUM_CAPACITY_LIMIT - 1,
            MAXIMUM_CAPACITY_LIMIT,
            MAXIMUM_CAPACITY_LIMIT + 1,
            usize::MAX,
        ] {
            assert_eq!(
                table_capacity_from_num_entries(entries),
                MAXIMUM_CAPACITY_LIMIT
            );
            assert!(
                catch_unwind(|| {
                    BucketArray::<u64, u64, (), MAP>::alloc(entries, AtomicRaw::null())
                })
                .is_err()
            );
        }

        let units = MAXIMUM_CAPACITY_LIMIT / BUCKET_LEN / REHASHING_UNIT_LEN;
        let count_range = 1_usize << REF_COUNT_BITS;
        let last_claim = (units - 1) * count_range + (count_range - 2);
        let completed = last_claim.checked_add(count_range + 1).unwrap();
        assert_eq!(completed >> REF_COUNT_BITS, units);
        assert_eq!(completed & (count_range - 1), count_range - 1);
        assert_eq!(
            (completed >> REF_COUNT_BITS) * REHASHING_UNIT_LEN,
            MAXIMUM_CAPACITY_LIMIT / BUCKET_LEN
        );
        assert!(
            units
                .checked_mul(2)
                .unwrap()
                .checked_mul(count_range)
                .is_none()
        );

        let max_bytes = usize::try_from(isize::MAX).unwrap();
        let bucket_size = size_of::<Bucket<u64, u64, (), MAP>>();
        let bucket_limit = max_bytes / bucket_size - 1;
        assert_eq!(
            BucketArray::<u64, u64, (), MAP>::bucket_array_layout(bucket_limit).size(),
            (bucket_limit + 1) * bucket_size
        );
        for len in [bucket_limit + 1, usize::MAX / bucket_size + 1, usize::MAX] {
            assert!(
                catch_unwind(|| BucketArray::<u64, u64, (), MAP>::bucket_array_layout(len))
                    .is_err()
            );
        }
        let data_size = size_of::<DataBlock<u64, u64, BUCKET_LEN>>();
        let data_limit = max_bytes / data_size;
        assert_eq!(
            BucketArray::<u64, u64, (), MAP>::data_block_layout(data_limit).size(),
            data_limit * data_size
        );
        for len in [data_limit + 1, usize::MAX / data_size + 1, usize::MAX] {
            assert!(
                catch_unwind(|| BucketArray::<u64, u64, (), MAP>::data_block_layout(len)).is_err()
            );
        }
    }
}
