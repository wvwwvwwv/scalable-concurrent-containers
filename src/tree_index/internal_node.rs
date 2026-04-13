use std::cmp::Ordering;
use std::mem::{ManuallyDrop, forget};
use std::ops::RangeBounds;
use std::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use std::{fmt, ptr};

use saa::Lock;
use sdd::{AtomicRaw, Owned, PrivateCollector, RawPtr};

use super::leaf::{
    Array, ArrayIter, ArrayRevIter, InsertResult, Iter, Leaf, RemoveResult, RevIter,
};
use super::leaf_node::Locker as LeafNodeLocker;
use super::leaf_node::RemoveRangeState;
use super::node::Node;
use crate::exit_guard::ExitGuard;
use crate::utils::{
    LockPager, deref_unchecked, drop_in_place, fake_ref, retire, snapshot, undefined,
    unwrap_unchecked,
};
use crate::{Comparable, Guard};

/// [`InternalNode`] is a parent of [`Node`].
pub struct InternalNode<K, V> {
    /// A child [`Node`] that has no upper key bound.
    ///
    /// It stores the maximum key in the node, and key-value pairs are first pushed to this [`Node`]
    /// until it splits.
    pub(super) unbounded_child: AtomicRaw<Node<K, V>>,
    /// Children of the [`InternalNode`].
    pub(super) children: Array<K, AtomicRaw<Node<K, V>>>,
    /// [`Lock`] to protect the [`InternalNode`].
    pub(super) lock: Lock,
}

/// [`Locker`] holds exclusive ownership of an [`InternalNode`].
pub(super) struct Locker<'n, K, V> {
    pub(super) node: &'n InternalNode<K, V>,
}

impl<K, V> InternalNode<K, V> {
    /// Creates a new empty internal node.
    #[inline]
    pub(super) fn new() -> InternalNode<K, V> {
        InternalNode {
            unbounded_child: AtomicRaw::null(),
            children: Array::new(),
            lock: Lock::default(),
        }
    }

    /// Creates a new empty internal node in a frozen state.
    #[inline]
    pub(super) fn new_frozen() -> InternalNode<K, V> {
        InternalNode {
            unbounded_child: AtomicRaw::null(),
            children: Array::new_frozen(),
            lock: Lock::default(),
        }
    }

    /// Returns the depth of the node.
    #[inline]
    pub(super) fn depth(&self, depth: usize, guard: &Guard) -> usize {
        if let Some(unbounded) = deref_unchecked(self.unbounded_child.load(Acquire, guard)) {
            return unbounded.depth(depth + 1, guard);
        }
        depth
    }

    /// Returns `true` if the [`InternalNode`] has retired.
    #[inline]
    pub(super) fn is_retired(&self) -> bool {
        self.lock.is_poisoned(Acquire)
    }
}

impl<K, V> InternalNode<K, V>
where
    K: Clone + Ord,
{
    /// Searches for an entry containing the specified key.
    #[inline]
    pub(super) fn search_entry<'g, Q>(&self, key: &Q, guard: &'g Guard) -> Option<(&'g K, &'g V)>
    where
        K: 'g,
        Q: Comparable<K> + ?Sized,
    {
        loop {
            let (child, metadata) = self.children.min_greater_equal(key);
            if let Some(child) = child {
                if let Some(child) = deref_unchecked(child.load(Acquire, guard)) {
                    if self.children.validate(metadata) {
                        return child.search_entry(key, guard);
                    }
                }
            } else if let Some(unbounded) =
                deref_unchecked(self.unbounded_child.load(Acquire, guard))
            {
                if self.children.validate(metadata) {
                    return unbounded.search_entry(key, guard);
                }
            } else {
                return None;
            }
        }
    }

    /// Searches for the value associated with the specified key.
    #[inline]
    pub(super) fn search_value<'g, Q>(&self, key: &Q, guard: &'g Guard) -> Option<&'g V>
    where
        K: 'g,
        Q: Comparable<K> + ?Sized,
    {
        loop {
            let (child, metadata) = self.children.min_greater_equal(key);
            if let Some(child) = child {
                if let Some(child) = deref_unchecked(child.load(Acquire, guard)) {
                    if self.children.validate(metadata) {
                        return child.search_value(key, guard);
                    }
                }
            } else if let Some(unbounded) =
                deref_unchecked(self.unbounded_child.load(Acquire, guard))
            {
                if self.children.validate(metadata) {
                    return unbounded.search_value(key, guard);
                }
            } else {
                return None;
            }
        }
    }

    /// Reads an entry using the supplied closure.
    #[inline]
    pub fn read_entry<Q, R, F: FnOnce(&K, &V) -> R, P: LockPager>(
        &self,
        key: &Q,
        reader: F,
        pager: &mut P,
        guard: &Guard,
    ) -> Result<Option<R>, F>
    where
        Q: Comparable<K> + ?Sized,
    {
        loop {
            let (child, metadata) = self.children.min_greater_equal(key);
            if let Some(child) = child {
                if let Some(child) = deref_unchecked(child.load(Acquire, guard)) {
                    if self.children.validate(metadata) {
                        return child.read_entry(key, reader, pager, guard);
                    }
                }
            } else if let Some(unbounded) =
                deref_unchecked(self.unbounded_child.load(Acquire, guard))
            {
                if self.children.validate(metadata) {
                    return unbounded.read_entry(key, reader, pager, guard);
                }
            } else {
                return Ok(None);
            }
        }
    }

    /// Returns the minimum key entry in the entire tree.
    #[inline]
    pub(super) fn min<'g>(&self, guard: &'g Guard) -> Option<Iter<'g, K, V>> {
        let mut unbounded_ptr = self.unbounded_child.load(Acquire, guard);
        while let Some(unbounded) = deref_unchecked(unbounded_ptr) {
            let mut iter = ArrayIter::new(&self.children);
            for i in iter.by_ref() {
                let child_ptr = self.children.val(i).load(Acquire, guard);
                if let Some(child) = deref_unchecked(child_ptr) {
                    if let Some(iter) = child.min(guard) {
                        return Some(iter);
                    }
                }
            }
            if let Some(iter) = unbounded.min(guard) {
                return Some(iter);
            }
            // `post_remove` may be replacing the retired unbounded child with an existing child.
            let new_ptr = self.unbounded_child.load(Acquire, guard);
            if unbounded_ptr == new_ptr && self.children.validate(iter.metadata()) {
                // All the children are empty or retired.
                break;
            }
            unbounded_ptr = new_ptr;
        }

        None
    }

    /// Returns a [`RevIter`] pointing to the right-most leaf in the entire tree.
    #[inline]
    pub(super) fn max<'g>(&self, guard: &'g Guard) -> Option<RevIter<'g, K, V>> {
        let mut unbounded_ptr = self.unbounded_child.load(Acquire, guard);
        while let Some(unbounded) = deref_unchecked(unbounded_ptr) {
            let mut rev_iter = ArrayRevIter::new(&self.children);
            if let Some(iter) = unbounded.max(guard) {
                return Some(iter);
            }
            // `post_remove` may be replacing the retired unbounded child with an existing child.
            for i in rev_iter.by_ref() {
                let child_ptr = self.children.val(i).load(Acquire, guard);
                if let Some(child) = deref_unchecked(child_ptr) {
                    if let Some(iter) = child.max(guard) {
                        return Some(iter);
                    }
                }
            }
            let new_ptr = self.unbounded_child.load(Acquire, guard);
            if unbounded_ptr == new_ptr && self.children.validate(rev_iter.metadata()) {
                // All the children are empty or retired.
                break;
            }
            unbounded_ptr = new_ptr;
        }

        None
    }

    /// Returns a [`Iter`] pointing to an entry that is close enough to the specified key.
    #[inline]
    pub(super) fn approximate<'g, Q, const LE: bool>(
        &self,
        key: &Q,
        guard: &'g Guard,
    ) -> Option<Iter<'g, K, V>>
    where
        K: 'g,
        Q: Comparable<K> + ?Sized,
    {
        loop {
            // Firstly, try to find a key in the optimal child.
            let (child, metadata) = self.children.min_greater_equal(key);
            if let Some(child) = child {
                if let Some(child) = deref_unchecked(child.load(Acquire, guard)) {
                    if self.children.validate(metadata) {
                        if let Some(iter) = child.approximate::<_, LE>(key, guard) {
                            return Some(iter);
                        }
                    } else {
                        // It is not a hot loop - see `Array::validate`.
                        continue;
                    }
                } else {
                    // It is not a hot loop - see `Array::validate`.
                    continue;
                }
            }

            // Secondly, check the unbounded child.
            let unbounded_ptr = self.unbounded_child.load(Acquire, guard);
            if let Some(unbounded) = deref_unchecked(unbounded_ptr) {
                if self.children.validate(metadata) {
                    if let Some(iter) = unbounded.approximate::<_, LE>(key, guard) {
                        return Some(iter);
                    }
                } else {
                    continue;
                }
            } else {
                // Retired.
                return None;
            }

            // Lastly, try to find a key in any child.
            for i in ArrayIter::new(&self.children) {
                let child_ptr = self.children.val(i).load(Acquire, guard);
                if let Some(child) = deref_unchecked(child_ptr) {
                    if let Some(iter) = child.approximate::<_, LE>(key, guard) {
                        return Some(iter);
                    }
                }
            }

            if unbounded_ptr == self.unbounded_child.load(Acquire, guard)
                && self.children.validate(metadata)
            {
                // All the children are empty or retired.
                return None;
            }
        }
    }

    /// Inserts a key-value pair.
    #[inline]
    pub(super) fn insert<P: LockPager, const UPSERT: bool>(
        &self,
        mut key: K,
        mut val: V,
        pager: &mut P,
        private_collector: &PrivateCollector,
        guard: &Guard,
    ) -> Result<InsertResult<K, V>, (K, V)> {
        loop {
            let (child, metadata) = self.children.min_greater_equal(&key);
            if let Some(child) = child {
                let child_ptr = child.load(Acquire, guard);
                if let Some(child_ref) = deref_unchecked(child_ptr) {
                    if self.children.validate(metadata) {
                        let insert_result = child_ref.insert::<P, UPSERT>(
                            key,
                            val,
                            pager,
                            private_collector,
                            guard,
                        )?;
                        match insert_result {
                            InsertResult::Success | InsertResult::Duplicate(..) => {
                                return Ok(insert_result);
                            }
                            InsertResult::Full(k, v) => {
                                match self.split_node(
                                    child_ptr,
                                    child,
                                    pager,
                                    private_collector,
                                    guard,
                                ) {
                                    Ok(true) => (key, val) = (k, v),
                                    Ok(false) => return Ok(InsertResult::Full(k, v)),
                                    Err(()) => return Err((k, v)),
                                }
                            }
                        }
                    }
                }
                // It is not a hot loop - see `Array::validate`.
                continue;
            }
            let unbounded_ptr = self.unbounded_child.load(Acquire, guard);
            if let Some(unbounded) = deref_unchecked(unbounded_ptr) {
                if self.children.validate(metadata) {
                    let insert_result =
                        unbounded.insert::<P, UPSERT>(key, val, pager, private_collector, guard)?;
                    match insert_result {
                        InsertResult::Success | InsertResult::Duplicate(..) => {
                            return Ok(insert_result);
                        }
                        InsertResult::Full(k, v) => {
                            match self.split_node(
                                unbounded_ptr,
                                &self.unbounded_child,
                                pager,
                                private_collector,
                                guard,
                            ) {
                                Ok(true) => (key, val) = (k, v),
                                Ok(false) => return Ok(InsertResult::Full(k, v)),
                                Err(()) => return Err((k, v)),
                            }
                        }
                    }
                }
                continue;
            }
            return Ok(InsertResult::Full(key, val));
        }
    }

    /// Removes an entry associated with the given key.
    ///
    /// # Errors
    ///
    /// Returns an error if a retry is required.
    #[inline]
    pub(super) fn remove_if<Q, F: FnMut(&V) -> bool, P>(
        &self,
        key: &Q,
        condition: &mut F,
        pager: &mut P,
        private_collector: &PrivateCollector,
        guard: &Guard,
    ) -> Result<RemoveResult, ()>
    where
        Q: Comparable<K> + ?Sized,
        P: LockPager,
    {
        loop {
            let (child, metadata) = self.children.min_greater_equal(key);
            if let Some(child) = child {
                if let Some(child) = deref_unchecked(child.load(Acquire, guard)) {
                    if self.children.validate(metadata) {
                        let result =
                            child.remove_if(key, condition, pager, private_collector, guard)?;
                        if result == RemoveResult::Retired {
                            return Ok(self.post_remove(None, private_collector, guard).1);
                        }
                        return Ok(result);
                    }
                }
                // It is not a hot loop - see `Array::validate`.
                continue;
            }
            if let Some(unbounded) = deref_unchecked(self.unbounded_child.load(Acquire, guard)) {
                if self.children.validate(metadata) {
                    let result =
                        unbounded.remove_if(key, condition, pager, private_collector, guard)?;
                    if result == RemoveResult::Retired {
                        return Ok(self.post_remove(None, private_collector, guard).1);
                    }
                    return Ok(result);
                }
                continue;
            }
            return Ok(RemoveResult::Fail);
        }
    }

    /// Removes a range of entries.
    ///
    /// Returns the number of remaining children.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    #[inline]
    pub(super) fn remove_range<'g, Q, R: RangeBounds<Q>, P: LockPager>(
        &self,
        range: &R,
        start_unbounded: bool,
        valid_lower_max_leaf: Option<&'g Leaf<K, V>>,
        valid_upper_min_node: Option<&'g Node<K, V>>,
        pager: &mut P,
        private_collector: &PrivateCollector,
        guard: &'g Guard,
    ) -> Result<usize, ()>
    where
        Q: Comparable<K> + ?Sized,
    {
        debug_assert!(valid_lower_max_leaf.is_none() || start_unbounded);
        debug_assert!(valid_lower_max_leaf.is_none() || valid_upper_min_node.is_none());

        let locker = if pager.try_acquire::<false>(&self.lock)? {
            Locker { node: self }
        } else {
            // The internal node was retired: retry.
            return Err(());
        };

        let (Some(_locker), _) = self.post_remove(Some(locker), private_collector, guard) else {
            // The locker was consumed, meaning that the node was just retired.
            return Err(());
        };

        let mut current_state = RemoveRangeState::Below;
        let mut num_children = 1;
        let mut lower_border = None;
        let mut upper_border = None;

        for pos in ArrayIter::new(&self.children) {
            let key = self.children.key(pos);
            let node = self.children.val(pos);
            current_state = current_state.next(key, range, start_unbounded);
            match current_state {
                RemoveRangeState::Below => {
                    num_children += 1;
                }
                RemoveRangeState::MaybeBelow => {
                    debug_assert!(!start_unbounded);
                    num_children += 1;
                    lower_border.replace((Some(pos), node));
                }
                RemoveRangeState::FullyContained => {
                    // There can be another thread inserting keys into the node, and this may
                    // render those concurrent operations completely ineffective.
                    self.children
                        .remove_unchecked(self.children.metadata(), pos);
                    let node_ptr = node.load(Acquire, guard);
                    node.store(RawPtr::null(), Release);
                    retire::<(K, V), _>(node_ptr, private_collector, guard);
                }
                RemoveRangeState::MaybeAbove => {
                    if valid_upper_min_node.is_some() {
                        // `valid_upper_min_node` is not in this sub-tree.
                        self.children
                            .remove_unchecked(self.children.metadata(), pos);
                        let node_ptr = node.load(Acquire, guard);
                        node.store(RawPtr::null(), Release);
                        retire::<(K, V), _>(node_ptr, private_collector, guard);
                    } else {
                        num_children += 1;
                        upper_border.replace(node);
                    }
                    break;
                }
            }
        }

        // Now, examine the unbounded child.
        match current_state {
            RemoveRangeState::Below => {
                // The unbounded child is the only child, or all the children are below the range.
                debug_assert!(lower_border.is_none() && upper_border.is_none());
                if valid_upper_min_node.is_some() {
                    lower_border.replace((None, &self.unbounded_child));
                } else {
                    upper_border.replace(&self.unbounded_child);
                }
            }
            RemoveRangeState::MaybeBelow => {
                debug_assert!(!start_unbounded);
                debug_assert!(lower_border.is_some() && upper_border.is_none());
                upper_border.replace(&self.unbounded_child);
            }
            RemoveRangeState::FullyContained => {
                debug_assert!(upper_border.is_none());
                upper_border.replace(&self.unbounded_child);
            }
            RemoveRangeState::MaybeAbove => {
                debug_assert!(upper_border.is_some());
            }
        }

        if let Some(lower_leaf) = valid_lower_max_leaf {
            // It is currently in the middle of a recursive call: pass `lower_leaf` to connect leaves.
            debug_assert!(start_unbounded && lower_border.is_none() && upper_border.is_some());
            if let Some(upper_node) =
                upper_border.and_then(|n| deref_unchecked(n.load(Acquire, guard)))
            {
                upper_node.remove_range(
                    range,
                    true,
                    Some(lower_leaf),
                    None,
                    pager,
                    private_collector,
                    guard,
                )?;
            }
        } else if let Some(upper_node) = valid_upper_min_node {
            // Pass `upper_node` to the lower leaf to connect leaves, so that this method can be
            // recursively invoked on `upper_node`.
            debug_assert!(lower_border.is_some());
            if let Some((Some(pos), lower_node)) = lower_border {
                self.children
                    .remove_unchecked(self.children.metadata(), pos);
                let retired = self.unbounded_child.load(Acquire, guard);
                self.unbounded_child
                    .store(lower_node.load(Acquire, guard), Release);
                lower_node.store(RawPtr::null(), Release);
                retire::<(K, V), _>(retired, private_collector, guard);
            }
            if let Some(lower_node) = deref_unchecked(self.unbounded_child.load(Acquire, guard)) {
                lower_node.remove_range(
                    range,
                    start_unbounded,
                    None,
                    Some(upper_node),
                    pager,
                    private_collector,
                    guard,
                )?;
            }
        } else {
            let lower_node = lower_border.and_then(|n| deref_unchecked(n.1.load(Acquire, guard)));
            let upper_node = upper_border.and_then(|n| deref_unchecked(n.load(Acquire, guard)));
            match (lower_node, upper_node) {
                (_, None) => (),
                (None, Some(upper_node)) => {
                    upper_node.remove_range(
                        range,
                        start_unbounded,
                        None,
                        None,
                        pager,
                        private_collector,
                        guard,
                    )?;
                }
                (Some(lower_node), Some(upper_node)) => {
                    debug_assert!(!ptr::eq(lower_node, upper_node));
                    lower_node.remove_range(
                        range,
                        start_unbounded,
                        None,
                        Some(upper_node),
                        pager,
                        private_collector,
                        guard,
                    )?;
                }
            }
        }

        Ok(num_children)
    }

    /// Splits a full node.
    ///
    /// Returns `false` if the parent node needs to be split.
    ///
    /// # Errors
    ///
    /// Returns an error if locking failed or the full internal node was changed.
    #[allow(clippy::too_many_lines)]
    pub(super) fn split_node<P: LockPager>(
        &self,
        target_ptr: RawPtr<Node<K, V>>,
        target_ref: &AtomicRaw<Node<K, V>>,
        pager: &mut P,
        private_collector: &PrivateCollector,
        guard: &Guard,
    ) -> Result<bool, ()> {
        let Some(locker) = Locker::try_lock(self) else {
            if self.is_retired() {
                // Let the parent node clean up this node.
                return Ok(false);
            } else if pager.try_wait::<false>(&self.lock) {
                // Do not wait-and-acquire the lock as it is most likely that the node has already
                // been split by the time it acquires the lock.
                return Ok(true);
            }
            return Err(());
        };
        if target_ptr != target_ref.load(Relaxed, guard) {
            return Err(());
        }

        let is_full = self.children.is_full();
        match unwrap_unchecked(deref_unchecked(target_ptr)) {
            Node::Internal(target) => {
                let target_locker = if pager.try_acquire::<false>(&target.lock)? {
                    Locker { node: target }
                } else {
                    // The target node was retired.
                    if self.post_remove(Some(locker), private_collector, guard).1
                        == RemoveResult::Success
                    {
                        return Ok(true);
                    }
                    return Err(());
                };

                let mut low_key_node = None;
                let mut high_key_node = None;
                let mut boundary_node = None;
                let exit_guard = ExitGuard::new((), |()| target.children.unfreeze());
                if !target.children.distribute::<_, _, true>(
                    #[inline]
                    |boundary, len, _| {
                        // E.g., `boundary == 3, len == 3 (+ unbounded)`, then `low_i` can be as
                        // large as `2`, and the unbounded child goes to `high_key_node`.
                        if (boundary as usize) < (len + 1) && is_full {
                            return false;
                        }
                        true
                    },
                    |k, v, boundary, i| match i.cmp(&boundary) {
                        Ordering::Less => {
                            let low_key_internal_node =
                                low_key_node.get_or_insert_with(|| unsafe {
                                    Owned::new_with_unchecked(Node::new_internal_node_frozen)
                                });
                            let Node::Internal(low_key_internal_node) =
                                low_key_internal_node.as_ref()
                            else {
                                undefined();
                            };
                            low_key_internal_node.children.insert_unchecked(
                                snapshot(k),
                                AtomicRaw::new(v.load(Acquire, guard)),
                                i,
                            );
                        }
                        Ordering::Equal => {
                            debug_assert!(!is_full);
                            boundary_node
                                .replace((ManuallyDrop::new(snapshot(k)), v.load(Acquire, guard)));
                        }
                        Ordering::Greater => {
                            debug_assert!(!is_full);
                            let high_key_node = high_key_node.get_or_insert_with(|| unsafe {
                                Owned::new_with_unchecked(Node::new_internal_node_frozen)
                            });
                            let Node::Internal(high_key_internal_node) = high_key_node.as_ref()
                            else {
                                undefined();
                            };
                            high_key_internal_node.children.insert_unchecked(
                                snapshot(k),
                                AtomicRaw::new(v.load(Acquire, guard)),
                                i - boundary - 1,
                            );
                        }
                    },
                ) {
                    return Ok(false);
                }

                let low_key_node = low_key_node.unwrap_or_else(|| unsafe {
                    Owned::new_with_unchecked(Node::new_internal_node_frozen)
                });
                let Node::Internal(low_key_internal_node) = low_key_node.as_ref() else {
                    undefined();
                };

                if let Some((boundary_key, boundary_node_ptr)) = boundary_node {
                    debug_assert!(!boundary_node_ptr.is_null());

                    let high_key_node = high_key_node.unwrap_or_else(|| unsafe {
                        Owned::new_with_unchecked(Node::new_internal_node_frozen)
                    });
                    let Node::Internal(high_key_internal_node) = high_key_node.as_ref() else {
                        undefined();
                    };

                    // New nodes now own the children.
                    low_key_internal_node.children.unfreeze();
                    high_key_internal_node.children.unfreeze();

                    low_key_internal_node
                        .unbounded_child
                        .store(boundary_node_ptr, Relaxed);
                    let target_unbounded_ptr = target.unbounded_child.load(Acquire, guard);
                    debug_assert!(!target_unbounded_ptr.is_null());

                    high_key_internal_node
                        .unbounded_child
                        .store(target_unbounded_ptr, Relaxed);

                    let result = self.children.insert::<false>(
                        ManuallyDrop::into_inner(boundary_key),
                        AtomicRaw::new(low_key_node.into_raw()),
                    );
                    debug_assert!(matches!(result, InsertResult::Success));
                    target_ref.store(high_key_node.into_raw(), Release);
                } else {
                    // `low_key_internal_node` now owns the children.
                    low_key_internal_node.children.unfreeze();
                    debug_assert!(high_key_node.is_none());

                    // The target will be replaced with `low_key_node`.
                    let target_unbounded_ptr = target.unbounded_child.load(Acquire, guard);
                    low_key_internal_node
                        .unbounded_child
                        .store(target_unbounded_ptr, Relaxed);
                    target_ref.store(low_key_node.into_raw(), Release);
                }

                // Ownership of entries has been transferred to the new internal nodes.
                exit_guard.forget();
                target_locker.unlock_retire();
            }
            Node::Leaf(target) => {
                let target_locker = if pager.try_acquire::<false>(&target.lock)? {
                    LeafNodeLocker { node: target }
                } else {
                    // The target node was retired.
                    if self.post_remove(Some(locker), private_collector, guard).1
                        == RemoveResult::Success
                    {
                        return Ok(true);
                    }
                    return Err(());
                };

                let mut low_key_node = None;
                let mut high_key_node = None;
                let mut boundary_node = None;
                let exit_guard = ExitGuard::new((), |()| target.children.unfreeze());
                if !target.children.distribute::<_, _, true>(
                    #[inline]
                    |boundary, len, _| {
                        // E.g., `boundary == 3, len == 3 (+ unbounded)`, then `low_i` can be as
                        // large as `2`, and the unbounded child goes to `high_key_node`.
                        if (boundary as usize) < (len + 1) && is_full {
                            return false;
                        }
                        true
                    },
                    |k, v, boundary, i| match i.cmp(&boundary) {
                        Ordering::Less => {
                            let low_key_node = low_key_node.get_or_insert_with(|| unsafe {
                                Owned::new_with_unchecked(Node::new_leaf_node_frozen)
                            });
                            let Node::Leaf(low_key_leaf_node) = low_key_node.as_ref() else {
                                undefined();
                            };
                            low_key_leaf_node.children.insert_unchecked(
                                snapshot(k),
                                AtomicRaw::new(v.load(Acquire, guard)),
                                i,
                            );
                        }
                        Ordering::Equal => {
                            debug_assert!(!is_full);
                            boundary_node
                                .replace((ManuallyDrop::new(snapshot(k)), v.load(Acquire, guard)));
                        }
                        Ordering::Greater => {
                            debug_assert!(!is_full);
                            let high_key_node = high_key_node.get_or_insert_with(|| unsafe {
                                Owned::new_with_unchecked(Node::new_leaf_node_frozen)
                            });
                            let Node::Leaf(high_key_leaf_node) = high_key_node.as_ref() else {
                                undefined();
                            };
                            high_key_leaf_node.children.insert_unchecked(
                                snapshot(k),
                                AtomicRaw::new(v.load(Acquire, guard)),
                                i - boundary - 1,
                            );
                        }
                    },
                ) {
                    return Ok(false);
                }

                let low_key_node = low_key_node.unwrap_or_else(|| unsafe {
                    Owned::new_with_unchecked(Node::new_leaf_node_frozen)
                });
                let Node::Leaf(low_key_leaf_node) = low_key_node.as_ref() else {
                    undefined();
                };

                if let Some((boundary_key, boundary_leaf_node_ptr)) = boundary_node {
                    debug_assert!(!boundary_leaf_node_ptr.is_null());

                    let high_key_node = high_key_node.unwrap_or_else(|| unsafe {
                        Owned::new_with_unchecked(Node::new_leaf_node_frozen)
                    });
                    let Node::Leaf(high_key_leaf_node) = high_key_node.as_ref() else {
                        undefined();
                    };

                    // New nodes now own the children.
                    low_key_leaf_node.children.unfreeze();
                    high_key_leaf_node.children.unfreeze();

                    let target_unbounded_ptr = target.unbounded_child.load(Acquire, guard);
                    debug_assert!(!target_unbounded_ptr.is_null());

                    high_key_leaf_node
                        .unbounded_child
                        .store(target_unbounded_ptr, Relaxed);

                    low_key_leaf_node
                        .unbounded_child
                        .store(boundary_leaf_node_ptr, Relaxed);

                    let result = self.children.insert::<false>(
                        ManuallyDrop::into_inner(boundary_key),
                        AtomicRaw::new(low_key_node.into_raw()),
                    );
                    debug_assert!(matches!(result, InsertResult::Success));
                    target_ref.store(high_key_node.into_raw(), Release);
                } else {
                    // `low_key_leaf_node` now owns the children.
                    low_key_leaf_node.children.unfreeze();
                    debug_assert!(high_key_node.is_none());

                    // The target will be replaced with `low_key_node`.
                    let target_unbounded_ptr = target.unbounded_child.load(Acquire, guard);
                    low_key_leaf_node
                        .unbounded_child
                        .store(target_unbounded_ptr, Relaxed);
                    target_ref.store(low_key_node.into_raw(), Release);
                }

                // Ownership of entries has been transferred to the new leaf nodes.
                exit_guard.forget();
                target_locker.unlock_retire();
            }
        }

        // `drop` never calls `V::drop`, therefore checking `K` only is sufficient.
        retire::<K, _>(target_ptr, private_collector, guard);

        Ok(true)
    }

    /// Tries to delete retired nodes after a successful removal of an entry.
    fn post_remove<'n>(
        &'n self,
        locker: Option<Locker<'n, K, V>>,
        private_collector: &PrivateCollector,
        guard: &Guard,
    ) -> (Option<Locker<'n, K, V>>, RemoveResult) {
        let Some(lock) = locker.or_else(|| Locker::try_lock(self)) else {
            if self.is_retired() {
                return (None, RemoveResult::Retired);
            }
            return (None, RemoveResult::Success);
        };

        let mut max_key_entry = None;
        for pos in ArrayIter::new(&self.children) {
            let node = self.children.val(pos);
            let node_ptr = node.load(Acquire, guard);
            if unwrap_unchecked(deref_unchecked(node_ptr)).is_retired() {
                let result = self
                    .children
                    .remove_unchecked(self.children.metadata(), pos);
                debug_assert_ne!(result, RemoveResult::Fail);
                node.store(RawPtr::null(), Release);

                // Once the key is removed, it is safe to deallocate the node as the validation
                // loop ensures the absence of readers.
                retire::<K, _>(node_ptr, private_collector, guard);
            } else {
                max_key_entry.replace((node, pos));
            }
        }

        // The unbounded node is replaced with the maximum key node if retired.
        let unbounded_ptr = self.unbounded_child.load(Acquire, guard);
        let fully_empty = if let Some(unbounded) = deref_unchecked(unbounded_ptr) {
            if unbounded.is_retired() {
                if let Some((max_key_child, pos)) = max_key_entry {
                    self.unbounded_child
                        .store(max_key_child.load(Acquire, guard), Release);
                    retire::<K, _>(unbounded_ptr, private_collector, guard);
                    self.children
                        .remove_unchecked(self.children.metadata(), pos);
                    max_key_child.store(RawPtr::null(), Release);
                    false
                } else {
                    self.unbounded_child.store(RawPtr::null(), Release);
                    retire::<K, _>(unbounded_ptr, private_collector, guard);
                    true
                }
            } else {
                false
            }
        } else {
            true
        };

        if fully_empty {
            lock.unlock_retire();
            (None, RemoveResult::Retired)
        } else {
            (Some(lock), RemoveResult::Success)
        }
    }
}

impl<K, V> fmt::Debug for InternalNode<K, V>
where
    K: Clone + fmt::Debug + Ord,
    V: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = Guard::new();
        f.write_str("InternalNode { ")?;
        let mut state = (false, false);
        self.children.for_each_all(
            |frozen, retired| {
                state.0 = frozen;
                state.1 = retired;
                true
            },
            |i, rank, entry, removed| {
                if let Some((k, l)) = entry {
                    if let Some(l) = deref_unchecked(l.load(Acquire, &guard)) {
                        write!(f, "{i}: ({k:?}, {rank}, removed: {removed}, {l:?}), ")?;
                    } else {
                        write!(f, "{i}: ({k:?}, {rank}, removed: {removed}, null), ")?;
                    }
                }
                Ok(())
            },
        )?;
        if let Some(unbounded) = deref_unchecked(self.unbounded_child.load(Acquire, &guard)) {
            write!(f, "unbounded: {unbounded:?}, ")?;
        } else {
            write!(f, "unbounded: null, ")?;
        }
        write!(f, "frozen: {}, ", state.0)?;
        write!(f, "retired: {}", state.1)?;
        f.write_str(" }")
    }
}

impl<K, V> Drop for InternalNode<K, V> {
    #[inline]
    fn drop(&mut self) {
        // Need to manually drop each node.
        self.children.for_each_pos(
            #[inline]
            |frozen| {
                if frozen {
                    // This internal node has no ownership of any nodes.
                    return false;
                }
                drop_in_place(self.unbounded_child.load(Acquire, fake_ref(self)));
                true
            },
            #[inline]
            |pos| {
                drop_in_place(self.children.val(pos).load(Acquire, fake_ref(self)));
            },
        );
    }
}

impl<'n, K, V> Locker<'n, K, V> {
    /// Acquires exclusive lock on the [`InternalNode`].
    #[inline]
    pub(super) fn try_lock(internal_node: &'n InternalNode<K, V>) -> Option<Locker<'n, K, V>> {
        if internal_node.lock.try_lock() {
            Some(Locker {
                node: internal_node,
            })
        } else {
            None
        }
    }

    /// Retires the leaf node by poisoning the lock.
    #[inline]
    pub(super) fn unlock_retire(self) {
        self.node.lock.poison_lock();
        forget(self);
    }
}

impl<K, V> Drop for Locker<'_, K, V> {
    #[inline]
    fn drop(&mut self) {
        self.node.lock.release_lock();
    }
}

#[cfg(not(feature = "loom"))]
#[cfg(test)]
mod test {
    use super::*;
    use std::sync::{Arc, atomic::AtomicBool};
    use tokio::sync::Barrier;

    fn new_level_3_node() -> InternalNode<usize, usize> {
        InternalNode {
            unbounded_child: AtomicRaw::new(
                Owned::new(Node::Internal(InternalNode {
                    unbounded_child: AtomicRaw::new(Owned::new(Node::new_leaf_node()).into_raw()),
                    children: Array::new(),
                    lock: Lock::default(),
                }))
                .into_raw(),
            ),
            children: Array::new(),
            lock: Lock::default(),
        }
    }

    #[test]
    fn bulk() {
        let private_collector = PrivateCollector::new();
        let internal_node = new_level_3_node();
        let guard = Guard::new();
        assert_eq!(internal_node.depth(1, &guard), 3);

        let data_size = if cfg!(miri) { 256 } else { 8192 };
        for k in 0..data_size {
            match internal_node.insert::<(), false>(k, k, &mut (), &private_collector, &guard) {
                Ok(result) => match result {
                    InsertResult::Success => {
                        assert_eq!(internal_node.search_entry(&k, &guard), Some((&k, &k)));
                    }
                    InsertResult::Full(_, _) => {
                        for j in 0..k {
                            assert_eq!(internal_node.search_entry(&j, &guard), Some((&j, &j)));
                            if j == k - 1 {
                                assert!(matches!(
                                    internal_node.remove_if(
                                        &j,
                                        &mut |_| true,
                                        &mut (),
                                        &private_collector,
                                        &guard
                                    ),
                                    Ok(RemoveResult::Retired)
                                ));
                            } else {
                                assert!(
                                    internal_node
                                        .remove_if(
                                            &j,
                                            &mut |_| true,
                                            &mut (),
                                            &private_collector,
                                            &guard
                                        )
                                        .is_ok(),
                                );
                            }
                            assert_eq!(internal_node.search_entry(&j, &guard), None);
                        }
                        break;
                    }
                    InsertResult::Duplicate(..) => unreachable!(),
                },
                Err((k, v)) => {
                    let result = internal_node.insert::<(), false>(
                        k,
                        v,
                        &mut (),
                        &private_collector,
                        &guard,
                    );
                    assert!(result.is_ok());
                    assert_eq!(internal_node.search_entry(&k, &guard), Some((&k, &k)));
                }
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn parallel() {
        let num_tasks = 8;
        let workload_size = 64;
        let private_collector = Arc::new(PrivateCollector::new());
        let barrier = Arc::new(Barrier::new(num_tasks));
        for _ in 0..64 {
            let internal_node = Arc::new(new_level_3_node());
            assert!(
                internal_node
                    .insert::<(), false>(
                        usize::MAX,
                        usize::MAX,
                        &mut (),
                        &private_collector,
                        &Guard::new()
                    )
                    .is_ok()
            );
            let mut task_handles = Vec::with_capacity(num_tasks);
            for task_id in 0..num_tasks {
                let private_collector_clone = private_collector.clone();
                let barrier_clone = barrier.clone();
                let internal_node_clone = internal_node.clone();
                task_handles.push(tokio::task::spawn(async move {
                    barrier_clone.wait().await;
                    let guard = Guard::new();
                    let mut max_key = None;
                    let range = (task_id * workload_size)..((task_id + 1) * workload_size);
                    for id in range.clone() {
                        loop {
                            if let Ok(r) = internal_node_clone.insert::<(), false>(
                                id,
                                id,
                                &mut (),
                                &private_collector_clone,
                                &guard,
                            ) {
                                match r {
                                    InsertResult::Success => {
                                        match internal_node_clone.insert::<(), false>(
                                            id,
                                            id,
                                            &mut (),
                                            &private_collector_clone,
                                            &guard,
                                        ) {
                                            Ok(InsertResult::Duplicate(..)) | Err(_) => (),
                                            _ => unreachable!(),
                                        }
                                        break;
                                    }
                                    InsertResult::Full(..) => {
                                        max_key.replace(id);
                                        break;
                                    }
                                    InsertResult::Duplicate(..) => unreachable!(),
                                }
                            }
                        }
                        if max_key.is_some() {
                            break;
                        }
                    }
                    for id in range.clone() {
                        if max_key == Some(id) {
                            break;
                        }
                        assert_eq!(
                            internal_node_clone.search_entry(&id, &guard),
                            Some((&id, &id))
                        );
                    }
                    for id in range {
                        if max_key == Some(id) {
                            break;
                        }
                        loop {
                            if let Ok(r) = internal_node_clone.remove_if(
                                &id,
                                &mut |_| true,
                                &mut (),
                                &private_collector_clone,
                                &guard,
                            ) {
                                match r {
                                    RemoveResult::Success | RemoveResult::Fail => break,
                                    RemoveResult::Frozen | RemoveResult::Retired => unreachable!(),
                                }
                            }
                        }
                        assert!(internal_node_clone.search_entry(&id, &guard).is_none());
                        if let Ok(RemoveResult::Success) = internal_node_clone.remove_if(
                            &id,
                            &mut |_| true,
                            &mut (),
                            &private_collector_clone,
                            &guard,
                        ) {
                            unreachable!()
                        }
                    }
                }));
            }

            for r in futures::future::join_all(task_handles).await {
                assert!(r.is_ok());
            }
            assert!(
                internal_node
                    .remove_if(
                        &usize::MAX,
                        &mut |_| true,
                        &mut (),
                        &private_collector,
                        &Guard::new()
                    )
                    .is_ok()
            );
        }
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 16)]
    async fn durability() {
        let num_tasks = 8_usize;
        let num_iterations = 64;
        let workload_size = 64_usize;
        let private_collector = Arc::new(PrivateCollector::new());
        for k in 0..64 {
            let fixed_point = k * 16;
            for _ in 0..=num_iterations {
                let barrier = Arc::new(Barrier::new(num_tasks));
                let internal_node = Arc::new(new_level_3_node());
                let inserted: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
                let mut task_handles = Vec::with_capacity(num_tasks);
                for _ in 0..num_tasks {
                    let private_collector_clone = private_collector.clone();
                    let barrier_clone = barrier.clone();
                    let internal_node_clone = internal_node.clone();
                    let inserted_clone = inserted.clone();
                    task_handles.push(tokio::spawn(async move {
                        {
                            barrier_clone.wait().await;
                            let guard = Guard::new();
                            if let Ok(InsertResult::Success) = internal_node_clone
                                .insert::<(), false>(
                                    fixed_point,
                                    fixed_point,
                                    &mut (),
                                    &private_collector_clone,
                                    &guard,
                                )
                            {
                                assert!(!inserted_clone.swap(true, Relaxed));
                            }
                            assert_eq!(
                                internal_node_clone
                                    .search_entry(&fixed_point, &guard)
                                    .unwrap(),
                                (&fixed_point, &fixed_point)
                            );
                        }
                        {
                            barrier_clone.wait().await;
                            let guard = Guard::new();
                            for i in 0..workload_size {
                                if i != fixed_point {
                                    let result = internal_node_clone.insert::<(), false>(
                                        i,
                                        i,
                                        &mut (),
                                        &private_collector_clone,
                                        &guard,
                                    );
                                    drop(result);
                                }
                                assert_eq!(
                                    internal_node_clone
                                        .search_entry(&fixed_point, &guard)
                                        .unwrap(),
                                    (&fixed_point, &fixed_point)
                                );
                            }
                            for i in 0..workload_size {
                                let max_iter = internal_node_clone
                                    .approximate::<_, true>(&fixed_point, &guard)
                                    .unwrap();
                                assert!(*max_iter.get().unwrap().0 <= fixed_point);
                                let mut min_iter = internal_node_clone.min(&guard).unwrap();
                                if let Some((f, v)) = min_iter.next() {
                                    assert_eq!(*f, *v);
                                    assert!(*f <= fixed_point);
                                } else {
                                    let (f, v) = min_iter.jump(&guard).unwrap();
                                    assert_eq!(*f, *v);
                                    assert!(*f <= fixed_point);
                                }
                                let _result = internal_node_clone.remove_if(
                                    &i,
                                    &mut |v| *v != fixed_point,
                                    &mut (),
                                    &private_collector_clone,
                                    &guard,
                                );
                                assert_eq!(
                                    internal_node_clone
                                        .search_entry(&fixed_point, &guard)
                                        .unwrap(),
                                    (&fixed_point, &fixed_point)
                                );
                            }
                        }
                    }));
                }
                for r in futures::future::join_all(task_handles).await {
                    assert!(r.is_ok());
                }
                assert!((*inserted).load(Relaxed));
            }
        }
    }
}
