//! [`TreeIndex`] is a read-optimized asynchronous/concurrent B-plus tree.

mod internal_node;
mod leaf;
mod leaf_node;
mod node;

use std::fmt;
use std::future::Future;
use std::iter::FusedIterator;
use std::marker::PhantomData;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::ops::RangeBounds;
use std::panic::UnwindSafe;
use std::pin::pin;
use std::sync::atomic::Ordering::{AcqRel, Acquire};

use sdd::{AtomicRaw, PrivateCollector, RawPtr};

use super::utils::{
    AsyncPager, deref_unchecked, drop_in_place, fake_ref, get_owned, is_known_immutable, likely,
    retire, undefined,
};
use super::{Comparable, Guard};
use leaf::Iter as LeafIter;
use leaf::RevIter as LeafRevIter;
use leaf::{InsertResult, Leaf, RemoveResult};
use node::Node;

/// Scalable asynchronous/concurrent B-plus tree.
///
/// [`TreeIndex`] is an asynchronous/concurrent B-plus tree variant optimized for read operations.
/// Lock-free read operations, such as iteration over entries, are neither blocked nor interrupted by
/// other threads or tasks. Write operations, such as insert and remove, do not block if structural
/// changes are not required.
///
/// ## Note
///
/// Individual [`TreeIndex`] operations are linearizable, but iteration does not provide an atomic
/// snapshot. [`Iter`] and [`Range`] may observe concurrent insertions and removals.
///
/// ## The key features of [`TreeIndex`]
///
/// * Lock-free read: [`peek`](Self::peek), [`peek_with`](Self::peek_with), and scan operations are
///   never blocked and do not modify shared data.
/// * Near lock-free write: write operations do not block unless a structural change is needed.
/// * No busy waiting: each node has a wait queue to avoid spinning.
/// * Immutability: the data in the container is immutable until it becomes unreachable.
///
/// ## The key statistics for [`TreeIndex`]
///
/// * The maximum number of entries that a leaf can contain: 15 on 64-bit targets, 7 on 32-bit targets.
/// * The maximum number of leaves or child nodes a node can contain: 16 on 64-bit targets,
///   8 on 32-bit targets.
///
/// ## Locking behavior
///
/// Read access through [`peek`](Self::peek), [`peek_with`](Self::peek_with), and iteration is
/// lock-free and non-blocking. [`read_async`](Self::read_async) and [`read_sync`](Self::read_sync)
/// acquire a shared lock unless both the key and value types are primitive types or recognized
/// immutable types defined in [`std`]. Write access to an entry is also lock-free and non-blocking
/// as long as no structural changes are required. However, when nodes are split or merged by a
/// write operation, other write operations on keys in the affected range are blocked.
///
/// ### Synchronous methods in an asynchronous code block
///
/// It is generally not recommended to use blocking methods, such as [`TreeIndex::insert_sync`], in
/// an asynchronous code block or [`poll`](std::future::Future::poll), since it may lead to
/// deadlocks or performance degradation.
///
/// ### Unwind safety
///
/// Panics in user-specified code, including `K::drop` and `V::drop`, do not compromise the memory
/// safety or structural consistency of [`TreeIndex`]. A panic in user-defined `K::drop` or `V::drop`
/// during unwinding from another user-code panic or memory allocation failure may cause a double
/// panic and abort the process.
pub struct TreeIndex<K, V> {
    root: AtomicRaw<Node<K, V>>,
    private_collector: PrivateCollector,
}

/// An iterator over the entries of a [`TreeIndex`].
pub struct Iter<'t, K, V> {
    root: &'t AtomicRaw<Node<K, V>>,
    forward: Option<LeafIter<'t, K, V>>,
    backward: Option<LeafRevIter<'t, K, V>>,
    guard: Option<&'t Guard>,
}

/// An iterator over a sub-range of entries in a [`TreeIndex`].
pub struct Range<'t, K, V, Q: ?Sized, R: RangeBounds<Q>> {
    root: &'t AtomicRaw<Node<K, V>>,
    forward: Option<LeafIter<'t, K, V>>,
    backward: Option<LeafRevIter<'t, K, V>>,
    bounds: R,
    check_upper_bound: bool,
    check_lower_bound: bool,
    guard: Option<&'t Guard>,
    query: PhantomData<fn() -> Q>,
}

/// Proximity of the [`Iter`] to the key passed to [`TreeIndex::locate`].
pub enum Proximity<'t, K, V> {
    /// [`Iter`] that points to the exact key.
    ///
    /// [`Iter::get`] returns the exact key.
    Exact(Iter<'t, K, V>),
    /// [`Iter`] that points to the closest smaller key and the closest larger key.
    ///
    /// [`Iter::get`] returns the closest smaller key, and [`Iter::get_back`] returns the closest
    /// larger key.
    Between(Iter<'t, K, V>),
    /// [`Iter`] that points to the closest smaller key.
    ///
    /// The [`TreeIndex`] does not contain any larger keys than the specified key, and
    /// [`Iter::get_back`] returns the closest smaller key.
    Smaller(Iter<'t, K, V>),
    /// [`Iter`] that points to the closest larger key.
    ///
    /// The [`TreeIndex`] does not contain any smaller keys than the specified key, and
    /// [`Iter::get`] returns the closest larger key.
    Larger(Iter<'t, K, V>),
    /// The [`TreeIndex`] is empty.
    Empty,
}

impl<K, V> TreeIndex<K, V> {
    /// Creates an empty [`TreeIndex`].
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    /// ```
    #[cfg(not(feature = "loom"))]
    #[inline]
    #[must_use]
    pub const fn new() -> Self {
        Self {
            root: AtomicRaw::null(),
            private_collector: PrivateCollector::new(),
        }
    }

    /// Creates an empty [`TreeIndex`].
    #[cfg(feature = "loom")]
    #[inline]
    #[must_use]
    pub fn new() -> Self {
        Self {
            root: AtomicRaw::null(),
            private_collector: PrivateCollector::new(),
        }
    }

    /// Clears the [`TreeIndex`].
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// treeindex.clear();
    /// assert_eq!(treeindex.len(), 0);
    /// ```
    #[inline]
    pub fn clear(&self) {
        let guard = Guard::new();
        retire::<(K, V), _>(
            self.root.swap(RawPtr::null(), Acquire, &guard),
            &self.private_collector,
            &guard,
        );
    }

    /// Returns the depth of the [`TreeIndex`].
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    /// assert_eq!(treeindex.depth(), 0);
    /// ```
    #[inline]
    #[must_use]
    pub fn depth(&self) -> usize {
        let guard = Guard::new();
        deref_unchecked(self.root.load(Acquire, &guard)).map_or(0, |root| root.depth(1, &guard))
    }
}

impl<K, V> TreeIndex<K, V>
where
    K: Clone + Ord,
{
    /// Inserts a key-value pair.
    ///
    /// # Errors
    ///
    /// Returns an error along with the supplied key-value pair if the key exists.
    ///
    /// # Examples
    ///
    /// ```
    /// use futures::executor::block_on;
    /// use scc::TreeIndex;
    ///
    /// block_on(async {
    ///     let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///     assert_eq!(treeindex.insert_async(1, 10).await, Ok(()));
    ///     assert_eq!(treeindex.insert_async(1, 11).await, Err((1, 11)));
    ///     assert_eq!(treeindex.peek_with(&1, |_, v| *v), Some(10));
    /// });
    /// ```
    #[allow(clippy::manual_async_fn)]
    #[inline]
    pub fn insert_async(&self, mut key: K, mut val: V) -> impl Future<Output = Result<(), (K, V)>> {
        // Capture arguments directly to reduce `Future` sizes.
        async move {
            let mut pinned_pager = pin!(AsyncPager::default());
            loop {
                {
                    let guard = Guard::new();
                    let root_ptr = self.root.load(Acquire, &guard);
                    if let Some(root) = deref_unchecked(root_ptr) {
                        match root.insert::<_, false>(
                            key,
                            val,
                            &self.private_collector,
                            &mut pinned_pager,
                            &guard,
                        ) {
                            Ok(r) => match r {
                                InsertResult::Success => return Ok(()),
                                InsertResult::Duplicate(k, v) => {
                                    return Err((k, v));
                                }
                                InsertResult::Full(k, v) => {
                                    (key, val) = (k, v);
                                    Node::split_root(
                                        root_ptr,
                                        &self.root,
                                        &self.private_collector,
                                        &mut pinned_pager,
                                        &guard,
                                    );
                                }
                            },
                            Err((k, v)) => (key, val) = (k, v),
                        }
                    } else {
                        let new_root_ptr = Node::new_leaf_node().into_raw();
                        if self
                            .root
                            .compare_exchange(RawPtr::null(), new_root_ptr, AcqRel, Acquire, &guard)
                            .is_err()
                        {
                            drop(get_owned(new_root_ptr));
                            continue;
                        }
                    }
                };
                pinned_pager.wait().await;
            }
        }
    }

    /// Inserts a key-value pair.
    ///
    /// # Errors
    ///
    /// Returns an error along with the supplied key-value pair if the key exists.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 10).is_ok());
    /// assert_eq!(treeindex.insert_sync(1, 11).err().unwrap(), (1, 11));
    /// assert_eq!(treeindex.peek_with(&1, |k, v| *v).unwrap(), 10);
    /// ```
    #[inline]
    pub fn insert_sync(&self, mut key: K, mut val: V) -> Result<(), (K, V)> {
        let guard = Guard::new();
        loop {
            let root_ptr = self.root.load(Acquire, &guard);
            if let Some(root) = deref_unchecked(root_ptr) {
                match root.insert::<(), false>(key, val, &self.private_collector, &mut (), &guard) {
                    Ok(r) => match r {
                        InsertResult::Success => return Ok(()),
                        InsertResult::Duplicate(k, v) => {
                            return Err((k, v));
                        }
                        InsertResult::Full(k, v) => {
                            (key, val) = (k, v);
                            Node::split_root(
                                root_ptr,
                                &self.root,
                                &self.private_collector,
                                &mut (),
                                &guard,
                            );
                        }
                    },
                    Err((k, v)) => (key, val) = (k, v),
                }
            } else {
                let new_root_ptr = Node::new_leaf_node().into_raw();
                if self
                    .root
                    .compare_exchange(RawPtr::null(), new_root_ptr, AcqRel, Acquire, &guard)
                    .is_err()
                {
                    drop(get_owned(new_root_ptr));
                }
            }
        }
    }

    /// Upserts a key-value pair.
    ///
    /// This operation does not perform an in-place update; instead, it atomically removes an
    /// existing entry associated with the specified key and inserts a new one.
    ///
    /// # Examples
    ///
    /// ```
    /// use futures::executor::block_on;
    /// use scc::TreeIndex;
    ///
    /// block_on(async {
    ///     let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///     treeindex.upsert_async(1, 10).await;
    ///     assert_eq!(treeindex.peek_with(&1, |_, v| *v), Some(10));
    ///     treeindex.upsert_async(1, 11).await;
    ///     assert_eq!(treeindex.peek_with(&1, |_, v| *v), Some(11));
    ///     assert_eq!(treeindex.len(), 1);
    /// });
    /// ```
    #[allow(clippy::manual_async_fn)]
    #[inline]
    pub fn upsert_async(&self, mut key: K, mut val: V) -> impl Future<Output = ()> {
        // Capture arguments directly to reduce `Future` sizes.
        async move {
            let mut pinned_pager = pin!(AsyncPager::default());
            loop {
                {
                    let guard = Guard::new();
                    let root_ptr = self.root.load(Acquire, &guard);
                    if let Some(root) = deref_unchecked(root_ptr) {
                        match root.insert::<_, true>(
                            key,
                            val,
                            &self.private_collector,
                            &mut pinned_pager,
                            &guard,
                        ) {
                            Ok(r) => match r {
                                InsertResult::Success => return,
                                InsertResult::Full(k, v) => {
                                    (key, val) = (k, v);
                                    Node::split_root(
                                        root_ptr,
                                        &self.root,
                                        &self.private_collector,
                                        &mut pinned_pager,
                                        &guard,
                                    );
                                }
                                InsertResult::Duplicate(..) => undefined(),
                            },
                            Err((k, v)) => (key, val) = (k, v),
                        }
                    } else {
                        let new_root_ptr = Node::new_leaf_node().into_raw();
                        if self
                            .root
                            .compare_exchange(RawPtr::null(), new_root_ptr, AcqRel, Acquire, &guard)
                            .is_err()
                        {
                            drop(get_owned(new_root_ptr));
                            continue;
                        }
                    }
                };
                pinned_pager.wait().await;
            }
        }
    }

    /// Upserts a key-value pair.
    ///
    /// This operation does not perform an in-place update; instead, it atomically removes an
    /// existing entry associated with the specified key and inserts a new one.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// treeindex.upsert_sync(1, 10);
    /// assert_eq!(treeindex.peek_with(&1, |k, v| *v).unwrap(), 10);
    /// treeindex.upsert_sync(1, 11);
    /// assert_eq!(treeindex.peek_with(&1, |k, v| *v).unwrap(), 11);
    /// treeindex.upsert_sync(1, 12);
    /// assert_eq!(treeindex.peek_with(&1, |k, v| *v).unwrap(), 12);
    /// ```
    #[inline]
    pub fn upsert_sync(&self, mut key: K, mut val: V) {
        let guard = Guard::new();
        loop {
            let root_ptr = self.root.load(Acquire, &guard);
            if let Some(root) = deref_unchecked(root_ptr) {
                match root.insert::<(), true>(key, val, &self.private_collector, &mut (), &guard) {
                    Ok(r) => match r {
                        InsertResult::Success => return,
                        InsertResult::Full(k, v) => {
                            (key, val) = (k, v);
                            Node::split_root(
                                root_ptr,
                                &self.root,
                                &self.private_collector,
                                &mut (),
                                &guard,
                            );
                        }
                        InsertResult::Duplicate(..) => undefined(),
                    },
                    Err((k, v)) => (key, val) = (k, v),
                }
            } else {
                let new_root_ptr = Node::new_leaf_node().into_raw();
                if self
                    .root
                    .compare_exchange(RawPtr::null(), new_root_ptr, AcqRel, Acquire, &guard)
                    .is_err()
                {
                    drop(get_owned(new_root_ptr));
                }
            }
        }
    }

    /// Removes a key-value pair.
    ///
    /// Returns `false` if the key does not exist. Otherwise, marks the entry unreachable and
    /// returns `true`; the memory will be reclaimed later.
    ///
    /// # Examples
    ///
    /// ```
    /// use futures::executor::block_on;
    /// use scc::TreeIndex;
    ///
    /// block_on(async {
    ///     let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///     assert!(treeindex.insert_async(1, 10).await.is_ok());
    ///     assert!(treeindex.remove_async(&1).await);
    ///     assert!(!treeindex.remove_async(&1).await);
    ///     assert!(treeindex.peek_with(&1, |_, _| ()).is_none());
    /// });
    /// ```
    #[inline]
    pub fn remove_async<Q>(&self, key: &Q) -> impl Future<Output = bool>
    where
        Q: Comparable<K> + ?Sized,
    {
        self.remove_if_async(key, |_| true)
    }

    /// Removes a key-value pair.
    ///
    /// Returns `false` if the key does not exist. Otherwise, marks the entry unreachable and
    /// returns `true`; the memory will be reclaimed later.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(!treeindex.remove_sync(&1));
    /// assert!(treeindex.insert_sync(1, 10).is_ok());
    /// assert!(treeindex.remove_sync(&1));
    /// ```
    #[inline]
    pub fn remove_sync<Q>(&self, key: &Q) -> bool
    where
        Q: Comparable<K> + ?Sized,
    {
        self.remove_if_sync(key, |_| true)
    }

    /// Removes a key-value pair if the given condition is met.
    ///
    /// Returns `false` if the key does not exist or the condition is not met. Otherwise, marks
    /// the entry unreachable and returns `true`; the memory will be reclaimed later.
    ///
    /// # Examples
    ///
    /// ```
    /// use futures::executor::block_on;
    /// use scc::TreeIndex;
    ///
    /// block_on(async {
    ///     let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///     assert!(treeindex.insert_async(1, 10).await.is_ok());
    ///     assert!(!treeindex.remove_if_async(&1, |v| *v == 0).await);
    ///     assert_eq!(treeindex.peek_with(&1, |_, v| *v), Some(10));
    ///     assert!(treeindex.remove_if_async(&1, |v| *v == 10).await);
    ///     assert!(!treeindex.remove_if_async(&1, |_| true).await);
    /// });
    /// ```
    #[allow(clippy::manual_async_fn)]
    #[inline]
    pub fn remove_if_async<Q, F: FnMut(&V) -> bool>(
        &self,
        key: &Q,
        mut condition: F,
    ) -> impl Future<Output = bool>
    where
        Q: Comparable<K> + ?Sized,
    {
        // Capture arguments directly to reduce `Future` sizes.
        async move {
            let mut pinned_pager = pin!(AsyncPager::default());
            let mut removed = false;
            loop {
                {
                    let guard = Guard::new();
                    if let Some(root) = deref_unchecked(self.root.load(Acquire, &guard)) {
                        if let Ok(result) = root.remove_if(
                            key,
                            &mut condition,
                            &self.private_collector,
                            &mut pinned_pager,
                            &guard,
                        ) {
                            removed |=
                                result == RemoveResult::Success || result == RemoveResult::Retired;
                            if !root.cleanup_needed()
                                || Node::cleanup_root(
                                    &self.root,
                                    &self.private_collector,
                                    &mut pinned_pager,
                                    &guard,
                                )
                            {
                                return removed;
                            }
                        }
                    } else {
                        return removed;
                    }
                }
                pinned_pager.wait().await;
            }
        }
    }

    /// Removes a key-value pair if the given condition is met.
    ///
    /// Returns `false` if the key does not exist or the condition is not met. Otherwise, marks
    /// the entry unreachable and returns `true`; the memory will be reclaimed later.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 10).is_ok());
    /// assert!(!treeindex.remove_if_sync(&1, |v| *v == 0));
    /// assert!(treeindex.remove_if_sync(&1, |v| *v == 10));
    /// ```
    #[inline]
    pub fn remove_if_sync<Q, F: FnMut(&V) -> bool>(&self, key: &Q, mut condition: F) -> bool
    where
        Q: Comparable<K> + ?Sized,
    {
        let guard = Guard::new();
        let mut removed = false;
        while let Some(root) = deref_unchecked(self.root.load(Acquire, &guard)) {
            if let Ok(result) = root.remove_if(
                key,
                &mut condition,
                &self.private_collector,
                &mut (),
                &guard,
            ) {
                removed |= result == RemoveResult::Success || result == RemoveResult::Retired;
                if !root.cleanup_needed()
                    || Node::cleanup_root(&self.root, &self.private_collector, &mut (), &guard)
                {
                    return removed;
                }
            }
        }
        removed
    }

    /// Removes keys in the specified range.
    ///
    /// Removes the entries at both ends of the specified range individually, then the nodes that
    /// are fully contained in the range.
    ///
    /// # Note
    ///
    /// Internally, multiple internal node locks need to be acquired, thus making this method
    /// susceptible to lock starvation.
    ///
    /// # Examples
    ///
    /// ```
    /// use futures::executor::block_on;
    /// use scc::TreeIndex;
    ///
    /// block_on(async {
    ///     let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///     for k in 2..=8 {
    ///         assert!(treeindex.insert_async(k, 1).await.is_ok());
    ///     }
    ///     treeindex.remove_range_async(3..8).await;
    ///     assert_eq!(treeindex.len(), 2);
    ///     assert_eq!(treeindex.peek_with(&2, |_, v| *v), Some(1));
    ///     assert_eq!(treeindex.peek_with(&8, |_, v| *v), Some(1));
    ///     for k in 3..8 {
    ///         assert!(treeindex.peek_with(&k, |_, _| ()).is_none());
    ///     }
    /// });
    /// ```
    #[allow(clippy::manual_async_fn)]
    #[inline]
    pub fn remove_range_async<Q, R: RangeBounds<Q>>(&self, range: R) -> impl Future<Output = ()>
    where
        Q: Comparable<K> + ?Sized,
    {
        // Capture arguments directly to reduce `Future` sizes.
        async move {
            let mut pinned_pager = pin!(AsyncPager::default());
            let start_unbounded = matches!(range.start_bound(), Unbounded);

            loop {
                {
                    let guard = Guard::new();

                    // Remove internal nodes, and individual entries in affected leaves.
                    //
                    // It takes O(N) to traverse sub-trees on the range border.
                    if let Some(root) = deref_unchecked(self.root.load(Acquire, &guard)) {
                        if let Ok(num_children) = root.remove_range(
                            &range,
                            start_unbounded,
                            None,
                            None,
                            &|| (),
                            &self.private_collector,
                            &mut pinned_pager,
                            &guard,
                        ) {
                            if num_children >= 2
                                || Node::cleanup_root(
                                    &self.root,
                                    &self.private_collector,
                                    &mut pinned_pager,
                                    &guard,
                                )
                            {
                                // Completed removal and cleaning up the root.
                                return;
                            }
                        } else {
                            // The entire root node may have been retired.
                            Node::cleanup_root(
                                &self.root,
                                &self.private_collector,
                                &mut pinned_pager,
                                &guard,
                            );
                        }
                    } else {
                        // Nothing to remove.
                        return;
                    }
                }
                pinned_pager.wait().await;
            }
        }
    }

    /// Removes keys in the specified range.
    ///
    /// Removes the entries at both ends of the specified range individually, then the nodes that
    /// are fully contained in the range.
    ///
    /// # Note
    ///
    /// Internally, multiple internal node locks need to be acquired, thus making this method
    /// susceptible to lock starvation.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// for k in 2..8 {
    ///     assert!(treeindex.insert_sync(k, 1).is_ok());
    /// }
    ///
    /// treeindex.remove_range_sync(3..8);
    ///
    /// assert!(treeindex.contains(&2));
    /// assert!(!treeindex.contains(&3));
    /// ```
    #[inline]
    pub fn remove_range_sync<Q, R: RangeBounds<Q>>(&self, range: R)
    where
        Q: Comparable<K> + ?Sized,
    {
        let guard = Guard::new();
        let start_unbounded = matches!(range.start_bound(), Unbounded);

        // Remove internal nodes, and individual entries in affected leaves.
        //
        // It takes O(N) to traverse sub-trees on the range border.
        while let Some(root) = deref_unchecked(self.root.load(Acquire, &guard)) {
            if let Ok(num_children) = root.remove_range(
                &range,
                start_unbounded,
                None,
                None,
                &|| (),
                &self.private_collector,
                &mut (),
                &guard,
            ) {
                if num_children < 2
                    && !Node::cleanup_root(&self.root, &self.private_collector, &mut (), &guard)
                {
                    continue;
                }
                break;
            }
            // The entire root node may have been retired.
            Node::cleanup_root(&self.root, &self.private_collector, &mut (), &guard);
        }
    }

    /// Returns a guarded reference to the value for the specified key without acquiring locks.
    ///
    /// Returns `None` if the key does not exist. The returned reference remains valid only while
    /// both this [`TreeIndex`] and the associated [`Guard`] are borrowed.
    ///
    /// # Note
    ///
    /// The returned reference may point to an old snapshot of the value if the leaf containing the
    /// entry has recently been split. This means that the effects of interior mutability, e.g.,
    /// `Mutex<T>` or `UnsafeCell<T>`, may not be observable later. Use [`TreeIndex::read_async`] or
    /// [`TreeIndex::read_sync`] if the value needs to be updated through interior mutability.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<Arc<str>, u32> = TreeIndex::new();
    ///
    /// let guard = Guard::new();
    /// assert!(treeindex.peek("foo", &guard).is_none());
    ///
    /// treeindex.insert_sync("foo".into(), 1).expect("insert in empty TreeIndex");
    /// ```
    #[inline]
    pub fn peek<'t, Q>(&'t self, key: &Q, guard: &'t Guard) -> Option<&'t V>
    where
        Q: Comparable<K> + ?Sized,
    {
        if let Some(root) = deref_unchecked(self.root.load(Acquire, guard)) {
            return root.search_value(key, guard);
        }
        None
    }

    /// Peeks a key-value pair without acquiring locks.
    ///
    /// Returns `None` if the key does not exist.
    ///
    /// # Note
    ///
    /// The reference passed to the closure may point to an old snapshot of the value if the leaf
    /// containing the entry has recently been split. This means that the effects of interior
    /// mutability, e.g., `Mutex<T>` or `UnsafeCell<T>`, may not be observable later. Use
    /// [`TreeIndex::read_async`] or [`TreeIndex::read_sync`] if the value needs to be updated
    /// through interior mutability.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<Arc<str>, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.peek_with("foo", |k, v| *v).is_none());
    ///
    /// treeindex.insert_sync("foo".into(), 1).expect("insert in empty TreeIndex");
    ///
    /// let key: Arc<str> = treeindex
    ///     .peek_with("foo", |k, _v| Arc::clone(k))
    ///     .expect("peek_with by borrowed key");
    /// ```
    #[inline]
    pub fn peek_with<Q, R, F: FnOnce(&K, &V) -> R>(&self, key: &Q, reader: F) -> Option<R>
    where
        Q: Comparable<K> + ?Sized,
    {
        let guard = Guard::new();
        self.peek_entry(key, &guard).map(|(k, v)| reader(k, v))
    }

    /// Returns a guarded reference to the key-value pair for the specified key without acquiring locks.
    ///
    /// Returns `None` if the key does not exist. The returned reference remains valid only while
    /// both this [`TreeIndex`] and the associated [`Guard`] are borrowed.
    ///
    /// # Note
    ///
    /// The returned reference may point to an old snapshot of the value if the leaf containing the
    /// entry has recently been split. This means that the effects of interior mutability, e.g.,
    /// `Mutex<T>` or `UnsafeCell<T>`, may not be observable later. Use [`TreeIndex::read_async`] or
    /// [`TreeIndex::read_sync`] if the value needs to be updated through interior mutability.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<Arc<str>, u32> = TreeIndex::new();
    ///
    /// let guard = Guard::new();
    /// assert!(treeindex.peek_entry("foo", &guard).is_none());
    ///
    /// treeindex.insert_sync("foo".into(), 1).expect("insert in empty TreeIndex");
    ///
    /// let key: Arc<str> = treeindex
    ///     .peek_entry("foo", &guard)
    ///     .map(|(k, _v)| Arc::clone(k))
    ///     .expect("peek_entry by borrowed key");
    /// ```
    #[inline]
    pub fn peek_entry<'t, Q>(&'t self, key: &Q, guard: &'t Guard) -> Option<(&'t K, &'t V)>
    where
        Q: Comparable<K> + ?Sized,
    {
        if let Some(root) = deref_unchecked(self.root.load(Acquire, guard)) {
            return root.search_entry(key, guard);
        }
        None
    }

    /// Reads a key-value pair.
    ///
    /// Consider using [`TreeIndex::peek`] or [`TreeIndex::peek_with`] if the key and value are
    /// immutable types.
    ///
    /// Returns `None` if the key does not exist.
    ///
    /// # Note
    ///
    /// This method uses lock-free lookup when both the key and value types are primitive types
    /// or recognized immutable types defined in [`std`]. Otherwise, it acquires a shared lock on
    /// the leaf node, ensuring observation of any side effects resulting from operations under
    /// interior mutability. For scenarios where read-only access is sufficient and where reading a
    /// potentially stale snapshot of the entry is acceptable, [`TreeIndex::peek`] and
    /// [`TreeIndex::peek_with`] are recommended as alternatives.
    ///
    /// # Examples
    ///
    /// ```
    /// use futures::executor::block_on;
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// block_on(async {
    ///     assert_eq!(treeindex.read_async(&11, |_, v| *v).await, None);
    ///     assert!(treeindex.insert_async(11, 17).await.is_ok());
    ///     assert_eq!(treeindex.read_async(&11, |_, v| *v).await, Some(17));
    /// });
    /// ```
    #[allow(clippy::manual_async_fn)]
    #[inline]
    pub fn read_async<Q, R, F: FnOnce(&K, &V) -> R>(
        &self,
        key: &Q,
        mut reader: F,
    ) -> impl Future<Output = Option<R>>
    where
        Q: Comparable<K> + ?Sized,
    {
        // Capture arguments directly to reduce `Future` sizes.
        async move {
            if is_known_immutable::<K>() && is_known_immutable::<V>() {
                return self.peek_with(key, reader);
            }
            let mut pinned_pager = pin!(AsyncPager::default());
            loop {
                {
                    let guard = Guard::new();
                    let root = deref_unchecked(self.root.load(Acquire, &guard))?;
                    match root.read_entry(key, reader, &mut pinned_pager, &guard) {
                        Ok(r) => return r,
                        Err(f) => reader = f,
                    }
                }
                pinned_pager.wait().await;
            }
        }
    }

    /// Reads a key-value pair.
    ///
    /// Consider using [`TreeIndex::peek`] or [`TreeIndex::peek_with`] if the key and value are
    /// immutable types.
    ///
    /// Returns `None` if the key does not exist.
    ///
    /// # Note
    ///
    /// This method uses lock-free lookup when both the key and value types are primitive types
    /// or recognized immutable types defined in [`std`]. Otherwise, it acquires a shared lock on
    /// the leaf node, ensuring observation of any side effects resulting from operations under
    /// interior mutability. For scenarios where read-only access is sufficient and where reading a
    /// potentially stale snapshot of the entry is acceptable, [`TreeIndex::peek`] and
    /// [`TreeIndex::peek_with`] are recommended as alternatives.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.read_sync(&1, |_, v| *v).is_none());
    /// assert!(treeindex.insert_sync(1, 10).is_ok());
    /// assert_eq!(treeindex.read_sync(&1, |_, v| *v).unwrap(), 10);
    /// ```
    #[inline]
    pub fn read_sync<Q, R, F: FnOnce(&K, &V) -> R>(&self, key: &Q, mut reader: F) -> Option<R>
    where
        Q: Comparable<K> + ?Sized,
    {
        if is_known_immutable::<K>() && is_known_immutable::<V>() {
            return self.peek_with(key, reader);
        }
        let guard = Guard::new();
        loop {
            let root = deref_unchecked(self.root.load(Acquire, &guard))?;
            match root.read_entry(key, reader, &mut (), &guard) {
                Ok(r) => return r,
                Err(f) => reader = f,
            }
        }
    }

    /// Returns `true` if the [`TreeIndex`] contains the key.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::default();
    ///
    /// assert!(!treeindex.contains(&1));
    /// assert!(treeindex.insert_sync(1, 0).is_ok());
    /// assert!(treeindex.contains(&1));
    /// ```
    #[inline]
    pub fn contains<Q>(&self, key: &Q) -> bool
    where
        Q: Comparable<K> + ?Sized,
    {
        self.peek(key, &Guard::new()).is_some()
    }

    /// Returns the size of the [`TreeIndex`].
    ///
    /// It internally scans all the leaf nodes, and therefore the time complexity is O(N).
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    /// assert_eq!(treeindex.len(), 0);
    /// ```
    #[inline]
    pub fn len(&self) -> usize {
        let guard = Guard::new();
        self.iter(&guard).count()
    }

    /// Returns `true` if the [`TreeIndex`] is empty.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.is_empty());
    /// ```
    #[inline]
    pub fn is_empty(&self) -> bool {
        let guard = Guard::new();
        self.iter(&guard).next().is_none()
    }

    /// Returns an [`Iter`].
    ///
    /// The returned [`Iter`] is a [`DoubleEndedIterator`] that allows scanning in both ascending
    /// and descending order. Iteration does not provide an atomic snapshot: it may miss entries
    /// inserted after this method is called and may yield entries removed concurrently.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 2).is_ok());
    /// assert!(treeindex.insert_sync(3, 4).is_ok());
    ///
    /// let guard = Guard::new();
    /// let mut iter = treeindex.iter(&guard);
    /// assert_eq!(iter.next(), Some((&1, &2)));
    /// assert_eq!(iter.next_back(), Some((&3, &4)));
    /// assert_eq!(iter.next(), None);
    /// assert_eq!(iter.next_back(), None);
    /// assert_eq!(iter.next(), None);
    /// ```
    #[inline]
    pub const fn iter<'t>(&'t self, guard: &'t Guard) -> Iter<'t, K, V> {
        Iter::new(&self.root, guard)
    }

    /// Returns a [`Range`] that scans keys in the given range.
    ///
    /// Key-value pairs in the range are scanned in ascending order, and key-value pairs that have
    /// existed since the invocation of the method are guaranteed to be visited if they are not
    /// removed. However, it is possible to visit removed key-value pairs momentarily.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// let guard = Guard::new();
    /// assert_eq!(treeindex.range(4..=8, &guard).count(), 0);
    /// let mut range = treeindex.range(4..=8, &guard);
    /// assert_eq!(range.next(), None);
    /// assert!(treeindex.insert_sync(4, 0).is_ok());
    /// assert_eq!(range.next(), None);
    /// assert_eq!(range.next_back(), None);
    /// ```
    #[inline]
    pub const fn range<'t, Q, R: RangeBounds<Q>>(
        &'t self,
        range: R,
        guard: &'t Guard,
    ) -> Range<'t, K, V, Q, R>
    where
        Q: Comparable<K> + ?Sized,
    {
        Range::new(&self.root, range, guard)
    }

    /// Returns a [`Proximity`] optionally containing an [`Iter`] that points to the entry with the
    /// specified key or the closest one if the [`TreeIndex`] is not empty.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    /// use scc::tree_index::Proximity;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 1).is_ok());
    /// assert!(treeindex.insert_sync(3, 2).is_ok());
    /// assert!(treeindex.insert_sync(5, 3).is_ok());
    /// assert!(treeindex.insert_sync(7, 4).is_ok());
    ///
    /// let guard = Guard::new();
    ///
    /// let Proximity::Exact(iter) = treeindex.locate(&5, &guard) else {
    ///     unreachable!();
    /// };
    /// assert_eq!(iter.get(), Some((&5, &3)));
    ///
    /// let Proximity::Between(mut iter) = treeindex.locate(&2, &guard) else {
    ///     unreachable!();
    /// };
    /// assert_eq!(iter.get(), Some((&1, &1)));
    /// assert_eq!(iter.get_back(), Some((&3, &2)));
    /// assert!(iter.next().is_none());
    /// assert!(iter.next_back().is_none());
    ///
    /// let Proximity::Smaller(iter) = treeindex.locate(&8, &guard) else {
    ///     unreachable!();
    /// };
    /// assert_eq!(iter.get_back(), Some((&7, &4)));
    ///
    /// let Proximity::Larger(iter) = treeindex.locate(&0, &guard) else {
    ///     unreachable!();
    /// };
    /// assert_eq!(iter.get(), Some((&1, &1)));
    ///
    /// treeindex.clear();
    ///
    /// let Proximity::Empty = treeindex.locate(&3, &guard) else {
    ///     unreachable!();
    /// };
    /// ```
    pub fn locate<'t, Q>(&'t self, key: &Q, guard: &'t Guard) -> Proximity<'t, K, V>
    where
        Q: Comparable<K> + ?Sized,
    {
        if let Some(root) = deref_unchecked(self.root.load(Acquire, guard)) {
            if let Some(mut iter) = root.approximate::<_, true>(key, guard) {
                // Found a key that exactly matches the specified one or smaller.
                let mut prev_iter = iter.clone();
                while let Some((k, _)) = iter.get() {
                    let comparison = key.compare(k);
                    if comparison.is_eq() {
                        // Exact match found.
                        return Proximity::Exact(Iter {
                            root: &self.root,
                            forward: Some(iter),
                            backward: None,
                            guard: Some(guard),
                        });
                    } else if comparison.is_lt() {
                        // Just passed the key.
                        return Proximity::Between(Iter {
                            root: &self.root,
                            forward: Some(prev_iter),
                            backward: Some(iter.rev()),
                            guard: Some(guard),
                        });
                    }
                    prev_iter = iter.clone();
                    if iter.next().is_none() && iter.jump(guard).is_none() {
                        break;
                    }
                }
                // No keys larger than or equal to the specified one found.
                if prev_iter.get().is_some() {
                    return Proximity::Smaller(Iter {
                        root: &self.root,
                        forward: None,
                        backward: Some(prev_iter.rev()),
                        guard: Some(guard),
                    });
                }
            }
            if let Some(iter) = root.approximate::<_, false>(key, guard) {
                // Found a key that exactly matches the specified one or greater.
                let mut rev_iter = iter.rev();
                let mut prev_rev_iter = rev_iter.clone();
                while let Some((k, _)) = rev_iter.get() {
                    let comparison = key.compare(k);
                    if comparison.is_eq() {
                        // Exact match found.
                        return Proximity::Exact(Iter {
                            root: &self.root,
                            forward: Some(rev_iter.rev()),
                            backward: None,
                            guard: Some(guard),
                        });
                    } else if comparison.is_gt() {
                        // Just passed the key.
                        return Proximity::Between(Iter {
                            root: &self.root,
                            forward: Some(rev_iter.rev()),
                            backward: Some(prev_rev_iter),
                            guard: Some(guard),
                        });
                    }
                    prev_rev_iter = rev_iter.clone();
                    if rev_iter.next().is_none() && rev_iter.jump(guard).is_none() {
                        break;
                    }
                }
                // No keys smaller than or equal to the specified one found.
                if prev_rev_iter.get().is_some() {
                    return Proximity::Larger(Iter {
                        root: &self.root,
                        forward: Some(prev_rev_iter.rev()),
                        backward: None,
                        guard: Some(guard),
                    });
                }
            }
        }
        Proximity::Empty
    }
}

impl<K, V> Clone for TreeIndex<K, V>
where
    K: Clone + Ord,
    V: Clone,
{
    #[inline]
    fn clone(&self) -> Self {
        let self_clone = Self::default();
        for (k, v) in self.iter(&Guard::new()) {
            let _result: Result<(), (K, V)> = self_clone.insert_sync(k.clone(), v.clone());
        }
        self_clone
    }
}

impl<K, V> fmt::Debug for TreeIndex<K, V>
where
    K: Clone + fmt::Debug + Ord,
    V: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = Guard::new();
        f.debug_map().entries(self.iter(&guard)).finish()
    }
}

impl<K, V> Default for TreeIndex<K, V> {
    /// Creates an empty default [`TreeIndex`].
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::TreeIndex;
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::default();
    /// ```
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> Drop for TreeIndex<K, V> {
    #[inline]
    fn drop(&mut self) {
        drop_in_place(self.root.load(Acquire, fake_ref(self)));
        #[cfg(feature = "loom")]
        for _ in 0..4 {
            Guard::new().accelerate();
        }
    }
}

impl<K, V> FromIterator<(K, V)> for TreeIndex<K, V>
where
    K: Clone + Ord,
{
    /// Creates a [`TreeIndex`] from key-value pairs, keeping the first value for duplicate keys.
    #[inline]
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        let treeindex = Self::new();
        iter.into_iter().for_each(|(key, val)| {
            let _result = treeindex.insert_sync(key, val);
        });
        treeindex
    }
}

impl<K, V> PartialEq for TreeIndex<K, V>
where
    K: Clone + Ord,
    V: PartialEq,
{
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        // The key order is preserved; therefore, comparing iterators suffices.
        let guard = Guard::new();
        Iterator::eq(self.iter(&guard), other.iter(&guard))
    }
}

impl<K, V> UnwindSafe for TreeIndex<K, V> {}

impl<'t, K, V> Iter<'t, K, V> {
    /// Returns the entry that the forward iterator points to.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 2).is_ok());
    ///
    /// let guard = Guard::new();
    /// let mut iter = treeindex.iter(&guard);
    /// assert_eq!(iter.next(), Some((&1, &2)));
    /// assert_eq!(iter.get(), Some((&1, &2)));
    /// assert_eq!(iter.next(), None);
    /// assert_eq!(iter.get(), None);
    /// assert_eq!(iter.next(), None);
    /// assert_eq!(iter.next_back(), None);
    /// assert_eq!(iter.clone().fold(7, |_, _| 0), 7);
    /// assert_eq!(iter.clone().rfold(7, |_, _| 0), 7);
    /// assert!(!iter.flip());
    /// ```
    #[inline]
    #[must_use]
    pub const fn get(&self) -> Option<(&'t K, &'t V)> {
        if let Some(iter) = self.forward.as_ref() {
            iter.get()
        } else {
            None
        }
    }

    /// Returns the entry that the backward iterator points to.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 2).is_ok());
    ///
    /// let guard = Guard::new();
    /// let mut iter = treeindex.iter(&guard);
    /// assert_eq!(iter.next_back(), Some((&1, &2)));
    /// assert_eq!(iter.get_back(), Some((&1, &2)));
    /// assert_eq!(iter.next_back(), None);
    /// assert_eq!(iter.get_back(), None);
    /// assert_eq!(iter.next_back(), None);
    /// assert_eq!(iter.next(), None);
    /// assert_eq!(iter.clone().rfold(7, |_, _| 0), 7);
    /// assert_eq!(iter.clone().fold(7, |_, _| 0), 7);
    /// assert!(!iter.flip());
    /// ```
    #[inline]
    #[must_use]
    pub const fn get_back(&self) -> Option<(&'t K, &'t V)> {
        if let Some(rev_iter) = self.backward.as_ref() {
            rev_iter.get()
        } else {
            None
        }
    }

    /// Changes the direction of the iterator if only one end of the iterator is open.
    ///
    /// Returns `false` if the iterator is already bidirectional or was exhausted.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 2).is_ok());
    /// assert!(treeindex.insert_sync(2, 2).is_ok());
    /// assert!(treeindex.insert_sync(3, 2).is_ok());
    ///
    /// let guard = Guard::new();
    /// let mut iter = treeindex.iter(&guard);
    ///
    /// assert_eq!(iter.next_back(), Some((&3, &2)));
    /// assert_eq!(iter.next_back(), Some((&2, &2)));
    /// assert!(iter.flip());
    /// assert_eq!(iter.next(), Some((&3, &2)));
    /// assert!(iter.flip());
    ///
    /// assert_eq!(iter.next_back(), Some((&2, &2)));
    /// assert_eq!(iter.next(), Some((&1, &2)));
    /// assert!(iter.next().is_none());
    /// assert!(!iter.flip());
    /// ```
    #[inline]
    pub const fn flip(&mut self) -> bool {
        if self.backward.is_none() && self.get().is_some() {
            if let Some(forward) = self.forward.take() {
                self.backward = Some(forward.rev());
                return true;
            }
        }
        if self.forward.is_none() && self.get_back().is_some() {
            if let Some(backward) = self.backward.take() {
                self.forward = Some(backward.rev());
                return true;
            }
        }
        self.guard.is_some() && self.forward.is_none() && self.backward.is_none()
    }

    /// Creates a new [`Iter`].
    #[inline]
    const fn new(root: &'t AtomicRaw<Node<K, V>>, guard: &'t Guard) -> Iter<'t, K, V> {
        Iter::<'t, K, V> {
            root,
            forward: None,
            backward: None,
            guard: Some(guard),
        }
    }

    /// Fuses the [`Iter`].
    #[inline]
    const fn finish(&mut self) {
        self.forward = None;
        self.backward = None;
        self.guard = None;
    }
}

impl<'t, K, V> Iter<'t, K, V>
where
    K: Ord,
{
    /// Checks whether the forward and backward iterators meet.
    fn check_collision<const FORWARD: bool>(
        &mut self,
        entry: (&'t K, &'t V),
    ) -> Option<(&'t K, &'t V)> {
        let other_entry = if FORWARD {
            self.backward.as_ref().and_then(LeafRevIter::get)
        } else {
            self.forward.as_ref().and_then(LeafIter::get)
        };
        let Some(other_entry) = other_entry else {
            self.finish();
            return None;
        };
        if (FORWARD && other_entry.0 > entry.0) || (!FORWARD && other_entry.0 < entry.0) {
            return Some(entry);
        }
        self.finish();
        None
    }
}

impl<K, V> Clone for Iter<'_, K, V>
where
    K: Clone + Ord,
{
    #[inline]
    fn clone(&self) -> Self {
        Self {
            root: self.root,
            forward: self.forward.as_ref().map(LeafIter::clone),
            backward: self.backward.as_ref().map(LeafRevIter::clone),
            guard: self.guard,
        }
    }
}

impl<K, V> fmt::Debug for Iter<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Iter")
            .field("forward_iter", &self.forward)
            .field("backward_iter", &self.backward)
            .finish()
    }
}

impl<K, V> DoubleEndedIterator for Iter<'_, K, V>
where
    K: Clone + Ord,
{
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        // Start iteration.
        if self.backward.is_none() {
            let guard = self.guard?;
            let Some(rev_iter) =
                deref_unchecked(self.root.load(Acquire, guard)).and_then(|root| root.max(guard))
            else {
                self.finish();
                return None;
            };
            self.backward = Some(rev_iter);
        }

        // Go to the previous entry.
        if let Some(rev_iter) = self.backward.as_mut() {
            if let Some(entry) = rev_iter.next() {
                if likely(self.forward.is_none()) {
                    return Some(entry);
                }
                return self.check_collision::<false>(entry);
            }
            // Go to the prev leaf node.
            if let Some(entry) = rev_iter.jump(self.guard?) {
                if likely(self.forward.is_none()) {
                    return Some(entry);
                }
                return self.check_collision::<false>(entry);
            }
        }

        self.finish();
        None
    }

    #[inline]
    fn rfold<B, F>(mut self, mut acc: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        let Some(guard) = self.guard else {
            return acc;
        };
        if self.forward.is_some() {
            while let Some(entry) = self.next_back() {
                acc = f(acc, entry);
            }
            return acc;
        }

        let Some(mut iter) = self
            .backward
            .take()
            .or_else(|| deref_unchecked(self.root.load(Acquire, guard))?.max(guard))
        else {
            return acc;
        };
        loop {
            for entry in iter.by_ref() {
                acc = f(acc, entry);
            }
            let Some(entry) = iter.jump(guard) else {
                return acc;
            };
            acc = f(acc, entry);
        }
    }
}

impl<'t, K, V> Iterator for Iter<'t, K, V>
where
    K: Clone + Ord,
{
    type Item = (&'t K, &'t V);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        // Start iteration.
        if self.forward.is_none() {
            let guard = self.guard?;
            let Some(iter) =
                deref_unchecked(self.root.load(Acquire, guard)).and_then(|root| root.min(guard))
            else {
                self.finish();
                return None;
            };
            self.forward = Some(iter);
        }

        // Go to the next entry.
        if let Some(iter) = self.forward.as_mut() {
            if let Some(entry) = iter.next() {
                if likely(self.backward.is_none()) {
                    return Some(entry);
                }
                return self.check_collision::<true>(entry);
            }
            // Go to the next leaf node.
            if let Some(entry) = iter.jump(self.guard?) {
                if likely(self.backward.is_none()) {
                    return Some(entry);
                }
                return self.check_collision::<true>(entry);
            }
        }

        self.finish();
        None
    }

    #[inline]
    fn fold<B, F>(mut self, mut acc: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        let Some(guard) = self.guard else {
            return acc;
        };
        if self.backward.is_some() {
            for entry in self.by_ref() {
                acc = f(acc, entry);
            }
            return acc;
        }

        let Some(mut iter) = self
            .forward
            .take()
            .or_else(|| deref_unchecked(self.root.load(Acquire, guard))?.min(guard))
        else {
            return acc;
        };
        loop {
            for entry in iter.by_ref() {
                acc = f(acc, entry);
            }
            let Some(entry) = iter.jump(guard) else {
                return acc;
            };
            acc = f(acc, entry);
        }
    }
}

impl<'t, K, V, Q, R> From<Range<'t, K, V, Q, R>> for Iter<'t, K, V>
where
    Q: Comparable<K> + ?Sized,
    R: RangeBounds<Q>,
{
    #[inline]
    fn from(range: Range<'t, K, V, Q, R>) -> Self {
        Self {
            root: range.root,
            forward: range.forward,
            backward: range.backward,
            guard: range.guard,
        }
    }
}

impl<K, V> FusedIterator for Iter<'_, K, V> where K: Clone + Ord {}

impl<K, V> UnwindSafe for Iter<'_, K, V> {}

impl<'t, K, V, Q: ?Sized, R: RangeBounds<Q>> Range<'t, K, V, Q, R> {
    #[inline]
    const fn new(
        root: &'t AtomicRaw<Node<K, V>>,
        range: R,
        guard: &'t Guard,
    ) -> Range<'t, K, V, Q, R> {
        Range::<'t, K, V, Q, R> {
            root,
            forward: None,
            backward: None,
            bounds: range,
            check_upper_bound: false,
            check_lower_bound: false,
            guard: Some(guard),
            query: PhantomData,
        }
    }
}

impl<'t, K, V, Q, R> Range<'t, K, V, Q, R>
where
    K: Clone + Ord,
    Q: Comparable<K> + ?Sized,
    R: RangeBounds<Q>,
{
    /// Returns the entry that the forward iterator points to.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 2).is_ok());
    /// assert!(treeindex.insert_sync(2, 3).is_ok());
    /// assert!(treeindex.insert_sync(4, 6).is_ok());
    /// assert!(treeindex.insert_sync(8, 12).is_ok());
    ///
    /// let guard = Guard::new();
    /// let mut range = treeindex.range(3..=4, &guard);
    /// assert_eq!(range.next(), Some((&4, &6)));
    /// assert_eq!(range.get(), Some((&4, &6)));
    /// assert_eq!(range.next(), None);
    /// assert_eq!(range.get(), None);
    /// assert_eq!(range.next(), None);
    /// assert_eq!(range.next_back(), None);
    /// assert_eq!(range.clone().fold(7, |_, _| 0), 7);
    /// assert_eq!(range.clone().rfold(7, |_, _| 0), 7);
    /// assert!(!range.flip());
    /// let mut iter: scc::tree_index::Iter<'_, _, _> = range.into();
    /// assert_eq!(iter.next(), None);
    /// assert_eq!(iter.next_back(), None);
    /// ```
    #[inline]
    pub fn get(&self) -> Option<(&'t K, &'t V)> {
        self.forward.as_ref().and_then(|iter| {
            if let Some(entry) = iter.get() {
                if !self.check_upper_bound || self.check_upper_bound(entry.0) {
                    return Some(entry);
                }
            }
            None
        })
    }

    /// Returns the entry that the backward iterator points to.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 2).is_ok());
    /// assert!(treeindex.insert_sync(2, 3).is_ok());
    /// assert!(treeindex.insert_sync(4, 6).is_ok());
    /// assert!(treeindex.insert_sync(8, 12).is_ok());
    ///
    /// let guard = Guard::new();
    /// let mut range = treeindex.range(3..=4, &guard);
    /// assert_eq!(range.next_back(), Some((&4, &6)));
    /// assert_eq!(range.get_back(), Some((&4, &6)));
    /// assert_eq!(range.next_back(), None);
    /// assert_eq!(range.get_back(), None);
    /// assert_eq!(range.next_back(), None);
    /// assert_eq!(range.next(), None);
    /// assert_eq!(range.clone().rfold(7, |_, _| 0), 7);
    /// assert_eq!(range.clone().fold(7, |_, _| 0), 7);
    /// assert!(!range.flip());
    /// ```
    #[inline]
    pub fn get_back(&self) -> Option<(&'t K, &'t V)> {
        self.backward.as_ref().and_then(|rev_iter| {
            if let Some(entry) = rev_iter.get() {
                if !self.check_lower_bound || self.check_lower_bound(entry.0) {
                    return Some(entry);
                }
            }
            None
        })
    }

    /// Changes the direction of the range iterator if only one end of the iterator is open.
    ///
    /// Returns `false` if the range iterator is already bidirectional or was exhausted.
    ///
    /// # Examples
    ///
    /// ```
    /// use scc::{Guard, TreeIndex};
    ///
    /// let treeindex: TreeIndex<u64, u32> = TreeIndex::new();
    ///
    /// assert!(treeindex.insert_sync(1, 2).is_ok());
    /// assert!(treeindex.insert_sync(2, 2).is_ok());
    /// assert!(treeindex.insert_sync(3, 2).is_ok());
    /// assert!(treeindex.insert_sync(4, 2).is_ok());
    ///
    /// let guard = Guard::new();
    /// let mut range = treeindex.range(1..4, &guard);
    ///
    /// assert_eq!(range.next_back(), Some((&3, &2)));
    /// assert_eq!(range.next_back(), Some((&2, &2)));
    /// assert!(range.flip());
    /// assert_eq!(range.next(), Some((&3, &2)));
    /// assert!(range.flip());
    ///
    /// assert_eq!(range.next_back(), Some((&2, &2)));
    /// assert_eq!(range.next(), Some((&1, &2)));
    /// assert!(range.next().is_none());
    /// assert!(!range.flip());
    /// ```
    #[inline]
    pub fn flip(&mut self) -> bool {
        if self.backward.is_none() && self.get().is_some() {
            if let Some(forward) = self.forward.take() {
                let backward = forward.rev();
                let min_key = backward.min_key();
                self.backward = Some(backward);
                self.check_upper_bound = false;
                self.set_check_lower_bound(min_key);
                return true;
            }
        }
        if self.forward.is_none() && self.get_back().is_some() {
            if let Some(backward) = self.backward.take() {
                let forward = backward.rev();
                let max_key = forward.max_key();
                self.forward = Some(forward);
                self.check_lower_bound = false;
                self.set_check_upper_bound(max_key);
                return true;
            }
        }
        self.guard.is_some() && self.forward.is_none() && self.backward.is_none()
    }

    #[inline]
    fn finish(&mut self) -> Option<(&'t K, &'t V)> {
        self.forward = None;
        self.backward = None;
        self.guard = None;
        None
    }

    /// Starts forward iteration.
    fn start_forward(&mut self) -> Option<(&'t K, &'t V)> {
        let guard = self.guard?;
        let root = deref_unchecked(self.root.load(Acquire, guard))?;
        let mut leaf_iter = match self.bounds.start_bound() {
            Excluded(k) | Included(k) => root.approximate::<_, true>(k, guard),
            Unbounded => None,
        };
        if leaf_iter.is_none() {
            if let Some(mut iter) = root.min(guard) {
                if iter.next().is_none() {
                    // The first leaf is empty.
                    iter.jump(guard)?;
                }
                leaf_iter.replace(iter);
            }
        }
        let mut leaf_iter = leaf_iter?;
        while let Some((k, v)) = leaf_iter.get() {
            let check_failed = match self.bounds.start_bound() {
                Excluded(key) => key.compare(k).is_ge(),
                Included(key) => key.compare(k).is_gt(),
                Unbounded => false,
            };
            if check_failed {
                if leaf_iter.next().is_none() {
                    leaf_iter.jump(guard)?;
                }
                continue;
            }

            let max_key = leaf_iter.max_key();
            self.set_check_upper_bound(max_key);
            self.forward.replace(leaf_iter);
            return Some((k, v));
        }

        None
    }

    /// Starts backward iteration.
    fn start_backward(&mut self) -> Option<(&'t K, &'t V)> {
        let guard = self.guard?;
        let root = deref_unchecked(self.root.load(Acquire, guard))?;
        let mut leaf_iter = match self.bounds.end_bound() {
            Excluded(k) | Included(k) => root.approximate::<_, false>(k, guard).map(LeafIter::rev),
            Unbounded => None,
        };
        if leaf_iter.is_none() {
            if let Some(mut iter) = root.max(guard) {
                if iter.next().is_none() {
                    // The last leaf is empty.
                    iter.jump(guard)?;
                }
                leaf_iter.replace(iter);
            }
        }
        let mut leaf_iter = leaf_iter?;
        while let Some((k, v)) = leaf_iter.get() {
            let check_failed = match self.bounds.end_bound() {
                Excluded(key) => key.compare(k).is_le(),
                Included(key) => key.compare(k).is_lt(),
                Unbounded => false,
            };
            if check_failed {
                if leaf_iter.next().is_none() {
                    leaf_iter.jump(guard)?;
                }
                continue;
            }
            let min_key = leaf_iter.min_key();
            self.set_check_lower_bound(min_key);
            self.backward.replace(leaf_iter);
            return Some((k, v));
        }

        None
    }

    /// Moves to the next entry without checking the bounds.
    #[inline]
    fn forward_unbounded(&mut self) -> Option<(&'t K, &'t V)> {
        if self.forward.is_none() {
            return self.start_forward();
        }

        // Go to the next entry.
        if let Some(leaf_iter) = self.forward.as_mut() {
            if let Some(result) = leaf_iter.next() {
                return Some(result);
            }
            // Go to the next leaf node.
            if let Some(entry) = leaf_iter.jump(self.guard?) {
                let max_key = leaf_iter.max_key();
                self.set_check_upper_bound(max_key);
                return Some(entry);
            }
        }

        None
    }

    /// Moves to the previous entry without checking the bounds.
    #[inline]
    fn backward_unbounded(&mut self) -> Option<(&'t K, &'t V)> {
        if self.backward.is_none() {
            return self.start_backward();
        }

        // Go to the previous entry.
        if let Some(leaf_iter) = self.backward.as_mut() {
            if let Some(result) = leaf_iter.next() {
                return Some(result);
            }
            // Go to the previous leaf.
            if let Some(entry) = leaf_iter.jump(self.guard?) {
                let min_key = leaf_iter.min_key();
                self.set_check_lower_bound(min_key);
                return Some(entry);
            }
        }

        None
    }

    /// Sets whether to check the upper bound.
    #[inline]
    fn set_check_upper_bound(&mut self, max_key: Option<&'t K>) {
        self.check_upper_bound = match self.bounds.end_bound() {
            Excluded(key) => max_key.is_some_and(|k| key.compare(k).is_le()),
            Included(key) => max_key.is_some_and(|k| key.compare(k).is_lt()),
            Unbounded => false,
        };
    }

    /// Sets whether to check the lower bound.
    #[inline]
    fn set_check_lower_bound(&mut self, min_key: Option<&'t K>) {
        self.check_lower_bound = match self.bounds.start_bound() {
            Excluded(key) => min_key.is_some_and(|k| key.compare(k).is_ge()),
            Included(key) => min_key.is_some_and(|k| key.compare(k).is_gt()),
            Unbounded => false,
        };
    }

    /// Checks whether the forward and backward iterators meet.
    fn check_collision<const FORWARD: bool>(
        &mut self,
        entry: (&'t K, &'t V),
    ) -> Option<(&'t K, &'t V)> {
        let other_entry = if FORWARD {
            self.backward.as_ref().and_then(LeafRevIter::get)
        } else {
            self.forward.as_ref().and_then(LeafIter::get)
        };
        let Some(other_entry) = other_entry else {
            return self.finish();
        };
        if (FORWARD && other_entry.0 > entry.0) || (!FORWARD && other_entry.0 < entry.0) {
            return Some(entry);
        }
        self.finish()
    }

    /// Checks the lower bound.
    fn check_lower_bound(&self, k: &K) -> bool {
        match self.bounds.start_bound() {
            Excluded(key) => key.compare(k).is_lt(),
            Included(key) => key.compare(k).is_le(),
            Unbounded => true,
        }
    }

    /// Checks the upper bound.
    fn check_upper_bound(&self, k: &K) -> bool {
        match self.bounds.end_bound() {
            Excluded(key) => key.compare(k).is_gt(),
            Included(key) => key.compare(k).is_ge(),
            Unbounded => true,
        }
    }
}

impl<K, V, Q, R> Clone for Range<'_, K, V, Q, R>
where
    K: Clone + Ord,
    Q: Comparable<K> + ?Sized,
    R: Clone + RangeBounds<Q>,
{
    #[inline]
    fn clone(&self) -> Self {
        Self {
            root: self.root,
            forward: self.forward.as_ref().map(LeafIter::clone),
            backward: self.backward.as_ref().map(LeafRevIter::clone),
            bounds: self.bounds.clone(),
            check_upper_bound: self.check_upper_bound,
            check_lower_bound: self.check_lower_bound,
            guard: self.guard,
            query: PhantomData,
        }
    }
}

impl<K, V, Q: ?Sized, R: RangeBounds<Q>> fmt::Debug for Range<'_, K, V, Q, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Range")
            .field("forward_iter", &self.forward)
            .field("backward_iter", &self.backward)
            .field("check_upper_bound", &self.check_upper_bound)
            .field("check_lower_bound", &self.check_lower_bound)
            .finish()
    }
}

impl<K, V, Q, R> DoubleEndedIterator for Range<'_, K, V, Q, R>
where
    K: Clone + Ord,
    Q: Comparable<K> + ?Sized,
    R: RangeBounds<Q>,
{
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if let Some(entry) = self.backward_unbounded() {
            if self.check_lower_bound && !self.check_lower_bound(entry.0) {
                return self.finish();
            }
            if likely(self.forward.is_none()) {
                return Some(entry);
            }
            return self.check_collision::<false>(entry);
        }
        self.finish()
    }

    #[inline]
    fn rfold<B, F>(mut self, mut acc: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        let Some(guard) = self.guard else {
            return acc;
        };
        if self.forward.is_some() {
            while let Some(entry) = self.next_back() {
                acc = f(acc, entry);
            }
            return acc;
        }

        let Some(entry) = self.next_back() else {
            return acc;
        };
        acc = f(acc, entry);
        let Some(mut iter) = self.backward.take() else {
            return acc;
        };
        loop {
            if self.check_lower_bound {
                for entry in iter.by_ref() {
                    if !self.check_lower_bound(entry.0) {
                        return acc;
                    }
                    acc = f(acc, entry);
                }
            } else {
                for entry in iter.by_ref() {
                    acc = f(acc, entry);
                }
            }
            let Some(entry) = iter.jump(guard) else {
                return acc;
            };
            self.set_check_lower_bound(iter.min_key());
            if self.check_lower_bound && !self.check_lower_bound(entry.0) {
                return acc;
            }
            acc = f(acc, entry);
        }
    }
}
impl<'t, K, V, Q, R> Iterator for Range<'t, K, V, Q, R>
where
    K: Clone + Ord,
    Q: Comparable<K> + ?Sized,
    R: RangeBounds<Q>,
{
    type Item = (&'t K, &'t V);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(entry) = self.forward_unbounded() {
            if self.check_upper_bound && !self.check_upper_bound(entry.0) {
                return self.finish();
            }
            if likely(self.backward.is_none()) {
                return Some(entry);
            }
            return self.check_collision::<true>(entry);
        }
        self.finish()
    }

    #[inline]
    fn fold<B, F>(mut self, mut acc: B, mut f: F) -> B
    where
        F: FnMut(B, Self::Item) -> B,
    {
        let Some(guard) = self.guard else {
            return acc;
        };
        if self.backward.is_some() {
            for entry in self.by_ref() {
                acc = f(acc, entry);
            }
            return acc;
        }

        let Some(entry) = self.next() else {
            return acc;
        };
        acc = f(acc, entry);
        let Some(mut iter) = self.forward.take() else {
            return acc;
        };
        loop {
            if self.check_upper_bound {
                for entry in iter.by_ref() {
                    if !self.check_upper_bound(entry.0) {
                        return acc;
                    }
                    acc = f(acc, entry);
                }
            } else {
                for entry in iter.by_ref() {
                    acc = f(acc, entry);
                }
            }
            let Some(entry) = iter.jump(guard) else {
                return acc;
            };
            self.set_check_upper_bound(iter.max_key());
            if self.check_upper_bound && !self.check_upper_bound(entry.0) {
                return acc;
            }
            acc = f(acc, entry);
        }
    }
}

impl<K, V, Q, R> FusedIterator for Range<'_, K, V, Q, R>
where
    K: Clone + Ord,
    Q: Comparable<K> + ?Sized,
    R: RangeBounds<Q>,
{
}

impl<K, V, Q, R> UnwindSafe for Range<'_, K, V, Q, R>
where
    Q: ?Sized,
    R: RangeBounds<Q> + UnwindSafe,
{
}

impl<K, V> fmt::Debug for Proximity<'_, K, V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exact(iter) => f.debug_tuple("Exact").field(iter).finish(),
            Self::Between(iter) => f.debug_tuple("Between").field(iter).finish(),
            Self::Smaller(iter) => f.debug_tuple("Smaller").field(iter).finish(),
            Self::Larger(iter) => f.debug_tuple("Larger").field(iter).finish(),
            Self::Empty => write!(f, "Empty"),
        }
    }
}
