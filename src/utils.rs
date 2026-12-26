use std::any::TypeId;
use std::cell::UnsafeCell;
use std::future::Future;
use std::hint::unreachable_unchecked;
use std::marker::PhantomData;
use std::mem::{ManuallyDrop, needs_drop, transmute};
use std::pin::{Pin, pin};
use std::ptr::{self, NonNull};
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};

use saa::lock::Mode;
use saa::{Lock, Pager, TryLockError};
use sdd::{AtomicRaw, Owned, PrivateCollector, RawPtr};

use crate::Guard;

/// [`AsyncGuard`] is used when an asynchronous task needs to be suspended without holding epoch
/// protection.
///
/// The validity of references must be checked and verified by the user after suspension.
#[derive(Default)]
pub(crate) struct AsyncGuard {
    /// [`Guard`] that can be dropped before the task is suspended.
    guard: UnsafeCell<Option<Guard>>,
}

pub(crate) struct AsyncPager {
    /// Allows the user to await the lock anywhere in the code.
    pager: Pager<'static, Lock>,
}

/// [`LockPager`] enables asynchronous code to remotely wait for a [`Lock`].
pub(crate) trait LockPager {
    /// Registers the [`Pager`] in the [`Lock`], or synchronously waits for the [`Lock`] to be
    /// available.
    ///
    /// Returns `true` if the thread can retry the operation in place.
    #[must_use]
    fn try_wait<const READ: bool>(&mut self, lock: &Lock) -> bool;

    /// Tries to acquire the [`Lock`] synchronously, or registers the [`Pager`] in the [`Lock`] and
    /// returns an error.
    fn try_acquire<const READ: bool>(&mut self, lock: &Lock) -> Result<bool, ()>;
}

/// Maps a future's output without a second async frame holding its initial arguments.
#[inline]
pub(crate) fn map_future<F: Future, M: FnOnce(F::Output) -> R, R>(
    future: F,
    mapper: M,
) -> impl Future<Output = R> {
    struct MapFuture<F, M> {
        future: F,
        mapper: Option<M>,
    }

    impl<F: Future, M: FnOnce(F::Output) -> R, R> Future for MapFuture<F, M> {
        type Output = R;

        #[inline]
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<R> {
            let this = unsafe { self.get_unchecked_mut() };
            let future = unsafe { Pin::new_unchecked(&mut this.future) };
            match future.poll(cx) {
                Poll::Ready(output) => {
                    Poll::Ready(this.mapper.take().expect("future already completed")(
                        output,
                    ))
                }
                Poll::Pending => Poll::Pending,
            }
        }
    }

    MapFuture {
        future,
        mapper: Some(mapper),
    }
}

/// Identical to [`map_future`], except that it further allows the [`Future`] to access retired
/// values when it is cancelled.
///
/// It is specifically needed for hash containers where a cancelled [`Future`] may access locks in
/// a retired bucket array.
#[inline]
pub(crate) fn map_future_protected<F: Future, M: FnOnce(F::Output) -> R, R>(
    future: F,
    mapper: M,
) -> impl Future<Output = R> {
    struct MapFuture<F, M> {
        future: ManuallyDrop<F>,
        mapper: Option<M>,
    }

    impl<F, M> MapFuture<F, M> {
        #[cold]
        #[inline(never)]
        fn protected_drop(&mut self) {
            // The guard protects against the following data race.
            //
            // - T2: `Lock::lock_async` -> wait.
            // - T1: `Bucket::kill` -> `Lock::poison_lock`.
            // - T2: cancelled.
            // - T1: In `Lock::poison_lock` -> drain the wait queue.
            // - T2: result not materialized -> try to scan the wait queue.
            // - T1: advance the global epoch two more times and deallocate the bucket array.
            // - T2: use-after-free.
            //
            // In the above scenario, the guard is instantiated before checking the result,
            // effectively preventing T1 from deallocating the bucket array.
            let _guard = Guard::new();
            unsafe {
                ManuallyDrop::drop(&mut self.future);
            }
        }
    }

    impl<F, M> Drop for MapFuture<F, M> {
        #[inline]
        fn drop(&mut self) {
            if self.mapper.is_some() {
                self.protected_drop();
            }
        }
    }

    impl<F: Future, M: FnOnce(F::Output) -> R, R> Future for MapFuture<F, M> {
        type Output = R;

        #[inline]
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<R> {
            let this = unsafe { self.get_unchecked_mut() };
            let future = unsafe { Pin::new_unchecked(&mut *this.future) };
            match future.poll(cx) {
                Poll::Ready(output) => {
                    Poll::Ready(this.mapper.take().expect("future already completed")(
                        output,
                    ))
                }
                Poll::Pending => Poll::Pending,
            }
        }
    }

    MapFuture {
        future: ManuallyDrop::new(future),
        mapper: Some(mapper),
    }
}

/// Dereferences a pointer without checking the tag bits.
#[inline]
pub(crate) const fn deref_unchecked<T>(ptr: RawPtr<'_, T>) -> Option<&'_ T> {
    unsafe { ptr.into_ptr().as_ref_unchecked() }
}

/// Unwraps an optional value without checking the state.
#[inline]
pub(crate) const fn unwrap_unchecked<T>(v: Option<T>) -> T {
    unsafe { v.unwrap_unchecked() }
}

/// Takes the current snapshot of the value.
#[inline]
pub(crate) const fn snapshot<T>(v: &T) -> T {
    unsafe { ptr::from_ref(v).read() }
}

/// Returns `true` for explicitly recognized types in [`std`] without interior mutability.
#[inline]
pub(crate) fn is_known_immutable<T: ?Sized>() -> bool {
    /// Returns a lifetime-erased [`TypeId`]
    ///
    /// The code was copied from the [`typeid`](https://crates.io/crates/typeid) crate.
    #[allow(clippy::inline_always)]
    #[inline(always)]
    fn type_id<T: ?Sized>() -> TypeId {
        trait NonStaticAny {
            /// Returns a [`TypeId`].
            fn type_id(&self) -> TypeId
            where
                Self: 'static;
        }

        impl<T: ?Sized> NonStaticAny for PhantomData<T> {
            /// Returns the [`TypeId`] of `T`.
            #[inline(always)]
            fn type_id(&self) -> TypeId
            where
                Self: 'static,
            {
                TypeId::of::<T>()
            }
        }

        let phantom_data = PhantomData::<T>;
        NonStaticAny::type_id(unsafe {
            // Erase the lifetime.
            transmute::<&dyn NonStaticAny, &(dyn NonStaticAny + 'static)>(&phantom_data)
        })
    }

    let id = type_id::<T>();
    id == TypeId::of::<()>()
        || id == TypeId::of::<i8>()
        || id == TypeId::of::<i16>()
        || id == TypeId::of::<i32>()
        || id == TypeId::of::<i64>()
        || id == TypeId::of::<i128>()
        || id == TypeId::of::<isize>()
        || id == TypeId::of::<u8>()
        || id == TypeId::of::<u16>()
        || id == TypeId::of::<u32>()
        || id == TypeId::of::<u64>()
        || id == TypeId::of::<u128>()
        || id == TypeId::of::<usize>()
        || id == TypeId::of::<f32>()
        || id == TypeId::of::<f64>()
        || id == TypeId::of::<char>()
        || id == TypeId::of::<bool>()
        || id == TypeId::of::<std::cmp::Ordering>()
        || id == TypeId::of::<std::ffi::CString>()
        || id == TypeId::of::<std::ffi::OsString>()
        || id == TypeId::of::<std::net::IpAddr>()
        || id == TypeId::of::<std::net::Ipv4Addr>()
        || id == TypeId::of::<std::net::Ipv6Addr>()
        || id == TypeId::of::<std::net::SocketAddr>()
        || id == TypeId::of::<std::net::SocketAddrV4>()
        || id == TypeId::of::<std::net::SocketAddrV6>()
        || id == TypeId::of::<std::num::NonZeroI8>()
        || id == TypeId::of::<std::num::NonZeroI16>()
        || id == TypeId::of::<std::num::NonZeroI32>()
        || id == TypeId::of::<std::num::NonZeroI64>()
        || id == TypeId::of::<std::num::NonZeroI128>()
        || id == TypeId::of::<std::num::NonZeroIsize>()
        || id == TypeId::of::<std::num::NonZeroU8>()
        || id == TypeId::of::<std::num::NonZeroU16>()
        || id == TypeId::of::<std::num::NonZeroU32>()
        || id == TypeId::of::<std::num::NonZeroU64>()
        || id == TypeId::of::<std::num::NonZeroU128>()
        || id == TypeId::of::<std::num::NonZeroUsize>()
        || id == TypeId::of::<std::path::PathBuf>()
        || id == TypeId::of::<std::rc::Rc<[u8]>>()
        || id == TypeId::of::<std::rc::Rc<str>>()
        || id == TypeId::of::<std::sync::Arc<[u8]>>()
        || id == TypeId::of::<std::sync::Arc<str>>()
        || id == TypeId::of::<std::time::Duration>()
        || id == TypeId::of::<std::time::Instant>()
        || id == TypeId::of::<std::time::SystemTime>()
        || id == TypeId::of::<Box<[u8]>>()
        || id == TypeId::of::<Box<str>>()
        || id == TypeId::of::<String>()
        || id == TypeId::of::<Vec<u8>>()
        || id == TypeId::of::<&[u8]>()
        || id == TypeId::of::<&str>()
        || id == TypeId::of::<&std::path::Path>()
        || id == TypeId::of::<&std::ffi::OsStr>()
        || id == TypeId::of::<&std::ffi::CStr>()
}

/// Gets an [`Owned`] from a [`RawPtr`].
#[inline]
pub(crate) fn get_owned<T>(ptr: RawPtr<'_, T>) -> Option<Owned<T>> {
    unsafe { Owned::from_raw(ptr) }
}

/// Drops the pointed-to instance of the supplied [`RawPtr`].
#[inline]
pub(crate) fn drop_in_place<T>(ptr: RawPtr<'_, T>) {
    unsafe {
        if let Some(owned) = Owned::from_raw(ptr) {
            owned.drop_in_place();
        }
    }
}

/// Passes the pointed-to instance of the supplied [`RawPtr`] to a [`PrivateCollector`] if `D` needs
/// `drop`.
#[inline]
pub(crate) fn retire<D, T>(
    ptr: RawPtr<'_, T>,
    private_collector: &PrivateCollector,
    guard: &Guard,
) {
    if let Some(owned) = get_owned(ptr) {
        if cfg!(feature = "loom") || needs_drop::<D>() {
            unsafe {
                private_collector.collect_owned(owned, guard);
            }
        }
    }
}

/// Returns a fake reference for passing a reference to `U` when it is ensured that the returned
/// reference is never used.
#[inline]
pub(crate) const fn fake_ref<'l, T, U>(v: &T) -> &'l U {
    unsafe { &*ptr::from_ref(v).cast::<U>() }
}

/// Turns a reference into a [`NonNull`] pointer.
#[inline]
pub(crate) const fn into_non_null<T: Sized>(t: &T) -> NonNull<T> {
    unsafe { NonNull::new_unchecked(ptr::from_ref(t).cast_mut()) }
}

/// Hint indicating that the code path is cold.
#[cold]
pub(crate) const fn cold_path() {}

/// Hint indicating that the condition is likely to be true.
#[allow(clippy::inline_always)]
#[inline(always)]
pub(crate) const fn likely(cond: bool) -> bool {
    if cond {
        true
    } else {
        cold_path();
        false
    }
}

/// Marker indicating that execution of any code following it is undefined behavior.
#[inline]
pub(crate) const fn undefined() -> ! {
    unsafe { unreachable_unchecked() }
}

/// Yields the current task.
#[inline]
pub(crate) async fn yield_task() {
    struct Yield(bool);

    impl Future for Yield {
        type Output = ();

        #[inline]
        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.0 {
                Poll::Ready(())
            } else {
                self.get_mut().0 = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }
    }

    Yield(false).await;
}

impl AsyncGuard {
    /// Returns `true` if the [`AsyncGuard`] contains a valid [`Guard`].
    #[inline]
    pub(crate) const fn has_guard(&self) -> bool {
        unsafe { (*self.guard.get()).is_some() }
    }

    /// Returns or creates a new [`Guard`].
    ///
    /// # Safety
    ///
    /// The caller must ensure that any references derived from the returned [`Guard`] do not
    /// outlive the underlying instance.
    #[inline]
    pub(crate) fn guard(&self) -> &Guard {
        unsafe { (*self.guard.get()).get_or_insert_with(Guard::new) }
    }

    /// Resets the [`AsyncGuard`] to its initial state.
    #[inline]
    pub(crate) fn reset(&self) {
        unsafe {
            *self.guard.get() = None;
        }
    }

    /// Loads the value of the [`AtomicRaw`] without exposing the [`Guard`] or checking tag bits.
    #[inline]
    pub(crate) fn load_unchecked<T>(&self, atomic_ptr: &AtomicRaw<T>, mo: Ordering) -> Option<&T> {
        deref_unchecked(atomic_ptr.load(mo, self.guard()))
    }

    /// Checks if the reference is valid.
    #[inline]
    pub(crate) fn check_ref<T>(&self, atomic_ptr: &AtomicRaw<T>, r: &T, mo: Ordering) -> bool {
        self.load_unchecked(atomic_ptr, mo)
            .is_some_and(|s| ptr::eq(s, r))
    }
}

// SAFETY: this is the sole purpose of `AsyncGuard`; Send-safety should be ensured by the user,
// e.g., the `AsyncGuard` should always be reset before the task is suspended.
unsafe impl Send for AsyncGuard {}
unsafe impl Sync for AsyncGuard {}

impl AsyncPager {
    /// Waits asynchronously for the [`Lock`] to become available.
    #[inline]
    pub async fn wait(self: &mut Pin<&mut Self>) {
        let this = unsafe { ptr::read(self) };
        let mut pinned_pager = unsafe { Pin::new_unchecked(&mut this.get_unchecked_mut().pager) };
        let _result = pinned_pager.poll_async().await;
    }
}

impl Default for AsyncPager {
    #[inline]
    fn default() -> Self {
        Self {
            pager: unsafe { transmute::<Pager<'_, Lock>, Pager<'static, Lock>>(Pager::default()) },
        }
    }
}

impl LockPager for Pin<&mut AsyncPager> {
    #[inline]
    fn try_wait<const READ: bool>(&mut self, lock: &Lock) -> bool {
        let this = unsafe { ptr::read(self) };
        let mut pinned_pager = unsafe {
            let pager_ref = transmute::<&mut Pager<'static, Lock>, &mut Pager<Lock>>(
                &mut this.get_unchecked_mut().pager,
            );
            Pin::new_unchecked(pager_ref)
        };
        let mode = if READ {
            Mode::WaitShared
        } else {
            Mode::WaitExclusive
        };
        lock.register_pager(&mut pinned_pager, mode, false);
        false
    }

    #[inline]
    fn try_acquire<const READ: bool>(&mut self, lock: &Lock) -> Result<bool, ()> {
        let result = if READ {
            lock.try_share()
        } else {
            lock.try_lock()
        };
        if likely(result.is_ok()) {
            return Ok(true);
        } else if result == Err(TryLockError::Poisoned) {
            return Ok(false);
        }
        let _: bool = self.try_wait::<READ>(lock);
        Err(())
    }
}

impl LockPager for () {
    #[inline]
    fn try_wait<const READ: bool>(&mut self, lock: &Lock) -> bool {
        let mut pinned_pager = pin!(Pager::default());
        let mode = if READ {
            Mode::WaitShared
        } else {
            Mode::WaitExclusive
        };
        lock.register_pager(&mut pinned_pager, mode, true);
        pinned_pager.poll_sync().is_ok_and(|r| r)
    }

    #[inline]
    fn try_acquire<const READ: bool>(&mut self, lock: &Lock) -> Result<bool, ()> {
        Ok((READ && lock.share_sync()) || (!READ && lock.lock_sync()))
    }
}

#[cfg(test)]
mod tests {
    use super::is_known_immutable;

    #[test]
    fn known_immutable() {
        assert!(is_known_immutable::<()>());
        assert!(is_known_immutable::<i8>());
        assert!(is_known_immutable::<i16>());
        assert!(is_known_immutable::<i32>());
        assert!(is_known_immutable::<i64>());
        assert!(is_known_immutable::<i128>());
        assert!(is_known_immutable::<isize>());
        assert!(is_known_immutable::<u8>());
        assert!(is_known_immutable::<u16>());
        assert!(is_known_immutable::<u32>());
        assert!(is_known_immutable::<u64>());
        assert!(is_known_immutable::<u128>());
        assert!(is_known_immutable::<usize>());
        assert!(is_known_immutable::<f32>());
        assert!(is_known_immutable::<f64>());
        assert!(is_known_immutable::<char>());
        assert!(is_known_immutable::<bool>());
        assert!(is_known_immutable::<std::cmp::Ordering>());
        assert!(is_known_immutable::<std::ffi::CString>());
        assert!(is_known_immutable::<std::ffi::OsString>());
        assert!(is_known_immutable::<std::net::IpAddr>());
        assert!(is_known_immutable::<std::net::Ipv4Addr>());
        assert!(is_known_immutable::<std::net::Ipv6Addr>());
        assert!(is_known_immutable::<std::net::SocketAddr>());
        assert!(is_known_immutable::<std::net::SocketAddrV4>());
        assert!(is_known_immutable::<std::net::SocketAddrV6>());
        assert!(is_known_immutable::<std::num::NonZeroI8>());
        assert!(is_known_immutable::<std::num::NonZeroI16>());
        assert!(is_known_immutable::<std::num::NonZeroI32>());
        assert!(is_known_immutable::<std::num::NonZeroI64>());
        assert!(is_known_immutable::<std::num::NonZeroI128>());
        assert!(is_known_immutable::<std::num::NonZeroIsize>());
        assert!(is_known_immutable::<std::num::NonZeroU8>());
        assert!(is_known_immutable::<std::num::NonZeroU16>());
        assert!(is_known_immutable::<std::num::NonZeroU32>());
        assert!(is_known_immutable::<std::num::NonZeroU64>());
        assert!(is_known_immutable::<std::num::NonZeroU128>());
        assert!(is_known_immutable::<std::num::NonZeroUsize>());
        assert!(is_known_immutable::<std::path::PathBuf>());
        assert!(is_known_immutable::<std::rc::Rc<[u8]>>());
        assert!(is_known_immutable::<std::rc::Rc<str>>());
        assert!(is_known_immutable::<std::sync::Arc<[u8]>>());
        assert!(is_known_immutable::<std::sync::Arc<str>>());
        assert!(is_known_immutable::<std::time::Duration>());
        assert!(is_known_immutable::<std::time::Instant>());
        assert!(is_known_immutable::<std::time::SystemTime>());
        assert!(is_known_immutable::<Box<[u8]>>());
        assert!(is_known_immutable::<Box<str>>());
        assert!(is_known_immutable::<String>());
        assert!(is_known_immutable::<Vec<u8>>());
        assert!(is_known_immutable::<&[u8]>());
        assert!(is_known_immutable::<&str>());
        assert!(is_known_immutable::<&std::path::Path>());
        assert!(is_known_immutable::<&std::ffi::OsStr>());
        assert!(is_known_immutable::<&std::ffi::CStr>());
        assert!(!is_known_immutable::<std::cell::Cell<u32>>());
        assert!(!is_known_immutable::<std::sync::atomic::AtomicUsize>());
        assert!(!is_known_immutable::<&std::sync::atomic::AtomicUsize>());
    }
}
