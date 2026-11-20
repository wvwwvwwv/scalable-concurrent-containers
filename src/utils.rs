use std::cell::UnsafeCell;
use std::future::Future;
use std::hint::unreachable_unchecked;
use std::mem::needs_drop;
use std::pin::{Pin, pin};
use std::ptr::{self, NonNull};
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};

use saa::lock::Mode;
use saa::{Lock, Pager, TryLockError};
use sdd::{AtomicRaw, Owned, PrivateCollector, RawPtr};
use std::any::type_name;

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

/// Maps a future's output without a second async frame holding its initial arguments.
#[inline]
pub(crate) fn map_future<F: Future, M: FnOnce(F::Output) -> R, R>(
    future: F,
    mapper: M,
) -> impl Future<Output = R> {
    MapFuture {
        future,
        mapper: Some(mapper),
    }
}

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

pub(crate) struct AsyncPager {
    /// Allows the user to await the lock anywhere in the code.
    pager: Pager<'static, Lock>,
}

/// [`LockPager`] enables asynchronous code to remotely wait for a [`Lock`].
pub(crate) trait LockPager {
    /// Registers the [`Pager`] in the [`Lock`], or synchronously waits for the [`Lock`] to be
    /// available.
    ///
    /// Returns `true` if the thread can retry the operation in-place.
    #[must_use]
    fn try_wait<const READ: bool>(&mut self, lock: &Lock) -> bool;

    /// Tries to acquire the [`Lock`] synchronously, or registers the [`Pager`] in the [`Lock`] and
    /// returns an error.
    fn try_acquire<const READ: bool>(&mut self, lock: &Lock) -> Result<bool, ()>;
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

/// Returns `true` if the type is primitive.
///
/// It may return a false negative result.
#[inline]
pub(crate) fn is_primitive<T: ?Sized>() -> bool {
    matches!(
        type_name::<T>(),
        "i8" | "i16"
            | "i32"
            | "i64"
            | "i128"
            | "isize"
            | "u8"
            | "u16"
            | "u32"
            | "u64"
            | "u128"
            | "usize"
            | "f32"
            | "f64"
            | "char"
            | "bool"
            | "()"
    )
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
pub const fn into_non_null<T: Sized>(t: &T) -> NonNull<T> {
    unsafe { NonNull::new_unchecked(ptr::from_ref(t).cast_mut()) }
}

/// Hint indicating that the code path is cold.
#[cold]
pub const fn cold_path() {}

/// Hint indicating that the condition is likely to be true.
#[allow(clippy::inline_always)]
#[inline(always)]
pub const fn likely(cond: bool) -> bool {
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
    /// Awaits the [`Lock`] to be available.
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
            pager: unsafe {
                std::mem::transmute::<Pager<'_, Lock>, Pager<'static, Lock>>(Pager::default())
            },
        }
    }
}

impl LockPager for Pin<&mut AsyncPager> {
    #[inline]
    fn try_wait<const READ: bool>(&mut self, lock: &Lock) -> bool {
        let this = unsafe { ptr::read(self) };
        let mut pinned_pager = unsafe {
            let pager_ref = std::mem::transmute::<&mut Pager<'static, Lock>, &mut Pager<Lock>>(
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
    use super::is_primitive;

    #[cfg(not(feature = "loom"))]
    mod future_mapping {
        use std::cell::Cell;
        use std::future::Future;
        use std::marker::PhantomPinned;
        use std::pin::Pin;
        use std::ptr;
        use std::task::{Context, Poll};

        use futures::task::noop_waker_ref;

        use crate::utils::map_future;

        struct DropTracker<'a>(&'a Cell<usize>);

        impl Drop for DropTracker<'_> {
            fn drop(&mut self) {
                self.0.set(self.0.get() + 1);
            }
        }

        struct PinnedFuture<'a> {
            address: Cell<*const ()>,
            _tracker: DropTracker<'a>,
            _pin: PhantomPinned,
        }

        impl Future for PinnedFuture<'_> {
            type Output = usize;

            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<usize> {
                let this = self.as_ref().get_ref();
                let address = ptr::from_ref(this).cast();
                if this.address.get().is_null() {
                    this.address.set(address);
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    assert_eq!(this.address.get(), address);
                    Poll::Ready(7)
                }
            }
        }

        #[test]
        fn pinning_and_cancellation() {
            let inner_drops = Cell::new(0);
            let mapper_drops = Cell::new(0);
            let called = Cell::new(false);
            let mut context = Context::from_waker(noop_waker_ref());
            for cancel in [false, true] {
                let tracker = DropTracker(&mapper_drops);
                let called = &called;
                let mut future = Box::pin(map_future(
                    PinnedFuture {
                        address: Cell::new(ptr::null()),
                        _tracker: DropTracker(&inner_drops),
                        _pin: PhantomPinned,
                    },
                    move |output| {
                        called.set(true);
                        drop(tracker);
                        output + 1
                    },
                ));
                called.set(false);
                assert!(future.as_mut().poll(&mut context).is_pending());
                assert!(!called.get());
                if !cancel {
                    assert_eq!(future.as_mut().poll(&mut context), Poll::Ready(8));
                    assert!(called.get());
                }
                drop(future);
                assert_eq!(inner_drops.get(), if cancel { 2 } else { 1 });
                assert_eq!(mapper_drops.get(), inner_drops.get());
                assert_eq!(called.get(), !cancel);
            }
        }
    }

    #[test]
    fn primitive_checker() {
        assert!(is_primitive::<i8>());
        assert!(is_primitive::<i16>());
        assert!(is_primitive::<i32>());
        assert!(is_primitive::<i64>());
        assert!(is_primitive::<i128>());
        assert!(is_primitive::<isize>());
        assert!(is_primitive::<u8>());
        assert!(is_primitive::<u16>());
        assert!(is_primitive::<u32>());
        assert!(is_primitive::<u64>());
        assert!(is_primitive::<u128>());
        assert!(is_primitive::<usize>());
        assert!(is_primitive::<f32>());
        assert!(is_primitive::<f64>());
        assert!(is_primitive::<char>());
        assert!(is_primitive::<bool>());
        assert!(is_primitive::<()>());
        assert!(!is_primitive::<((), ())>());
    }
}
