//! Dual-mode primitives: loom (exhaustive interleaving) or std.
//!
//! All lock-free code imports atomics and `UnsafeCell` from here.
//! Under `cfg(loom)`, loom's instrumented types are used.
//! Under normal builds, zero-cost wrappers over std.

// ─── loom mode ─────────────────────────────────────────────

#[cfg(loom)]
pub mod cell {
    pub use loom::cell::UnsafeCell;
}

#[cfg(loom)]
pub mod sync {
    pub mod atomic {
        pub use loom::sync::atomic::{AtomicPtr, AtomicU8, Ordering};
    }
    pub use loom::sync::Arc;
}

// ─── std mode ──────────────────────────────────────────────

#[cfg(not(loom))]
pub mod cell {
    /// `UnsafeCell` wrapper with loom-compatible API.
    ///
    /// Loom's `UnsafeCell` uses closure-based access (`.with()` / `.with_mut()`)
    /// instead of std's `.get() -> *mut T`. This wrapper provides the same API
    /// over std's `UnsafeCell` with zero overhead.
    #[repr(transparent)]
    pub struct UnsafeCell<T>(::core::cell::UnsafeCell<T>);

    unsafe impl<T: Send> Send for UnsafeCell<T> {}
    unsafe impl<T: Sync> Sync for UnsafeCell<T> {}

    impl<T> UnsafeCell<T> {
        #[inline]
        pub const fn new(data: T) -> Self {
            Self(::core::cell::UnsafeCell::new(data))
        }

        #[inline]
        pub fn with<R>(&self, f: impl FnOnce(*const T) -> R) -> R {
            f(self.0.get())
        }

        #[inline]
        pub fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }
}

#[cfg(not(loom))]
pub mod sync {
    pub mod atomic {
        pub use core::sync::atomic::{AtomicPtr, AtomicU8, Ordering};
    }
    pub use ::std::sync::Arc;
}
