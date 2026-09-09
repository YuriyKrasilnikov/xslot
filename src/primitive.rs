//! Standard-library compatibility primitives for the retained pre-RCU adapter.
//!
//! This is the std-only form of the previous wrapper.  It preserves the
//! closure-based `UnsafeCell` access consumed by the retained RCU module.

pub mod cell {
    /// `UnsafeCell` wrapper with the former closure-based access API.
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
        pub fn with_mut<R>(&self, f: impl FnOnce(*mut T) -> R) -> R {
            f(self.0.get())
        }
    }
}

pub mod sync {
    pub mod atomic {
        pub use core::sync::atomic::{AtomicPtr, Ordering};
    }
    pub use ::std::sync::Arc;
}
