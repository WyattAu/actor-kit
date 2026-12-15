//! Cache-line padding for independently written atomics.
//!
//! CACHELINE-STANDARD CL-1 fixes the assumed cacheline at 64 bytes on
//! x86_64 and aarch64, and CL-3 prefers the L0 `CachePadded<T>`. This crate
//! has no kit dependency in that slot, so it carries the same shape locally,
//! exactly like uring-kit's `Padded<T>` (the standard's own precedent for a
//! crate that cannot import the L0 type).

/// A value aligned to (and therefore starting a) 64-byte cache line.
///
/// Wrapping an atomic in this type guarantees it never shares a line with a
/// neighbouring field, so independent writers on different threads stop
/// invalidating each other's lines (CL-4). `Deref` keeps call sites reading
/// as plain atomics.
#[repr(align(64))]
pub(crate) struct Padded<T>(pub(crate) T);

impl<T> std::ops::Deref for Padded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

// CL-10: the wrapper must actually span a cacheline.
const _: () = assert!(
    std::mem::size_of::<Padded<u64>>() >= 64,
    "Padded<T> must be at least one 64-byte cacheline"
);
