//! Zero-Copy Message Path via archive-kit
//!
//! Provides zero-copy serialization/deserialization for inter-actor messaging
//! on the same node, avoiding the allocation overhead of the postcard (CBOR)
//! path.
//!
//! # Usage
//!
//! ```ignore
//! use actor_kit::zero_copy::{encode, decode};
//!
//! let value = MyMessage { id: 42, data: vec![1, 2, 3] };
//! let bytes = encode(&value)?;
//! let restored: MyMessage = decode(&bytes)?;
//! ```

mod archive_impl;
pub use archive_impl::*;
