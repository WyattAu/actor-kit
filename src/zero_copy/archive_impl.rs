//! Zero-copy message path via archive-kit.
//!
//! The estate archive format replaces rkyv here: a versioned envelope,
//! mandatory validation, and borrowed views through `ArchiveView`.
//!
//! # Usage
//!
//! ```ignore
//! use actor_kit::zero_copy::{encode, decode, decode_ref};
//!
//! let value = MyMessage { id: 42 };
//! let bytes = encode(&value)?;
//! let restored: MyMessage = decode(&bytes)?;
//! let view = decode_ref::<MyMessage>(&bytes)?;
//! ```

use std::marker::PhantomData;

use archive_kit::{read_archive, read_view, write_archive_owned, ArchiveView, Layout};

use crate::error::{Error, Result};

/// Encodes a value into archive bytes.
///
/// # Errors
/// The signature keeps the actor error type; owned archive writes cannot fail.
pub fn encode<T: Layout>(value: &T) -> Result<Vec<u8>> {
    Ok(write_archive_owned(value))
}

/// Decodes archive bytes into an owned value.
///
/// # Errors
/// [`Error::serialization`] when the envelope, schema or payload is invalid.
pub fn decode<T: Layout>(bytes: &[u8]) -> Result<T> {
    read_archive(bytes).map_err(|e| Error::serialization(format!("archive decode failed: {e}")))
}

/// Decodes archive bytes as a borrowed zero-copy view.
///
/// # Errors
/// [`Error::serialization`] when the archive is invalid.
pub fn decode_ref<T: ArchiveView>(bytes: &[u8]) -> Result<T::View<'_>> {
    read_view::<T>(bytes).map_err(|e| Error::serialization(format!("archive view failed: {e}")))
}

/// Compatibility alias for [`encode`] (rkyv-era name).
///
/// # Errors
/// As [`encode`].
pub fn encode_rkyv<T: Layout>(value: &T) -> Result<Vec<u8>> {
    encode(value)
}

/// Compatibility alias for [`decode`] (rkyv-era name).
///
/// # Errors
/// As [`decode`].
pub fn decode_rkyv<T: Layout>(bytes: &[u8]) -> Result<T> {
    decode(bytes)
}

/// Compatibility alias for [`decode_ref`] (rkyv-era name).
///
/// # Errors
/// As [`decode_ref`].
pub fn decode_rkyv_ref<T: ArchiveView>(bytes: &[u8]) -> Result<T::View<'_>> {
    decode_ref::<T>(bytes)
}

/// Wrapper holding archive bytes for an actor message.
///
/// `ZeroCopyMessage<T>` is the transport type used when sending messages
/// between actors on the same node: it stores the archive bytes and
/// provides borrowed views or full decodes on the receiving side.
pub struct ZeroCopyMessage<T> {
    bytes: Vec<u8>,
    _marker: PhantomData<T>,
}

impl<T> std::fmt::Debug for ZeroCopyMessage<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ZeroCopyMessage")
            .field("bytes", &self.bytes.len())
            .finish()
    }
}

impl<T> ZeroCopyMessage<T> {
    /// The archive byte slice.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Consumes the wrapper, returning the byte buffer.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Byte length.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// True when empty.
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

impl<T: Layout> ZeroCopyMessage<T> {
    /// Serializes `value`.
    ///
    /// # Errors
    /// As [`encode`].
    pub fn new(value: &T) -> Result<Self> {
        Ok(Self {
            bytes: encode(value)?,
            _marker: PhantomData,
        })
    }

    /// Reconstructs the wrapper from bytes, validating them first.
    ///
    /// # Errors
    /// [`Error::serialization`] when the bytes are not a valid archive of `T`.
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self> {
        let _: T = decode(&bytes)?;
        Ok(Self {
            bytes,
            _marker: PhantomData,
        })
    }

    /// Deserializes into an owned value.
    ///
    /// # Errors
    /// As [`decode`].
    pub fn decode(&self) -> Result<T> {
        decode(&self.bytes)
    }
}

impl<T: ArchiveView> ZeroCopyMessage<T> {
    /// Borrowed view over the stored archive.
    ///
    /// # Errors
    /// As [`decode_ref`].
    pub fn decode_ref(&self) -> Result<T::View<'_>> {
        decode_ref::<T>(&self.bytes)
    }
}

/// Timing report for one message.
#[derive(Debug, Clone, Copy, Default)]
pub struct SerializationLatency {
    /// Time spent encoding, in nanoseconds.
    pub encode_ns: u64,
    /// Time spent decoding (owned), in nanoseconds.
    pub decode_ns: u64,
    /// Time spent decoding (zero-copy view), in nanoseconds.
    pub decode_ref_ns: u64,
    /// Size of the archive payload in bytes.
    pub payload_bytes: usize,
}

/// Measures one encode, one owned decode and one view decode.
///
/// # Errors
/// [`Error::serialization`] if any step fails.
pub fn measure_latency<T: ArchiveView>(value: &T) -> Result<SerializationLatency> {
    use std::time::Instant;

    let start = Instant::now();
    let bytes = encode(value)?;
    let encode_ns = start.elapsed().as_nanos() as u64;
    let payload_bytes = bytes.len();

    let start = Instant::now();
    let _owned: T = decode(&bytes)?;
    let decode_ns = start.elapsed().as_nanos() as u64;

    let start = Instant::now();
    let _view = decode_ref::<T>(&bytes)?;
    let decode_ref_ns = start.elapsed().as_nanos() as u64;

    Ok(SerializationLatency {
        encode_ns,
        decode_ns,
        decode_ref_ns,
        payload_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Clone, PartialEq, archive_kit::Archive)]
    #[archive(schema = "actor.simple.v1", kind = "simple")]
    struct SimpleMessage {
        id: u64,
        label: String,
        flag: bool,
    }

    #[derive(Debug, Clone, PartialEq, archive_kit::Archive)]
    #[archive(schema = "actor.inner.v1", kind = "inner")]
    struct InnerData {
        values: Vec<u8>,
        name: String,
    }

    #[derive(Debug, Clone, PartialEq, archive_kit::Archive)]
    #[archive(schema = "actor.nested.v1", kind = "nested")]
    struct NestedMessage {
        id: u64,
        inner: InnerData,
        extra: Option<String>,
    }

    fn simple() -> SimpleMessage {
        SimpleMessage {
            id: 42,
            label: "hello".into(),
            flag: true,
        }
    }

    fn nested() -> NestedMessage {
        NestedMessage {
            id: 7,
            inner: InnerData {
                values: vec![1, 2, 3],
                name: "inner".into(),
            },
            extra: Some("outer".into()),
        }
    }

    #[test]
    fn roundtrip_simple_struct() {
        let original = simple();
        let bytes = encode(&original).expect("encode");
        let restored: SimpleMessage = decode(&bytes).expect("decode");
        assert_eq!(restored, original);
    }

    #[test]
    fn roundtrip_nested_struct() {
        let original = nested();
        let bytes = encode(&original).expect("encode");
        let restored: NestedMessage = decode(&bytes).expect("decode");
        assert_eq!(restored, original);
    }

    #[test]
    fn zero_copy_ref_access() {
        let original = simple();
        let bytes = encode(&original).expect("encode");
        let view = decode_ref::<SimpleMessage>(&bytes).expect("view");
        assert_eq!(view.id(), original.id);
        assert_eq!(view.label(), original.label);
        assert_eq!(view.flag(), original.flag);
        // Borrowed, not copied.
        let base = bytes.as_ptr() as usize;
        assert!((base..base + bytes.len()).contains(&(view.label().as_ptr() as usize)));
    }

    #[test]
    fn zero_copy_message_wrapper_roundtrip() {
        let original = simple();
        let msg = ZeroCopyMessage::new(&original).expect("wrap");
        assert_eq!(msg.len(), msg.as_bytes().len());
        assert!(!msg.is_empty());
        let restored: SimpleMessage = msg.decode().expect("decode");
        assert_eq!(restored, original);
    }

    #[test]
    fn zero_copy_message_ref_access() {
        let original = simple();
        let msg = ZeroCopyMessage::new(&original).expect("wrap");
        let view = msg.decode_ref().expect("view");
        assert_eq!(view.id(), original.id);
        assert_eq!(view.label(), original.label);
    }

    #[test]
    fn zero_copy_message_from_bytes_roundtrip() {
        let original = simple();
        let bytes = encode(&original).expect("encode");
        let msg: ZeroCopyMessage<SimpleMessage> =
            ZeroCopyMessage::from_bytes(bytes).expect("from_bytes");
        let restored: SimpleMessage = msg.decode().expect("decode");
        assert_eq!(restored, original);
    }

    #[test]
    fn from_bytes_rejects_garbage() {
        let err = ZeroCopyMessage::<SimpleMessage>::from_bytes(vec![1, 2, 3])
            .expect_err("garbage must be rejected");
        assert!(format!("{err}").contains("archive"), "{err}");
    }

    #[test]
    fn measure_latency_does_not_panic() {
        let latency = measure_latency(&simple()).expect("measure");
        assert!(latency.payload_bytes > 0);
    }
}
