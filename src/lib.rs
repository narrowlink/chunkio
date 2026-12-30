mod error;
use std::{
    pin::Pin,
    task::{Context, Poll},
};

pub use error::ChunkIOError;
use futures::{Sink, SinkExt, Stream, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::{
    bytes::{Buf, BytesMut},
    codec::{Decoder, Encoder, Framed},
};

pub const DEFAULT_MAX_CHUNK_LENGTH: usize = 8 * 1024 * 1024;

pub struct ChunkIO<T>(Framed<T, ChunkIOProto>);

impl<T> ChunkIO<T> {
    pub fn new(io: T) -> ChunkIO<T>
    where
        T: AsyncRead + AsyncWrite,
    {
        ChunkIO(tokio_util::codec::Framed::new(io, ChunkIOProto::default()))
    }

    pub fn with_max_chunk_length(io: T, max_chunk_length: usize) -> ChunkIO<T>
    where
        T: AsyncRead + AsyncWrite,
    {
        ChunkIO(tokio_util::codec::Framed::new(
            io,
            ChunkIOProto {
                current_index: (0, 0),
                max_chunk_length,
            },
        ))
    }
}

impl<T> Stream for ChunkIO<T>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    type Item = Result<Vec<u8>, ChunkIOError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Option<Self::Item>> {
        self.0.poll_next_unpin(cx)
    }
}

impl<T> Sink<Vec<u8>> for ChunkIO<T>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    type Error = ChunkIOError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready_unpin(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: Vec<u8>) -> Result<(), Self::Error> {
        self.0.start_send_unpin(item)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Result<(), Self::Error>> {
        self.0.poll_flush_unpin(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Result<(), Self::Error>> {
        self.0.poll_close_unpin(cx)
    }
}

struct ChunkIOProto {
    current_index: (u64, u64), // send index, receive index
    max_chunk_length: usize,
}

impl Default for ChunkIOProto {
    fn default() -> Self {
        Self {
            current_index: (0, 0),
            max_chunk_length: DEFAULT_MAX_CHUNK_LENGTH,
        }
    }
}

fn decode_be_u64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0u64, |acc, &b| (acc << 8) | b as u64)
}

impl Decoder for ChunkIOProto {
    type Item = Vec<u8>;

    type Error = ChunkIOError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.is_empty() {
            return Ok(None);
        }
        let index_pointer = (src[0] >> 4) as usize;
        let len_pointer = (src[0] & 0x0f) as usize;
        if index_pointer > 8 || len_pointer == 0 || len_pointer > 8 {
            return Err(ChunkIOError::InvalidChunk);
        }
        let header_len = 1 + index_pointer + len_pointer;
        if src.len() < header_len {
            return Ok(None);
        }
        let index = decode_be_u64(&src[1..1 + index_pointer]);
        if self.current_index.1 != index {
            return Err(ChunkIOError::OutOfOrder);
        }

        let length = decode_be_u64(&src[1 + index_pointer..header_len]);
        if length == 0 {
            return Err(ChunkIOError::InvalidChunk);
        }
        let length_usize = usize::try_from(length).map_err(|_| ChunkIOError::ChunkTooLarge)?;
        if length_usize > self.max_chunk_length {
            return Err(ChunkIOError::ChunkTooLarge);
        }
        let total_len = header_len
            .checked_add(length_usize)
            .ok_or(ChunkIOError::ChunkTooLarge)?;
        if src.len() < total_len {
            return Ok(None);
        }
        let next_index = self
            .current_index
            .1
            .checked_add(length)
            .ok_or(ChunkIOError::IndexOverflow)?;
        src.advance(header_len);
        self.current_index.1 = next_index;
        Ok(Some(src.split_to(length_usize).to_vec()))
    }
}

impl Encoder<Vec<u8>> for ChunkIOProto {
    type Error = ChunkIOError;

    fn encode(&mut self, item: Vec<u8>, dst: &mut BytesMut) -> Result<(), Self::Error> {
        if item.is_empty() {
            return Err(ChunkIOError::InvalidChunk);
        }
        let item_len = u64::try_from(item.len()).map_err(|_| ChunkIOError::ChunkTooLarge)?;
        let next_index = self
            .current_index
            .0
            .checked_add(item_len)
            .ok_or(ChunkIOError::IndexOverflow)?;

        let index_bytes = self.current_index.0.to_be_bytes();
        let index_start = index_bytes.iter().position(|&b| b != 0).unwrap_or(8);
        let index = &index_bytes[index_start..];

        let length_bytes = item_len.to_be_bytes();
        let length_start = length_bytes.iter().position(|&b| b != 0).unwrap_or(8);
        let length = &length_bytes[length_start..];

        dst.reserve(1 + index.len() + length.len() + item.len());
        dst.extend_from_slice(&[((index.len() as u8) << 4) | (length.len() as u8)]);
        dst.extend_from_slice(index);
        dst.extend_from_slice(length);
        dst.extend_from_slice(&item);
        self.current_index.0 = next_index;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_all_index_widths() {
        let indices = [
            0u64,
            1,
            0xff,
            0x100,
            0xffff,
            0x1_0000,
            0x0100_0000,
            0x01_0000_0000,
            0x0100_0000_0000,
            0x01_0000_0000_0000,
            0x0100_0000_0000_0000,
        ];
        for start in indices {
            let mut proto = ChunkIOProto {
                current_index: (start, start),
                max_chunk_length: DEFAULT_MAX_CHUNK_LENGTH,
            };
            let payload = vec![0x42, 0x99, 0xaa];
            let mut buf = BytesMut::new();
            proto.encode(payload.clone(), &mut buf).unwrap();
            let decoded = proto.decode(&mut buf).unwrap().unwrap();
            assert_eq!(decoded, payload, "failed for start index {start:#x}");
            assert!(buf.is_empty());
            assert_eq!(proto.current_index, (start + 3, start + 3));
        }
    }

    #[test]
    fn roundtrip_length_widths() {
        let lengths = [1usize, 255, 256, 65535, 65536, 70000];
        for len in lengths {
            let mut proto = ChunkIOProto::default();
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let mut buf = BytesMut::new();
            proto.encode(payload.clone(), &mut buf).unwrap();
            let decoded = proto.decode(&mut buf).unwrap().unwrap();
            assert_eq!(decoded, payload, "failed for length {len}");
            assert!(buf.is_empty());
        }
    }

    #[test]
    fn multi_chunk_stream_crosses_64kib_and_partial_decode() {
        let mut encoder = ChunkIOProto::default();
        let mut wire = BytesMut::new();
        let mut expected = Vec::new();
        for i in 0..5u8 {
            let chunk = vec![i + 1; 20_000];
            encoder.encode(chunk.clone(), &mut wire).unwrap();
            expected.push(chunk);
        }

        let mut decoder = ChunkIOProto::default();
        let mut partial = BytesMut::new();
        let mut received = Vec::new();

        for byte in wire.as_ref() {
            partial.extend_from_slice(&[*byte]);
            if let Some(chunk) = decoder.decode(&mut partial).unwrap() {
                received.push(chunk);
            }
        }
        assert_eq!(received, expected);
        assert!(partial.is_empty());
        assert_eq!(decoder.current_index.1, 100_000);
    }

    #[test]
    fn encode_rejects_empty_chunk_without_mutating_dst() {
        let mut proto = ChunkIOProto::default();
        let mut buf = BytesMut::from(&b"existing"[..]);
        let err = proto.encode(vec![], &mut buf).unwrap_err();
        assert!(matches!(err, ChunkIOError::InvalidChunk));
        assert_eq!(&buf[..], b"existing");
        assert_eq!(proto.current_index.0, 0);
    }

    #[test]
    fn decode_rejects_zero_len_pointer_and_non_canonical_zero_length() {
        let mut proto = ChunkIOProto::default();

        // Single byte with len_pointer == 0 should error immediately without stalling.
        let mut buf = BytesMut::from(&[0x00u8][..]);
        assert!(matches!(
            proto.decode(&mut buf),
            Err(ChunkIOError::InvalidChunk)
        ));

        // Non-canonical zero length (len_pointer == 1, length value == 0).
        let mut buf = BytesMut::from(&[0x01u8, 0x00][..]);
        assert!(matches!(
            proto.decode(&mut buf),
            Err(ChunkIOError::InvalidChunk)
        ));
    }

    #[test]
    fn decode_rejects_invalid_nibbles() {
        let mut proto = ChunkIOProto::default();
        for header in [0x91u8, 0x19u8, 0xffu8] {
            let mut buf = BytesMut::from(&[header][..]);
            assert!(
                matches!(proto.decode(&mut buf), Err(ChunkIOError::InvalidChunk)),
                "expected InvalidChunk for header {header:#x}"
            );
        }
    }

    #[test]
    fn decode_rejects_out_of_order() {
        let mut proto = ChunkIOProto::default();
        let mut buf = BytesMut::from(&[0x11u8, 0x05, 0x01, 0xaa][..]);
        assert!(matches!(
            proto.decode(&mut buf),
            Err(ChunkIOError::OutOfOrder)
        ));
    }

    #[test]
    fn decode_rejects_huge_and_oversized_lengths() {
        let mut proto = ChunkIOProto {
            current_index: (0, 0),
            max_chunk_length: 1024,
        };

        for bad_len in [u64::MAX, u64::MAX - 5, usize::MAX as u64, 1025] {
            let len_bytes = bad_len.to_be_bytes();
            let start = len_bytes.iter().position(|&b| b != 0).unwrap();
            let slice = &len_bytes[start..];
            let mut buf = BytesMut::new();
            buf.extend_from_slice(&[slice.len() as u8]);
            buf.extend_from_slice(slice);
            assert!(
                matches!(proto.decode(&mut buf), Err(ChunkIOError::ChunkTooLarge)),
                "expected ChunkTooLarge for length {bad_len:#x}"
            );
        }
    }

    #[test]
    fn encode_and_decode_reject_index_overflow() {
        let mut enc = ChunkIOProto {
            current_index: (u64::MAX - 1, 0),
            max_chunk_length: DEFAULT_MAX_CHUNK_LENGTH,
        };
        let mut dst = BytesMut::new();
        assert!(matches!(
            enc.encode(vec![1, 2], &mut dst),
            Err(ChunkIOError::IndexOverflow)
        ));
        assert!(dst.is_empty());
        assert_eq!(enc.current_index.0, u64::MAX - 1);

        let mut dec = ChunkIOProto {
            current_index: (0, u64::MAX - 1),
            max_chunk_length: DEFAULT_MAX_CHUNK_LENGTH,
        };
        let mut wire = BytesMut::new();
        wire.extend_from_slice(&[((8u8) << 4) | 1]);
        wire.extend_from_slice(&(u64::MAX - 1).to_be_bytes());
        wire.extend_from_slice(&[2, 0xaa, 0xbb]);
        let before = wire.clone();
        assert!(matches!(
            dec.decode(&mut wire),
            Err(ChunkIOError::IndexOverflow)
        ));
        assert_eq!(wire, before);
        assert_eq!(dec.current_index.1, u64::MAX - 1);
    }
}
