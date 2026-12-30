use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    ptr,
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

use chunkio::{ChunkIO, ChunkIOError, DEFAULT_MAX_CHUNK_LENGTH};
use futures::{Sink, Stream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

struct MemoryIo {
    data: VecDeque<u8>,
}

impl MemoryIo {
    fn new() -> Self {
        Self {
            data: VecDeque::new(),
        }
    }
}

impl AsyncRead for MemoryIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.data.is_empty() {
            return Poll::Ready(Ok(()));
        }
        let n = buf.remaining().min(self.data.len());
        let bytes: Vec<u8> = self.data.drain(..n).collect();
        buf.put_slice(&bytes);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for MemoryIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.data.extend(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn noop_waker() -> Waker {
    unsafe fn clone(_: *const ()) -> RawWaker {
        RawWaker::new(ptr::null(), &VTABLE)
    }
    unsafe fn wake(_: *const ()) {}
    unsafe fn wake_by_ref(_: *const ()) {}
    unsafe fn drop(_: *const ()) {}

    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);
    unsafe { Waker::from_raw(RawWaker::new(ptr::null(), &VTABLE)) }
}

fn send_chunk(io: &mut ChunkIO<MemoryIo>, chunk: Vec<u8>) -> Result<(), ChunkIOError> {
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    let mut pinned = Pin::new(io);
    match pinned.as_mut().poll_ready(&mut cx) {
        Poll::Ready(Ok(())) => {}
        Poll::Ready(Err(e)) => return Err(e),
        Poll::Pending => panic!("unexpected Pending from MemoryIo poll_ready"),
    }
    pinned.as_mut().start_send(chunk)?;
    match pinned.as_mut().poll_flush(&mut cx) {
        Poll::Ready(r) => r,
        Poll::Pending => panic!("unexpected Pending from MemoryIo poll_flush"),
    }
}

fn recv_chunk(io: &mut ChunkIO<MemoryIo>) -> Option<Result<Vec<u8>, ChunkIOError>> {
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    match Pin::new(io).poll_next(&mut cx) {
        Poll::Ready(item) => item,
        Poll::Pending => panic!("unexpected Pending from MemoryIo poll_next"),
    }
}

#[test]
fn sink_and_stream_over_64kib() {
    assert_eq!(DEFAULT_MAX_CHUNK_LENGTH, 8 * 1024 * 1024);

    let mut io = ChunkIO::new(MemoryIo::new());
    let chunks = vec![
        vec![1u8; 30_000],
        vec![2u8; 40_000],
        vec![3u8; 70_000],
        vec![4u8; 10],
    ];

    for chunk in &chunks {
        send_chunk(&mut io, chunk.clone()).unwrap();
    }

    let mut received = Vec::new();
    for _ in 0..chunks.len() {
        received.push(recv_chunk(&mut io).unwrap().unwrap());
    }
    assert_eq!(received, chunks);
    assert!(recv_chunk(&mut io).is_none());
}

#[test]
fn sink_rejects_empty_chunk() {
    let mut io = ChunkIO::new(MemoryIo::new());
    let err = send_chunk(&mut io, vec![]).unwrap_err();
    assert!(matches!(err, ChunkIOError::InvalidChunk));
}

#[test]
fn with_max_chunk_length_enforces_limit() {
    let mut io = ChunkIO::with_max_chunk_length(MemoryIo::new(), 16);
    send_chunk(&mut io, vec![0xaa; 16]).unwrap();
    assert_eq!(recv_chunk(&mut io).unwrap().unwrap(), vec![0xaa; 16]);

    send_chunk(&mut io, vec![0xbb; 17]).unwrap();
    let err = recv_chunk(&mut io).unwrap().unwrap_err();
    assert!(matches!(err, ChunkIOError::ChunkTooLarge));
}
