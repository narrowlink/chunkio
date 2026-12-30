use thiserror::Error;

#[derive(Error, Debug)]
pub enum ChunkIOError {
    #[error("Invalid chunk")]
    InvalidChunk,
    #[error("Chunk exceeds maximum length")]
    ChunkTooLarge,
    #[error("Chunk is out of order")]
    OutOfOrder,
    #[error("Stream index overflow")]
    IndexOverflow,
    #[error("IO error {0}")]
    Future(#[from] std::io::Error),
}
