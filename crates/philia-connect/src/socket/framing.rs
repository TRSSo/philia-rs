use bytes::{Buf, BytesMut};
use tokio::io::{AsyncWrite, AsyncWriteExt};

pub const CHUNK_CONTINUATION: usize = u32::MAX as usize;

/// Encode a payload with a 4-byte BE length prefix (and `u32::MAX` chunk continuation).
pub fn encode_framed(mut data: &[u8]) -> Vec<u8> {
    let num_chunks = data.len() / CHUNK_CONTINUATION + 1;
    let mut out = Vec::with_capacity(data.len() + num_chunks * 4);
    while data.len() >= CHUNK_CONTINUATION {
        out.extend_from_slice(&u32::MAX.to_be_bytes());
        out.extend_from_slice(&data[..CHUNK_CONTINUATION]);
        data = &data[CHUNK_CONTINUATION..];
    }
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    out.extend_from_slice(data);
    out
}

/// Write a length-prefixed payload to an async writer.
pub async fn write_framed<W: AsyncWrite + Unpin>(
    writer: &mut W,
    mut data: &[u8],
) -> std::io::Result<()> {
    while data.len() >= CHUNK_CONTINUATION {
        writer.write_all(&u32::MAX.to_be_bytes()).await?;
        writer.write_all(&data[..CHUNK_CONTINUATION]).await?;
        data = &data[CHUNK_CONTINUATION..];
    }
    writer.write_all(&(data.len() as u32).to_be_bytes()).await?;
    writer.write_all(data).await?;
    writer.flush().await?;
    Ok(())
}

/// Incremental 4-byte BE length-prefixed frame decoder supporting split headers,
/// split payloads, joined multi-frame reads, and `u32::MAX` chunk continuation.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buf: BytesMut,
    split: Option<Vec<u8>>,
}

impl FrameDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    pub fn has_buffered(&self) -> bool {
        !self.buf.is_empty()
    }

    pub fn next_frame(&mut self) -> Option<Vec<u8>> {
        loop {
            if self.buf.len() < 4 {
                return None;
            }
            let len =
                u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]) as usize;
            if self.buf.len() < 4 + len {
                return None;
            }
            self.buf.advance(4);
            let chunk = self.buf.split_to(len);
            let combined = match self.split.take() {
                Some(mut prev) => {
                    prev.extend_from_slice(&chunk);
                    prev
                }
                None => chunk.to_vec(),
            };
            if len == CHUNK_CONTINUATION {
                self.split = Some(combined);
                continue;
            }
            return Some(combined);
        }
    }
}
