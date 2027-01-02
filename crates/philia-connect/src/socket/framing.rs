use bytes::{Buf, BytesMut};
use philia_util::{PhiliaError, Result};
use tokio::io::{AsyncWrite, AsyncWriteExt};

pub const CHUNK_CONTINUATION: usize = u32::MAX as usize;
pub const MAX_HANDSHAKE_FRAME_BYTES: usize = 64 * 1024;
pub const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;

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
/// split payloads, joined multi-frame reads, `u32::MAX` chunk continuation, and
/// configurable frame byte budgets.
#[derive(Debug)]
pub struct FrameDecoder {
  buf: BytesMut,
  split: Option<Vec<u8>>,
  max_frame_bytes: usize,
}

impl Default for FrameDecoder {
  fn default() -> Self {
    Self {
      buf: BytesMut::new(),
      split: None,
      max_frame_bytes: MAX_FRAME_BYTES,
    }
  }
}

impl FrameDecoder {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn with_max_frame_bytes(max_frame_bytes: usize) -> Self {
    Self {
      buf: BytesMut::new(),
      split: None,
      max_frame_bytes: max_frame_bytes.max(1),
    }
  }

  pub fn max_frame_bytes(&self) -> usize {
    self.max_frame_bytes
  }

  pub fn set_max_frame_bytes(&mut self, max_frame_bytes: usize) {
    self.max_frame_bytes = max_frame_bytes.max(1);
  }

  fn split_len(&self) -> usize {
    self.split.as_ref().map_or(0, Vec::len)
  }

  pub fn check_buffered_budget(&self) -> Result<()> {
    let total = self.buf.len().saturating_add(self.split_len());
    if total > self.max_frame_bytes.saturating_add(4) {
      return Err(PhiliaError::new(
        "FrameTooLarge",
        format!(
          "Buffered frame bytes {total} exceed limit {}",
          self.max_frame_bytes
        ),
      ));
    }
    Ok(())
  }

  pub fn try_push(&mut self, data: &[u8]) -> Result<()> {
    let slack = if self.max_frame_bytes > MAX_HANDSHAKE_FRAME_BYTES {
      64 * 1024
    } else {
      4
    };
    let total = self
      .buf
      .len()
      .saturating_add(self.split_len())
      .saturating_add(data.len());
    if total > self.max_frame_bytes.saturating_add(slack) {
      return Err(PhiliaError::new(
        "FrameTooLarge",
        format!(
          "Buffered frame bytes {total} exceed limit {}",
          self.max_frame_bytes
        ),
      ));
    }
    self.buf.extend_from_slice(data);
    Ok(())
  }

  pub fn push(&mut self, data: &[u8]) {
    self.buf.extend_from_slice(data);
  }

  pub fn has_buffered(&self) -> bool {
    !self.buf.is_empty()
  }

  pub fn try_next_frame(&mut self) -> Result<Option<Vec<u8>>> {
    loop {
      if self.buf.len() < 4 {
        return Ok(None);
      }
      let len = u32::from_be_bytes([self.buf[0], self.buf[1], self.buf[2], self.buf[3]]) as usize;
      if len == CHUNK_CONTINUATION {
        if self.max_frame_bytes <= MAX_HANDSHAKE_FRAME_BYTES {
          return Err(PhiliaError::new(
            "FrameTooLarge",
            "Chunk continuation frame is not allowed during handshake",
          ));
        }
        if self.split_len().saturating_add(len) > self.max_frame_bytes {
          return Err(PhiliaError::new(
            "FrameTooLarge",
            format!(
              "Chunk continuation frame exceeds max_frame_bytes {}",
              self.max_frame_bytes
            ),
          ));
        }
      } else if self.split_len().saturating_add(len) > self.max_frame_bytes {
        return Err(PhiliaError::new(
          "FrameTooLarge",
          format!(
            "Frame payload length {} exceeds max_frame_bytes {}",
            self.split_len().saturating_add(len),
            self.max_frame_bytes
          ),
        ));
      }
      if self.buf.len() < 4 + len {
        return Ok(None);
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
      return Ok(Some(combined));
    }
  }

  pub fn next_frame(&mut self) -> Option<Vec<u8>> {
    self.try_next_frame().ok().flatten()
  }
}
