//! Record batches as bytes: Arrow IPC streams.

use std::sync::{Arc, OnceLock};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_ipc::writer::StreamWriter;
use bytes::Bytes;
use ticklake_core::{Error, Result};
use ticklake_table::Chunk;

fn failed(error: impl std::fmt::Display) -> Error {
    Error::invalid(format!("arrow: {error}"))
}

/// Batches of one schema.
pub fn encode_batches(batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let Some(first) = batches.first() else { return Ok(Vec::new()) };
    let mut writer = StreamWriter::try_new(Vec::new(), first.schema_ref()).map_err(failed)?;
    for batch in batches {
        writer.write(batch).map_err(failed)?;
    }
    writer.finish().map_err(failed)?;
    writer.into_inner().map_err(failed)
}

/// How a stream ends.
const END: [u8; 8] = [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];

/// Rows that go to many receivers, and become bytes once.
#[derive(Clone, Debug)]
pub struct Rows {
    pub batch: RecordBatch,
    /// The start of a stream with their schema, and they themselves.
    encoded: Arc<OnceLock<Result<(Bytes, Bytes)>>>,
}

impl From<RecordBatch> for Rows {
    fn from(batch: RecordBatch) -> Self {
        Self { batch, encoded: Arc::default() }
    }
}

impl Rows {
    fn encoded(&self) -> Result<(Bytes, Bytes)> {
        let encode = || {
            let mut writer = StreamWriter::try_new(Vec::new(), self.batch.schema_ref()).map_err(failed)?;
            let start = writer.get_ref().len();
            writer.write(&self.batch).map_err(failed)?;
            let mut rows = Bytes::from(std::mem::take(writer.get_mut()));
            Ok((rows.split_to(start), rows))
        };
        self.encoded.get_or_init(encode).clone()
    }
}

/// The same bytes as those of `encode_batches`, in parts.
pub fn encode_rows(rows: &[Rows]) -> Result<Vec<Bytes>> {
    let mut parts = Vec::with_capacity(rows.len() + 2);
    for (at, rows) in rows.iter().enumerate() {
        let (start, own) = rows.encoded()?;
        if at == 0 {
            parts.push(start);
        }
        parts.push(own);
    }
    if !parts.is_empty() {
        parts.push(Bytes::from_static(&END));
    }
    Ok(parts)
}

/// A chunk as bytes, for another process: the length of its description, the description as JSON, and its rows.
pub fn encode_chunk(chunk: &Chunk) -> Result<Vec<u8>> {
    let head = serde_json::to_vec(chunk).map_err(failed)?;
    let mut all = (head.len() as u64).to_le_bytes().to_vec();
    all.extend(head);
    all.extend(encode_batches(&chunk.live)?);
    Ok(all)
}

pub fn decode_chunk(data: Bytes) -> Result<Chunk> {
    let cut = || Error::invalid("this is no chunk");
    let (size, rest) = data.split_first_chunk::<8>().ok_or_else(cut)?;
    let size = usize::try_from(u64::from_le_bytes(*size)).ok().filter(|size| *size <= rest.len()).ok_or_else(cut)?;
    let mut chunk: Chunk = serde_json::from_slice(&rest[..size]).map_err(failed)?;
    chunk.live = decode_batches(data.slice(8 + size..))?;
    Ok(chunk)
}

/// The batches use the memory of `data`, without a copy.
pub fn decode_batches(data: Bytes) -> Result<Vec<RecordBatch>> {
    let mut buffer = Buffer::from(data);
    let mut decoder = StreamDecoder::new();
    let mut batches = Vec::new();
    while !buffer.is_empty() {
        if let Some(batch) = decoder.decode(&mut buffer).map_err(failed)? {
            batches.push(batch);
        }
    }
    decoder.finish().map_err(failed)?;
    Ok(batches)
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array, StringArray};

    use super::*;

    #[test]
    fn rows_that_are_encoded_once_are_the_same_bytes() {
        let batch = |count: i64| {
            let columns: [(&str, ArrayRef); 2] = [
                ("n", Arc::new(Int64Array::from_iter_values(0..count))),
                ("name", Arc::new(StringArray::from_iter_values((0..count).map(|n| format!("name {n}"))))),
            ];
            RecordBatch::try_from_iter(columns).unwrap()
        };
        for sizes in [vec![], vec![0], vec![7], vec![1, 100, 3]] {
            let batches: Vec<_> = sizes.into_iter().map(batch).collect();
            let rows: Vec<Rows> = batches.iter().cloned().map(Rows::from).collect();
            for _ in 0..2 {
                let bytes = encode_rows(&rows).unwrap().concat();
                assert_eq!(bytes, encode_batches(&batches).unwrap());
                assert_eq!(decode_batches(bytes.into()).unwrap_or_default(), batches);
            }
        }
    }
}
