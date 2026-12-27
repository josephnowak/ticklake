//! A read that has not happened yet: which files, and the rows that only the memory of the nodes has.
//!
//! Whoever holds a plan reads the files straight from the store, as many at a time as it likes. The nodes are asked once, for
//! what they have not published: at most half a minute of rows, or less if the read asks for few series.

use std::sync::Arc;

use arrow_array::RecordBatch;
use futures_util::stream::BoxStream;
use iceberg::table::Table;
use ticklake_core::Result;
use ticklake_iceberg::iceberg;
use ticklake_table::{Chunk, Lookup, Selection, SeriesTable, Together};

use crate::client::Client;

#[derive(Debug)]
pub struct Plan {
    series: Arc<SeriesTable>,
    at: Table,
    pub chunks: Vec<Chunk>,
}

impl Client {
    /// Plan a read of a table as it is now, live rows included. The chunks are as small as `together` allows.
    pub async fn plan(&self, table: &str, lookup: &Lookup, together: Together) -> Result<Plan> {
        let series = self.table(table).await?;
        let spec = series.spec().await?;
        let (at, tail) = if series.bars().await?.is_some() {
            self.bars_tail(&series, lookup).await?
        } else {
            let spans = series.spans(lookup).await?;
            let tail = self.capture(&series, &spans, &Selection::of(lookup, &spec), None).await?.tail;
            (self.shared.catalog.load(table).await?, tail)
        };
        let chunks = if self.shared.catalog.has_row_deletes(&at).await? {
            // Another engine deleted single rows. Until a compaction, only a whole read applies that.
            let whole = Lookup::clone(lookup);
            let live = series.read_table(&at, &whole, &tail).await?;
            series.chunk_of(&at, lookup, live)?
        } else {
            series.split(&at, lookup, &tail, 1, together).await?
        };
        Ok(Plan { series, at, chunks })
    }
}

impl Plan {
    /// The rows of a chunk as they are read, `files` of its files at once.
    pub fn stream(&self, chunk: &Chunk, files: usize) -> BoxStream<'static, Result<RecordBatch>> {
        self.series.stream_chunk(&self.at, chunk, files)
    }

    /// Whether a reader that finds columns by name can read the files: the table never had other columns.
    pub fn is_plain(&self) -> bool {
        self.at.metadata().schemas_iter().len() == 1
    }

    /// Where the files of a chunk are, in the order in which they were committed.
    pub fn paths(&self, chunk: &Chunk) -> Result<Vec<String>> {
        chunk.files.iter().map(|file| Ok(file.open(&self.at)?.file_path().to_owned())).collect()
    }
}
