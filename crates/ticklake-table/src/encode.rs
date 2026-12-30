//! Record batches to Parquet files in memory, and what Iceberg wants to know about them.
//!
//! It is synchronous, so that files are encoded on all cores (`cpu`) and only their upload is async.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_schema::{DataType, SchemaRef as ArrowSchemaRef};
use bytes::Bytes;
use futures_util::{Stream, StreamExt, TryStreamExt};
use iceberg::io::FileWrite;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, PrimitiveType, SchemaRef, TableMetadata, Type,
};
use iceberg::table::Table;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::{ArrowColumnChunk, ArrowRowGroupWriterFactory, ArrowWriterOptions, compute_leaves};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::Statistics;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::ColumnPath;
use ticklake_core::{Error, Result};
use ticklake_iceberg::{iceberg, ours};
use tokio::sync::Semaphore;
use tokio::task::JoinError;

use crate::write::arrow;

pub(crate) fn parquet_error(error: ParquetError) -> Error {
    Error::invalid(format!("parquet: {error}"))
}

/// How many things to do at once. A simulation is the same on every machine, whatever that has.
pub(crate) fn cores() -> usize {
    if INLINE.load(Relaxed) {
        return 4;
    }
    std::thread::available_parallelism().map_or(4, usize::from)
}

static INLINE: AtomicBool = AtomicBool::new(false);

/// Compute where the caller is, and not in other threads, from now on in this process: a simulation must do
/// the same each time.
pub fn run_inline() {
    INLINE.store(true, Relaxed);
}

/// Run something that only computes, next to at most as many others as there are cores.
pub async fn cpu<T: Send + 'static>(work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    if INLINE.load(Relaxed) {
        return work();
    }
    static CORES: LazyLock<Semaphore> = LazyLock::new(|| Semaphore::new(cores()));
    // A task of its own waits for the core. A stream may not poll this future for a while, and a core that
    // was given to a future that nobody polls would be lost to those who wait for it: a deadlock.
    joined(
        tokio::spawn(async move {
            let _one = CORES.acquire().await.map_err(|error| Error::Storage(error.to_string()))?;
            joined(tokio::task::spawn_blocking(work).await)
        })
        .await,
    )
}

/// The result of a task. Its panic goes on here.
pub(crate) fn joined<T>(done: Result<Result<T>, JoinError>) -> Result<T> {
    match done {
        Ok(done) => done,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(error) => Err(Error::Storage(format!("a task stopped: {error}"))),
    }
}

/// How the files of a table are encoded.
#[derive(Debug)]
pub(crate) struct Encoder {
    schema: SchemaRef,
    arrow: ArrowSchemaRef,
    properties: WriterProperties,
    pub(crate) group_bytes: u64,
}

/// Whether most of these numbers are different, by a sample. A dictionary of them would only cost time.
pub(crate) fn is_varied(values: &[f64]) -> bool {
    const SAMPLE: usize = 64 << 10;
    // An odd step, so that it does not follow the columns of a matrix.
    let step = (values.len() / SAMPLE) | 1;
    let some: Vec<u64> =
        values.iter().step_by(step).filter(|value| !value.is_nan()).map(|value| value.to_bits()).collect();
    some.iter().collect::<HashSet<_>>().len() > some.len() / 2
}

pub(crate) struct Encoded {
    pub(crate) data: Bytes,
    /// Without its path and its partition.
    pub(crate) file: DataFileBuilder,
}

impl Encoder {
    /// `arrow` is the schema of the batches to come, and `varied` names the columns of doubles that need no
    /// dictionary. `write.parquet.*` properties of the table hold. `quick` is for files that will soon be written again, as
    /// one with others.
    pub(crate) fn new(
        metadata: &TableMetadata,
        arrow: ArrowSchemaRef,
        varied: &HashSet<String>,
        quick: bool,
    ) -> Result<Self> {
        let table = metadata.table_properties();
        let codec = metadata.properties().get("write.parquet.compression-codec");
        let codec = codec.map_or(if quick { "lz4" } else { "zstd" }, String::as_str);
        let level = metadata.properties().get("write.parquet.compression-level").map(|level| level.parse::<i32>());
        let level = level.transpose().map_err(|error| Error::invalid(format!("compression level: {error}")))?;
        let compression = match codec.to_ascii_lowercase().as_str() {
            "zstd" => Compression::ZSTD(ZstdLevel::try_new(level.unwrap_or(1)).map_err(parquet_error)?),
            "lz4" | "lz4_raw" => Compression::LZ4_RAW,
            "snappy" => Compression::SNAPPY,
            "none" | "uncompressed" => Compression::UNCOMPRESSED,
            other => return Err(Error::invalid(format!("no compression {other:?}"))),
        };
        let group_bytes = table.parquet_row_group_size_bytes().map_err(ours)?;
        let mut properties = WriterProperties::builder()
            .set_compression(compression)
            .set_max_row_group_bytes(Some(group_bytes))
            .set_data_page_size_limit(table.parquet_page_size_bytes().map_err(ours)?)
            .set_data_page_row_count_limit(table.parquet_page_row_limit().map_err(ours)?)
            .set_dictionary_page_size_limit(table.parquet_dict_size_bytes().map_err(ours)?);
        for field in arrow.fields() {
            // Prices move little from one row to the next, and times too.
            let delta = match field.data_type() {
                DataType::Decimal64(..) | DataType::Timestamp(..) => true,
                DataType::Decimal128(precision, _) => *precision <= 18,
                _ => false,
            };
            let column = ColumnPath::from(field.name().as_str());
            if varied.contains(field.name()) {
                properties = properties.set_column_dictionary_enabled(column, false);
            } else if delta {
                properties = properties
                    .set_column_dictionary_enabled(column.clone(), false)
                    .set_column_encoding(column, Encoding::DELTA_BINARY_PACKED);
            }
        }
        Ok(Self {
            schema: metadata.current_schema().clone(),
            arrow,
            properties: properties.build(),
            group_bytes: group_bytes as u64,
        })
    }

    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn writer(&self) -> Result<ArrowWriter<Vec<u8>>> {
        let options = ArrowWriterOptions::new()
            .with_properties(self.properties.clone())
            // Iceberg's schema says it all, and another width of integers for decimals is nobody's business.
            .with_skip_arrow_metadata(true);
        ArrowWriter::try_new_with_options(Vec::new(), self.arrow.clone(), options).map_err(parquet_error)
    }

    pub(crate) fn open(&self) -> Result<Open<'_>> {
        Ok(Open { encoder: self, writer: self.writer()?, nans: HashMap::new() })
    }

    /// A file whose row groups are encoded apart from it, at the same time.
    pub(crate) fn assemble(&self) -> Result<(Assembly, Groups)> {
        let (file, factory) = self.writer()?.into_serialized_writer().map_err(parquet_error)?;
        Ok((Assembly(file), Groups(factory)))
    }
}

pub(crate) struct Groups(ArrowRowGroupWriterFactory);

pub(crate) struct Group(Vec<ArrowColumnChunk>);

impl Groups {
    /// Encode a row group.
    pub(crate) fn encode(&self, at: usize, batches: impl Iterator<Item = Result<RecordBatch>>) -> Result<Group> {
        let mut writers = self.0.create_column_writers(at).map_err(parquet_error)?;
        for batch in batches {
            let batch = batch?;
            for ((field, column), writer) in batch.schema_ref().fields().iter().zip(batch.columns()).zip(&mut writers) {
                for leaf in compute_leaves(field, column).map_err(parquet_error)? {
                    writer.write(&leaf).map_err(parquet_error)?; // one for each column: none of them is nested
                }
            }
        }
        let chunks = writers.into_iter().map(|writer| writer.close().map_err(parquet_error));
        Ok(Group(chunks.collect::<Result<_>>()?))
    }
}

/// Puts row groups together.
pub(crate) struct Assembly(SerializedFileWriter<Vec<u8>>);

impl Assembly {
    pub(crate) fn append(&mut self, group: Group) -> Result<()> {
        let mut to = self.0.next_row_group().map_err(parquet_error)?;
        for chunk in group.0 {
            chunk.append_to_row_group(&mut to).map_err(parquet_error)?;
        }
        to.close().map(|_| ()).map_err(parquet_error)
    }

    /// What was put together since the last call. The file goes on after it.
    pub(crate) fn take(&mut self) -> Bytes {
        Bytes::from(std::mem::take(self.0.inner_mut()))
    }

    /// The rest of the file, and what it is in all. `written` is how long the parts before were.
    pub(crate) fn finish_after(
        mut self,
        written: u64,
        encoder: &Encoder,
        nans: HashMap<i32, u64>,
    ) -> Result<(Encoded, u64)> {
        let metadata = self.0.finish().map_err(parquet_error)?;
        let data = self.take();
        let size = written + data.len() as u64;
        let mut file = describe(&encoder.schema, &metadata);
        file.file_size_in_bytes(size).nan_value_counts(nans);
        Ok((Encoded { data, file }, size))
    }

    /// `nans` has how many there are in each column.
    pub(crate) fn finish(mut self, encoder: &Encoder, nans: HashMap<i32, u64>) -> Result<Encoded> {
        let metadata = self.0.finish().map_err(parquet_error)?;
        let data = Bytes::from(std::mem::take(self.0.inner_mut()));
        let mut file = describe(&encoder.schema, &metadata);
        file.file_size_in_bytes(data.len() as u64).nan_value_counts(nans);
        Ok(Encoded { data, file })
    }
}

/// A file that takes more rows.
pub(crate) struct Open<'a> {
    encoder: &'a Encoder,
    writer: ArrowWriter<Vec<u8>>,
    nans: HashMap<i32, u64>,
}

impl Open<'_> {
    pub(crate) fn write(&mut self, rows: &RecordBatch) -> Result<()> {
        count_nans(&self.encoder.schema, rows, &mut self.nans);
        self.writer.write(rows).map_err(parquet_error)
    }

    /// The size of the file so far.
    pub(crate) fn bytes(&self) -> u64 {
        (self.writer.bytes_written() + self.writer.in_progress_size()) as u64
    }

    pub(crate) fn finish(mut self) -> Result<Encoded> {
        let metadata = self.writer.finish().map_err(parquet_error)?;
        let data = Bytes::from(std::mem::take(self.writer.inner_mut()));
        let mut file = describe(&self.encoder.schema, &metadata);
        file.file_size_in_bytes(data.len() as u64).nan_value_counts(self.nans);
        Ok(Encoded { data, file })
    }
}

/// Add up the NaN of each column. Iceberg wants to know them, because bounds leave them out.
pub(crate) fn count_nans(schema: &SchemaRef, rows: &RecordBatch, nans: &mut HashMap<i32, u64>) {
    for (field, column) in rows.schema_ref().fields().iter().zip(rows.columns()) {
        let found = if let Some(values) = column.as_primitive_opt::<Float64Type>() {
            values.iter().flatten().filter(|value| value.is_nan()).count()
        } else if let Some(values) = column.as_primitive_opt::<Float32Type>() {
            values.iter().flatten().filter(|value| value.is_nan()).count()
        } else {
            continue;
        };
        if let Some(id) = schema.field_id_by_name(field.name()) {
            *nans.entry(id).or_default() += found as u64;
        }
    }
}

/// The least and the greatest value of a column over the row groups, while all of them tell.
type Bounds = Option<(Datum, Datum)>;

fn describe(schema: &SchemaRef, metadata: &ParquetMetaData) -> DataFileBuilder {
    let (mut sizes, mut counts, mut nulls) = (HashMap::new(), HashMap::new(), HashMap::new());
    let mut bounds = HashMap::<i32, Bounds>::new();
    for column in metadata.row_groups().iter().flat_map(|group| group.columns()) {
        // Only columns of the table itself: Iceberg counts nothing about those inside a list.
        let [name] = column.column_path().parts() else { continue };
        let Some(field) = schema.field_by_name(name) else { continue };
        let Type::Primitive(kind) = &*field.field_type else { continue };
        *sizes.entry(field.id).or_insert(0) += column.compressed_size() as u64;
        *counts.entry(field.id).or_insert(0) += column.num_values() as u64;
        let missing = column.statistics().and_then(Statistics::null_count_opt);
        *nulls.entry(field.id).or_insert(0) += missing.unwrap_or(0);
        if missing == Some(column.num_values() as u64) {
            continue; // nothing to bound
        }
        let own = column.statistics().and_then(|found| bounds_of(kind, found));
        bounds
            .entry(field.id)
            .and_modify(|all| {
                *all = all.take().zip(own.clone()).map(|((low, high), (own_low, own_high))| {
                    (if own_low < low { own_low } else { low }, if own_high > high { own_high } else { high })
                });
            })
            .or_insert(own);
    }
    let bounds = bounds.into_iter().filter_map(|(id, bounds)| Some((id, bounds?)));
    let (lower, upper) = bounds.map(|(id, (low, high))| ((id, low), (id, high))).unzip();
    let mut file = DataFileBuilder::default();
    file.content(DataContentType::Data)
        .file_format(DataFileFormat::Parquet)
        .record_count(metadata.file_metadata().num_rows() as u64)
        .column_sizes(sizes)
        .value_counts(counts)
        .null_value_counts(nulls)
        .lower_bounds(lower)
        .upper_bounds(upper)
        .split_offsets(Some(metadata.row_groups().iter().filter_map(|group| group.file_offset()).collect()));
    file
}

fn bounds_of(kind: &PrimitiveType, statistics: &Statistics) -> Bounds {
    let datum = |bytes: &[u8]| {
        use PrimitiveType::{Binary, Decimal, Fixed, Uuid};
        match (kind, statistics) {
            (Binary | Fixed(_) | Uuid, _) => None,
            // Parquet has the integer in little endian, and Iceberg in big endian.
            (Decimal { .. }, Statistics::Int32(_) | Statistics::Int64(_)) => {
                let bytes: Vec<u8> = bytes.iter().rev().copied().collect();
                Datum::try_from_bytes(&bytes, kind.clone()).ok()
            }
            _ => Datum::try_from_bytes(bytes, kind.clone()).ok(),
        }
    };
    Some((datum(statistics.min_bytes_opt()?)?, datum(statistics.max_bytes_opt()?)?))
}

/// The files of a write that has not been committed. If one fails, all that were written go.
pub(crate) struct Upload<'a> {
    table: &'a Table,
    started: Mutex<Vec<String>>,
}

impl<'a> Upload<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self { table, started: Mutex::default() }
    }

    pub(crate) async fn store(&self, path: String, encoded: Encoded) -> Result<DataFile> {
        self.started.lock().unwrap_or_else(PoisonError::into_inner).push(path.clone());
        let output = self.table.file_io().new_output(&path).map_err(ours)?;
        output.write(encoded.data).await.map_err(ours)?;
        let mut file = encoded.file;
        file.file_path(path).build().map_err(|error| Error::invalid(error.to_string()))
    }

    /// Where a file goes whose parts come one after another. Until it is closed nobody sees it.
    pub(crate) async fn open(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        self.started.lock().unwrap_or_else(PoisonError::into_inner).push(path.to_owned());
        self.table.file_io().new_output(path).map_err(ours)?.writer().await.map_err(ours)
    }

    /// Run the jobs that call `store`, some at a time.
    pub(crate) async fn all<J: Future<Output = Result<Vec<DataFile>>>>(
        &self,
        jobs: impl Stream<Item = J>,
        at_once: usize,
    ) -> Result<Vec<DataFile>> {
        let done: Result<Vec<_>> = jobs.buffered(at_once).try_collect().await;
        if done.is_err() {
            let started = std::mem::take(&mut *self.started.lock().unwrap_or_else(PoisonError::into_inner));
            for path in started {
                let _ = self.table.file_io().delete(&path).await; // what stays is an orphan
            }
        }
        Ok(done?.into_iter().flatten().collect())
    }
}

/// The schema with decimals as the 64-bit integers that Parquet stores for them.
pub(crate) fn narrow(schema: &arrow_schema::Schema) -> ArrowSchemaRef {
    let fields = schema.fields().iter().map(|field| match field.data_type() {
        DataType::Decimal128(precision, scale) if *precision <= 18 => {
            Arc::new(field.as_ref().clone().with_data_type(DataType::Decimal64(*precision, *scale)))
        }
        _ => field.clone(),
    });
    Arc::new(arrow_schema::Schema::new_with_metadata(fields.collect::<Vec<_>>(), schema.metadata().clone()))
}

pub(crate) fn batch(schema: &ArrowSchemaRef, columns: Vec<arrow_array::ArrayRef>) -> Result<RecordBatch> {
    RecordBatch::try_new(schema.clone(), columns).map_err(arrow)
}
