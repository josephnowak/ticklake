//! The same semi-dense rows in Vortex files, one for each year: what a table could be with them. There are no snapshots and no
//! commits here. The reader does what that of Ticklake does with Parquet: it opens each file, takes the days of the first
//! security and the name of each one, and then only the rows that it needs, on all cores.

use std::collections::BTreeMap;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, LazyLock};

use futures_util::{StreamExt, TryStreamExt, stream};
use vortex::VortexSessionDefault;
use vortex::array::arrays::{PrimitiveArray, StructArray};
use vortex::array::validity::Validity;
use vortex::array::{IntoArray, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::expr::{get_item, root};
use vortex::file::{OpenOptionsSessionExt, VortexFile, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::io::session::RuntimeSessionExt;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;

use crate::{Question, year_of};

static SESSION: LazyLock<VortexSession> = LazyLock::new(|| VortexSession::default().with_tokio());

/// Where the files are, and how large each is, as a manifest would tell.
#[derive(Clone)]
pub struct Place {
    at: At,
    sizes: BTreeMap<i64, u64>,
}

#[derive(Clone)]
enum At {
    Disk(PathBuf),
    S3(Arc<dyn object_store::ObjectStore>, String),
}

impl Place {
    pub fn new(url: &str) -> Self {
        let at = match url.strip_prefix("s3://") {
            None => {
                std::fs::create_dir_all(url).unwrap();
                At::Disk(url.into())
            }
            Some(rest) => {
                let (bucket, prefix) = rest.split_once('/').unwrap();
                let store = object_store::aws::AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_s3_express(bucket.ends_with("--x-s3"));
                At::S3(Arc::new(store.build().unwrap()), prefix.into())
            }
        };
        Self { at, sizes: BTreeMap::new() }
    }

    pub fn stored(&self) -> (usize, u64) {
        (self.sizes.len(), self.sizes.values().sum())
    }

    async fn save(&self, year: i64, data: Vec<u8>) {
        use object_store::{ObjectStoreExt, WriteMultipart, path::Path};
        match &self.at {
            At::Disk(directory) => {
                let path = directory.join(format!("{year}.vortex"));
                let write = move || {
                    std::fs::write(&path, data).unwrap();
                    std::fs::File::open(&path).unwrap().sync_all().unwrap();
                };
                tokio::task::spawn_blocking(write).await.unwrap();
            }
            At::S3(store, prefix) => {
                let upload = store.put_multipart(&Path::from(format!("{prefix}/{year}.vortex"))).await.unwrap();
                let mut upload = WriteMultipart::new_with_chunk_size(upload, 8 << 20);
                upload.put(data.into());
                upload.finish().await.unwrap();
            }
        }
    }

    async fn open(&self, year: i64) -> VortexFile {
        let options = SESSION.open_options().with_layout_reader_cache().with_file_size(self.sizes[&year]);
        match &self.at {
            At::Disk(directory) => options.open_path(directory.join(format!("{year}.vortex"))).await.unwrap(),
            At::S3(store, prefix) => {
                let path = object_store::path::Path::from(format!("{prefix}/{year}.vortex"));
                options.open_object_store(store, path).await.unwrap()
            }
        }
    }
}

/// Rows of a task.
const TASK_ROWS: usize = 1 << 20;

/// The days of each year, as numbers in the calendar.
fn years(times: &[i64]) -> Vec<(i64, Range<usize>)> {
    let mut found: Vec<(i64, Range<usize>)> = Vec::new();
    for (at, &day) in times.iter().enumerate() {
        match found.last_mut() {
            Some((year, days)) if *year == year_of(day) => days.end = at + 1,
            _ => found.push((year_of(day), at..at + 1)),
        }
    }
    found
}

pub async fn write(place: &mut Place, times: &[i64], grid: &[f64], width: usize, block: Option<u64>) {
    let jobs = years(times).into_iter().map(|(year, days)| {
        let met: Vec<usize> =
            (0..width).filter(|at| days.clone().any(|day| !grid[day * width + at].is_nan())).collect();
        let rows = met.len() * days.len();
        let mut weight = vec![0.0; rows];
        for (number, day) in days.clone().enumerate() {
            let line = &grid[day * width..][..width];
            for (series, &at) in met.iter().enumerate() {
                weight[series * days.len() + number] = line[at];
            }
        }
        let security: Vec<i64> = met.iter().flat_map(|&at| std::iter::repeat_n(at as i64, days.len())).collect();
        let date: Vec<i32> = met.iter().flat_map(|_| times[days.clone()].iter().map(|&day| day as i32)).collect();
        let columns = [
            ("index_id", numbers(vec![1i64; rows])),
            ("security_id", numbers(security)),
            ("date", numbers(date)),
            ("weight", numbers(weight)),
        ];
        let place = place.clone();
        async move {
            let rows = StructArray::from_fields(&columns).unwrap().into_array();
            let mut options = SESSION.write_options();
            if let Some(bytes) = block {
                let strategy = WriteStrategyBuilder::from_session(&SESSION);
                options = options.with_strategy(strategy.with_data_block_target_bytes(Some(bytes)).build());
            }
            let mut data: Vec<u8> = Vec::new();
            options.write(&mut data, rows.to_array_stream()).await.unwrap();
            let size = data.len() as u64;
            place.save(year, data).await;
            (year, size)
        }
    });
    // A few years at once: each has its rows in memory.
    let mut jobs = jobs;
    let mut sizes = BTreeMap::new();
    loop {
        let some: Vec<_> = jobs.by_ref().take(4).map(tokio::spawn).collect();
        if some.is_empty() {
            break;
        }
        sizes.extend(futures_util::future::try_join_all(some).await.unwrap());
    }
    place.sizes = sizes;
}

fn numbers<T: vortex::dtype::NativePType>(values: Vec<T>) -> vortex::array::ArrayRef {
    PrimitiveArray::new(Buffer::from(values), Validity::NonNullable).into_array()
}

/// Which rows a task reads.
enum Rows {
    All(Range<u64>),
    Some(Vec<u64>),
}

async fn column<T: vortex::dtype::NativePType>(
    file: &VortexFile,
    name: &'static str,
    rows: Rows,
    mut each: impl FnMut(&[T]),
) {
    let project = get_item(name, root()).bind(file.dtype()).unwrap().optimize_recursive().unwrap();
    let scan = file.scan().unwrap().with_projection(project);
    let scan = match rows {
        Rows::All(range) => scan.with_row_range(range),
        Rows::Some(rows) => scan.with_row_indices(StrictSortedBuffer::try_new(Buffer::from(rows)).unwrap()),
    };
    let mut found = std::pin::pin!(scan.into_array_stream().unwrap());
    let mut context = SESSION.create_execution_ctx();
    while let Some(part) = found.try_next().await.unwrap() {
        let part = part.execute::<PrimitiveArray>(&mut context).unwrap();
        each(part.as_slice::<T>());
    }
}

/// Where a cell goes: the row and the column of the grid.
type Axis = Arc<Vec<Option<usize>>>;

pub async fn read(place: &Place, times: &[i64], question: &Question) -> Vec<f64> {
    let width = question.series.len();
    let cells = question.days.len() * width;
    let grid: Arc<Vec<AtomicU64>> = Arc::new(vec![0u64; cells].into_iter().map(AtomicU64::new).collect());
    // On all cores, as Ticklake does it.
    let clear = (0..cells).step_by(1 << 20).map(|start| {
        let grid = grid.clone();
        tokio::spawn(async move {
            grid[start..cells.min(start + (1 << 20))].iter().for_each(|cell| cell.store(f64::NAN.to_bits(), Relaxed));
        })
    });
    futures_util::future::try_join_all(clear.collect::<Vec<_>>()).await.unwrap();

    let days: Arc<Vec<i64>> = Arc::new(question.days.iter().map(|&at| times[at]).collect());
    let series: Arc<Vec<usize>> = Arc::new(question.series.clone());
    let wanted = years(times).into_iter().filter(|(_, own)| question.days.iter().any(|day| own.contains(day)));
    let files = wanted.map(|(year, _)| {
        let (days, series, place) = (days.clone(), series.clone(), place.clone());
        tokio::spawn(async move { open(place.open(year).await, &days, &series).await })
    });
    let opened = futures_util::future::try_join_all(files.collect::<Vec<_>>()).await.unwrap();

    let mut tasks = Vec::new();
    for (file, rows, columns) in opened {
        let count = rows.len();
        let each = (TASK_ROWS / count).max(1);
        for start in (0..columns.len()).step_by(each) {
            let own = start..columns.len().min(start + each);
            let (file, rows, columns, grid) = (file.clone(), rows.clone(), columns.clone(), grid.clone());
            tasks.push(async move { tokio::spawn(part(file, rows, columns, own, grid, width)).await.unwrap() });
        }
    }
    stream::iter(tasks).buffer_unordered(24).collect::<Vec<()>>().await;
    let grid = Arc::try_unwrap(grid).unwrap();
    grid.into_iter().map(|cell| f64::from_bits(cell.into_inner())).collect()
}

/// A file, with the row of the grid for each of its days, and the column for each of its securities.
async fn open(file: VortexFile, days: &[i64], series: &[usize]) -> (VortexFile, Axis, Axis) {
    let total = file.row_count();
    let mut first: Vec<i32> = Vec::new();
    column(&file, "date", Rows::All(0..total.min(4096)), |found| first.extend_from_slice(found)).await;
    let count = first.windows(2).position(|two| two[0] >= two[1]).map_or(first.len(), |last| last + 1);
    let mut names: Vec<i64> = Vec::new();
    let starts = (0..total).step_by(count).collect();
    column(&file, "security_id", Rows::Some(starts), |found| names.extend_from_slice(found)).await;
    let rows = first[..count].iter().map(|&day| days.binary_search(&i64::from(day)).ok()).collect();
    let columns = names.iter().map(|&name| series.binary_search(&(name as usize)).ok()).collect();
    (file, Arc::new(rows), Arc::new(columns))
}

/// The cells of some securities of a file.
async fn part(file: VortexFile, rows: Axis, columns: Axis, own: Range<usize>, grid: Arc<Vec<AtomicU64>>, width: usize) {
    let count = rows.len();
    let days: Vec<(usize, usize)> = rows.iter().enumerate().filter_map(|(at, row)| Some((at, (*row)?))).collect();
    let series: Vec<(usize, usize)> = own.clone().filter_map(|at| Some((at, columns[at]?))).collect();
    if days.is_empty() || series.is_empty() {
        return;
    }
    // Few rows are asked for one by one, and else all are decoded.
    if 2 * days.len() * series.len() < own.len() * count {
        let wanted = series.iter().flat_map(|(at, _)| days.iter().map(move |(day, _)| (at * count + day) as u64));
        let mut next = 0;
        column(&file, "weight", Rows::Some(wanted.collect()), |found: &[f64]| {
            for value in found {
                let (row, column) = (days[next % days.len()].1, series[next / days.len()].1);
                grid[row * width + column].store(value.to_bits(), Relaxed);
                next += 1;
            }
        })
        .await;
        return;
    }
    let mut start = own.start * count;
    column(&file, "weight", Rows::All((own.start * count) as u64..(own.end * count) as u64), |found: &[f64]| {
        // Some whole securities at a time, one day after another, so that cells that are written follow each other.
        let mut at = 0;
        while at < found.len() {
            let (security, day) = ((start + at) / count, (start + at) % count);
            let whole = if day == 0 { ((found.len() - at) / count).min(64) } else { 0 };
            let (many, long) = if whole > 0 { (whole, count) } else { (1, (count - day).min(found.len() - at)) };
            for number in 0..long {
                let Some(row) = rows[day + number] else { continue };
                for one in 0..many {
                    if let Some(column) = columns[security + one] {
                        grid[row * width + column].store(found[at + one * count + number].to_bits(), Relaxed);
                    }
                }
            }
            at += many * long;
        }
        start += found.len();
    })
    .await;
}
