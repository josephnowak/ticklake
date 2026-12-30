//! A load gives the same table as one write of all its rows, in whatever order and memory.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use futures_util::stream;
use iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Transform, Type};
use ticklake_core::{Clock, Error, Rng, SystemClock};
use ticklake_iceberg::{Catalog, Change, Divide, Retry, iceberg};
use ticklake_store::{Ids, MemoryStore, ObjectStore};
use ticklake_table::{Compaction, Load, Lookup, RowGroup, SeriesTable, TableSpec, sort_rows};

const DAY: i64 = 86_400_000_000;
/// Name, id, time and the number of the row.
type Row = (String, i64, i64, i64);

fn schema() -> Schema {
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "name", PrimitiveType::String),
        field(2, "id", PrimitiveType::Long),
        field(3, "time", PrimitiveType::Timestamp),
        field(4, "row", PrimitiveType::Long),
    ];
    Schema::builder().with_fields(fields).build().unwrap()
}

fn batch(rows: &[Row]) -> RecordBatch {
    let columns: [(&str, ArrayRef); 4] = [
        ("name", Arc::new(StringArray::from_iter_values(rows.iter().map(|row| &row.0)))),
        ("id", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1)))),
        ("time", Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.2)))),
        ("row", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.3)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

async fn rows(table: &SeriesTable) -> Vec<Row> {
    let mut all = Vec::new();
    for rows in table.read(&Lookup::default()).await.unwrap() {
        let name = rows.column(0).as_string::<i32>();
        let whole = |at: usize| rows.column(at).as_primitive::<Int64Type>();
        let time = rows.column(2).as_primitive::<TimestampMicrosecondType>();
        let row = |at| (name.value(at).to_owned(), whole(1).value(at), time.value(at), whole(3).value(at));
        all.extend((0..rows.num_rows()).map(row));
    }
    all.sort();
    all
}

async fn lake() -> (Arc<MemoryStore>, Catalog) {
    let store = Arc::new(MemoryStore::new());
    let catalog = Catalog::new(store.clone(), "memory://lake", Arc::new(SystemClock), Ids::seeded(3), Retry::default());
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    (store, catalog)
}

/// Rows of some days: in the order of time, or in none.
fn some(rng: &mut Rng, count: i64, sorted: bool) -> Vec<Row> {
    let mut times: Vec<i64> = (0..count).map(|_| rng.below(5 * 24) as i64 * DAY / 24).collect();
    if sorted {
        times.sort_unstable();
    }
    let row = |(at, time): (usize, i64)| {
        let id = rng.below(40) as i64;
        (format!("name {}", id % 7), id, time, at as i64)
    };
    times.into_iter().enumerate().map(row).collect()
}

async fn data_files(store: &MemoryStore, table: &str) -> usize {
    let files = store.list("").await.unwrap();
    let own = |key: &str| key.contains(&format!("{table}/")) && key.ends_with(".parquet");
    files.iter().filter(|file| own(&file.key)).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_load_is_one_write_of_all() {
    let (store, catalog) = lake().await;
    let mut refused = 0;
    for seed in 0..32 {
        let rng = &mut Rng::new(seed);
        let (unique, sorted) = (rng.below(2) == 0, rng.below(2) == 0);
        let mut spec = TableSpec::new(&["id"], &["name"], Some("time"));
        spec.unique = unique;
        match rng.below(3) {
            0 => {}
            1 => spec.partition.push(Divide::new("id", Transform::Bucket(3))),
            _ => spec.partition.clear(),
        }
        if rng.below(3) == 0 {
            spec.split.bytes = 40_000; // several files each
        }
        let (ids, name) = (&Ids::seeded(seed), format!("lake.t{seed}"));
        let table = SeriesTable::create(&catalog, ids, &name, &spec, schema()).await.unwrap();
        let count = 20_000 + rng.below(40_000) as i64;
        let all = some(rng, count, sorted);
        let batches: Vec<_> = all.chunks(1 + rng.below(5_000) as usize).map(|rows| Ok(batch(rows))).collect();
        // Much less than the rows need, or enough.
        let memory_bytes = if rng.below(3) == 0 { 1 << 30 } else { 300_000 };
        let load = Load { memory_bytes, id: Some("once".into()), ..Load::default() };
        let done = table.load(stream::iter(batches.clone()), &load).await;

        if unique && !sorted && memory_bytes < 1 << 30 {
            // Which row is the newest is not known once some of them are in a file.
            assert!(matches!(done, Err(Error::InvalidRequest(_))), "{done:?}");
            assert_eq!((rows(&table).await.len(), data_files(&store, &format!("t{seed}")).await), (0, 0));
            refused += 1;
            continue;
        }
        done.unwrap().unwrap();
        let mut wanted = all;
        if unique {
            let newest = wanted.into_iter().map(|row| ((row.0, row.1, row.2), row.3)).collect::<BTreeMap<_, _>>();
            wanted = newest.into_iter().map(|(key, row)| (key.0, key.1, key.2, row)).collect();
        }
        wanted.sort();
        assert_eq!(rows(&table).await, wanted, "seed {seed}");
        assert_eq!(catalog.load(&name).await.unwrap().metadata().snapshots().count(), 1, "one commit");

        // Again under the same name it changes nothing. Under none it takes the place of its days.
        table.load(stream::iter(batches), &load).await.unwrap();
        assert_eq!(rows(&table).await.len(), wanted.len());
        if spec.partition.len() == 1 {
            let last = wanted.iter().max_by_key(|row| row.2).unwrap().clone();
            let load = Load { replace: true, ..Load::default() };
            table.load(stream::iter([Ok(batch(std::slice::from_ref(&last)))]), &load).await.unwrap();
            wanted.retain(|row| row.2.div_euclid(DAY) != last.2.div_euclid(DAY));
            wanted.push(last);
            wanted.sort();
            assert_eq!(rows(&table).await, wanted);
        }
    }
    assert!(refused > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_load_that_fails_leaves_nothing() {
    let (store, catalog) = lake().await;
    let spec = TableSpec::new(&["id"], &["name"], Some("time"));
    let table = SeriesTable::create(&catalog, &Ids::seeded(1), "lake.t", &spec, schema()).await.unwrap();
    let all = some(&mut Rng::new(1), 60_000, false);
    let mut batches: Vec<_> = all.chunks(1_000).map(|rows| Ok(batch(rows))).collect();
    batches.push(Err(Error::Storage("the source is gone".into())));
    let load = Load { memory_bytes: 300_000, ..Load::default() };
    assert!(matches!(table.load(stream::iter(batches), &load).await, Err(Error::Storage(_))));
    assert_eq!(data_files(&store, "t").await, 0);
    assert!(table.load(stream::iter([]), &load).await.unwrap().is_none());
}

/// Rows in no order and with little memory make many files, all of one commit. A compaction joins them, and then stops.
#[tokio::test(flavor = "multi_thread")]
async fn small_files_of_a_load_are_joined() {
    let (_, catalog) = lake().await;
    let mut spec = TableSpec::new(&["id"], &["name"], Some("time"));
    spec.partition.clear();
    let ids = &Ids::seeded(1);
    let table = SeriesTable::create(&catalog, ids, "lake.t", &spec, schema()).await.unwrap();
    let all = some(&mut Rng::new(1), 60_000, false);
    let batches: Vec<_> = all.chunks(1_000).map(|rows| Ok(batch(rows))).collect();
    table.load(stream::iter(batches), &Load { memory_bytes: 300_000, ..Load::default() }).await.unwrap();
    let files = async || table.files(&Lookup::default()).await.unwrap().len();
    let before = files().await;
    assert!(before >= 8, "{before}");
    let limits = Compaction { files: 4, ..Compaction::default() };
    assert_eq!(table.compact(ids, limits, None).await.unwrap(), Some(before));
    assert_eq!((files().await, table.compact(ids, limits, None).await.unwrap()), (1, None));
    assert_eq!(rows(&table).await.len(), all.len());
}

/// Small files wait until they make a large one, unless their partition gets no more rows or they are too many.
#[tokio::test]
async fn a_compaction_waits_for_enough() {
    let (_, catalog) = lake().await;
    let mut spec = TableSpec::new(&["id"], &["name"], Some("time"));
    spec.partition.clear();
    let ids = &Ids::seeded(1);
    let table = SeriesTable::create(&catalog, ids, "lake.t", &spec, schema()).await.unwrap();
    assert_eq!(catalog.live_tables().await.unwrap(), ["lake.t"]);
    assert!(SeriesTable::create(&catalog, ids, "lake.u__series", &spec, schema()).await.is_err());
    for rows in some(&mut Rng::new(1), 1_000, false).chunks(100) {
        table.write(&batch(rows), Change::default()).await.unwrap();
    }
    let files = async || table.files(&Lookup::default()).await.unwrap().len();
    assert_eq!(files().await, 10);
    let now = SystemClock.now_us();
    let (before, after) = (now - 3_600_000_000, now + 3_600_000_000);
    let wait = Compaction { quiet_since_us: Some(before), ..Compaction::default() };
    assert_eq!(table.compact(ids, wait, None).await.unwrap(), None, "more may come");
    assert_eq!(files().await, 10);
    let few = Compaction { bytes: 1_000_000_000, most: 11, ..wait };
    assert_eq!(table.compact(ids, few, None).await.unwrap(), None);
    assert_eq!(table.compact(ids, Compaction { most: 10, ..few }, None).await.unwrap(), Some(10), "too many");
    for rows in some(&mut Rng::new(2), 1_000, false).chunks(100) {
        table.write(&batch(rows), Change::default()).await.unwrap();
    }
    let quiet = Compaction { quiet_since_us: Some(after), ..Compaction::default() };
    assert_eq!(table.compact(ids, quiet, None).await.unwrap(), Some(11), "no more comes");
    assert_eq!((files().await, rows(&table).await.len()), (1, 2_000));
}

/// Rows that are in their order already are the same table, without a sort.
#[tokio::test(flavor = "multi_thread")]
async fn rows_in_their_order_are_written_as_they_are() {
    let (_, catalog) = lake().await;
    let ids = &Ids::seeded(1);
    let all = some(&mut Rng::new(5), 20_000, false);
    let one_day: Vec<Row> = all.iter().filter(|row| row.2 < DAY).cloned().collect();
    let groups = |own: &[Row]| -> Vec<RowGroup> {
        let sorted = sort_rows(&batch(own), &["name", "id", "time"]).unwrap();
        let group = |start: usize| -> RowGroup {
            let own = sorted.slice(start, 1_500.min(sorted.num_rows() - start));
            let rows = own.num_rows();
            let batches = (0..rows).step_by(400).map(move |at| Ok(own.slice(at, 400.min(rows - at))));
            RowGroup { rows, batches: Box::new(batches) }
        };
        (0..sorted.num_rows()).step_by(1_500).map(group).collect()
    };
    for (name, is_divided, own) in [("lake.days", true, &one_day), ("lake.whole", false, &all)] {
        let mut spec = TableSpec::new(&["id"], &["name"], Some("time"));
        if !is_divided {
            spec.partition.clear();
        }
        let usual = SeriesTable::create(&catalog, ids, &format!("{name}_usual"), &spec, schema()).await.unwrap();
        let table = SeriesTable::create(&catalog, ids, name, &spec, schema()).await.unwrap();
        usual.publish(&usual.prepare(&batch(own), true).await.unwrap(), false, None).await.unwrap();
        table.publish(&table.prepare_in_order(groups(own)).await.unwrap(), false, None).await.unwrap();
        assert_eq!(rows(&table).await.len(), own.len());
        assert_eq!(rows(&table).await, rows(&usual).await);
        // One key, which the bounds of files and row groups must not hide.
        let one = || Lookup::default().with("name", [Datum::string("name 0")]).with("id", [Datum::long(7)]);
        let of = async |table: &SeriesTable, one: Lookup| {
            table.read(&one).await.unwrap().iter().map(RecordBatch::num_rows).sum::<usize>()
        };
        let wanted = own.iter().filter(|row| row.1 == 7).count();
        assert_eq!((of(&usual, one()).await, of(&table, one()).await), (wanted, wanted));
        if is_divided {
            assert!(table.prepare_in_order(groups(&all)).await.is_err(), "several days");
        }
        assert!(table.prepare_in_order(Vec::new()).await.unwrap().is_empty());
    }
}
