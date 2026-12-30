//! A table of option quotes: written, divided and looked up in every way.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type, TimestampNanosecondType};
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray};
use iceberg::spec::{Datum, NestedField, PrimitiveLiteral, PrimitiveType, Schema, Transform, Type};
use iceberg::table::Table;
use ticklake_core::{Error, Rng, SeriesKey, SystemClock};
use ticklake_iceberg::{Catalog, Change, Divide, Goal, Held, Remove, Retry, Split, iceberg};
use ticklake_store::{Ids, MemoryStore};
use ticklake_table::{Calendar, Claim, Lookup, MatrixRead, SeriesTable, TableSpec, write};

const TABLE: &str = "lake.quotes";
const DAY: i64 = 86_400_000_000_000;
const UNDERLYINGS: [&str; 5] = ["AAPL", "NDX", "SPX", "TSLA", "VIX"];

type Row = (i64, String, i64, u64);

/// Options have an identifier of their own, and their underlying is only the cluster.
fn spec() -> TableSpec {
    let mut spec = TableSpec::new(&["option_id"], &["underlying"], Some("time"));
    spec.partition = vec![Divide::new("time", Transform::Day), Divide::new("underlying", Transform::Bucket(4))];
    spec
}

fn schema() -> Schema {
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "option_id", PrimitiveType::Long),
        field(2, "underlying", PrimitiveType::String),
        field(3, "time", PrimitiveType::TimestampNs),
        field(4, "price", PrimitiveType::Double),
    ];
    Schema::builder().with_fields(fields).build().unwrap()
}

fn quotes(options: i64, each: i64) -> RecordBatch {
    let mut rng = Rng::new(5);
    let mut rows = Vec::new();
    for option in 0..options {
        for _ in 0..each {
            let underlying = UNDERLYINGS[(option % 5) as usize];
            rows.push((option, underlying, rng.below(3 * DAY as u64) as i64, rng.below(1000) as f64 / 8.0));
        }
    }
    for at in (1..rows.len()).rev() {
        rows.swap(at, rng.below(at as u64 + 1) as usize); // as it arrives, in no order
    }
    let columns: [(&str, ArrayRef); 4] = [
        // Not in the order of the table: columns are matched by name.
        ("price", Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.3)))),
        ("time", Arc::new(TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.2)))),
        ("option_id", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)))),
        ("underlying", Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

fn rows(batches: &[RecordBatch]) -> Vec<Row> {
    let mut all = Vec::new();
    for batch in batches {
        let column = |name| batch.column_by_name(name).unwrap();
        let ids = column("option_id").as_primitive::<Int64Type>();
        let names = column("underlying").as_string::<i32>();
        let times = column("time").as_primitive::<TimestampNanosecondType>();
        let prices = column("price").as_primitive::<Float64Type>();
        let row = |at| (ids.value(at), names.value(at).to_owned(), times.value(at), prices.value(at).to_bits());
        all.extend((0..batch.num_rows()).map(row));
    }
    all.sort();
    all
}

async fn catalog() -> Catalog {
    let store = Arc::new(MemoryStore::new());
    let catalog = Catalog::new(store, "memory://lake", Arc::new(SystemClock), Ids::seeded(3), Retry::default());
    catalog.create_namespace("lake", BTreeMap::new()).await.unwrap();
    catalog
}

async fn lake(spec: &TableSpec, data: &RecordBatch) -> (Catalog, Table) {
    let catalog = catalog().await;
    let table = catalog.create_table(TABLE, spec.create(schema()).unwrap()).await.unwrap();
    assert_eq!(TableSpec::of(table.metadata()).unwrap(), *spec);
    let add = write(&table, &Ids::seeded(4), data).await.unwrap();
    catalog.commit(TABLE, &Change { add, ..Change::default() }).await.unwrap();
    let table = catalog.load(TABLE).await.unwrap();
    (catalog, table)
}

#[tokio::test]
async fn any_part_of_the_identity_finds_its_rows() {
    let data = quotes(200, 60);
    let mut spec = spec();
    spec.split.keys = Some(10);
    let (_, table) = lake(&spec, &data).await;
    let all = rows(&[data]);
    let everything = Lookup::default().files(&table).await.unwrap().len();

    let day = Datum::timestamp_nanos;
    let spx = || Datum::string("SPX");
    type Keep = fn(&Row) -> bool;
    let cases: [(&str, Lookup, Keep, usize); 7] = [
        ("everything", Lookup::default(), |_| true, everything),
        ("a cluster", Lookup::default().with("underlying", [spx()]), |row| row.1 == "SPX", everything / 3),
        ("a key", Lookup::default().with("option_id", [Datum::long(42)]), |row| row.0 == 42, everything / 3),
        (
            "both",
            Lookup::default().with("option_id", [Datum::long(42)]).with("underlying", [spx()]),
            |row| row.0 == 42,
            3,
        ),
        (
            "some keys",
            Lookup::default().with("option_id", [Datum::long(1), Datum::long(2)]),
            |row| row.0 == 1 || row.0 == 2,
            everything / 2,
        ),
        ("a day", Lookup::default().from(day(DAY)).until(day(2 * DAY)), |row| row.2 / DAY == 1, everything / 2),
        ("nothing", Lookup::default().with("underlying", [Datum::string("NONE")]), |_| false, 0),
    ];
    for (name, lookup, keep, most) in cases {
        let found = rows(&lookup.read(&table).await.unwrap());
        let wanted: Vec<_> = all.iter().filter(|row| keep(row)).cloned().collect();
        assert!(found == wanted, "{name}: {} rows of {}", found.len(), wanted.len());
        let files = lookup.files(&table).await.unwrap().len();
        assert!(files <= most, "{name} opens {files} files of {everything}");
    }
    let prices = Lookup::default().select(&["price"]).read(&table).await.unwrap();
    assert!(prices.iter().all(|batch| batch.num_columns() == 1));
}

#[tokio::test]
async fn files_are_cut_between_series() {
    let data = quotes(100, 40);
    let count = async |split: Split| {
        let (catalog, table) = lake(&TableSpec { split, ..spec() }, &data).await;
        let mut series = HashMap::<_, usize>::new();
        let mut files = Vec::new();
        for file in catalog.live_files(&table, table.metadata().current_snapshot()).await.unwrap() {
            let file = file.entry.data_file();
            assert_eq!(file.sort_order_id(), Some(1));
            let batches = table.file_io().new_input(file.file_path()).unwrap().read().await.unwrap();
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(batches, 100_000).unwrap();
            let batches: Vec<_> = reader.map(Result::unwrap).collect();
            let mut found = Vec::new();
            for batch in &batches {
                let one = rows(std::slice::from_ref(batch));
                let ids = batch.column_by_name("option_id").unwrap().as_primitive::<Int64Type>();
                let names = batch.column_by_name("underlying").unwrap().as_string::<i32>();
                let order: Vec<_> = (0..batch.num_rows()).map(|at| (names.value(at), ids.value(at))).collect();
                assert!(order.is_sorted(), "the file is not in the order that it says");
                found.extend(one);
            }
            let keys: BTreeSet<_> = found.iter().map(|row| row.0).collect();
            for key in &keys {
                *series.entry((*key, file.partition().clone())).or_default() += 1;
            }
            files.push((found.len(), keys.len()));
        }
        assert_eq!(files.iter().map(|file| file.0).sum::<usize>(), 4000);
        (files, series.into_values().max().unwrap())
    };

    let base = Split::default();
    let (files, pieces) = count(base).await;
    assert_eq!((files.len(), pieces), (9, 1), "3 days, and 3 of the 4 buckets have an underlying");
    let (files, pieces) = count(Split { keys: Some(7), ..base }).await;
    assert!(files.iter().all(|file| file.1 <= 7) && pieces == 1, "{files:?}");
    let (files, pieces) = count(Split { rows: Some(100), ..base }).await;
    assert!(files.iter().all(|file| file.0 <= 100) && pieces == 1, "{files:?}");
    // Smaller than a series: only then is one cut.
    let (files, pieces) = count(Split { rows: Some(5), ..base }).await;
    assert!(files.iter().all(|file| file.0 <= 5) && pieces > 1, "{files:?}");
}

/// By size, with enough rows to fill several files.
#[tokio::test]
async fn files_have_the_size_that_the_table_asks_for() {
    let data = quotes(600, 700);
    let mut spec = TableSpec::new(&["option_id"], &["underlying"], None);
    spec.split.bytes = 1 << 20;
    let (catalog, table) = lake(&spec, &data).await;
    let files = catalog.live_files(&table, table.metadata().current_snapshot()).await.unwrap();
    let mut sizes: Vec<_> = files.iter().map(|file| file.entry.file_size_in_bytes()).collect();
    sizes.sort_unstable();
    assert!(sizes.len() >= 3 && sizes[1] > 700_000 && *sizes.last().unwrap() < 2_100_000, "{sizes:?}");
}

/// A compaction keeps the rows, and a table that grew is divided more finely from then on.
#[tokio::test]
async fn a_table_grows_out_of_its_partitions() {
    let data = quotes(50, 20);
    let (catalog, _) = lake(&spec(), &data).await;
    let finer = [Divide::new("time", Transform::Day), Divide::new("underlying", Transform::Bucket(8))];
    let table = catalog.repartition(TABLE, &finer).await.unwrap();
    let before = Lookup::default().read(&table).await.unwrap();
    let old = Lookup::default().files(&table).await.unwrap();
    let whole = arrow_select::concat::concat_batches(&before[0].schema(), &before).unwrap();
    let add = write(&table, &Ids::seeded(9), &whole).await.unwrap();
    let remove = Remove::Files(old.into_iter().collect());
    catalog.commit(TABLE, &Change { add, remove, same_rows: true, ..Change::default() }).await.unwrap();
    let table = catalog.load(TABLE).await.unwrap();
    assert_eq!(rows(&Lookup::default().read(&table).await.unwrap()), rows(&[data]));
    assert_eq!(TableSpec::of(table.metadata()).unwrap().partition, finer);
}

#[tokio::test]
async fn a_lookup_knows_which_nodes_to_ask() {
    let spec = spec();
    let placement = spec.placement().unwrap();
    let spans = |lookup: Lookup| lookup.spans(&spec).unwrap();
    let cluster = spans(Lookup::default().with("underlying", [Datum::string("SPX")]));
    let one = spans(Lookup::default().with("underlying", [Datum::string("SPX")]).with("option_id", [Datum::long(4)]));
    let position = placement.position(&ticklake_core::SeriesKey::new(["SPX".into(), 4.into()]).unwrap()).unwrap();
    assert!(one.len() == 1 && (one[0].first(), one[0].last()) == (position, position));
    assert!(cluster.len() == 1 && cluster[0].contains(position) && cluster[0].last() - cluster[0].first() < 1 << 32);
    let unknown = spans(Lookup::default().with("option_id", [Datum::long(4)]));
    assert_eq!((unknown[0].first(), unknown[0].last()), (0, u64::MAX));
    let two = [Datum::string("SPX"), Datum::string("NDX")];
    assert_eq!(spans(Lookup::default().with("underlying", two)).len(), 2);
    assert!(Lookup::default().with("underlying", [Datum::double(1.0)]).spans(&spec).is_err());
}

#[tokio::test]
async fn definitions_and_rows_are_checked() {
    for (key, cluster_by, time) in [
        (&["price"][..], &[][..], None),
        (&["venue"], &[], None),
        (&["option_id"], &["price"], None),
        (&["option_id"], &[], Some("price")),
        (&[], &["underlying"], None),
    ] {
        assert!(TableSpec::new(key, cluster_by, time).create(schema()).is_err(), "{key:?} {cluster_by:?} {time:?}");
    }
    let (_, table) = lake(&spec(), &quotes(5, 5)).await;
    let missing = quotes(1, 1).project(&[0, 1, 2]).unwrap();
    assert!(matches!(write(&table, &Ids::seeded(1), &missing).await, Err(Error::InvalidRequest(_))));
    let empty = quotes(0, 0);
    assert!(write(&table, &Ids::seeded(1), &empty).await.unwrap().is_empty());
}

async fn series_table(spec: &TableSpec) -> (Catalog, SeriesTable) {
    let catalog = catalog().await;
    let table = SeriesTable::create(&catalog, &Ids::seeded(6), TABLE, spec, schema()).await.unwrap();
    (catalog, table)
}

/// Quotes of one option, a day apart.
fn quotes_of(option: i64, underlying: &str, count: i64) -> RecordBatch {
    let columns: [(&str, ArrayRef); 4] = [
        ("option_id", Arc::new(Int64Array::from_iter_values((0..count).map(|_| option)))),
        ("underlying", Arc::new(StringArray::from_iter_values((0..count).map(|_| underlying)))),
        ("time", Arc::new(TimestampNanosecondArray::from_iter_values((0..count).map(|day| day * DAY)))),
        ("price", Arc::new(Float64Array::from_iter_values((0..count).map(|day| day as f64)))),
    ];
    RecordBatch::try_from_iter(columns).unwrap()
}

#[tokio::test]
async fn a_key_alone_finds_its_cluster() {
    let mut spec = spec();
    spec.split.keys = Some(10);
    let (catalog, table) = series_table(&spec).await;
    let data = quotes(200, 60);
    table.write(&data, Change::default()).await.unwrap();
    let key = |id| Lookup::default().with("option_id", [Datum::long(id)]);
    let both = |id, name| key(id).with("underlying", [Datum::string(name)]);

    let wanted: Vec<_> = rows(&[data]).into_iter().filter(|row| row.0 == 42).collect();
    assert_eq!(rows(&table.read(&key(42)).await.unwrap()), wanted);
    let files = table.files(&key(42)).await.unwrap();
    assert_eq!(files.len(), 3, "one for each day");
    assert_eq!(files.len(), table.files(&both(42, "SPX")).await.unwrap().len());
    let plain = key(42).files(&catalog.load(TABLE).await.unwrap()).await.unwrap();
    assert!(plain.len() > files.len(), "without the list it opens files of every cluster");
    assert_eq!(table.spans(&key(42)).await.unwrap(), both(42, "SPX").spans(&spec).unwrap());

    // Nobody has it, so nothing is asked.
    assert!(table.read(&key(777)).await.unwrap().is_empty());
    assert!(table.spans(&key(777)).await.unwrap().is_empty());
    // What the key does not decide is answered as before.
    let cluster = Lookup::default().with("underlying", [Datum::string("SPX")]);
    assert_eq!(table.spans(&cluster).await.unwrap(), cluster.spans(&spec).unwrap());

    // A key that comes with a second cluster is found in both, also by a handle that did not write it.
    let other = SeriesTable::open(&catalog, &Ids::seeded(7), TABLE).await.unwrap();
    other.write(&quotes_of(42, "VIX", 1), Change::default()).await.unwrap();
    assert_eq!(table.read(&key(42)).await.unwrap().iter().map(RecordBatch::num_rows).sum::<usize>(), wanted.len() + 1);
    assert_eq!(table.spans(&key(42)).await.unwrap().len(), 2);
}

/// Every write brings a new option. The list of series does not become a file for each.
#[tokio::test]
async fn the_list_of_series_stays_small() {
    let (catalog, table) = series_table(&TableSpec::new(&["option_id"], &["underlying"], Some("time"))).await;
    for option in 0..70 {
        table.write(&quotes_of(option, UNDERLYINGS[option as usize % 5], 1), Change::default()).await.unwrap();
    }
    let list = catalog.load("lake.quotes__series").await.unwrap();
    let files = catalog.live_files(&list, list.metadata().current_snapshot()).await.unwrap();
    assert!(files.len() < 40, "{} files", files.len());
    for option in 0..70 {
        let found = table.read(&Lookup::default().with("option_id", [Datum::long(option)])).await.unwrap();
        assert_eq!(found.iter().map(RecordBatch::num_rows).sum::<usize>(), 1, "option {option}");
    }
}

/// Small files of the list are joined, and large ones stay. Who had a key, and that it was taken from them, is not forgotten.
#[tokio::test]
async fn a_join_of_some_files_of_the_list_keeps_who_owns_a_key() {
    let (catalog, table) = series_table(&TableSpec::new(&["option_id"], &["underlying"], Some("time"))).await;
    let of = |producer: &str| Claim { producer: producer.into(), take_over: false };
    let name = |id: i64| SeriesKey::new(["SPX".into(), id.into()]).unwrap();
    let loaded = catalog.load(TABLE).await.unwrap();
    let claim = async |table: &SeriesTable, ids: [i64; 1], producer: &str| {
        table.enlist_series(&loaded, ids.map(name).into(), Some(&of(producer))).await.unwrap()
    };
    let list = || async {
        let list = catalog.load("lake.quotes__series").await.unwrap();
        let files = catalog.live_files(&list, list.metadata().current_snapshot()).await.unwrap();
        files.iter().map(|file| file.entry.data_file().record_count()).collect::<Vec<_>>()
    };
    for id in [1, 2] {
        assert!(claim(&table, [id], "old").await.is_empty());
    }
    // A large file, after which a key is free again.
    let many: HashSet<_> = (1000..121_000).map(name).collect();
    table.enlist_series(&loaded, many, None).await.unwrap();
    assert_eq!(table.retire(&[2.into()]).await.unwrap(), 1);
    for id in 100..180 {
        // Another handle each time, as from other processes. Some of what they bring is listed.
        let other = SeriesTable::open(&catalog, &Ids::seeded(id as u64), TABLE).await.unwrap();
        other.enlist_series(&loaded, [1, id, id - 1, 5000].map(name).into(), None).await.unwrap();
    }
    let files = list().await;
    assert!(files.len() < 40 && files.contains(&120_000), "{files:?}");
    assert_eq!(files.iter().sum::<u64>(), 2 + 120_000 + 1 + 81, "each is there once, and one was released");

    let other = SeriesTable::open(&catalog, &Ids::seeded(3), TABLE).await.unwrap();
    assert_eq!(claim(&other, [1], "new").await, [(name(1), "old".into())]);
    assert!(claim(&other, [2], "new").await.is_empty(), "nobody has it");
    assert!(claim(&other, [150], "new").await.is_empty());
    assert_eq!(claim(&table, [2], "old").await, [(name(2), "new".into())]);
}

/// Only the manifests are read that can have what is asked for, and nothing is missed, whatever the partitions.
#[tokio::test]
async fn a_matrix_of_one_index_does_not_look_at_the_others() {
    for by in [
        vec![Divide::new("underlying", Transform::Identity), Divide::new("time", Transform::Year)],
        vec![Divide::new("underlying", Transform::Bucket(64)), Divide::new("time", Transform::Day)],
        vec![Divide::new("underlying", Transform::Truncate(1))],
        vec![Divide::new("option_id", Transform::Bucket(8)), Divide::new("time", Transform::Month)],
        vec![],
    ] {
        let spec = TableSpec::new(&["option_id"], &["underlying"], Some("time")).partition_by(by.clone());
        let (catalog, table) = series_table(&spec).await;
        for (at, name) in UNDERLYINGS.iter().enumerate() {
            table.write(&quotes_of(at as i64, name, 3), Change::default()).await.unwrap();
        }
        let loaded = catalog.load(TABLE).await.unwrap();
        let snapshot = loaded.metadata().current_snapshot();
        let all = catalog.live_files_in(&loaded, snapshot, |_| true).await.unwrap().0;
        for (at, name) in UNDERLYINGS.iter().enumerate() {
            let key = SeriesKey::new([(*name).into(), (at as i64).into()]).unwrap();
            let days = Calendar::Days((-1..5).collect());
            let scan = MatrixRead { series: Some(vec![key]), ..MatrixRead::whole(days) };
            let found = table.iter_matrix(scan).await.unwrap().next().await.unwrap().unwrap();
            assert!(found.grids()[0].iter().any(|value| !value.is_nan()), "{name} by {by:?}");
        }
        let source = |name| loaded.metadata().current_schema().field_id_by_name(name).unwrap();
        if by.first().is_some_and(|by| by.by == Transform::Identity) {
            let spx = |held: &Held| match &held.range {
                (PrimitiveLiteral::String(low), PrimitiveLiteral::String(high)) => &**low <= "SPX" && "SPX" <= &**high,
                _ => true,
            };
            let only = |held: &[Held]| {
                assert!(held.iter().any(|held| held.source_id == source("underlying")));
                held.iter().all(spx)
            };
            let some = catalog.live_files_in(&loaded, snapshot, only).await.unwrap().0;
            assert_eq!((some.len(), all.len()), (all.len() / 5, all.len()));
        }
    }
}

#[tokio::test]
async fn a_table_divides_itself_by_size_and_by_keys() {
    let data = quotes(200, 200);
    let mut twice = rows(&[data.clone(), data.clone()]);
    twice.sort();
    let day = Divide::new("time", Transform::Day);
    for (goal, time) in [
        (Goal { bytes: Some(40_000), keys: None }, Some("time")),
        (Goal { bytes: None, keys: Some(50) }, Some("time")),
        (Goal { bytes: Some(100_000), keys: None }, None),
    ] {
        let mut spec = TableSpec::new(&["option_id"], &["underlying"], time);
        spec.goal = Some(goal);
        let (catalog, table) = series_table(&spec).await;
        table.write(&data, Change::default()).await.unwrap();
        let first = catalog.load(TABLE).await.unwrap();
        assert_eq!(TableSpec::of(first.metadata()).unwrap(), spec, "nothing was measured yet");
        table.write(&data, Change::default()).await.unwrap();

        let now = catalog.load(TABLE).await.unwrap();
        let by = TableSpec::of(now.metadata()).unwrap().partition;
        let (by_time, rest) = by.split_at(usize::from(time.is_some()));
        assert!(by_time.iter().all(|by| *by == day), "time comes first: {by:?}");
        let [Divide { column, by: Transform::Bucket(count) }] = rest else { panic!("{by:?}") };
        assert!(column == "option_id" && *count >= 4, "{by:?}");
        if goal.keys.is_some() {
            assert_eq!(*count, 4, "200 options in partitions of 50");
        }
        let files = catalog.live_files(&now, now.metadata().current_snapshot()).await.unwrap();
        let largest = |old: bool| {
            let of = files.iter().filter(|file| (file.spec_id == 0) == old);
            of.map(|file| file.entry.file_size_in_bytes()).max().unwrap()
        };
        assert!(largest(false) < largest(true) / 2, "{} and {}", largest(false), largest(true));
        assert_eq!(rows(&table.read(&Lookup::default()).await.unwrap()), twice);
    }
}

#[tokio::test]
async fn tables_of_series_are_checked() {
    let (catalog, table) = series_table(&spec()).await;
    let again = SeriesTable::create(&catalog, &Ids::seeded(8), TABLE, &spec(), schema()).await;
    assert!(matches!(again, Err(Error::AlreadyExists(_))));
    assert!(matches!(SeriesTable::open(&catalog, &Ids::seeded(8), "lake.none").await, Err(Error::NotFound(_))));
    let list = SeriesTable::open(&catalog, &Ids::seeded(8), "lake.quotes__series").await;
    assert!(matches!(list, Err(Error::InvalidRequest(_))), "it has no list of its own");
    let missing = quotes(1, 1).project(&[0, 1, 2]).unwrap();
    assert!(table.write(&missing, Change::default()).await.is_err());

    let by_name = Divide::new("underlying", Transform::Identity);
    let goal = |bytes, keys| Some(Goal { bytes, keys });
    for (goal, partition) in
        [(goal(None, None), vec![]), (goal(Some(0), None), vec![]), (goal(Some(1), None), vec![by_name])]
    {
        assert!(TableSpec { goal, partition, ..spec() }.create(schema()).is_err(), "{goal:?}");
    }
}
