//! Tables of both format versions, after appends, a replace, a compaction and a change of partitions.
//! `TICKLAKE_LAKE` says where: a directory, which `tools/rust/interop.py` then reads with other engines, or
//! `s3://BUCKET/testing/<run-id>`, which it reads once and deletes again.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_array::{TimestampMicrosecondArray, TimestampNanosecondArray};
use iceberg::spec::{Datum, NestedField, PrimitiveType, Schema, Transform, Type};
use ticklake_core::{Result, SystemClock};
use ticklake_iceberg::{Catalog, Change, Divide, Remove, Retry, iceberg, ours};
use ticklake_s3::{S3Settings, S3Store};
use ticklake_store::{Ids, LocalStore, SharedStore, probe_conditional_writes};
use ticklake_table::{Lookup, Matrix, SeriesTable, TableSpec, write};

const DAY_S: i64 = 86_400;

/// One quote per option and hour, on some days. The price tells `version` apart.
fn quotes(nanos: bool, days: std::ops::Range<i64>, version: i64) -> RecordBatch {
    let mut rows = Vec::new();
    for hour in days.start * 24..days.end * 24 {
        rows.extend((0..40).map(|option| (option, hour * DAY_S / 24, (option * 100 + version) as f64)));
    }
    let names = ["NDX", "SPX", "VIX"];
    let time: ArrayRef = if nanos {
        Arc::new(TimestampNanosecondArray::from_iter_values(rows.iter().map(|row| row.1 * 1_000_000_000 + row.0)))
    } else {
        Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(|row| row.1 * 1_000_000 + row.0)))
    };
    let columns: [(&str, ArrayRef); 4] = [
        ("option_id", Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0)))),
        ("underlying", Arc::new(StringArray::from_iter_values(rows.iter().map(|row| names[row.0 as usize % 3])))),
        ("time", time),
        ("price", Arc::new(Float64Array::from_iter_values(rows.iter().map(|row| row.2)))),
    ];
    RecordBatch::try_from_iter(columns).expect("columns of one length")
}

/// 30 series on 100 days, without every fifth cell, as decimals, 64ths and doubles.
async fn write_a_matrix(catalog: &Catalog) -> Result<()> {
    let fields = [
        NestedField::required(1, "quote", Type::Primitive(PrimitiveType::Long)),
        NestedField::required(2, "date", Type::Primitive(PrimitiveType::Date)),
        NestedField::optional(3, "px", Type::Primitive(PrimitiveType::Decimal { precision: 18, scale: 2 })),
        NestedField::optional(4, "ticks", Type::Primitive(PrimitiveType::Long)),
        NestedField::optional(5, "weight", Type::Primitive(PrimitiveType::Double)),
    ];
    let schema = Schema::builder().with_fields(fields.map(Arc::new)).build().map_err(ours)?;
    let mut spec = TableSpec::new(&["quote"], &[], Some("date"));
    spec.partition = vec![Divide::new("date", Transform::Month)];
    spec.split.keys = Some(10);
    spec.units.insert("ticks".into(), 64);
    let table = SeriesTable::create(catalog, &Ids::default(), "lake.matrix", &spec, schema).await?;
    let grid = |name: &str, value: fn(i64, i64) -> f64| {
        let cell = |day, quote| if (day + quote) % 5 == 0 { f64::NAN } else { value(day, quote) };
        let cells: Vec<f64> = (0..100).flat_map(|day| (0..30).map(move |quote| cell(day, quote))).collect();
        (name.to_owned(), cells.into())
    };
    let matrix = Matrix {
        times: (0..100).collect(),
        series: (0..30).map(i64::into).collect(),
        fields: vec![
            grid("px", |day, quote| (quote * 1000 + day - 5000) as f64 / 100.0),
            grid("ticks", |day, quote| (quote * 64 + day) as f64 / 64.0),
            grid("weight", |day, quote| if day % 2 == 0 { (quote - 15) as f64 / 3.0 } else { f64::NAN }),
        ],
    };
    table.write_matrix(Arc::new(matrix), Change::default()).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "needs a place to write"]
async fn write_a_lake() -> Result<()> {
    let directory = std::env::var("TICKLAKE_LAKE").expect("TICKLAKE_LAKE");
    let remote = directory.starts_with("s3://");
    assert!(!remote || directory.contains("/testing/"), "tests write under testing/<run-id>");
    let (root, store): (String, SharedStore) = if remote {
        (directory.clone(), Arc::new(S3Store::open(&directory, &S3Settings::default())?))
    } else {
        (format!("file://{directory}"), Arc::new(LocalStore::open(&directory)?))
    };
    probe_conditional_writes(&*store, "_ticklake/probe").await?;
    let catalog = Catalog::new(store.clone(), &root, Arc::new(SystemClock), Ids::default(), Retry::default());
    catalog.create_namespace("lake", BTreeMap::new()).await?;
    for (name, kind) in [("lake.v2", PrimitiveType::Timestamp), ("lake.v3", PrimitiveType::TimestampNs)] {
        let nanos = kind == PrimitiveType::TimestampNs;
        let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
        let fields = [
            field(1, "option_id", PrimitiveType::Long),
            field(2, "underlying", PrimitiveType::String),
            field(3, "time", kind),
            field(4, "price", PrimitiveType::Double),
        ];
        let schema = Schema::builder().with_fields(fields).build().map_err(ours)?;
        let mut spec = TableSpec::new(&["option_id"], &["underlying"], Some("time"));
        spec.partition.push(Divide::new("underlying", Transform::Bucket(4)));
        spec.split.keys = Some(5);
        let table = catalog.create_table(name, spec.create(schema)?).await?;
        let ids = Ids::default();

        let add = write(&table, &ids, &quotes(nanos, 0..3, 1)).await?;
        catalog.commit(name, &Change { add, ..Change::default() }).await?;
        // Day 1 comes again.
        let add = write(&table, &ids, &quotes(nanos, 1..2, 2)).await?;
        let remove = Remove::Partitions { since: None };
        catalog.commit(name, &Change { add, remove, ..Change::default() }).await?;
        // Finer partitions from now on, and day 0 is written again under them.
        let finer = [Divide::new("time", Transform::Day), Divide::new("underlying", Transform::Bucket(16))];
        let table = catalog.repartition(name, &finer).await?;
        let end = match nanos {
            true => Datum::timestamp_nanos(DAY_S * 1_000_000_000),
            false => Datum::timestamp_micros(DAY_S * 1_000_000),
        };
        let old = Lookup::default().until(end).files(&table).await?.into_iter().collect();
        let add = write(&table, &ids, &quotes(nanos, 0..1, 1)).await?;
        let compacted = Change { add, remove: Remove::Files(old), same_rows: true, ..Change::default() };
        catalog.commit(name, &compacted).await?;
        let add = write(&table, &ids, &quotes(nanos, 3..4, 3)).await?;
        let done = catalog.commit(name, &Change { add, ..Change::default() }).await?;
        let read = Lookup::default().read(&catalog.load(name).await?).await?;
        let rows: usize = read.iter().map(RecordBatch::num_rows).sum();
        assert_eq!((done.version, rows), (6, 3840), "{name}");
    }
    write_a_matrix(&catalog).await?;
    if remote {
        for object in store.list("").await? {
            store.delete(&object.key).await?;
        }
        assert!(store.list("").await?.is_empty());
    }
    Ok(())
}
