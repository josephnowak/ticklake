//! What the scenarios of the reference do not cover: row ids, changing partitions, pinned replaces,
//! manifests that are joined, and the transactions of `iceberg-rust` on our catalog.

use std::collections::BTreeMap;
use std::sync::Arc;

use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal, NestedField, PrimitiveType,
    Schema, Struct, Transform, Type,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog as _, TableIdent};
use ticklake_core::{Error, SystemClock};
use ticklake_iceberg::{
    Catalog, Change, Divide, NewTable, Remove, Retry, foreign_commits, iceberg, term_of, watermarks,
};
use ticklake_store::{Ids, MemoryStore};

const TABLE: &str = "lake.quotes";

fn schema(time: PrimitiveType) -> Schema {
    let field = |id, name, kind| Arc::new(NestedField::required(id, name, Type::Primitive(kind)));
    let fields = [
        field(1, "option_id", PrimitiveType::Long),
        field(2, "underlying", PrimitiveType::String),
        field(3, "time", time),
    ];
    Schema::builder().with_fields(fields).build().unwrap()
}

/// A table of version 3, because of its nanoseconds, with a partition per day.
async fn lake() -> Catalog {
    let retry = Retry::default();
    let catalog =
        Catalog::new(Arc::new(MemoryStore::new()), "memory://lake", Arc::new(SystemClock), Ids::seeded(1), retry);
    Catalog::create_namespace(&catalog, "lake", BTreeMap::new()).await.unwrap();
    let new = NewTable::new(schema(PrimitiveType::TimestampNs));
    let new = new.partition_by(&[Divide::new("time", Transform::Day)]).unwrap();
    Catalog::create_table(&catalog, TABLE, new).await.unwrap();
    catalog
}

fn file(path: &str, rows: u64, partition: &[i32]) -> DataFile {
    let mut file = DataFileBuilder::default();
    file.content(DataContentType::Data).file_format(DataFileFormat::Parquet).file_path(format!("memory://lake/{path}"));
    file.partition(Struct::from_iter(partition.iter().map(|&value| Some(Literal::int(value)))));
    file.record_count(rows).file_size_in_bytes(rows * 10).build().unwrap()
}

fn append(add: impl IntoIterator<Item = DataFile>) -> Change {
    Change { add: add.into_iter().collect(), ..Change::default() }
}

fn replace(add: impl IntoIterator<Item = DataFile>) -> Change {
    Change { remove: Remove::Partitions { since: None }, ..append(add) }
}

/// The live files with their first row ids, by path.
async fn live(catalog: &Catalog) -> BTreeMap<String, Option<i64>> {
    let table = catalog.load(TABLE).await.unwrap();
    let files = catalog.live_files(&table, table.metadata().current_snapshot()).await.unwrap();
    let short = |path: &str| path.trim_start_matches("memory://lake/").to_owned();
    files.iter().map(|file| (short(file.entry.file_path()), file.entry.data_file().first_row_id())).collect()
}

fn paths(found: &BTreeMap<String, Option<i64>>) -> Vec<&str> {
    found.keys().map(String::as_str).collect()
}

fn next_row(table: &Table) -> u64 {
    table.metadata().next_row_id()
}

#[tokio::test(start_paused = true)]
async fn the_format_follows_the_columns() {
    let formats = [(PrimitiveType::Timestamp, FormatVersion::V2), (PrimitiveType::TimestamptzNs, FormatVersion::V3)];
    for (kind, format) in formats {
        assert_eq!(NewTable::new(schema(kind)).format, format);
    }
    assert_eq!(lake().await.load(TABLE).await.unwrap().metadata().format_version(), FormatVersion::V3);
}

/// Version 3 gives every row an id for life. A file keeps its own when its manifest is written again.
#[tokio::test(start_paused = true)]
async fn rows_keep_their_ids() {
    let catalog = lake().await;
    catalog.commit(TABLE, &append([file("a", 10, &[1]), file("b", 20, &[2]), file("c", 30, &[3])])).await.unwrap();
    let before = live(&catalog).await;
    assert_eq!(before.values().copied().collect::<Vec<_>>(), [Some(0), Some(10), Some(30)]);

    catalog.commit(TABLE, &replace([file("d", 5, &[1])])).await.unwrap();
    let after = live(&catalog).await;
    assert_eq!(paths(&after), ["b", "c", "d"]);
    assert_eq!((after["b"], after["c"]), (before["b"], before["c"]));
    let table = catalog.load(TABLE).await.unwrap();
    let new = after["d"].unwrap();
    assert!(new >= 60 && new + 5 <= next_row(&table) as i64, "{after:?} of {}", next_row(&table));
}

#[tokio::test(start_paused = true)]
async fn a_table_changes_its_partitions() {
    let catalog = lake().await;
    catalog.commit(TABLE, &append([file("old1", 1, &[1]), file("old2", 1, &[2])])).await.unwrap();
    let by = [Divide::new("time", Transform::Day), Divide::new("underlying", Transform::Bucket(4))];
    let table = catalog.repartition(TABLE, &by).await.unwrap();
    assert_eq!(table.metadata().default_partition_spec_id(), 1);
    // The same division again is the same spec.
    let same = catalog.repartition(TABLE, &by).await.unwrap();
    assert_eq!(same.metadata().partition_specs_iter().len(), 2);

    catalog.commit(TABLE, &append([file("new3", 1, &[3, 0])])).await.unwrap();
    // Day 2 also has rows in a file of the old spec, and nobody knows which of them this replaces.
    let refused = catalog.commit(TABLE, &replace([file("new2", 1, &[2, 0])])).await;
    assert!(matches!(&refused, Err(Error::InvalidRequest(why)) if why.contains("older spec")), "{refused:?}");
    catalog.commit(TABLE, &replace([file("newer3", 1, &[3, 0])])).await.unwrap();
    // Their own spec still replaces them, and any commit may name the files to remove.
    let old = Change { spec_id: Some(0), ..replace([file("newer1", 1, &[1])]) };
    catalog.commit(TABLE, &old).await.unwrap();
    let gone = Remove::Files(["memory://lake/old2".to_owned()].into());
    let moved = Change { remove: gone, same_rows: true, ..append([file("moved2", 1, &[2, 1])]) };
    catalog.commit(TABLE, &moved).await.unwrap();
    assert_eq!(paths(&live(&catalog).await), ["moved2", "newer1", "newer3"]);
    // A partition of another shape is refused.
    assert!(catalog.commit(TABLE, &append([file("x", 1, &[1])])).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_replace_never_drops_what_it_did_not_see() {
    let catalog = lake().await;
    let seen = catalog.commit(TABLE, &append([file("a", 1, &[1])])).await.unwrap().snapshot_id;
    catalog.commit(TABLE, &append([file("elsewhere", 1, &[2])])).await.unwrap();
    let since =
        |path, seen| Change { remove: Remove::Partitions { since: Some(seen) }, ..append([file(path, 1, &[1])]) };
    let second = catalog.commit(TABLE, &since("b", seen)).await.unwrap().snapshot_id;
    let late = catalog.commit(TABLE, &since("c", seen)).await;
    assert!(matches!(late, Err(Error::Outdated(_))), "{late:?}");
    catalog.commit(TABLE, &since("c", second)).await.unwrap();
    let gone = Remove::Files(["memory://lake/a".to_owned()].into());
    let lost = catalog.commit(TABLE, &Change { remove: gone, ..Change::default() }).await;
    assert!(matches!(lost, Err(Error::Outdated(_))), "{lost:?}");
    assert_eq!(paths(&live(&catalog).await), ["c", "elsewhere"]);
}

#[tokio::test(start_paused = true)]
async fn repeated_changes_apply_once() {
    let catalog = lake().await;
    let named = Change { id: Some("run-7".into()), ..append([file("a", 1, &[1])]) };
    let first = catalog.commit(TABLE, &named).await.unwrap();
    assert_eq!(catalog.commit(TABLE, &named).await.unwrap(), first);
    // Without the id, as after its snapshot expired, the files tell.
    assert_eq!(catalog.commit(TABLE, &append([file("a", 1, &[1])])).await.unwrap().version, first.version);
    assert!(catalog.commit(TABLE, &append([file("a", 1, &[1]), file("b", 1, &[1])])).await.is_err());
    assert!(catalog.commit(TABLE, &append([file("b", 1, &[1]), file("b", 1, &[1])])).await.is_err());

    let promote = |path, to| Change {
        watermarks: [("w1".to_owned(), to)].into(),
        must_advance: true,
        ..append([file(path, 1, &[1])])
    };
    catalog.commit(TABLE, &promote("p1", 5)).await.unwrap();
    assert!(catalog.commit(TABLE, &promote("p2", 5)).await.is_err());
    catalog.commit(TABLE, &promote("p2", 6)).await.unwrap();
    let table = catalog.load(TABLE).await.unwrap();
    assert_eq!(watermarks(&table).unwrap(), [("w1".to_owned(), 6)].into());
}

#[tokio::test(start_paused = true)]
async fn a_deposed_scheduler_is_refused() {
    let catalog = lake().await;
    let of = |path, term| Change { term, ..append([file(path, 1, &[1])]) };
    catalog.commit(TABLE, &of("a", Some(4))).await.unwrap();
    catalog.commit(TABLE, &of("b", None)).await.unwrap();
    let late = catalog.commit(TABLE, &of("c", Some(3))).await;
    assert!(matches!(late, Err(Error::StaleTerm(_))), "{late:?}");
    assert_eq!(term_of(&catalog.load(TABLE).await.unwrap()), Ok(4));
}

#[tokio::test(start_paused = true)]
async fn small_manifests_are_joined() {
    let catalog = lake().await;
    let mut before = BTreeMap::new();
    for at in 0..210 {
        catalog.commit(TABLE, &append([file(&format!("f{at:03}"), 7, &[at % 5])])).await.unwrap();
        if at == 90 {
            before = live(&catalog).await;
        }
    }
    let after = live(&catalog).await;
    assert_eq!(after.len(), 210, "every file is there");
    assert!(before.len() == 91 && before.iter().all(|(path, id)| after[path] == *id), "row ids changed");
    let table = catalog.load(TABLE).await.unwrap();
    let list = table.manifest_list_reader(table.metadata().current_snapshot().unwrap()).load().await.unwrap();
    assert!(list.entries().len() < 100, "{} manifests", list.entries().len());
    let mut first: Vec<_> = after.into_values().map(Option::unwrap).collect();
    first.sort_unstable();
    assert!(first.is_sorted_by(|a, b| a + 7 <= *b), "two files share row ids");
}

/// A commit of another engine, which knows nothing of writers and terms.
async fn theirs(catalog: &Catalog, path: &str) -> Table {
    let table = catalog.load(TABLE).await.unwrap();
    let transaction = Transaction::new(&table);
    let action = transaction.fast_append().add_data_files([file(path, 4, &[1])]);
    action.apply(transaction).unwrap().commit(catalog).await.unwrap()
}

#[tokio::test]
async fn commits_of_other_engines_do_not_hide_the_watermarks() {
    let catalog = lake().await;
    let promote = |path, to| Change {
        watermarks: [("w1".to_owned(), to)].into(),
        term: Some(3),
        ..append([file(path, 1, &[1])])
    };
    let wanted = |to: u64| BTreeMap::from([("w1".to_owned(), to)]);
    catalog.commit(TABLE, &promote("p1", 5)).await.unwrap();
    let mut table = theirs(&catalog, "x1").await;
    assert_eq!((watermarks(&table), term_of(&table)), (Ok(wanted(5)), Ok(3)));
    assert_eq!(foreign_commits(&table).unwrap(), [2]);
    for path in ["x2", "x3"] {
        table = theirs(&catalog, path).await;
    }
    assert_eq!((watermarks(&table), term_of(&table)), (Ok(wanted(5)), Ok(3)));
    // Those of ours that are needed outlive the others that are as old.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(catalog.expire_snapshots(TABLE, std::time::Duration::from_millis(1)).await.unwrap(), 2);
    assert_eq!(watermarks(&catalog.load(TABLE).await.unwrap()), Ok(wanted(5)));
    catalog.commit(TABLE, &append([file("bulk", 1, &[1])])).await.unwrap();
    catalog.commit(TABLE, &promote("p2", 6)).await.unwrap();
    let table = catalog.load(TABLE).await.unwrap();
    assert_eq!(watermarks(&table), Ok(wanted(6)));
    assert_eq!(foreign_commits(&table).unwrap().last(), Some(&5), "the bulk write, and not the live rows after it");

    // Another engine that removes the last one of ours: nobody can say what is in the table, so nothing is added.
    let table = theirs(&catalog, "x4").await;
    let current = table.metadata().current_snapshot_id();
    let others = table.metadata().snapshots().map(|snapshot| snapshot.snapshot_id()).filter(|id| Some(*id) != current);
    let others: Vec<i64> = others.collect();
    catalog.alter(TABLE, |_, builder| Ok(Some(builder.remove_snapshots(&others)))).await.unwrap();
    assert!(watermarks(&catalog.load(TABLE).await.unwrap()).is_err());
    assert!(catalog.commit(TABLE, &promote("p3", 7)).await.is_err());
}

/// DataFusion and other users of `iceberg-rust` commit through the same versions.
#[tokio::test]
async fn their_transactions_work_on_our_catalog() {
    let catalog = lake().await;
    catalog.commit(TABLE, &append([file("ours", 3, &[1])])).await.unwrap();
    let name = TableIdent::from_strs(["lake", "quotes"]).unwrap();
    let table = catalog.load_table(&name).await.unwrap();
    // Another commit gets ahead, so theirs must start again.
    catalog.commit(TABLE, &append([file("ahead", 3, &[1])])).await.unwrap();
    let transaction = Transaction::new(&table);
    let action = transaction.fast_append().add_data_files([file("theirs", 4, &[1])]);
    let table = action.apply(transaction).unwrap().commit(&catalog).await.unwrap();
    assert!(table.metadata_location().unwrap().ends_with("/v4.metadata.json"));
    assert_eq!(paths(&live(&catalog).await), ["ahead", "ours", "theirs"]);
    catalog.commit(TABLE, &replace([file("last", 1, &[1])])).await.unwrap();
    assert_eq!(paths(&live(&catalog).await), ["last"]);
}
