//! The `iceberg` scenarios under `conformance/`, on tables of format versions 2 and 3.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, Literal, PrimitiveLiteral, Schema,
    Struct, UnboundPartitionSpec,
};
use iceberg::table::Table;
use serde::Deserialize;
use serde_json::{Value, json};
use ticklake_conformance::{Fault, crashed, load, scenarios};
use ticklake_core::{Error, SystemClock};
use ticklake_iceberg::{Catalog, Change, NewTable, Remove, Retry, iceberg, ours, version_of, watermarks};
use ticklake_store::{Ids, MemoryStore, ObjectStore};

#[derive(Debug, Deserialize)]
struct Scenario {
    name: String,
    #[serde(default)]
    settings: Settings,
    steps: Vec<Step>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    commit_max_attempts: usize,
}

impl Default for Settings {
    fn default() -> Self {
        Self { commit_max_attempts: 10 }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    op: String,
    #[serde(default)]
    namespace: String,
    #[serde(default)]
    table: String,
    #[serde(default)]
    to: String,
    schema: Option<Value>,
    partition_spec: Option<Value>,
    #[serde(default)]
    files: Vec<File>,
    #[serde(default)]
    watermarks: BTreeMap<String, u64>,
    #[serde(default)]
    key: String,
    fault: Option<Fault>,
    #[serde(default)]
    expect: Expect,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    path: String,
    record_count: u64,
    file_size_bytes: u64,
    #[serde(default)]
    partition: BTreeMap<String, i32>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expect {
    error: Option<String>,
    data: Option<String>,
    tables: Option<Vec<String>>,
    version: Option<u64>,
    files: Option<Vec<String>>,
    watermarks: Option<BTreeMap<String, u64>>,
    golden: Option<String>,
}

enum Outcome {
    Done,
    Tables(Vec<String>),
    Data(Vec<u8>),
    Table(Box<Table>),
}

#[tokio::test(start_paused = true)]
async fn every_scenario_passes() {
    let mut failures = Vec::new();
    for format in [FormatVersion::V2, FormatVersion::V3] {
        for path in scenarios("iceberg") {
            let scenario: Scenario = load(&path);
            if let Err(error) = run(&scenario, format, path.parent().unwrap()).await {
                failures.push(format!("{} on {format}: {error}", scenario.name));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

async fn run(scenario: &Scenario, format: FormatVersion, directory: &Path) -> Result<(), String> {
    let store = MemoryStore::new();
    let mut crashes = Some(store.crashes());
    let retry = Retry { attempts: scenario.settings.commit_max_attempts, ..Retry::default() };
    let shared = Arc::new(store.clone());
    let catalog = Catalog::new(shared, "memory://lake/", Arc::new(SystemClock), Ids::seeded(7), retry);
    for (index, step) in scenario.steps.iter().enumerate() {
        let failed = |why: String| format!("step {index} ({} {}{}): {why}", step.op, step.table, step.namespace);
        let outcome = tokio::select! {
            biased;
            () = crashed(&mut crashes) => Err("SimulatedCrash".to_owned()),
            done = execute(step, &catalog, &store, format) => done.map_err(|error| name_of(&error)),
            () = tokio::time::sleep(Duration::from_secs(600)) => return Err(failed("no answer".into())),
        };
        match (outcome, &step.expect.error) {
            (Err(got), Some(wanted)) if got.split(':').next() == Some(wanted) => {}
            (Err(got), wanted) => return Err(failed(format!("expected {wanted:?}, got {got}"))),
            (Ok(_), Some(wanted)) => return Err(failed(format!("expected {wanted}, and it succeeded"))),
            (Ok(outcome), None) => check(&catalog, &step.expect, outcome, directory).await.map_err(failed)?,
        }
    }
    Ok(())
}

/// The error as scenarios call it, and its message.
fn name_of(error: &Error) -> String {
    let name = match error {
        Error::AlreadyExists(what) if what.starts_with("namespace") => "NamespaceAlreadyExistsError",
        Error::AlreadyExists(_) => "TableAlreadyExistsError",
        Error::NotFound(what) if what.starts_with("namespace") => "NoSuchNamespaceError",
        Error::NotFound(what) if what.starts_with("table") => "NoSuchTableError",
        other => other.name(),
    };
    format!("{name}: {error}")
}

async fn execute(step: &Step, catalog: &Catalog, store: &MemoryStore, format: FormatVersion) -> Result<Outcome, Error> {
    let table = step.table.as_str();
    match step.op.as_str() {
        "inject" => step.fault.as_ref().expect("a fault").inject(store)?,
        "create_namespace" => catalog.create_namespace(&step.namespace, BTreeMap::new()).await?,
        "create_table" => {
            let schema = step.schema.clone().expect("a schema");
            let mut new = NewTable::new(serde_json::from_value::<Schema>(schema).expect("a schema"));
            new.format = format;
            if let Some(spec) = &step.partition_spec {
                new.partition = serde_json::from_value::<UnboundPartitionSpec>(spec.clone()).expect("a spec");
            }
            catalog.create_table(table, new).await?;
        }
        "drop_table" => catalog.drop_table(table).await?,
        "rename_table" => catalog.rename_table(table, &step.to).await?,
        "list_tables" => return Ok(Outcome::Tables(catalog.tables(&step.namespace).await?)),
        "fast_append" | "replace_partitions" => {
            let loaded = catalog.load(table).await?;
            let add = step.files.iter().map(|file| data_file(&loaded, file)).collect::<Result<_, _>>()?;
            let remove = if step.op == "fast_append" { Remove::Nothing } else { Remove::Partitions { since: None } };
            let change = Change { add, remove, watermarks: step.watermarks.clone(), ..Change::default() };
            catalog.commit(table, &change).await?;
        }
        "check" => return Ok(Outcome::Table(Box::new(catalog.load(table).await?))),
        "read_object" => return Ok(Outcome::Data(store.get(&step.key).await?.data.to_vec())),
        other => panic!("unknown step {other}"),
    }
    Ok(Outcome::Done)
}

fn data_file(table: &Table, file: &File) -> Result<DataFile, Error> {
    let spec = table.metadata().default_partition_spec();
    let names: Vec<&str> = spec.fields().iter().map(|field| field.name.as_str()).collect();
    if !file.partition.keys().eq(names.iter()) {
        return Err(Error::invalid(format!("partition values must name {names:?}")));
    }
    let values = names.iter().map(|&name| Some(Literal::int(file.partition[name])));
    let mut built = DataFileBuilder::default();
    built.content(DataContentType::Data).file_format(DataFileFormat::Parquet).partition(Struct::from_iter(values));
    built.file_path(format!("{}/{}", table.metadata().location(), file.path)).partition_spec_id(spec.spec_id());
    built.record_count(file.record_count).file_size_in_bytes(file.file_size_bytes);
    built.build().map_err(|error| Error::invalid(error.to_string()))
}

fn equal(what: &str, wanted: &Value, got: &Value) -> Result<(), String> {
    if wanted == got { Ok(()) } else { Err(format!("{what}: expected {wanted}, got {got}")) }
}

async fn check(catalog: &Catalog, expect: &Expect, outcome: Outcome, directory: &Path) -> Result<(), String> {
    let table = match outcome {
        Outcome::Done => return Ok(()),
        Outcome::Tables(found) => return equal("tables", &json!(expect.tables), &json!(found)),
        Outcome::Data(found) => {
            return equal("data", &json!(expect.data), &json!(String::from_utf8_lossy(&found)));
        }
        Outcome::Table(table) => table,
    };
    let version = version_of(table.metadata_location().unwrap());
    if expect.version.is_some() {
        equal("version", &json!(expect.version), &json!(version))?;
    }
    if let Some(wanted) = &expect.files {
        let live = catalog.live_files(&table, table.metadata().current_snapshot()).await.map_err(|e| e.to_string())?;
        let prefix = format!("{}/", table.metadata().location());
        let mut found: Vec<_> = live.iter().map(|file| file.entry.file_path().replace(&prefix, "")).collect();
        found.sort();
        equal("files", &json!(wanted), &json!(found))?;
    }
    if expect.watermarks.is_some() {
        let found = watermarks(&table).map_err(|e| e.to_string())?;
        equal("watermarks", &json!(expect.watermarks), &json!(found))?;
    }
    if let Some(golden) = &expect.golden {
        let wanted = load(&directory.join(golden));
        check_golden(&table, version, wanted).await?;
    }
    Ok(())
}

/// The golden files hold version 2. Version 3 only adds the ids of rows, which the tests of commits
/// check.
async fn check_golden(table: &Table, version: Option<u64>, mut wanted: Value) -> Result<(), String> {
    let mut found = json!({
        "version": version,
        "metadata": serde_json::to_value(table.metadata()).unwrap(),
        "current-entries": entries(table).await.map_err(|error| ours(error).to_string())?,
    });
    let ids: BTreeMap<_, _> = table.metadata().snapshots().map(|s| (s.sequence_number(), s.snapshot_id())).collect();
    let ids = ids.into_values().zip(1..).map(|(id, at)| (id, format!("snapshot-{at}"))).collect();
    // Its writer keeps snapshots in no order.
    let snapshots = found["metadata"]["snapshots"].as_array_mut();
    snapshots.into_iter().for_each(|all| all.sort_by_key(|snapshot| snapshot["sequence-number"].as_i64()));
    canonical(&mut found, table.metadata().location(), &ids);
    canonical(&mut wanted, "<table>", &HashMap::new());
    found["metadata"]["format-version"] = json!(2);
    equal("version", &wanted["version"], &found["version"])?;
    equal("entries", &wanted["current-entries"], &found["current-entries"])?;
    let (wanted, found) = (wanted["metadata"].as_object().unwrap(), found["metadata"].as_object().unwrap());
    let names: BTreeSet<_> = wanted.keys().chain(found.keys()).collect();
    for name in names {
        equal(name, wanted.get(name).unwrap_or(&Value::Null), found.get(name).unwrap_or(&Value::Null))?;
    }
    Ok(())
}

async fn entries(table: &Table) -> iceberg::Result<Vec<Value>> {
    let mut all = Vec::new();
    let Some(snapshot) = table.metadata().current_snapshot() else { return Ok(all) };
    for manifest in table.manifest_list_reader(snapshot).load().await?.entries() {
        for entry in table.manifest_reader().read(manifest).await?.entries() {
            let partition = entry.data_file().partition().iter().map(|value| match value {
                Some(Literal::Primitive(PrimitiveLiteral::Int(value))) => json!(value),
                other => panic!("unexpected {other:?}"),
            });
            all.push(json!({
                "status": format!("{:?}", entry.status()).to_uppercase(),
                "snapshot-id": entry.snapshot_id(),
                "sequence-number": entry.sequence_number(),
                "content": "DATA",
                "file-path": entry.file_path(),
                "partition": partition.collect::<Vec<_>>(),
                "record-count": entry.record_count(),
                "file-size-in-bytes": entry.file_size_in_bytes(),
            }));
        }
    }
    all.sort_by_key(|entry| (entry["file-path"].to_string(), entry["status"].to_string()));
    Ok(all)
}

/// Replace what differs in every run, and drop empty members, which writers may leave out.
fn canonical(value: &mut Value, location: &str, ids: &HashMap<i64, String>) {
    match value {
        Value::Object(map) => {
            map.retain(|key, _| !matches!(key.as_str(), "next-row-id" | "first-row-id" | "added-rows"));
            for (key, value) in map.iter_mut() {
                match key.as_str() {
                    "timestamp-ms" | "last-updated-ms" => *value = json!("<time>"),
                    "table-uuid" => *value = json!("<uuid>"),
                    "manifest-list" => *value = json!("<manifest-list>"),
                    // The reference does not have it. It is a number in a text.
                    "properties" => drop(value.as_object_mut().map(|all| all.remove("ticklake.live"))),
                    "ticklake.commit-id" => *value = json!("<commit-id>"),
                    "snapshot-id" | "parent-snapshot-id" | "current-snapshot-id" => {
                        if let Some(name) = value.as_i64().and_then(|id| ids.get(&id)) {
                            *value = json!(name);
                        }
                    }
                    _ => canonical(value, location, ids),
                }
            }
            map.retain(|_, value| !(value.is_null() || *value == json!([]) || *value == json!({})));
        }
        Value::Array(all) => all.iter_mut().for_each(|value| canonical(value, location, ids)),
        Value::String(text) if text.starts_with(location) => *text = text.replacen(location, "<table>", 1),
        _ => {}
    }
}
