use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use serde::Deserialize;
use ticklake_core::Error;
use ticklake_store::{Condition, ETag, MemoryStore, Object, ObjectMeta, ObjectStore, Uploads};

use crate::{Fault, crashed};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoreScenario {
    pub format: u32,
    pub name: String,
    pub component: String,
    pub description: String,
    /// What the target must offer: `faults`, `uploads`.
    #[serde(default)]
    pub requires: Vec<String>,
    steps: Vec<Step>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StepOp {
    Inject,
    Get,
    GetRange,
    Head,
    Put,
    PutIfAbsent,
    PutIfMatch,
    PutParts,
    List,
    Delete,
    ListUploads,
    AbortUpload,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    op: StepOp,
    #[serde(default)]
    key: String,
    parts: Option<Vec<String>>,
    #[serde(default)]
    prefix: String,
    data: Option<String>,
    data_hex: Option<String>,
    /// Signed, because scenarios also ask for ranges that cannot exist.
    #[serde(default)]
    start: i64,
    #[serde(default)]
    end: i64,
    etag: Option<String>,
    etag_ref: Option<String>,
    save: Option<String>,
    fault: Option<Fault>,
    #[serde(default)]
    expect: Expect,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expect {
    error: Option<String>,
    data: Option<String>,
    data_hex: Option<String>,
    keys: Option<Vec<String>>,
    size: Option<u64>,
}

/// What a step gave back.
#[derive(Debug, Default)]
struct Outcome {
    data: Option<Bytes>,
    meta: Option<ObjectMeta>,
    keys: Option<Vec<String>>,
}

impl From<ObjectMeta> for Outcome {
    fn from(meta: ObjectMeta) -> Self {
        Self { meta: Some(meta), ..Self::default() }
    }
}

impl From<Object> for Outcome {
    fn from(object: Object) -> Self {
        Self { data: Some(object.data), meta: Some(object.meta), keys: None }
    }
}

impl From<Vec<String>> for Outcome {
    fn from(keys: Vec<String>) -> Self {
        Self { keys: Some(keys), ..Self::default() }
    }
}

/// How a step failed: the names a scenario may expect it by, and the message.
#[derive(Debug)]
struct Failure {
    names: Vec<&'static str>,
    message: String,
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        let mut names = vec![error.name(), "TicklakeError"];
        if error.is_storage() {
            names.push("StorageError"); // the family of every storage error
        }
        Self { names, message: error.to_string() }
    }
}

/// Run every step and return the first mismatch. `emulator` is the same store as `store` when the
/// target can inject faults.
pub async fn run_store_scenario(
    scenario: &StoreScenario,
    store: &dyn ObjectStore,
    emulator: Option<&MemoryStore>,
) -> Result<(), String> {
    let mut etags = HashMap::new();
    let mut crashes = emulator.map(MemoryStore::crashes);
    for (index, step) in scenario.steps.iter().enumerate() {
        let failed = |why: String| format!("step {index} ({:?} {:?}): {why}", step.op, step.key);
        let outcome = tokio::select! {
            biased;
            // A crash ends the process: the step is dropped where it stands.
            () = crashed(&mut crashes) => Err(Failure { names: vec!["SimulatedCrash"], message: "crash".into() }),
            done = execute(step, store, emulator, &etags) => done.map_err(Failure::from),
            () = tokio::time::sleep(Duration::from_secs(60)) => return Err(failed("no answer for 60 s".into())),
        };
        let outcome = check(&step.expect, outcome).map_err(failed)?;
        if let Some(name) = &step.save {
            let meta = outcome.meta.ok_or_else(|| failed("no ETag to save".into()))?;
            etags.insert(name.clone(), meta.etag);
        }
    }
    Ok(())
}

async fn execute(
    step: &Step,
    store: &dyn ObjectStore,
    emulator: Option<&MemoryStore>,
    etags: &HashMap<String, ETag>,
) -> Result<Outcome, Error> {
    let key = step.key.as_str();
    let payload = || {
        let given = bytes_of(&step.data, &step.data_hex)?;
        given.ok_or_else(|| Error::invalid("a write takes data or data_hex"))
    };
    Ok(match step.op {
        StepOp::Inject => {
            let (Some(fault), Some(emulator)) = (&step.fault, emulator) else {
                return Err(Error::invalid("the target cannot inject faults"));
            };
            fault.inject(emulator)?;
            Outcome::default()
        }
        StepOp::Get => store.get(key).await?.into(),
        StepOp::GetRange => {
            let bound = |at: i64| u64::try_from(at).map_err(|_| Error::invalid("a negative range"));
            let data = store.get_range(key, bound(step.start)?..bound(step.end)?).await?;
            Outcome { data: Some(data), ..Outcome::default() }
        }
        StepOp::Head => store.head(key).await?.into(),
        StepOp::Put => store.put(key, payload()?, Condition::Always).await?.into(),
        StepOp::PutIfAbsent => store.put(key, payload()?, Condition::Absent).await?.into(),
        StepOp::PutIfMatch => {
            let etag = match (&step.etag, &step.etag_ref) {
                (Some(etag), None) => ETag(etag.as_str().into()),
                (None, Some(name)) => {
                    etags.get(name).cloned().ok_or_else(|| Error::invalid(format!("no ETag {name}")))?
                }
                _ => return Err(Error::invalid("put_if_match takes etag or etag_ref")),
            };
            store.put(key, payload()?, Condition::Match(etag)).await?.into()
        }
        StepOp::PutParts => {
            let parts = step.parts.iter().flatten().map(|part| Bytes::from(part.clone())).collect();
            store.put_parts(key, parts).await?.into()
        }
        StepOp::List => {
            let found = store.list(&step.prefix).await?;
            found.into_iter().map(|meta| meta.key).collect::<Vec<_>>().into()
        }
        StepOp::Delete => {
            store.delete(key).await?;
            Outcome::default()
        }
        StepOp::ListUploads => {
            let found = uploads(store)?.list_uploads(&step.prefix).await?;
            found.into_iter().map(|upload| upload.key).collect::<Vec<_>>().into()
        }
        StepOp::AbortUpload => {
            let uploads = uploads(store)?;
            for upload in uploads.list_uploads(&step.prefix).await? {
                uploads.abort_upload(&upload).await?;
            }
            Outcome::default()
        }
    })
}

fn uploads(store: &dyn ObjectStore) -> Result<&dyn Uploads, Error> {
    store.uploads().ok_or_else(|| Error::invalid("the target cannot list uploads"))
}

fn check(expect: &Expect, outcome: Result<Outcome, Failure>) -> Result<Outcome, String> {
    let outcome = match (outcome, &expect.error) {
        (Err(got), Some(wanted)) if got.names.contains(&wanted.as_str()) => return Ok(Outcome::default()),
        (Err(got), Some(wanted)) => return Err(format!("expected {wanted}, got {}", got.message)),
        (Err(got), None) => return Err(format!("unexpected {}", got.message)),
        (Ok(_), Some(wanted)) => return Err(format!("expected {wanted}, and it succeeded")),
        (Ok(outcome), None) => outcome,
    };
    let data = bytes_of(&expect.data, &expect.data_hex).map_err(|error| error.to_string())?;
    if data.is_some() && outcome.data != data {
        return Err(format!("expected data {data:?}, got {:?}", outcome.data));
    }
    if expect.keys.is_some() && outcome.keys != expect.keys {
        return Err(format!("expected keys {:?}, got {:?}", expect.keys, outcome.keys));
    }
    let size = outcome.meta.as_ref().map(|meta| meta.size);
    if expect.size.is_some() && size != expect.size {
        return Err(format!("expected size {:?}, got {size:?}", expect.size));
    }
    Ok(outcome)
}

fn bytes_of(text: &Option<String>, hex: &Option<String>) -> Result<Option<Bytes>, Error> {
    match (text, hex) {
        (None, None) => Ok(None),
        (Some(text), None) => Ok(Some(text.clone().into())),
        (None, Some(hex)) => unhex(hex).map(Some),
        _ => Err(Error::invalid("give data or data_hex, not both")),
    }
}

fn unhex(text: &str) -> Result<Bytes, Error> {
    let invalid = || Error::invalid(format!("invalid hexadecimal {text:?}"));
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return Err(invalid());
    }
    let byte = |at: usize| u8::from_str_radix(&text[at..at + 2], 16).map_err(|_| invalid());
    (0..text.len()).step_by(2).map(byte).collect()
}
