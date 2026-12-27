//! Runs the scenarios under `conformance/`, which do not depend on a language.

mod store_steps;

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use ticklake_core::Result;
use ticklake_store::{Crash, FaultKind, FaultRule, MemoryStore, Op};

pub use store_steps::{StoreScenario, run_store_scenario};

/// A fault as a scenario describes it.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fault {
    kind: FaultKind,
    op: Option<Op>,
    #[serde(default)]
    key_prefix: String,
    #[serde(default)]
    skip: u32,
    /// `null` fires for ever, and left out it fires once.
    #[serde(default = "once")]
    times: Option<u32>,
    race_data: Option<String>,
}

fn once() -> Option<u32> {
    Some(1)
}

impl Fault {
    pub fn inject(&self, emulator: &MemoryStore) -> Result<()> {
        emulator.inject(FaultRule {
            kind: self.kind,
            op: self.op,
            key_prefix: self.key_prefix.clone(),
            skip: self.skip,
            times: self.times,
            delay: Duration::ZERO,
            race_data: self.race_data.clone().unwrap_or_else(|| "race".into()).into(),
        })
    }
}

/// Wait for a simulated crash, for ever on a target that has none. It ends the process, so the step
/// that raced with it is dropped where it stands.
pub async fn crashed(crashes: &mut Option<Crash>) {
    match crashes {
        Some(crashes) => crashes.wait().await,
        None => std::future::pending().await,
    }
}

fn directory() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance")
}

/// The scenarios of one component, in order of their names.
pub fn scenarios(component: &str) -> Vec<PathBuf> {
    let directory = directory().join("scenarios").join(component);
    let entries = std::fs::read_dir(&directory).unwrap_or_else(|e| panic!("{}: {e}", directory.display()));
    let mut found: Vec<PathBuf> = entries.map(|entry| entry.expect("a readable directory").path()).collect();
    found.retain(|path| {
        let name = path.to_string_lossy();
        name.ends_with(".json") && !name.ends_with(".golden.json")
    });
    found.sort();
    assert!(!found.is_empty(), "no scenarios in {}", directory.display());
    found
}

pub fn load<T: DeserializeOwned>(path: &Path) -> T {
    let data = std::fs::read(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_slice(&data).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// The vectors of `conformance/placement/positions.json`.
pub fn placement_vectors() -> serde_json::Value {
    load(&directory().join("placement/positions.json"))
}
