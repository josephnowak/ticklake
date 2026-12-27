//! Functions of the user in bars and window joins.
//!
//! A function gets the times and the numbers of all rows of a bucket, in the order of time, and gives one number. It may
//! need them all together, because bars are always computed from all their rows. A table stores the name of a function and
//! not its code: every process that computes its bars must have registered it, the scheduler above all.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, PoisonError, RwLock};

use ticklake_core::{Error, Result};

/// Times in the unit of the time column, and the numbers of each column, with NaN for null.
pub type Function = Arc<dyn Fn(&[i64], &[Vec<f64>]) -> Result<f64> + Send + Sync>;

static FUNCTIONS: LazyLock<RwLock<HashMap<String, Function>>> = LazyLock::new(RwLock::default);

/// Give a function a name in this process. The last one of a name counts.
pub fn register_function(name: &str, function: Function) {
    FUNCTIONS.write().unwrap_or_else(PoisonError::into_inner).insert(name.into(), function);
}

pub fn call_function(name: &str, times: &[i64], columns: &[Vec<f64>]) -> Result<f64> {
    let found = FUNCTIONS.read().unwrap_or_else(PoisonError::into_inner).get(name).cloned();
    found.ok_or_else(|| Error::NotFound(format!("the function {name} is not registered in this process")))?(
        times, columns,
    )
}
