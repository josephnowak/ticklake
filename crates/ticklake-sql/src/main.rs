//! `ticklake-sql`: serve the tables of a lake over Arrow Flight SQL. It is a program of its own, because DataFusion is
//! much larger than the rest.

use std::process::ExitCode;

use ticklake_core::{Error, Result};
use ticklake_sql::{Sql, serve_flight};

const USAGE: &str = "usage: ticklake-sql --store URL [--bind HOST:PORT] [--memory-mb N] [--certificate FILE --key FILE]
A statement reads the files of the lake here, and not in the nodes. With --memory-mb, sorts, groups and joins that
need more go to temporary files.
Clients send the token in TICKLAKE_TOKEN as a bearer token. It is needed beyond this machine.";

fn main() -> ExitCode {
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build();
    let done = match runtime {
        Ok(runtime) => runtime.block_on(run()),
        Err(error) => Err(Error::invalid(error.to_string())),
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ticklake-sql: {error}\n{USAGE}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    ticklake::show_log("info")?;
    let (mut store, mut bind, mut memory, mut certificate, mut key) = (None, None, None, None, None);
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        let place = match arg.as_str() {
            "--store" => &mut store,
            "--bind" => &mut bind,
            "--memory-mb" => &mut memory,
            "--certificate" => &mut certificate,
            "--key" => &mut key,
            other => return Err(Error::invalid(format!("no option {other:?}"))),
        };
        *place = Some(args.next().ok_or_else(|| Error::invalid(format!("{arg} needs a value")))?);
    }
    let store = store.ok_or_else(|| Error::invalid("--store is needed"))?;
    let read = |path: String| std::fs::read(&path).map_err(|error| Error::invalid(format!("{path}: {error}")));
    let tls = match (certificate, key) {
        (Some(certificate), Some(key)) => Some((read(certificate)?, read(key)?)),
        (None, None) => None,
        _ => return Err(Error::invalid("--certificate and --key go together")),
    };
    let token = std::env::var("TICKLAKE_TOKEN").ok().filter(|token| !token.is_empty());
    let mut sql = Sql::new(ticklake::Lake::open(&store).await?);
    if let Some(memory) = memory {
        let memory: usize = memory.parse().map_err(|_| Error::invalid("--memory-mb needs a number"))?;
        sql = sql.with_memory(memory << 20)?;
    }
    let server = serve_flight(sql, bind.as_deref().unwrap_or("127.0.0.1:32010"), token, tls).await?;
    println!("Flight SQL listens at {}", server.address);
    tokio::signal::ctrl_c().await.map_err(|error| Error::invalid(error.to_string()))
}
