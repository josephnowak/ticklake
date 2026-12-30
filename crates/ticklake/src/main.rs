//! `ticklake`: run a node, and look after a cluster.

use std::collections::BTreeMap;
use std::process::ExitCode;
use std::time::Duration;

use ticklake::core::{Error, Result};
use ticklake::{Grant, Lake, Serve, open_store, own_identity, serve, share, show_log, without_secret};

const USAGE: &str = "usage:
  ticklake node --store URL --name NAME [--bind HOST:PORT] [--advertise HOST:PORT] [--log DIRECTORY | --no-log]
                [--memory-mb N] [--publish-every SECONDS] [--promote-every SECONDS] [--maintain-every SECONDS]
                [--delete-after SECONDS] [--open-files N] [--leave] [--plaintext]
      Run a node until it is interrupted. It keeps its keys for its next start, and with --leave it
      gives them to the others. Rows that are not on the store yet are also in a log on the disk of
      the node, so give a container a volume for it.
  ticklake status --store URL
  ticklake promote --store URL --table NAMESPACE.TABLE     publish live rows to Iceberg now
  ticklake maintain --store URL --table NAMESPACE.TABLE    compact and clean a table now
  ticklake gateway --store URL --name NAME [--bind HOST:PORT] [--namespace NAMESPACE]
      Take rows in the line protocol of InfluxDB over HTTP, and show metrics at /metrics. Clients send
      the token in TICKLAKE_TOKEN, which is needed beyond this machine.
  ticklake grant --store URL --name NAME [--read PATTERNS] [--write PATTERNS] [--admin]
      Give a name rights, and print its key once. The first one turns the check on for everybody.
Each process takes its identity from TICKLAKE_IDENTITY (name:key). TICKLAKE_LOG says how much it writes to its
standard error: off, error, warn, info (as usual) or debug.";

/// Options with a value, and those without.
struct Options(BTreeMap<String, String>);

impl Options {
    fn parse(args: impl Iterator<Item = String>, flags: &[&str], values: &[&str]) -> Result<Self> {
        let mut found = BTreeMap::new();
        let mut args = args;
        while let Some(arg) = args.next() {
            let name = arg.strip_prefix("--").unwrap_or_default();
            let value = if flags.contains(&name) {
                String::new()
            } else if values.contains(&name) {
                args.next().ok_or_else(|| Error::invalid(format!("--{name} needs a value")))?
            } else {
                return Err(Error::invalid(format!("no option {arg:?}")));
            };
            found.insert(name.to_owned(), value);
        }
        Ok(Self(found))
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    fn need(&self, name: &str) -> Result<&str> {
        self.get(name).ok_or_else(|| Error::invalid(format!("--{name} is needed")))
    }

    fn has(&self, name: &str) -> bool {
        self.0.contains_key(name)
    }

    fn list(&self, name: &str) -> Vec<String> {
        self.get(name).map_or_else(Vec::new, |list| list.split(',').map(str::to_owned).collect())
    }
}

fn main() -> ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("ticklake: {error}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(Error::InvalidRequest(message)) => {
            eprintln!("ticklake: {message}\n{USAGE}");
            ExitCode::from(2)
        }
        Err(error) => {
            eprintln!("ticklake: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    show_log("info")?;
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();
    match command.as_str() {
        "node" => {
            let every = ["publish-every", "promote-every", "maintain-every", "delete-after"];
            let values = ["store", "name", "bind", "advertise", "log", "memory-mb", "open-files"];
            let values = [&values[..], &every].concat();
            node(&Options::parse(args, &["leave", "plaintext", "no-log"], &values)?).await
        }
        "status" => status(&Options::parse(args, &[], &["store"])?).await,
        "promote" => {
            let options = Options::parse(args, &[], &["store", "table"])?;
            Lake::open(options.need("store")?).await?.client().promote(options.need("table")?).await
        }
        "maintain" => {
            let options = Options::parse(args, &[], &["store", "table"])?;
            Lake::open(options.need("store")?).await?.client().maintain(options.need("table")?).await
        }
        "gateway" => gateway(&Options::parse(args, &[], &["store", "name", "bind", "namespace"])?).await,
        "grant" => {
            let options = Options::parse(args, &["admin"], &["store", "name", "read", "write"])?;
            let grant = Grant {
                read: options.list("read"),
                write: options.list("write"),
                admin: options.has("admin"),
                ..Grant::default()
            };
            let lake = Lake::open(options.need("store")?).await?;
            let identity = lake.grant(options.need("name")?, grant).await?;
            println!("TICKLAKE_IDENTITY={}:{}", identity.name, identity.key);
            Ok(())
        }
        "" | "help" | "--help" | "-h" => {
            println!("{USAGE}");
            Ok(())
        }
        other => Err(Error::invalid(format!("no command {other:?}"))),
    }
}

async fn node(options: &Options) -> Result<()> {
    let url = options.need("store")?;
    let mut settings = Serve::new(options.need("name")?);
    if let Some(bind) = options.get("bind") {
        settings.bind = bind.into();
    }
    settings.advertise = options.get("advertise").map(str::to_owned);
    settings.encrypt = !options.has("plaintext");
    match (options.get("log"), options.has("no-log")) {
        (Some(_), true) => return Err(Error::invalid("either --log or --no-log")),
        (Some(directory), false) => settings.log = Some(directory.into()),
        (None, true) => settings.log = None,
        (None, false) => {}
    }
    let times = [
        ("publish-every", &mut settings.limits.flush_every),
        ("promote-every", &mut settings.maintenance.promote_every),
        ("maintain-every", &mut settings.maintenance.maintain_every),
        ("delete-after", &mut settings.maintenance.grace),
    ];
    for (name, time) in times {
        if let Some(seconds) = options.get(name) {
            let seconds = seconds.parse().ok().and_then(|seconds| Duration::try_from_secs_f64(seconds).ok());
            *time = seconds.ok_or_else(|| Error::invalid(format!("--{name} needs a number of seconds")))?;
        }
    }
    if let Some(memory) = options.get("memory-mb") {
        let memory: usize = memory.parse().map_err(|_| Error::invalid("--memory-mb needs a number"))?;
        settings.limits.memory_bytes = memory << 20;
    }
    if let Some(files) = options.get("open-files") {
        settings.open_files = files.parse().map_err(|_| Error::invalid("--open-files needs a number"))?;
    }
    let shared = share(open_store(url).await?, url, own_identity()?);
    let running = serve(shared, settings).await?;
    println!("node {} listens at {}", options.need("name")?, running.address);
    let joined = running.ready(Duration::from_secs(60));
    tokio::select! {
        joined = joined => {
            joined?;
            println!("it is in the cluster");
            interrupted().await;
        }
        () = interrupted() => {}
    }
    println!("publishing what is in memory");
    if options.has("leave") { running.node.leave().await } else { running.node.stop().await }
}

async fn gateway(options: &Options) -> Result<()> {
    let lake = Lake::open(options.need("store")?).await?;
    let mut settings = ticklake_gateway::Settings::new(options.get("bind").unwrap_or("127.0.0.1:8086"));
    settings.producer = options.need("name")?.into();
    settings.token = std::env::var("TICKLAKE_TOKEN").ok().filter(|token| !token.is_empty());
    if let Some(namespace) = options.get("namespace") {
        settings.namespace = namespace.into();
    }
    let running = ticklake_gateway::serve(lake, settings).await?;
    println!("the gateway listens at http://{}", running.address);
    interrupted().await;
    Ok(())
}

async fn interrupted() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

async fn status(options: &Options) -> Result<()> {
    let nodes = Lake::open(options.need("store")?).await?.client().nodes().await?;
    if nodes.is_empty() {
        println!("no nodes");
    }
    for (name, (member, state)) in nodes {
        let address = without_secret(&member.endpoint);
        match state {
            None => println!("{name:<20} {address:<24} does not answer"),
            Some(state) => {
                let role = if state.leads { "scheduler" } else { "" };
                println!("{name:<20} {address:<24} {:>8.1} MB in memory  {role}", state.memory as f64 / 1e6);
                for work in state.work.iter().filter(|work| work.failing_ms > 0) {
                    let seconds = work.failing_ms / 1000;
                    println!("    FAILING for {seconds} s: {} {}: {}", work.work, work.table, work.error);
                }
            }
        }
    }
    Ok(())
}
