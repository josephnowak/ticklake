//! `ticklake-sim [leases|commits|cluster] [--first SEED] [--seeds N] [--minutes M] [--twice N]`: look for defects, or
//! replay one seed. Without a name it runs every simulation. The first N of `--twice` run again and must do exactly the same.
//! `ticklake-sim known` runs those that found a defect once.

use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use ticklake_sim::{cluster, commits, leases};

#[derive(Clone, Copy)]
struct Simulation {
    name: &'static str,
    /// How long it lasts, unless told: an hour of commits takes much more work than one of leases.
    minutes: u64,
    run: fn(u64, u64) -> Result<String, String>,
}

const ALL: [Simulation; 3] = [
    Simulation {
        name: "leases",
        minutes: 60,
        run: |seed, minutes| leases::simulate(seed, minutes).map(|outcome| format!("{outcome:?}")),
    },
    Simulation {
        name: "commits",
        minutes: 5,
        run: |seed, minutes| commits::simulate(seed, minutes).map(|outcome| format!("{outcome:?}")),
    },
    Simulation {
        name: "cluster",
        minutes: 5,
        run: |seed, minutes| cluster::simulate(seed, minutes).map(|outcome| format!("{outcome:?}")),
    },
];

/// Histories that found a defect, by the index of their simulation. After a change of the code a seed tells another story, so
/// each defect also needs a test that provokes it.
const KNOWN: [(usize, u64, &str); 1] =
    [(2, 3464, "a follower of bars read what it had missed one piece at a time, and took a minute")];

fn known() -> ExitCode {
    let mut good = true;
    for (at, seed, what) in KNOWN {
        println!("{what}:");
        good &= ALL[at].look(seed, 1, ALL[at].minutes, 1);
    }
    if good { ExitCode::SUCCESS } else { ExitCode::FAILURE }
}

fn main() -> ExitCode {
    let (mut first, mut seeds, mut minutes, mut twice) = (0, 200, None, 0);
    let mut chosen = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(name) = args.next() {
        if name == "known" {
            return known();
        }
        if let Some(found) = ALL.iter().find(|known| known.name == name) {
            chosen.push(*found);
            continue;
        }
        let Some(value) = args.next().and_then(|value| value.parse().ok()) else { return usage() };
        match name.as_str() {
            "--first" => first = value,
            "--seeds" => seeds = value,
            "--minutes" => minutes = Some(value),
            "--twice" => twice = value,
            _ => return usage(),
        }
    }
    let mut good = true;
    for simulation in if chosen.is_empty() { &ALL[..] } else { &chosen } {
        good &= simulation.look(first, seeds, minutes.unwrap_or(simulation.minutes), twice);
    }
    if good { ExitCode::SUCCESS } else { ExitCode::FAILURE }
}

impl Simulation {
    fn look(&self, first: u64, seeds: u64, minutes: u64, twice: u64) -> bool {
        let name = self.name;
        let (began, next, failed) = (Instant::now(), AtomicU64::new(first), AtomicU64::new(0));
        let work = || {
            loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= first + seeds {
                    break;
                }
                let mut done = (self.run)(seed, minutes);
                if seed - first < twice {
                    let again = (self.run)(seed, minutes);
                    if again != done {
                        done = Err(format!("it does not replay: {done:?}, and then {again:?}"));
                    }
                }
                match done {
                    Ok(outcome) if seeds == 1 => println!("{name}, seed {seed}: {outcome}"),
                    Ok(_) => {}
                    Err(error) => {
                        failed.fetch_add(1, Ordering::Relaxed);
                        println!("{name}, seed {seed}: {error}");
                    }
                }
            }
        };
        std::thread::scope(|scope| {
            for _ in 0..std::thread::available_parallelism().map_or(1, usize::from) {
                scope.spawn(work);
            }
        });
        let failed = failed.into_inner();
        let hours = (seeds * minutes) as f64 / 60.0;
        println!("{name}: {seeds} seeds, {failed} failed, {hours:.0} simulated hours in {:.1?}", began.elapsed());
        failed == 0
    }
}

fn usage() -> ExitCode {
    eprintln!(
        "usage: ticklake-sim [leases|commits|cluster] [--first SEED] [--seeds N] [--minutes M] [--twice N] | known"
    );
    ExitCode::from(2)
}
