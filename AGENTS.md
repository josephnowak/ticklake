# AGENTS.md: Ticklake

Guidance for AI agents and humans working in this repository.

## Read first

1. [docs/how-it-works.md](docs/how-it-works.md): what is guaranteed, what is missing, and all settings.
2. [benchmarks/README.md](benchmarks/README.md): what was measured.

## Rules

* **Decisions come from measurements.** A design change cites a benchmark (date, machine, numbers) or
  adds one under `benchmarks/<name>/` with a `RESULTS.md`. Never invent numbers.
* **Keep `docs/how-it-works.md` and `docs/guide-python.md` true in the same change** that alters what they say.
* **Never test a cluster against the real clock.** Use the simulator (`ticklake-sim`), where a seed decides every delay and fault.
* **S3 is the only shared state.** The bucket must honour `If-None-Match`/`If-Match`. Do not add services
  (databases, REST catalogs, brokers) to the core.
* **Never declare an order that storage does not guarantee** (`set_sorted`, `sorting_columns`).
* **Secrets:** never commit tokens, credentials, `.env`/dotenv files, or hostnames with tokens. CI runs a
  secret scan.
* Benchmarks run on cloud machines (Coiled or similar), never on a laptop. Shut machines down afterwards.
  Test data on S3 goes under a fresh `testing/<run-id>/` prefix and is deleted afterwards.
* Do not commit to `main` directly. Open a PR; CI must pass.
