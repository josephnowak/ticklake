# Release the Rust crates

`ticklake` is what applications use, and `ticklake-sql` adds SQL. The other nine crates are their parts. All have the same version.
`ticklake-sim`, `ticklake-conformance` and `ticklake-py` are not published.

**What is published stays public for ever**, with its source. A version can be yanked, but not replaced.

Once: make an account on crates.io, confirm its email, create a token that may publish new crates and updates, and save it as the
secret `CARGO_REGISTRY_TOKEN` of the repository.

Each time:

1. Set the version in `Cargo.toml`, in `[workspace.package]` and for each `ticklake…` in `[workspace.dependencies]`, and merge it.
   Before 1.0, a change that breaks programs raises the second number.
2. The checks on `main` must have passed. The job `package` builds what would be published.
3. `git tag v0.1.0 && git push origin v0.1.0`. The workflow `release` does the rest. If it stops, run it again.

crates.io takes only a few new names at once, so the first release waits in between and can take more than an hour.
