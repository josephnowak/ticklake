# Release

One tag publishes everything, with one version: the Rust crates to crates.io and the Python package to PyPI.

* **crates.io**: `ticklake` is what applications use, and `ticklake-sql` adds SQL. The other nine crates are their parts.
  `ticklake-sim`, `ticklake-conformance` and `ticklake-py` are not published there.
* **PyPI**: `ticklake`, with wheels for Linux and macOS (x86-64 and ARM) and Windows (x86-64). One wheel is for Python 3.11 and all
  later versions.

**What is published stays public for ever**, with its source. A version can be yanked, but not replaced.

## Once

* **crates.io**: make an account, confirm its email, create a token that may publish new crates and updates, and save it as the
  secret `CARGO_REGISTRY_TOKEN` of the repository.
* **PyPI**: no token is needed. Under *Your projects → Publishing*, add a pending publisher for GitHub:

  | Field | Value |
  |---|---|
  | PyPI project name | `ticklake` |
  | Owner | `josephnowak` |
  | Repository name | `ticklake` |
  | Workflow name | `python-package.yml` |
  | Environment name | `pypi` |

  The project appears with the first release. A pending publisher does not reserve the name before.

## Each time

1. Set the version in `Cargo.toml`, in `[workspace.package]` and for each `ticklake…` in `[workspace.dependencies]`, and merge it.
   Before 1.0, a change that breaks programs raises the second number. The Python package takes it from there.
2. Wait for the checks on `main`, and run the workflow `python-package` by hand to build and test the wheels. Without both, for
   this very commit, the tag publishes nothing.
3. `git tag v0.1.0 && git push origin v0.1.0`. The workflows `release` and `python-package` do the rest. If one stops, run it again.

crates.io takes only a few new names at once, so the first release waits in between and can take more than an hour.
