"""Bulk writes from a Dask cluster: does the speed grow with the machines, also if all of them write the same day?

    python dask_load.py up NAME VM_TYPE ZONE WORKERS WHEEL     the machines, with the package
    python dask_load.py send NAME WHEEL                        another package
    python dask_load.py run NAME LAKE OUT ROWS WORKERS… -- CASE…
    python dask_load.py down NAME

Every worker makes ROWS ticks, a million at a time, and stages them. Then one process publishes the files of all in one commit,
and reads the table to check it. The cases are what the workers have:

    keys    all write the same day, and each has keys of its own
    rows    all write the same day and the same keys, and each has every Nth row
    days    each has a day of its own
    many    all write the same day, in 16 tasks for each worker, 4 of them at once, and each task has new keys

LAKE is s3://BUCKET/testing/RUN and is deleted at the end. `COILED_SOFTWARE` is an environment with Dask, NumPy and PyArrow, and
the credentials for S3 come from the variables of this process and go only to the workers.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import coiled

ENV = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_REGION", "AWS_DEFAULT_REGION")
KEYS = 5_000
TASKS = 16  # of a worker, in `many`
BATCH = 1_000_000
DAY_US = 86_400_000_000
FIRST_DAY = 20_458  # 2026-01-05
TABLE = "market.trades"


def ticks(case: str, worker: int, workers: int, rows: int):
    """The ticks of one worker, in the order of time."""
    import numpy as np  # noqa: PLC0415
    import pyarrow as pa  # noqa: PLC0415

    random = np.random.default_rng(worker)
    day = FIRST_DAY + (worker if case == "days" else 0)
    # Every Nth row of all, or all rows of its own. As a float, because the product of whole numbers would be too large.
    (step, start) = (workers, worker) if case == "rows" else (1, 0)
    pace = DAY_US / (rows * step)
    for first in range(0, rows, BATCH):
        count = min(BATCH, rows - first)
        numbers = np.arange(first, first + count) * step + start
        times = day * DAY_US + (numbers * pace).astype("int64")
        keys = random.integers(0, KEYS, count) + (worker * KEYS if case in ("keys", "many") else 0)
        yield pa.table(
            {
                "option_id": keys,
                "time": pa.array(times, pa.timestamp("us")),
                "price": 100 + np.cumsum(random.integers(-1, 2, count)) % 1000 / 100,
                "size": random.integers(1, 100, count).astype("float64"),
                "exchange": random.integers(0, 16, count).astype("int32"),
            }
        )


def install(wheel: bytes, name: str) -> str:
    path = Path("/tmp") / name  # noqa: S108
    path.write_bytes(wheel)
    command = [sys.executable, "-m", "pip", "install", "-q", "--force-reinstall", "--no-deps", str(path)]
    subprocess.run(command, check=True)
    cpus = len(os.sched_getaffinity(0))
    model = next(line for line in Path("/proc/cpuinfo").read_text().splitlines() if "model name" in line)
    return f"{cpus} x {model.split(':')[1].strip()}"


def stage(lake: str, case: str, worker: int, workers: int, rows: int) -> dict:
    import resource  # noqa: PLC0415

    import ticklake  # noqa: PLC0415

    began = time.time()
    files = ticklake.connect(lake).stage(TABLE, ticks(case, worker, workers, rows), memory_bytes=(2 if case == "many" else 6) << 30)
    memory = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    return {"files": files, "began": began, "ended": time.time(), "memory": memory}


def make(case: str, rows: int) -> float:
    began = time.time()
    for _ in ticks(case, 0, 1, rows):
        pass
    return time.time() - began


def create(lake: str) -> None:
    import pyarrow as pa  # noqa: PLC0415
    import ticklake  # noqa: PLC0415

    schema = pa.schema(
        [
            ("option_id", pa.int64()),
            ("time", pa.timestamp("us")),
            ("price", pa.float64()),
            ("size", pa.float64()),
            ("exchange", pa.int32()),
        ]
    )
    ticklake.connect(lake).create_table(TABLE, schema, key="option_id", time="time")


def publish(lake: str, files: list[str]) -> float:
    import ticklake  # noqa: PLC0415

    began = time.time()
    ticklake.connect(lake).publish(TABLE, files, id="load")
    return time.time() - began


def check(lake: str, case: str) -> dict:
    import ticklake  # noqa: PLC0415

    lake = ticklake.connect(lake)
    found = lake.sql(f"SELECT count(*) AS rows, count(DISTINCT option_id) AS keys FROM {TABLE}").to_pylist()[0]  # noqa: S608
    times = []
    for key in range(100, 110):
        began = time.time()
        rows = lake.read(TABLE, where={"option_id": key}).num_rows
        times.append(time.time() - began)
    return {**found, "one_key_ms": round(sorted(times)[5] * 1e3), "one_key_rows": rows}


def delete(lake: str) -> int:
    import boto3  # noqa: PLC0415

    bucket, _, prefix = lake.removeprefix("s3://").partition("/")
    if not prefix.startswith("testing/"):
        raise ValueError(lake)
    # An Express bucket has only the second version of the listing.
    s3, count = boto3.client("s3"), 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{prefix}/"):
        keys = [{"Key": found["Key"]} for found in page.get("Contents", [])]
        if keys:
            count += len(s3.delete_objects(Bucket=bucket, Delete={"Objects": keys}).get("Deleted", []))
    return count


def client_of(name: str):
    cluster = coiled.Cluster(name=name, shutdown_on_close=False, send_dask_config=False, show_widget=False)
    return cluster.get_client()


def up(name: str, kind: str, zone: str, workers: int, wheel: str) -> None:
    coiled.Cluster(
        name=name,
        n_workers=workers,
        worker_vm_types=[kind],
        scheduler_vm_types=["c7i.large"],
        worker_disk_size=50,
        region="us-east-2",
        backend_options={"zone_name": zone, "multizone": False},
        software=os.environ["COILED_SOFTWARE"],
        workspace=os.environ.get("COILED_WORKSPACE"),
        idle_timeout="30 minutes",
        compute_purchase_option="on-demand",
        shutdown_on_close=False,
        send_dask_config=False,
        show_widget=False,
        wait_for_workers=True,
        timeout=900,
    )
    client_of(name).wait_for_workers(workers, timeout=300)
    send(name, wheel)


def send(name: str, wheel: str) -> None:
    client = client_of(name)
    print(sorted(set(client.run(install, Path(wheel).read_bytes(), Path(wheel).name).values())))
    client.restart()  # they may have loaded an older one
    client.run(os.environ.update, {key: os.environ[key] for key in ENV if os.environ.get(key)})


def run(name: str, lake: str, out: str, rows: int, counts: list[int], cases: list[str]) -> None:
    client = client_of(name)
    machines = sorted(client.scheduler_info(n_workers=-1)["workers"])
    with Path(out).open("a") as file:
        note = lambda found: (print(json.dumps(found), flush=True), file.write(json.dumps(found) + "\n"), file.flush())  # noqa: E731
        note({"make_s": round(client.submit(make, "keys", rows, workers=machines[:1]).result(), 1), "rows": rows})
        for case in cases:
            for workers in counts:
                own = f"{lake}/{case}-{workers}"
                on = {"workers": machines[:1], "pure": False}
                client.submit(create, own, **on).result()
                try:
                    began = time.time()
                    parts = workers * (TASKS if case == "many" else 1)
                    jobs = [
                        client.submit(
                            stage, own, case, at, parts, rows * workers // parts, workers=[machines[at % workers]], pure=False, retries=0
                        )
                        for at in range(parts)
                    ]
                    done = client.gather(jobs)
                    files = [each for part in done for each in part["files"]]
                    commit = client.submit(publish, own, files, **on).result()
                    seconds = time.time() - began
                    each = sorted(part["ended"] - part["began"] for part in done)
                    found = client.submit(check, own, case, **on).result()
                    note({
                        "case": case, "workers": workers, "tasks": parts, "seconds": round(seconds, 1),
                        "m_rows_s": round(workers * rows / seconds / 1e6, 1), "stage_s": [round(each[0], 1), round(each[-1], 1)],
                        "commit_s": round(commit, 2), "files": len(files), "right": found["rows"] == workers * rows,
                        "memory_gb": round(max(part["memory"] for part in done) / 1e9, 1), **found,
                    })
                except Exception as error:  # noqa: BLE001 - it is the result
                    note({"case": case, "workers": workers, "error": str(error)[:600]})
                finally:
                    print("deleted", delete(own), flush=True)


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["up", name, kind, zone, workers, wheel]:
            up(name, kind, zone, int(workers), wheel)
        case ["send", name, wheel]:
            send(name, wheel)
        case ["run", name, lake, out, rows, *rest] if "--" in rest:
            at = rest.index("--")
            run(name, lake, out, int(rows), [int(count) for count in rest[:at]], rest[at + 1 :])
        case ["down", name]:
            coiled.Cluster(name=name, shutdown_on_close=False, show_widget=False).close(force_shutdown=True)
        case _:
            sys.exit(__doc__)
