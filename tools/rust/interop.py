"""Read what the test `write_a_lake` wrote with engines that share no code with us, and compare every row.

pip install duckdb pyiceberg[pyarrow]
TICKLAKE_LAKE=/tmp/lake tools/rust/x test -p ticklake-table --run-ignored only
python tools/rust/interop.py /tmp/lake
"""

import datetime
import sys
from pathlib import Path

import duckdb
from pyiceberg.table import StaticTable

root = sys.argv[1]
names = ["NDX", "SPX", "VIX"]
version_of_day = {0: 1, 1: 2, 2: 1, 3: 3}
failed = False


def report(what: str, good: bool, note: object = "") -> None:
    global failed
    failed |= not good
    print("ok    " if good else "FAILED", what, note)


for table, unit in (("v2", 1_000_000), ("v3", 1_000_000_000)):
    wanted = sorted(
        (o, names[o % 3], h * 3600 * unit + o, o * 100.0 + version_of_day[h // 24])
        for h in range(96)
        for o in range(40)
    )
    version = (
        Path(f"{root}/lake/{table}/metadata/version-hint.text").read_text().strip()
    )
    metadata = f"{root}/lake/{table}/metadata/v{version}.metadata.json"

    try:
        db = duckdb.connect()
        db.execute("INSTALL iceberg; LOAD iceberg; SET TimeZone='UTC'")
        epoch = "epoch_ns" if table == "v3" else "epoch_us"
        source = f"iceberg_scan('{metadata}')"
        rows = db.execute(
            f"SELECT option_id, underlying, {epoch}(time), price FROM {source}"
        ).fetchall()
        report(
            f"DuckDB {duckdb.__version__} reads {table}",
            sorted(rows) == wanted,
            len(rows),
        )
        found = db.execute(
            f"SELECT count(*) FROM {source} WHERE underlying = 'SPX'"
        ).fetchone()
        report(
            f"DuckDB finds a cluster in {table}",
            found == (sum(row[1] == "SPX" for row in wanted),),
            found,
        )
    except duckdb.Error as error:
        report(f"DuckDB {duckdb.__version__} reads {table}", False, error)

    try:
        ice = StaticTable.from_metadata(f"file://{metadata}")
        arrow = ice.scan().to_arrow()
        columns = [arrow[name] for name in ("option_id", "underlying", "time", "price")]
        columns[2] = (
            columns[2]
            .cast("timestamp[ns]" if table == "v3" else "timestamp[us]")
            .cast("int64")
        )
        rows = sorted(zip(*(column.to_pylist() for column in columns), strict=True))
        report(f"pyiceberg reads {table}", rows == wanted, len(rows))
        all_files = len(list(ice.scan().plan_files()))
        files = len(list(ice.scan(row_filter="underlying == 'SPX'").plan_files()))
        report(
            f"pyiceberg prunes {table}",
            files < all_files / 2,
            f"{files} of {all_files} files",
        )
    except Exception as error:  # whatever a reader raises is the result
        report(f"pyiceberg reads {table}", False, repr(error)[:300])

# A matrix: decimals, a count of 64ths and doubles with nulls. The filters use the bounds of the files.
wanted = sorted(
    (q, d, q * 1000 + d - 5000, q * 64 + d, (q - 15) / 3 if d % 2 == 0 else None)
    for d in range(100)
    for q in range(30)
    if (d + q) % 5
)
version = Path(f"{root}/lake/matrix/metadata/version-hint.text").read_text().strip()
metadata = f"{root}/lake/matrix/metadata/v{version}.metadata.json"
epoch = datetime.date(1970, 1, 1)


def plain(rows):
    return sorted(
        (q, (d - epoch).days, int(px * 100), ticks, weight)
        for q, d, px, ticks, weight in rows
    )


for low in (None, -30, 215):
    expected = [row for row in wanted if low is None or row[2] > low * 100]
    try:
        db = duckdb.connect()
        db.execute("INSTALL iceberg; LOAD iceberg")
        where = "" if low is None else f"WHERE px > {low}"
        found = db.execute(
            f"SELECT quote, date, px, ticks, weight FROM iceberg_scan('{metadata}') {where}"
        )
        report(
            f"DuckDB reads a matrix with px > {low}",
            plain(found.fetchall()) == expected,
            len(expected),
        )
    except duckdb.Error as error:
        report("DuckDB reads a matrix", False, error)
    try:
        ice = StaticTable.from_metadata(f"file://{metadata}")
        scan = ice.scan() if low is None else ice.scan(row_filter=f"px > {low}")
        rows = scan.to_arrow().select(["quote", "date", "px", "ticks", "weight"])
        found = plain(
            zip(*(column.to_pylist() for column in rows.columns), strict=True)
        )
        report(
            f"pyiceberg reads a matrix with px > {low}",
            found == expected,
            f"{len(list(scan.plan_files()))} files",
        )
    except Exception as error:  # whatever a reader raises is the result
        report("pyiceberg reads a matrix", False, repr(error)[:300])

sys.exit(failed)
