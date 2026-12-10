"""Export the silver and gold tables built by dbt to the processed layers of DATA_ROOT as Parquet.

    uv run python src/export/export_parquet.py

On Onyxia, DuckDB writes to S3 with the persistent secret `s3_onyxia_connection`.
The clean sales table is partitioned by year (Hive layout), the other tables are single files.
Idempotent: every run overwrites the previous files.
"""

import os
import sys
import time
from datetime import datetime

import duckdb

DATA_ROOT = os.environ.get("DATA_ROOT", "").rstrip("/")
DB_PATH = os.environ.get("DBT_DUCKDB_PATH", "src/dbt_dvf/dvf.duckdb")
PARTITIONED = {"silver_apartment_sales": "sale_year"}


def log(msg: str) -> None:
    ns = os.environ.get("KUBERNETES_NAMESPACE", "local")
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] [ns={ns}] {msg}", flush=True)


def main() -> int:
    if not DATA_ROOT:
        print("ERROR: DATA_ROOT is not set (source src/config.sh first)", file=sys.stderr)
        return 1
    con = duckdb.connect(DB_PATH, read_only=True)
    tables = con.execute(
        """
        select table_schema, table_name
        from information_schema.tables
        where table_schema in ('main_silver', 'main_gold')
        order by table_schema desc, table_name
        """
    ).fetchall()
    if not tables:
        print("ERROR: no silver/gold table found, run `dbt build` first", file=sys.stderr)
        return 1

    local = not DATA_ROOT.startswith("s3://")
    for schema, name in tables:
        layer = schema.removeprefix("main_")
        n_rows = con.execute(f"select count(*) from {schema}.{name}").fetchall()[0][0]
        start = time.perf_counter()
        if name in PARTITIONED:
            target = f"{DATA_ROOT}/{layer}/{name}"
            if local:
                os.makedirs(target, exist_ok=True)
            options = f"FORMAT parquet, COMPRESSION zstd, PARTITION_BY ({PARTITIONED[name]}), OVERWRITE_OR_IGNORE"
        else:
            target = f"{DATA_ROOT}/{layer}/{name}.parquet"
            if local:
                os.makedirs(os.path.dirname(target), exist_ok=True)
            options = "FORMAT parquet, COMPRESSION zstd"
        con.execute(f"COPY {schema}.{name} TO '{target}' ({options})")
        log(f"{schema}.{name:<28} {n_rows:>7} rows -> {target} ({time.perf_counter() - start:.2f} s)")

    # Read back the main result from storage, as a proof that the processed layer is usable
    yearly = f"{DATA_ROOT}/gold/gold_price_m2_yearly.parquet"
    log(f"Read back {yearly}:")
    con.sql(f"select * from read_parquet('{yearly}') order by sale_year").show(max_width=200)
    return 0


if __name__ == "__main__":
    sys.exit(main())
