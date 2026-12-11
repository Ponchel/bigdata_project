"""Measure CSV vs Parquet on the bronze data with DuckDB (storage size and query time).

    uv run python src/bench/csv_vs_parquet.py [runs]

Writes a Parquet copy of the bronze lines to $DATA_ROOT/bench/bronze_dvf.parquet, then runs
the same aggregation (median price per m2 of single-line apartment rows per year) on both
formats. Prints CSV lines `measure,run,value,unit` on stdout for src/bench/benchmark.sh.
"""

import os
import statistics
import subprocess
import sys
import time

import duckdb

DATA_ROOT = os.environ["DATA_ROOT"].rstrip("/")
RUNS = int(sys.argv[1]) if len(sys.argv) > 1 else 5
CSV = f"{DATA_ROOT}/bronze/dvf/dvf_*.csv"
PARQUET = f"{DATA_ROOT}/bench/bronze_dvf.parquet"
QUERY = """
    select year(try_cast(date_mutation as date)) as y, count(*) as n,
           median(try_cast(valeur_fonciere as double) / nullif(try_cast(surface_reelle_bati as double), 0)) as m
    from {src}
    where code_type_local = '2' and nature_mutation = 'Vente'
    group by y order by y
"""


def size_bytes(uri: str) -> int:
    """Total size of the objects matching a prefix (S3 via the AWS CLI, local via os)."""
    if uri.startswith("s3://"):
        out = subprocess.run(
            ["aws", "s3", "--profile", os.environ.get("AWS_PROFILE_NAME", "default"), "ls", uri,
             "--recursive", "--summarize"], capture_output=True, text=True, check=True).stdout
        return int(next(l for l in out.splitlines() if "Total Size" in l).split(":")[1])
    if os.path.isdir(uri):
        return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(uri) for f in fs)
    return os.path.getsize(uri)


def main() -> None:
    con = duckdb.connect()
    if not DATA_ROOT.startswith("s3://"):
        os.makedirs(f"{DATA_ROOT}/bench", exist_ok=True)
    csv_src = f"read_csv('{CSV}', header = true, all_varchar = true)"
    con.execute(f"COPY (select * from {csv_src}) TO '{PARQUET}' (FORMAT parquet, COMPRESSION zstd)")

    print(f"size_bronze_csv,1,{size_bytes(DATA_ROOT + '/bronze/dvf/')},bytes")
    print(f"size_bronze_parquet,1,{size_bytes(PARQUET)},bytes")
    for label, src in (("csv", csv_src), ("parquet", f"read_parquet('{PARQUET}')")):
        times = []
        for run in range(1, RUNS + 1):
            start = time.perf_counter()
            con.execute(QUERY.format(src=src)).fetchall()
            times.append(time.perf_counter() - start)
            print(f"query_{label},{run},{times[-1]:.4f},seconds")
        print(f"query_{label}_median,0,{statistics.median(times):.4f},seconds")


if __name__ == "__main__":
    main()
