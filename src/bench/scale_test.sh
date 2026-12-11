#!/usr/bin/env bash
# "What if the dataset were 100 times larger?" measured instead of guessed.
# The bronze files of data/raw/ are replicated x1, x10, x100 on the LOCAL disk of the service
# (never uploaded to S3: the raw data in the bucket stays within the 1-5 MB rule). Each copy gets
# a distinct id_mutation suffix, so the number of sales is multiplied by k while every median must
# stay identical: this is also a correctness check of the pipeline at scale.
# For each factor: dbt run (DuckDB, target `scale`) and PySpark (same rules), wall time + rows.
# Usage: FACTORS="1 10 100" src/bench/scale_test.sh   -> out/scale_<timestamp>.csv (+ copy in $DATA_ROOT/bench/)
set -euo pipefail
cd "$(dirname "$0")/../.."
source src/config.sh
FACTORS="${FACTORS:-1 10 100}"
SCALE_DIR="${SCALE_DIR:-/tmp/dvf_scale}"
SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-2g}"
ls "$LOCAL_RAW_DIR"/dvf_*.csv > /dev/null 2>&1 || { echo "ERROR: run the ingest step first ($LOCAL_RAW_DIR is empty)" >&2; exit 1; }

mkdir -p "$OUT_DIR"
result="$OUT_DIR/scale_$(date +%Y%m%d_%H%M%S).csv"
echo "factor,raw_bytes,raw_lines,engine,wall_s,detail" > "$result"
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$2" 'BEGIN {printf "%.3f", b - a}'; }

banner "scale test (FACTORS=$FACTORS)"
for k in $FACTORS; do
  root="$SCALE_DIR/x$k"
  rm -rf "$root"; mkdir -p "$root/bronze/dvf"
  log "x$k: replicating bronze into $root"
  uv run python - "$LOCAL_RAW_DIR" "$root/bronze/dvf" "$k" <<'PY'
import glob, os, sys
import duckdb
src_dir, dst_dir, k = sys.argv[1], sys.argv[2], int(sys.argv[3])
con = duckdb.connect()
for path in sorted(glob.glob(f"{src_dir}/dvf_*.csv")):
    base = os.path.basename(path)                      # dvf_94080_2021.csv
    stem, year = base[:-9], base[-8:-4]
    out = f"{dst_dir}/{stem}x{k}_{year}.csv"           # year stays at the end of the name
    con.execute(f"""
        COPY (
            SELECT * REPLACE (id_mutation || CASE WHEN c.i = 0 THEN '' ELSE '-c' || c.i END AS id_mutation)
            FROM read_csv('{path}', header = true, all_varchar = true) AS t, range({k}) AS c(i)
        ) TO '{out}' (HEADER, DELIMITER ',')""")
PY
  bytes=$(du -cb "$root"/bronze/dvf/*.csv | tail -1 | cut -f1)
  lines=$(cat "$root"/bronze/dvf/*.csv | wc -l)
  lines=$(( lines - $(ls "$root"/bronze/dvf/*.csv | wc -l) ))
  log "x$k: $bytes bytes, $lines lines"

  rm -f /tmp/dvf_scale.duckdb
  t0=$(now)
  (cd src/dbt_dvf && DATA_ROOT="$root" uv run dbt run --target scale --quiet > /dev/null)
  t1=$(now)
  echo "$k,$bytes,$lines,dbt_duckdb_run,$(elapsed "$t0" "$t1")," | tee -a "$result"

  t0=$(now)
  bench_line=$(DATA_ROOT="$root" spark-submit --master "local[*]" --driver-memory "$SPARK_DRIVER_MEMORY" \
    --conf spark.log.level=WARN src/verify/verify_spark.py --bench 2>/dev/null | grep '^BENCH' || echo "BENCH failed")
  t1=$(now)
  echo "$k,$bytes,$lines,pyspark,$(elapsed "$t0" "$t1"),${bench_line#BENCH }" | tee -a "$result"

  log "x$k: gold yearly (median must be identical for every factor, n_sales = k x n_sales of x1)"
  uv run python -c "
import duckdb
duckdb.connect('/tmp/dvf_scale.duckdb', read_only=True).sql(
    'select sale_year, n_sales, median_price_m2 from main_gold.gold_price_m2_yearly order by 1').show()"
  [[ "${KEEP_SCALE:-0}" == "1" ]] || rm -rf "$root"
done

log "Results written to $result"
column -s, -t < "$result" 2>/dev/null || cat "$result"
if is_s3; then
  aws s3 --profile "$AWS_PROFILE_NAME" cp "$result" "$DATA_ROOT/bench/$(basename "$result")"
else
  mkdir -p "$DATA_ROOT/bench" && cp "$result" "$DATA_ROOT/bench/"
fi
