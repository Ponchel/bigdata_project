#!/usr/bin/env bash
# Measurements used in the report to justify the technical choices:
#   1. dbt-duckdb (`dbt run`, bronze -> gold) vs PySpark (same rules, bronze -> gold), wall time
#      including process start-up, plus Spark session start vs compute time
#   2. CSV vs Parquet: storage size and query time with DuckDB
# Usage: RUNS=3 src/bench/benchmark.sh   -> out/benchmark_<timestamp>.csv (+ copy in $DATA_ROOT/bench/)
set -euo pipefail
cd "$(dirname "$0")/../.."
source src/config.sh
RUNS="${RUNS:-3}"
mkdir -p "$OUT_DIR"
result="$OUT_DIR/benchmark_$(date +%Y%m%d_%H%M%S).csv"
echo "measure,run,value,unit" > "$result"
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$2" 'BEGIN {printf "%.3f", b - a}'; }

banner "benchmark (RUNS=$RUNS)"
for run in $(seq 1 "$RUNS"); do
  log "run $run/$RUNS: dbt-duckdb"
  t0=$(now); (cd src/dbt_dvf && uv run dbt run --quiet > /dev/null); t1=$(now)
  echo "dbt_duckdb_run_wall,$run,$(elapsed "$t0" "$t1"),seconds" | tee -a "$result"

  log "run $run/$RUNS: PySpark"
  t0=$(now)
  bench_line=$(spark-submit --master "local[*]" --conf spark.log.level=WARN src/verify/verify_spark.py --bench 2>/dev/null | grep '^BENCH')
  t1=$(now)
  echo "spark_wall,$run,$(elapsed "$t0" "$t1"),seconds" | tee -a "$result"
  for kv in ${bench_line#BENCH }; do
    echo "${kv%%=*},$run,${kv#*=},seconds" | tee -a "$result"
  done
done

log "CSV vs Parquet (DuckDB)"
uv run python src/bench/csv_vs_parquet.py 5 | tee -a "$result"

log "Results written to $result"
column -s, -t < "$result" 2>/dev/null || cat "$result"
if is_s3; then
  aws s3 --profile "$AWS_PROFILE_NAME" cp "$result" "$DATA_ROOT/bench/$(basename "$result")"
else
  cp "$result" "$DATA_ROOT/bench/"
fi
