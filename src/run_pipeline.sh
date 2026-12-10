#!/usr/bin/env bash
# End-to-end pipeline. Each step prints a banner with the Onyxia namespace and the date
# (screenshot it as evidence) and keeps a log in out/logs/.
#
#   src/run_pipeline.sh                    # all steps: ingest dbt export verify examples
#   src/run_pipeline.sh dbt export         # restart from a given step (steps are idempotent)
#   INGEST_MODE=k8s src/run_pipeline.sh    # bronze ingestion through the Kubernetes Job
#   src/run_pipeline.sh bench scale        # measurements for the report (not part of the default run)
set -euo pipefail
cd "$(dirname "$0")/.."
source src/config.sh

STEPS="${*:-ingest dbt export verify examples}"
mkdir -p "$OUT_DIR/logs"

run_step() {
  local name="$1"; shift
  local logfile="$OUT_DIR/logs/$(date +%Y%m%d_%H%M%S)_${name}.log"
  { banner "$name"; "$@"; } 2>&1 | tee "$logfile"
  log "step $name OK (log: $logfile)"
}

for step in $STEPS; do
  case "$step" in
    ingest)
      if [[ "${INGEST_MODE:-local}" == "k8s" ]]; then
        run_step ingest bash src/ingest/k8s_ingest.sh
      else
        run_step ingest bash src/ingest/download_dvf.sh
      fi ;;
    dbt)      run_step dbt bash -c "cd src/dbt_dvf && uv run dbt build" ;;
    export)   run_step export uv run python src/export/export_parquet.py ;;
    verify)   run_step verify spark-submit --master "local[*]" --conf spark.log.level=WARN src/verify/verify_spark.py ;;
    examples) run_step examples uv run python src/verify/quality_examples.py ;;
    bench)    run_step bench bash src/bench/benchmark.sh ;;
    scale)    run_step scale bash src/bench/scale_test.sh ;;
    *) echo "Unknown step '$step' (ingest dbt export verify examples bench scale)" >&2; exit 2 ;;
  esac
done

banner "storage content"
if is_s3; then
  aws s3 --profile "$AWS_PROFILE_NAME" ls "$DATA_ROOT/" --recursive --human-readable --summarize
else
  find "$DATA_ROOT" -type f | sort
fi
