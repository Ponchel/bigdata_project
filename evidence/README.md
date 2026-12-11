# Evidence

Each screenshot shows the Onyxia namespace and the date/time: every pipeline step prints
`ns=user-t-ponchel-ece` (or `Namespace :`) and a UTC timestamp, and the prompt shows the service
`vscode-pyspark-174749`. All captures were taken on 10 December 2026. Referenced in the report as [E01], [E02], ...

| File | Content |
|---|---|
| `01_s3_bronze.png` | Raw data in S3: `aws s3 ls s3://$BUCKET/bigdata_project/bronze/ --recursive --human-readable --summarize` |
| `02_ingest_trace.png` | Ingestion log: banner, manifest, total size, upload |
| `03_k8s_job.png` | Kubernetes ingestion Job: `kubectl get job,pods -l app=bigdata-project` + logs of `download` and `upload` |
| `04_dbt_build.png` | `dbt build` summary (`PASS=35 WARN=1 ERROR=0`) |
| `05_dbt_quality_warnings.png` | The 3 warning tests: only the duplicate-line test fires (493 groups), plus the counts of `gold_quality_report` |
| `06_export_trace.png` | Export log: rows per table and gold table read back from S3 |
| `07_s3_processed.png` | Processed data in S3: `silver/`, `gold/`, `verification/`, `bench/` |
| `08_spark_verification.png` | PySpark vs dbt tables and `Verification PASSED` |
| `09_quality_examples.png` | Quality report and examples of quarantined sales |
| `10_benchmark.png` | Benchmark results (dbt vs Spark, CSV vs Parquet) |
| `11_scale_test.png` | Scale test x1/x10/x100: timings and identical medians |
| `12_spark_ui.png` | Spark UI (Jobs/SQL tab) during `SPARK_KEEP_UI_SECONDS=300 src/run_pipeline.sh verify` |
