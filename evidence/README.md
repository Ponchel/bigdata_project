# Evidence

Each screenshot shows the Onyxia namespace and the date/time (every pipeline step prints a banner
with both; keep the system clock visible). Referenced in the report as [E01], [E02], ...

| File | Content |
|---|---|
| `01_s3_bronze.png` | Raw data in S3: `aws s3 ls s3://$BUCKET/bigdata_project/bronze/ --recursive --human-readable --summarize` + Onyxia file explorer |
| `02_ingest_trace.png` | Ingestion log: banner, manifest, total size, upload |
| `03_k8s_job.png` | Kubernetes ingestion Job: `kubectl get job,pods -l app=bigdata-project` + logs of `download` and `upload` |
| `04_dbt_build.png` | `dbt build` summary (`PASS=.. WARN=3 ERROR=0`) |
| `05_dbt_quality_warnings.png` | Detail of the 3 warnings (duplicates, dates outside year, several values) |
| `06_export_trace.png` | Export log: rows per table and gold table read back from S3 |
| `07_s3_processed.png` | Processed data in S3: `silver/`, `gold/`, `verification/`, `bench/` |
| `08_spark_verification.png` | PySpark vs dbt tables and `Verification PASSED` |
| `09_quality_examples.png` | Quality report and examples of quarantined sales |
| `10_benchmark.png` | Benchmark results (dbt vs Spark, CSV vs Parquet) |
| `11_scale_test.png` | Scale test x1/x10/x100: timings and identical medians |
| `12_spark_ui.png` | Spark UI (Jobs/SQL tab) during `SPARK_KEEP_UI_SECONDS=300 src/run_pipeline.sh verify` |
| `13_official_crosscheck.png` | explore.data.gouv.fr/immobilier, Vincennes, apartments, compared with `gold_price_m2_yearly` |
| `14_reproduction.png` | Full run reproduced by the second team member in their own namespace (`Verification PASSED`) |
