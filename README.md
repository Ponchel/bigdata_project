# Apartment price per m² in Vincennes, 2021–2025 (DVF)

**Authors:** CURIE Maxime, PONCHEL Thomas (ECE, Big Data Framework, Gr03, team 10)

## Prerequisites

- Onyxia service `vscode-pyspark` (Python ≥ 3.11, Spark, AWS CLI, kubectl; memory limit 3000Mi for the x100 scale test), personal bucket `user-<username>` (= namespace), `uv`.
- DuckDB persistent secret `s3_onyxia_connection` (created by Onyxia, see the DuckDB lab). Python deps in `pyproject.toml` (`dbt-duckdb`, `duckdb`).
- Kubernetes ingestion only: `kubectl auth can-i create jobs` must answer `yes`.

## Dataset

| | |
|---|---|
| Name | *Demandes de valeurs foncières géolocalisées* (geo-DVF), Etalab, from DGFiP data |
| URL | https://www.data.gouv.fr/datasets/demandes-de-valeurs-foncieres-geolocalisees, files `https://files.data.gouv.fr/geo-dvf/latest/csv/<year>/communes/94/94080.csv` |
| License | Licence Ouverte / Open Licence 2.0 + DGFiP terms of use (no search-engine indexing, so raw files are **not** committed: they are downloaded by `src/ingest/`) |
| Scope | Vincennes (INSEE 94080), years 2021–2025: 5 CSV files, 40 columns |
| Download date | 2026-12-10 (exact timestamps and SHA-256 in `bronze/_manifest/manifest.csv`) |
| Size | 2.16 MB raw (2,162,355 bytes), 12,313 lines (checked against the 1–5 MB rule by the ingestion) |

## Problem statement

How did the median price per m² of apartments sold in Vincennes change between 2021 and 2025, and is the downturn that followed the 2022–2023 rise in mortgage rates visible in actual transactions? The pipeline turns raw DVF lines (one sale is spread over several lines) into one clean row per apartment sale, publishes yearly and half-yearly medians, and verifies them with a second engine.

## S3 paths (bucket `user-<username>`, prefix `bigdata_project/`; our run: `s3://user-t-ponchel-ece/bigdata_project/`)

| Layer | Path | Content |
|---|---|---|
| Raw | `bronze/dvf/dvf_94080_<year>.csv`, `bronze/_manifest/manifest.csv` | geo-DVF files unchanged, manifest (URL, bytes, sha256, date) |
| Processed (silver) | `silver/silver_dvf_lines.parquet`, `silver_mutations.parquet`, `silver_quarantine.parquet`, `silver_apartment_sales/sale_year=<y>/` | typed lines, classified sales, rejected sales, clean sales |
| Processed (gold) | `gold/gold_price_m2_yearly.parquet`, `gold_price_m2_half_year`, `gold_price_m2_by_rooms`, `gold_quality_report`, `gold_summary` | final datasets |
| Checks | `verification/spark_vs_dbt_yearly/`, `verification/spark_vs_dbt_reasons/`, `bench/` | Spark vs dbt comparison, measurements |

## Reproduction

```bash
git clone https://github.com/Ponchel/bigdata_project.git && cd bigdata_project
chmod +x src/*.sh src/*/*.sh && uv sync
source src/config.sh && echo "$DATA_ROOT"      # s3://user-<username>/bigdata_project
src/run_pipeline.sh                             # ingest -> dbt -> export -> verify -> examples
RUNS=3 src/run_pipeline.sh bench scale          # measurements used in the report (dbt vs Spark, CSV vs Parquet, x1/x10/x100)
```

| Step | Run it alone | What it does |
|---|---|---|
| `ingest` | `src/run_pipeline.sh ingest` (cluster variant: `INGEST_MODE=k8s src/run_pipeline.sh ingest`, Job `k8s/job-ingest-bronze.yaml`) | download, manifest, size check, upload to bronze |
| `dbt` | `src/run_pipeline.sh dbt` (= `cd src/dbt_dvf && uv run dbt build`) | silver + gold models, 24 blocking tests, 3 quality warnings |
| `export` | `src/run_pipeline.sh export` | silver/gold tables to Parquet on S3, read-back check |
| `verify` | `src/run_pipeline.sh verify` | PySpark recomputes gold from bronze and compares, exit 1 on mismatch |
| `examples` | `src/run_pipeline.sh examples` | real examples of each quality issue |
| `bench` / `scale` | `src/run_pipeline.sh bench scale` | timings dbt vs Spark, CSV vs Parquet; bronze replicated x10/x100 on local disk only (never uploaded) |

**Restart:** every step is idempotent (files overwritten). After a failure, rerun from the failed step, e.g. `src/run_pipeline.sh dbt export verify` (no new download). Logs are kept in `out/logs/`. **Other scope:** `COMMUNE_INSEE=<code> YEARS="<y1> <y2>" src/run_pipeline.sh` (the size guard stops outside 1–5 MB, `FORCE=1` bypasses it). **Expired credentials** (`InvalidAccessKeyId`, `403`): Onyxia tokens are temporary; restart the service or recreate the DuckDB secret as in the DuckDB lab. A missing AWS profile (seen after a service restart) is rebuilt automatically by `src/config.sh`. Run `bench`/`scale` alone: two Spark jobs at once exceed the service memory.
