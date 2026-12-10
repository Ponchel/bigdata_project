"""Independent verification of the dbt results with PySpark.

The script re-implements the silver rules with the Spark DataFrame API, starting from the raw
bronze CSV files (it never reads the silver layer), recomputes the yearly gold table and the
number of mutations per quality reason, then compares them with the Parquet files exported
from dbt. Different engine, different code path, same expected numbers.

    spark-submit --master "local[*]" src/verify/verify_spark.py            # verify + compare
    spark-submit --master "local[*]" src/verify/verify_spark.py --bench    # timing only
    SPARK_KEEP_UI_SECONDS=300 spark-submit ...                             # keep the Spark UI open

Exit code 1 if any difference is found. The comparison is written to
$DATA_ROOT/verification/ (Parquet).
"""

import os
import re
import sys
import time
from datetime import datetime

T0 = time.perf_counter()

from pyspark.sql import SparkSession, functions as F  # noqa: E402

BENCH = "--bench" in sys.argv
DATA_ROOT = os.environ["DATA_ROOT"].rstrip("/")
ROOT = "s3a://" + DATA_ROOT[len("s3://"):] if DATA_ROOT.startswith("s3://") else DATA_ROOT
DBT_PROJECT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "dbt_dvf", "dbt_project.yml")


def log(msg: str) -> None:
    ns = os.environ.get("KUBERNETES_NAMESPACE", "local")
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] [ns={ns}] {msg}", flush=True)


def dbt_var(name: str) -> float:
    """Read a business rule from dbt_project.yml so both engines share the same thresholds."""
    with open(DBT_PROJECT, encoding="utf-8") as f:
        match = re.search(rf"^\s*{name}:\s*([0-9.]+)", f.read(), re.M)
    if not match:
        raise ValueError(f"var {name} not found in {DBT_PROJECT}")
    return float(match.group(1))


PRICE_MIN, PRICE_MAX, SURFACE_MIN = dbt_var("price_m2_min"), dbt_var("price_m2_max"), dbt_var("surface_min_m2")
DVF_COLUMNS = [
    "id_mutation", "date_mutation", "numero_disposition", "nature_mutation", "valeur_fonciere",
    "adresse_numero", "adresse_suffixe", "adresse_nom_voie", "adresse_code_voie", "code_postal",
    "code_commune", "nom_commune", "code_departement", "ancien_code_commune", "ancien_nom_commune",
    "id_parcelle", "ancien_id_parcelle", "numero_volume",
    "lot1_numero", "lot1_surface_carrez", "lot2_numero", "lot2_surface_carrez",
    "lot3_numero", "lot3_surface_carrez", "lot4_numero", "lot4_surface_carrez",
    "lot5_numero", "lot5_surface_carrez", "nombre_lots",
    "code_type_local", "type_local", "surface_reelle_bati", "nombre_pieces_principales",
    "code_nature_culture", "nature_culture", "code_nature_culture_speciale",
    "nature_culture_speciale", "surface_terrain", "longitude", "latitude",
]

builder = (
    SparkSession.builder.appName("dvf-verification-spark")
    .master(os.environ.get("SPARK_MASTER", "local[*]"))
    # invalid values become NULL, like DuckDB try_cast
    .config("spark.sql.ansi.enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
)
if ROOT.startswith("s3a://"):
    # Same S3A configuration as the PySpark lab (temporary Onyxia credentials)
    builder = (
        builder.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
T_SESSION = time.perf_counter()
log(f"Spark {spark.version} session ready in {T_SESSION - T0:.1f} s, reading {ROOT}/bronze/dvf/")

# ---------------------------------------------------------------- bronze -> typed lines
raw = (
    spark.read.option("header", True).option("inferSchema", False)
    .option("quote", '"').option("escape", '"')  # RFC 4180 quoting, as DuckDB
    .csv(f"{ROOT}/bronze/dvf/dvf_*.csv")
    .select(*DVF_COLUMNS, F.col("_metadata.file_name").alias("source_file"))
)
lines = (
    raw.dropDuplicates(DVF_COLUMNS)  # exact duplicate lines
    .withColumn("file_year", F.regexp_extract("source_file", r"_(\d{4})\.csv$", 1).cast("int"))
    .withColumn("date_m", F.to_date("date_mutation", "yyyy-MM-dd"))
    .withColumn("value", F.col("valeur_fonciere").cast("double"))
    .withColumn("surface", F.col("surface_reelle_bati").cast("double"))
    .withColumn("rooms", F.col("nombre_pieces_principales").cast("int"))
    # normalised code ('2.0' or ' 2' -> '2'), same rule as silver_dvf_lines.sql
    .withColumn("code_type_local", F.regexp_replace(F.trim("code_type_local"), r"\.0+$", ""))
)
is_apartment = F.col("code_type_local") == "2"
apartment_key = F.when(
    is_apartment,
    F.concat_ws("|", F.coalesce("lot1_numero", F.lit("")),
                F.coalesce(F.col("surface").cast("string"), F.lit("")),
                F.coalesce(F.col("rooms").cast("string"), F.lit(""))),
)

# ---------------------------------------------------------------- lines -> mutations
mutations = lines.groupBy("id_mutation").agg(
    F.min("date_m").alias("date_mutation"),
    F.sum(F.when(F.col("date_m").isNull(), 1).otherwise(0)).alias("n_invalid_dates"),
    F.min("file_year").alias("file_year"),
    F.countDistinct("nature_mutation").alias("n_natures"),
    F.min("nature_mutation").alias("nature_mutation"),
    F.countDistinct("value").alias("n_values"),
    F.max("value").alias("value"),
    F.countDistinct(apartment_key).alias("n_apartments"),
    F.sum(F.when(F.col("code_type_local").isin("1", "4"), 1).otherwise(0)).alias("n_other"),
    F.max(F.when(is_apartment, F.col("surface"))).alias("surface"),
)
price = F.col("value") / F.col("surface")
reason = (
    F.when(F.col("n_natures") > 1, "multiple_natures")
    .when(F.col("nature_mutation").isNull() | (F.col("nature_mutation") != "Vente"), "out_of_scope_nature")
    .when(F.col("n_apartments") == 0, "out_of_scope_no_apartment")
    .when(F.col("date_mutation").isNull() | (F.col("n_invalid_dates") > 0), "invalid_date")
    .when(F.year("date_mutation") != F.col("file_year"), "date_outside_file_year")
    .when(F.col("n_values") > 1, "multiple_property_values")
    .when(F.col("value").isNull() | (F.col("value") <= 0), "missing_property_value")
    .when(F.col("n_apartments") > 1, "multiple_apartments")
    .when(F.col("n_other") > 0, "mixed_mutation")
    .when(F.col("surface").isNull() | (F.col("surface") == 0), "missing_surface")
    .when(F.col("surface") < SURFACE_MIN, "surface_below_min")
    .when(price < PRICE_MIN, "price_m2_too_low")
    .when(price > PRICE_MAX, "price_m2_too_high")
    .otherwise("ok")
)
mutations = mutations.withColumn("reason", reason).cache()

# ---------------------------------------------------------------- mutations -> gold yearly
sales = mutations.filter(F.col("reason") == "ok").withColumn("price_m2", price)
spark_yearly = (
    sales.groupBy(F.year("date_mutation").alias("sale_year"))
    .agg(F.count("*").alias("n_sales_spark"),
         F.round(F.expr("percentile(price_m2, 0.5)"), 2).alias("median_price_m2_spark"))
)
spark_reasons = mutations.groupBy("reason").agg(F.count("*").alias("n_mutations_spark"))
n_years = spark_yearly.count()
spark_reasons.count()
T_COMPUTE = time.perf_counter()
log(f"Spark recomputation done in {T_COMPUTE - T_SESSION:.1f} s ({n_years} years)")

if BENCH:
    print(f"BENCH spark_session_s={T_SESSION - T0:.3f} spark_compute_s={T_COMPUTE - T_SESSION:.3f} "
          f"spark_total_s={T_COMPUTE - T0:.3f}")
    spark.stop()
    sys.exit(0)

# ---------------------------------------------------------------- compare with dbt outputs
dbt_yearly = spark.read.parquet(f"{ROOT}/gold/gold_price_m2_yearly.parquet").select(
    "sale_year", F.col("n_sales").alias("n_sales_dbt"), F.col("median_price_m2").alias("median_price_m2_dbt"))
yearly_cmp = (
    dbt_yearly.join(spark_yearly, "sale_year", "full_outer")
    .withColumn("diff_n_sales", F.col("n_sales_spark") - F.col("n_sales_dbt"))
    .withColumn("diff_median", F.round(F.col("median_price_m2_spark") - F.col("median_price_m2_dbt"), 2))
    .withColumn("check", F.when((F.col("diff_n_sales") == 0) & (F.abs(F.col("diff_median")) <= 0.011), "OK")
                .otherwise("MISMATCH"))
    .orderBy("sale_year")
)
dbt_reasons = (
    spark.read.parquet(f"{ROOT}/gold/gold_quality_report.parquet")
    .filter(F.col("status") != "line_issue")
    .select("reason", F.col("n_mutations").alias("n_mutations_dbt"))
)
reasons_cmp = (
    dbt_reasons.join(spark_reasons, "reason", "full_outer")
    .withColumn("check", F.when(F.col("n_mutations_dbt") == F.col("n_mutations_spark"), "OK").otherwise("MISMATCH"))
    .orderBy(F.desc_nulls_last("n_mutations_dbt"))
)

log("Yearly gold: dbt-duckdb vs PySpark")
yearly_cmp.show(truncate=False)
log("Mutations per quality reason: dbt-duckdb vs PySpark")
reasons_cmp.show(truncate=False)

verified_at = F.lit(datetime.now().isoformat(timespec="seconds"))
yearly_cmp.withColumn("verified_at", verified_at).coalesce(1).write.mode("overwrite").parquet(
    f"{ROOT}/verification/spark_vs_dbt_yearly")
reasons_cmp.withColumn("verified_at", verified_at).coalesce(1).write.mode("overwrite").parquet(
    f"{ROOT}/verification/spark_vs_dbt_reasons")

n_bad = yearly_cmp.filter(F.col("check") != "OK").count() + reasons_cmp.filter(F.col("check") != "OK").count()
log(f"Verification {'PASSED' if n_bad == 0 else 'FAILED'}: {n_bad} mismatching row(s). "
    f"Total time {time.perf_counter() - T0:.1f} s")

# Optional: keep the Spark UI alive for a screenshot of the jobs/stages (execution trace)
KEEP_UI = int(os.environ.get("SPARK_KEEP_UI_SECONDS", "0"))
if KEEP_UI > 0:
    log(f"Spark UI kept open {KEEP_UI} s at {spark.sparkContext.uiWebUrl} (tab Jobs / SQL), Ctrl+C to stop")
    try:
        time.sleep(KEEP_UI)
    except KeyboardInterrupt:
        pass
spark.stop()
sys.exit(0 if n_bad == 0 else 1)
