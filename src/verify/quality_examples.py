"""Print real examples of data quality issues for the report (from the dbt DuckDB database).

    uv run python src/verify/quality_examples.py            # summary + 2 examples per reason
    uv run python src/verify/quality_examples.py <id_mutation>   # raw lines vs silver row

For each quarantine reason it prints the number of affected mutations / raw lines and two
examples, then shows how one multi-line mutation is collapsed into a single clean sale.
"""

import os
import sys

import duckdb

DB_PATH = os.environ.get("DBT_DUCKDB_PATH", "src/dbt_dvf/dvf.duckdb")
LINE_COLS = ("id_mutation, date_mutation, nature_mutation, valeur_fonciere, id_parcelle, lot1_numero, "
             "code_type_local, type_local, surface_reelle_bati, nombre_pieces_principales")


def show_mutation(con: duckdb.DuckDBPyConnection, id_mutation: str) -> None:
    print(f"\n--- Raw lines of mutation {id_mutation} (bronze grain) ---")
    con.sql(f"select {LINE_COLS} from main_silver.silver_dvf_lines where id_mutation = ? ",
            params=[id_mutation]).show(max_width=250)
    print(f"--- Same mutation after classification (silver grain) ---")
    con.sql("select id_mutation, status, reason, n_raw_lines, n_exact_duplicate_lines, n_apartments, "
            "n_outbuildings, valeur_fonciere, surface_reelle_bati, round(price_m2, 2) as price_m2 "
            "from main_silver.silver_mutations where id_mutation = ?", params=[id_mutation]).show(max_width=250)


def main() -> int:
    con = duckdb.connect(DB_PATH, read_only=True)
    if len(sys.argv) > 1:
        show_mutation(con, sys.argv[1])
        return 0

    print("=== Quality report (gold_quality_report) ===")
    con.sql("select * from main_gold.gold_quality_report").show(max_width=250)

    reasons = [r[0] for r in con.execute(
        "select distinct reason from main_silver.silver_quarantine order by 1").fetchall()]
    for reason in reasons:
        print(f"\n=== Examples for reason `{reason}` ===")
        con.sql("select * from main_silver.silver_quarantine where reason = ? order by id_mutation limit 2",
                params=[reason]).show(max_width=250)

    # A kept sale spread over the largest number of raw lines: shows why values must not be summed
    row = con.execute(
        "select id_mutation from main_silver.silver_mutations where status = 'kept' "
        "order by n_raw_lines desc, id_mutation limit 1").fetchall()
    if row:
        show_mutation(con, row[0][0])
    return 0


if __name__ == "__main__":
    sys.exit(main())
