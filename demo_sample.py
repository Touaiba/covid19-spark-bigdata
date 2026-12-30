# -*- coding: utf-8 -*-
"""Démonstration rapide sur échantillon (MAR, FRA, USA) — sans modifier data/gold/."""
from pathlib import Path
from pyspark.sql import functions as F
from src.common.spark_session import get_spark_session, load_config

SAMPLE_CODES = ["MAR", "FRA", "USA"]
OUT_DIR = Path("data/sample_demo")


def main() -> None:
    cfg = load_config()
    silver_dir = Path(cfg["paths"]["silver_dir"])
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    spark = get_spark_session("covid19-demo-sample")

    dim_pays = spark.read.parquet(str(silver_dir / "dim_pays")).filter(
        F.col("iso_code").isin(SAMPLE_CODES)
    )
    fact = spark.read.parquet(str(silver_dir / "fact_covid_weekly")).filter(
        F.col("iso_code").isin(SAMPLE_CODES)
    )

    fact.write.mode("overwrite").partitionBy("year").parquet(str(OUT_DIR / "fact_sample"))
    dim_pays.createOrReplaceTempView("dim_sample")
    fact.createOrReplaceTempView("fact_sample")

    print("=== 1. EXPLAIN() — AGREGATION GROUP BY (HashAggregate + Exchange) ===")
    agg_df = spark.sql("""
        SELECT f.iso_code, d.location_owid AS location,
               SUM(COALESCE(f.new_cases_owid, f.new_cases_who)) AS total_new_cases,
               SUM(COALESCE(f.new_deaths_owid, f.new_deaths_who)) AS total_new_deaths
        FROM fact_sample f
        JOIN dim_sample d ON f.iso_code = d.iso_code
        GROUP BY f.iso_code, d.location_owid
        ORDER BY f.iso_code
    """)
    agg_df.explain()
    agg_df.show(truncate=False)

    print("=== 2. EXPLAIN() — PARTITION PRUNING (WHERE year = 2022) ===")
    fact_pq = spark.read.parquet(str(OUT_DIR / "fact_sample"))
    pruned = fact_pq.filter(F.col("year") == 2022).agg(
        F.sum(F.coalesce("new_cases_owid", "new_cases_who")).alias("cases_2022")
    )
    pruned.explain()
    pruned.show()

    print("=== 3. VERIFICATION MANUELLE — MAROC (MAR) ===")
    mar_last = (
        fact.filter(F.col("iso_code") == "MAR")
        .orderBy(F.desc("week_end_sunday"))
        .select("week_end_sunday", "cum_cases_who", "cum_deaths_who")
        .first()
    )
    cases = mar_last["cum_cases_who"]
    deaths = mar_last["cum_deaths_who"]
    print(f"Derniere semaine : {mar_last['week_end_sunday']}")
    print(f"Cas cumules OMS  : {cases:,} | Deces cumules OMS : {deaths:,}")
    print(f"CFR manuel/Spark : {deaths} / {cases} * 100 = {(deaths / cases) * 100:.6f} %")

    spark.stop()


if __name__ == "__main__":
    main()