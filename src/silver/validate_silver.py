import json
from pathlib import Path
from pyspark.sql import functions as F
from src.common.spark_session import get_spark_session, load_config


def assert_unique_pk(df, pk_cols: list[str], name: str) -> int:
    total = df.count()
    distinct = df.select(*pk_cols).dropDuplicates().count()
    assert total == distinct, f"[{name}] Doublons detectes sur {pk_cols} : {total} != {distinct}"
    return total


def run_validation() -> None:
    cfg = load_config()
    silver_dir = Path(cfg["paths"]["silver_dir"])
    reports_dir = Path(cfg["paths"]["reports_dir"])
    reports_dir.mkdir(parents=True, exist_ok=True)
    expected = cfg["expected_counts"]
    agg_codes = cfg["rules"]["owid_aggregate_codes"]

    spark = get_spark_session("covid19-silver-validation")

    dim_pays = spark.read.parquet(str(silver_dir / "dim_pays"))
    dim_temps = spark.read.parquet(str(silver_dir / "dim_temps"))
    who_map = spark.read.parquet(str(silver_dir / "who_iso_mapping"))
    owid_agg = spark.read.parquet(str(silver_dir / "owid_aggregates"))
    fact = spark.read.parquet(str(silver_dir / "fact_covid_weekly"))
    exc = spark.read.parquet(str(silver_dir / "fact_excess_mortality"))
    cov = spark.read.parquet(str(silver_dir / "country_coverage"))

    # 1. Unicite des cles primaires et volumetries attendues
    n_pays = assert_unique_pk(dim_pays, ["iso_code"], "dim_pays")
    n_temps = assert_unique_pk(dim_temps, ["week_end_sunday"], "dim_temps")
    n_who_map = assert_unique_pk(who_map, ["iso_code"], "who_iso_mapping")
    n_agg = assert_unique_pk(owid_agg, ["iso_code", "week_end_sunday"], "owid_aggregates")
    n_fact = assert_unique_pk(fact, ["iso_code", "week_end_sunday"], "fact_covid_weekly")
    n_exc = assert_unique_pk(exc, ["location", "period_end_date"], "fact_excess_mortality")
    n_cov = assert_unique_pk(cov, ["iso_code"], "country_coverage")

    assert n_pays == expected["dim_pays"], f"dim_pays attendu {expected['dim_pays']}, obtenu {n_pays}"
    assert n_temps == expected["dim_temps_sundays"], f"dim_temps attendu {expected['dim_temps_sundays']}, obtenu {n_temps}"
    assert n_who_map == 234, f"who_iso_mapping attendu 234, obtenu {n_who_map}"
    assert n_fact == expected["fact_covid_weekly"], f"fact attendu {expected['fact_covid_weekly']}, obtenu {n_fact}"
    assert n_exc == expected["fact_excess_mortality"], f"excess attendu {expected['fact_excess_mortality']}, obtenu {n_exc}"
    assert n_cov == expected["dim_pays"], f"country_coverage attendu {expected['dim_pays']}, obtenu {n_cov}"

    # 2. Isolation stricte des 12 agregats OWID_* et des 6 navires OTHER
    assert dim_pays.filter(F.col("iso_code").isin(agg_codes)).count() == 0, "Fuite OWID_* dans dim_pays !"
    assert fact.filter(F.col("iso_code").isin(agg_codes)).count() == 0, "Fuite OWID_* dans fact_covid_weekly !"
    assert who_map.filter(F.col("who_region") == "OTHER").count() == 0, "Fuite WHO OTHER dans who_iso_mapping !"

    # 3. Correction Namibie ('NA') et encodage UTF-8 (aucun caractere U+FFFD)
    nam_code = dim_pays.filter(F.col("iso_code") == "NAM").select("iso2_code").first()["iso2_code"]
    assert nam_code == "NA", f"Code ISO-2 Namibie incorrect : {nam_code}"
    bad_utf8 = dim_pays.filter(F.col("country_who").contains("\ufffd")).count()
    assert bad_utf8 == 0, f"{bad_utf8} noms OMS corrompus restants !"

    # 4. Integrite referentielle (aucun orphelin dans fact_covid_weekly)
    orphan_pays = fact.join(dim_pays.select("iso_code"), on="iso_code", how="left_anti").count()
    orphan_dates = fact.join(dim_temps.select("week_end_sunday"), on="week_end_sunday", how="left_anti").count()
    assert orphan_pays == 0, f"{orphan_pays} iso_code orphelins dans fact_covid_weekly !"
    assert orphan_dates == 0, f"{orphan_dates} dates hors dim_temps !"

    # 5. Synthese chiffree pour P2
    source_dist = {
        r["source_flag"]: r["count"]
        for r in fact.groupBy("source_flag").count().collect()
    }
    exc_cadence = {
        r["cadence"]: r["count"]
        for r in exc.groupBy("cadence").count().collect()
    }
    who_corr = fact.filter(F.col("has_who_correction")).count()
    unlinked_exc = exc.filter(~F.col("is_linked_to_dim_pays")).select("location").distinct().collect()

    # Verification temoin sur le Maroc (MAR / MA)
    mar_cov = cov.filter(F.col("iso_code") == "MAR").first()
    mar_last = (
        fact.filter(F.col("iso_code") == "MAR")
        .orderBy(F.desc("week_end_sunday"))
        .select("week_end_sunday", "cum_cases_who", "cum_deaths_who")
        .first()
    )

    summary = {
        "dim_pays_rows": n_pays,
        "dim_temps_sundays": n_temps,
        "who_iso_mapping_rows": n_who_map,
        "owid_aggregates_rows": n_agg,
        "fact_covid_weekly_rows": n_fact,
        "fact_covid_weekly_by_source": source_dist,
        "fact_excess_mortality_rows": n_exc,
        "fact_excess_mortality_by_cadence": exc_cadence,
        "excess_mortality_unlinked_entities": sorted([r["location"] for r in unlinked_exc]),
        "who_negative_correction_rows": who_corr,
        "country_coverage_rows": n_cov,
        "sample_check_morocco": {
            "total_weeks": mar_cov["total_weeks"],
            "weeks_with_hosp": mar_cov["weeks_with_hosp"],
            "weeks_with_testing": mar_cov["weeks_with_testing"],
            "weeks_with_vacc": mar_cov["weeks_with_vacc"],
            "last_week_date": str(mar_last["week_end_sunday"]),
            "cum_cases_who": mar_last["cum_cases_who"],
            "cum_deaths_who": mar_last["cum_deaths_who"],
        },
        "silver_tables": [
            "dim_pays",
            "dim_temps",
            "who_iso_mapping",
            "owid_aggregates",
            "fact_covid_weekly",
            "fact_excess_mortality",
            "country_coverage",
        ],
    }

    out_json = reports_dir / "silver_summary.json"
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    print("=== TOUS LES CONTROLES QUALITE SILVER SONT PASSES ===")
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    run_validation()
