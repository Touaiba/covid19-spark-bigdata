# -*- coding: utf-8 -*-
"""
Gold layer — Dynamique mondiale de la COVID-19 (2020-2026)
Groupe G21 — Siraj Eddine Lahriki (P2) / Touaiba Abjeou (P1)
Pr. Manar Kassou — IDBI S5, Big Data et Programmation Distribuée

Lit les tables Silver de Touaiba (data/silver/) et calcule les 7 KPI
du cahier de charge, en PySpark / Spark SQL, puis écrit les tables Gold
en Parquet (Snappy) dans data/gold/.

Tables Gold produites :
  1. kpi_weekly_country      — partitionnée par year — KPI 1, 2, 3
  2. kpi_hospital_vacc       — KPI 4, 5
  3. kpi_excess_mortality    — KPI 6
  4. kpi_socio_eco_summary   — KPI 7, une ligne par pays
  5. kpi_socio_eco_correlations — KPI 7, les corrélations globales (petite table)
     (les corrélations sont aussi recopiées dans reports/gold_summary.json)

Règles appliquées (cahier de charge) :
  - Cas / décès unifiés : OWID d'abord, OMS ensuite
    (new_cases = COALESCE(new_cases_owid, new_cases_who)).
    Jamais les deux additionnés : pas de double comptage.
  - Les valeurs nulles ne sont jamais remplacées par 0.
    Un pays sans données hospitalières reste NULL, avec has_hosp_data = false.
  - Les 12 agrégats OWID_* sont exclus des faits (déjà isolés en Silver).
  - Incidence pour 100 000 habitants, moyenne mobile 4 semaines,
    variation inter-hebdomadaire avec lag(), CFR apparent,
    positivité, charge hospitalière / réanimation par million,
    vaccination complète et rappels pour 100 habitants,
    surmortalité (P-score) séparée par cadence W / M,
    corrélations âge 65+ et PIB/habitant avec mortalité / CFR / vaccination.

Usage (depuis la racine du repo, venv activé, HADOOP_HOME défini) :
    python -m src.gold.build_gold

Sorties :
    data/gold/kpi_weekly_country/       (partitionnée par year)
    data/gold/kpi_hospital_vacc/
    data/gold/kpi_excess_mortality/
    data/gold/kpi_socio_eco_summary/
    data/gold/kpi_socio_eco_correlations/
    reports/gold_summary.json
    reports/gold_explain.txt            (plan explain() de l'agrégation KPI 1-3)
"""

import io
import json
from contextlib import redirect_stdout
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F
from src.common.spark_session import get_spark_session, load_config


def assert_unique_pk(df, pk_cols, name):
    total = df.count()
    distinct = df.select(*pk_cols).dropDuplicates().count()
    assert total == distinct, f"[{name}] Doublons sur {pk_cols} : {total} != {distinct}"
    return total


def build_gold() -> None:
    cfg = load_config()
    silver_dir = Path(cfg["paths"]["silver_dir"])
    gold_dir = Path(cfg["paths"]["gold_dir"])
    reports_dir = Path(cfg["paths"]["reports_dir"])
    reports_dir.mkdir(parents=True, exist_ok=True)

    spark = get_spark_session("covid19-gold-kpi")

    dim_pays = spark.read.parquet(str(silver_dir / "dim_pays"))
    fact = spark.read.parquet(str(silver_dir / "fact_covid_weekly"))
    exc = spark.read.parquet(str(silver_dir / "fact_excess_mortality"))

    dim_pays.createOrReplaceTempView("dim_pays")
    fact.createOrReplaceTempView("fact_covid_weekly")
    exc.createOrReplaceTempView("fact_excess_mortality")

    # ------------------------------------------------------------------
    # 1. kpi_weekly_country — KPI 1, 2, 3 (Spark SQL + fenêtres)
    # ------------------------------------------------------------------
    # new_cases / new_deaths unifiés : OWID prioritaire, OMS en relais
    # (2024-2026, après l'arrêt d'OWID). total_cases / total_deaths :
    # cumul OWID, sinon cumul OMS. population : dim_pays (broadcast).
    kpi_weekly = spark.sql("""
        SELECT
            f.iso_code,
            d.location_owid AS location,
            f.week_end_sunday,
            f.year,
            COALESCE(f.new_cases_owid, f.new_cases_who) AS new_cases,
            COALESCE(f.new_deaths_owid, f.new_deaths_who) AS new_deaths,
            COALESCE(f.total_cases_owid, f.cum_cases_who) AS total_cases,
            COALESCE(f.total_deaths_owid, f.cum_deaths_who) AS total_deaths,
            d.population,
            f.source_flag,
            f.has_who_correction,
            -- KPI 1 : incidence hebdomadaire pour 100 000 habitants
            CASE
                WHEN d.population > 0 AND COALESCE(f.new_cases_owid, f.new_cases_who) IS NOT NULL
                THEN COALESCE(f.new_cases_owid, f.new_cases_who) / d.population * 100000
            END AS incidence_per_100k,
            -- KPI 3 : létalité apparente (CFR) en %
            CASE
                WHEN COALESCE(f.total_cases_owid, f.cum_cases_who) > 0
                THEN COALESCE(f.total_deaths_owid, f.cum_deaths_who)
                     / COALESCE(f.total_cases_owid, f.cum_cases_who) * 100
            END AS cfr_pct,
            -- KPI 3 : positivité en % (positive_rate est une fraction 0-1)
            f.positive_rate_avg * 100 AS positivity_pct,
            f.new_tests_sum,
            f.has_hosp_data,
            f.has_testing_data,
            f.has_vacc_data
        FROM fact_covid_weekly f
        LEFT JOIN dim_pays d ON f.iso_code = d.iso_code
        WHERE f.iso_code NOT IN (
            'OWID_AFR', 'OWID_ASI', 'OWID_EUN', 'OWID_EUR', 'OWID_HIC',
            'OWID_LIC', 'OWID_LMC', 'OWID_NAM', 'OWID_OCE', 'OWID_SAM',
            'OWID_UMC', 'OWID_WRL'
        )
        -- NOTE : pas de NOT LIKE 'OWID%' ici. OWID_KOS (Kosovo) est un vrai
        -- pays, pas un agrégat, et il commence par OWID. Le filtre ci-dessus
        -- n'exclut que les 12 agrégats, pour ne perdre aucune ligne Silver.
    """)

    # Moyenne mobile 4 semaines + variation inter-hebdomadaire (lag)
    w = Window.partitionBy("iso_code").orderBy("week_end_sunday")
    kpi_weekly = (
        kpi_weekly
        .withColumn(
            "incidence_ma4_per_100k",
            F.avg("incidence_per_100k").over(w.rowsBetween(-3, 0)),
        )
        .withColumn("new_cases_lag1", F.lag("new_cases").over(w))
        .withColumn(
            "new_cases_wow_pct",
            F.when(
                (F.col("new_cases_lag1").isNotNull()) & (F.col("new_cases_lag1") > 0),
                (F.col("new_cases") - F.col("new_cases_lag1"))
                / F.col("new_cases_lag1") * 100,
            ),
        )
        .drop("new_cases_lag1")
    )

    # explain() sur l'agrégation KPI 1-3 (plan, partitionnement, Exchange)
    explain_path = reports_dir / "gold_explain.txt"
    buf = io.StringIO()
    with redirect_stdout(buf):
        kpi_weekly.explain(mode="extended")
    explain_text = buf.getvalue()
    if not explain_text.strip():
        # Secours : plan via l'API JVM
        explain_text = kpi_weekly._jdf.queryExecution().toString()
    explain_path.write_text(explain_text, encoding="utf-8")
    print("=== EXPLAIN() KPI WEEKLY (extrait) ===")
    print("\n".join(explain_text.splitlines()[:40]))

    (
        kpi_weekly.write.mode("overwrite")
        .partitionBy("year")
        .parquet(str(gold_dir / "kpi_weekly_country"))
    )

    # ------------------------------------------------------------------
    # 2. kpi_hospital_vacc — KPI 4, 5
    # ------------------------------------------------------------------
    # Restreint aux lignes avec données : les NULL restent NULL,
    # le badge de couverture vient de has_hosp_data / has_vacc_data.
    kpi_hosp_vacc = spark.sql("""
        SELECT
            f.iso_code,
            d.location_owid AS location,
            f.week_end_sunday,
            f.year,
            QUARTER(f.week_end_sunday) AS quarter,
            f.hosp_patients_avg,
            f.hosp_patients_per_million_avg,
            f.icu_patients_avg,
            f.icu_patients_per_million_avg,
            -- KPI 4 : ratio réanimation / hospitalisation en %
            CASE
                WHEN f.hosp_patients_avg > 0
                THEN f.icu_patients_avg / f.hosp_patients_avg * 100
            END AS icu_ratio_pct,
            f.weekly_hosp_admissions_per_million,
            f.weekly_icu_admissions_per_million,
            -- KPI 5 : vaccination pour 100 habitants (max de la semaine)
            f.people_fully_vaccinated_per_hundred_max AS fully_vaccinated_per_hundred,
            f.total_boosters_per_hundred_max AS boosters_per_hundred,
            f.people_vaccinated_per_hundred_max AS vaccinated_per_hundred,
            f.has_hosp_data,
            f.has_vacc_data
        FROM fact_covid_weekly f
        JOIN dim_pays d ON f.iso_code = d.iso_code
        WHERE f.has_hosp_data OR f.has_vacc_data
    """)
    kpi_hosp_vacc.write.mode("overwrite").parquet(
        str(gold_dir / "kpi_hospital_vacc")
    )

    # ------------------------------------------------------------------
    # 3. kpi_excess_mortality — KPI 6 (P-score, cadence W / M séparées)
    # ------------------------------------------------------------------
    kpi_excess = spark.sql("""
        SELECT
            iso_code,
            location,
            cadence,
            year,
            AVG(p_scores_all_ages) AS p_score_mean,
            MAX(p_scores_all_ages) AS p_score_max,
            MIN(p_scores_all_ages) AS p_score_min,
            COUNT(*) AS periods_count,
            MAX(is_linked_to_dim_pays) AS is_linked_to_dim_pays
        FROM fact_excess_mortality
        GROUP BY iso_code, location, cadence, year
    """)
    # Plan explain() sur GROUP BY (HashAggregate + Exchange)
    buf_gb = io.StringIO()
    with redirect_stdout(buf_gb):
        kpi_excess.explain(mode="extended")
    gb_text = buf_gb.getvalue()
    if not gb_text.strip():
        gb_text = kpi_excess._jdf.queryExecution().toString()
    (reports_dir / "gold_explain_groupby.txt").write_text(gb_text, encoding="utf-8")
    # --------------------------------------------------------------

    kpi_excess.write.mode("overwrite").parquet(
        str(gold_dir / "kpi_excess_mortality")
    )

    # ------------------------------------------------------------------
    # 4. kpi_socio_eco_summary — KPI 7, une ligne par pays
    # ------------------------------------------------------------------
    kpi_socio = spark.sql("""
        SELECT
            d.iso_code,
            d.location_owid AS location,
            d.continent,
            d.population,
            d.aged_65_older,
            d.gdp_per_capita,
            d.median_age,
            -- Mortalité finale : par million OWID, sinon cumul OMS / population
            COALESCE(
                MAX(f.total_deaths_per_million_owid),
                MAX(f.cum_deaths_who) / MAX(d.population) * 1000000
            ) AS deaths_per_million_final,
            -- CFR final en %
            CASE
                WHEN MAX(COALESCE(f.total_cases_owid, f.cum_cases_who)) > 0
                THEN MAX(COALESCE(f.total_deaths_owid, f.cum_deaths_who))
                     / MAX(COALESCE(f.total_cases_owid, f.cum_cases_who)) * 100
            END AS cfr_final_pct,
            MAX(f.total_cases_owid) AS total_cases_max_owid,
            MAX(f.cum_cases_who) AS cum_cases_max_who,
            MAX(f.total_deaths_owid) AS total_deaths_max_owid,
            MAX(f.cum_deaths_who) AS cum_deaths_max_who,
            MAX(f.people_fully_vaccinated_per_hundred_max) AS fully_vaccinated_per_hundred_max,
            MAX(f.total_boosters_per_hundred_max) AS boosters_per_hundred_max,
            COUNT(*) AS weeks_observed
        FROM fact_covid_weekly f
        JOIN dim_pays d ON f.iso_code = d.iso_code
        GROUP BY
            d.iso_code, d.location_owid, d.continent, d.population,
            d.aged_65_older, d.gdp_per_capita, d.median_age
    """)
    kpi_socio.write.mode("overwrite").parquet(
        str(gold_dir / "kpi_socio_eco_summary")
    )

    # Corrélations globales (Spark SQL corr) — KPI 7
    kpi_socio.createOrReplaceTempView("kpi_socio_eco_summary")
    correlations = spark.sql("""
        SELECT 'aged_65_older_vs_deaths_per_million' AS metric,
               corr(aged_65_older, deaths_per_million_final) AS correlation,
               COUNT(*) AS n_countries
        FROM kpi_socio_eco_summary
        WHERE aged_65_older IS NOT NULL AND deaths_per_million_final IS NOT NULL
        UNION ALL
        SELECT 'gdp_per_capita_vs_deaths_per_million',
               corr(gdp_per_capita, deaths_per_million_final),
               COUNT(*)
        FROM kpi_socio_eco_summary
        WHERE gdp_per_capita IS NOT NULL AND deaths_per_million_final IS NOT NULL
        UNION ALL
        SELECT 'aged_65_older_vs_cfr',
               corr(aged_65_older, cfr_final_pct),
               COUNT(*)
        FROM kpi_socio_eco_summary
        WHERE aged_65_older IS NOT NULL AND cfr_final_pct IS NOT NULL
        UNION ALL
        SELECT 'gdp_per_capita_vs_cfr',
               corr(gdp_per_capita, cfr_final_pct),
               COUNT(*)
        FROM kpi_socio_eco_summary
        WHERE gdp_per_capita IS NOT NULL AND cfr_final_pct IS NOT NULL
        UNION ALL
        SELECT 'gdp_per_capita_vs_vaccination',
               corr(gdp_per_capita, fully_vaccinated_per_hundred_max),
               COUNT(*)
        FROM kpi_socio_eco_summary
        WHERE gdp_per_capita IS NOT NULL
          AND fully_vaccinated_per_hundred_max IS NOT NULL
        UNION ALL
        SELECT 'aged_65_older_vs_vaccination',
               corr(aged_65_older, fully_vaccinated_per_hundred_max),
               COUNT(*)
        FROM kpi_socio_eco_summary
        WHERE aged_65_older IS NOT NULL
          AND fully_vaccinated_per_hundred_max IS NOT NULL
    """)
    correlations.write.mode("overwrite").parquet(
        str(gold_dir / "kpi_socio_eco_correlations")
    )

   # ------------------------------------------------------------------
    # Validation Gold + résumé pour P2 / Streamlit
    # ------------------------------------------------------------------
    kpi_weekly_r = spark.read.parquet(str(gold_dir / "kpi_weekly_country"))
    kpi_hosp_r = spark.read.parquet(str(gold_dir / "kpi_hospital_vacc"))
    kpi_excess_r = spark.read.parquet(str(gold_dir / "kpi_excess_mortality"))
    kpi_socio_r = spark.read.parquet(str(gold_dir / "kpi_socio_eco_summary"))
    corr_r = spark.read.parquet(str(gold_dir / "kpi_socio_eco_correlations"))

    # Plan explain() : exemple PartitionFilters (WHERE year = 2022)
    pruned_q = kpi_weekly_r.filter(F.col("year") == 2022).agg(
        F.sum("new_cases").alias("total_cases_2022")
    )
    buf_pr = io.StringIO()
    with redirect_stdout(buf_pr):
        pruned_q.explain(mode="formatted")
    pr_text = buf_pr.getvalue()
    if not pr_text.strip():
        pr_text = pruned_q._jdf.queryExecution().toString()
    (reports_dir / "gold_explain_pruning.txt").write_text(pr_text, encoding="utf-8")

    n_weekly = assert_unique_pk(
        kpi_weekly_r, ["iso_code", "week_end_sunday"], "kpi_weekly_country"
    )
    # Gold ne doit perdre aucune ligne Silver : 86 339 attendues
    n_fact_silver = fact.count()
    assert n_weekly == n_fact_silver, \
        f"Gold a perdu {n_fact_silver - n_weekly} lignes Silver ! ({n_weekly} vs {n_fact_silver})"
    n_hosp = assert_unique_pk(
        kpi_hosp_r, ["iso_code", "week_end_sunday"], "kpi_hospital_vacc"
    )
    n_excess = assert_unique_pk(
        kpi_excess_r, ["location", "cadence", "year"], "kpi_excess_mortality"
    )
    n_socio = assert_unique_pk(kpi_socio_r, ["iso_code"], "kpi_socio_eco_summary")

    agg_codes = cfg["rules"]["owid_aggregate_codes"]
    assert kpi_weekly_r.filter(F.col("iso_code").isin(agg_codes)).count() == 0, \
        "Fuite OWID_* dans kpi_weekly_country !"
    # Incidence / CFR négatifs : possibles, et légitimes.
    # Ce sont les corrections OMS : un pays qui révise ses cas à la baisse
    # a un new_cases hebdomadaire négatif cette semaine-là
    # (31 lignes has_who_correction en Silver). On les garde telles quelles,
    # on ne les met jamais à 0, sinon on fausse les totaux.
    n_negative_incidence = kpi_weekly_r.filter(F.col("incidence_per_100k") < 0).count()
    n_negative_cfr = kpi_weekly_r.filter(F.col("cfr_pct") < 0).count()
    print(f"[INFO] lignes a incidence negative (corrections OMS) : {n_negative_incidence}")
    print(f"[INFO] lignes a CFR negatif : {n_negative_cfr}")

    n_hosp_countries = kpi_hosp_r.filter(F.col("has_hosp_data")).select("iso_code").distinct().count()
    n_vacc_countries = kpi_hosp_r.filter(F.col("has_vacc_data")).select("iso_code").distinct().count()

    mar = (
        kpi_weekly_r.filter(F.col("iso_code") == "MAR")
        .orderBy(F.desc("week_end_sunday"))
        .select("week_end_sunday", "new_cases", "incidence_per_100k",
                "incidence_ma4_per_100k", "cfr_pct")
        .first()
    )
    mar_socio = (
        kpi_socio_r.filter(F.col("iso_code") == "MAR")
        .select("deaths_per_million_final", "cfr_final_pct",
                "fully_vaccinated_per_hundred_max")
        .first()
    )

    summary = {
        "kpi_weekly_country_rows": n_weekly,
        "negative_incidence_rows_who_corrections": n_negative_incidence,
        "negative_cfr_rows": n_negative_cfr,
        "kpi_hospital_vacc_rows": n_hosp,
        "kpi_hospital_vacc_countries_with_hosp": n_hosp_countries,
        "kpi_hospital_vacc_countries_with_vacc": n_vacc_countries,
        "kpi_excess_mortality_rows": n_excess,
        "kpi_socio_eco_summary_rows": n_socio,
        "correlations": {
            r["metric"]: {"correlation": r["correlation"], "n_countries": r["n_countries"]}
            for r in corr_r.collect()
        },
        "sample_check_morocco": {
            "last_week_date": str(mar["week_end_sunday"]) if mar else None,
            "new_cases_last_week": mar["new_cases"] if mar else None,
            "incidence_per_100k_last_week": mar["incidence_per_100k"] if mar else None,
            "incidence_ma4_per_100k_last_week": mar["incidence_ma4_per_100k"] if mar else None,
            "cfr_pct_last_week": mar["cfr_pct"] if mar else None,
            "deaths_per_million_final": mar_socio["deaths_per_million_final"] if mar_socio else None,
            "cfr_final_pct": mar_socio["cfr_final_pct"] if mar_socio else None,
            "fully_vaccinated_per_hundred_max": mar_socio["fully_vaccinated_per_hundred_max"] if mar_socio else None,
        },
        "gold_tables": [
            "kpi_weekly_country",
            "kpi_hospital_vacc",
            "kpi_excess_mortality",
            "kpi_socio_eco_summary",
            "kpi_socio_eco_correlations",
        ],
        "explain_file": "reports/gold_explain.txt",
    }

    out_json = reports_dir / "gold_summary.json"
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    print("=== GOLD TERMINE ===")
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    build_gold()
