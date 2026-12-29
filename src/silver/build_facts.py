from pathlib import Path
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from src.common.spark_session import get_spark_session, load_config


def add_week_end_sunday(df: DataFrame, date_col: str = "date") -> DataFrame:
    return df.withColumn(
        "week_end_sunday",
        F.expr(f"date_add({date_col}, (8 - dayofweek({date_col})) % 7)"),
    )


def build_facts() -> None:
    cfg = load_config()
    bronze_dir = Path(cfg["paths"]["bronze_parquet_dir"])
    silver_dir = Path(cfg["paths"]["silver_dir"])
    agg_codes = cfg["rules"]["owid_aggregate_codes"]

    spark = get_spark_session("covid19-silver-facts")

    dim_pays = spark.read.parquet(str(silver_dir / "dim_pays"))
    who_map = spark.read.parquet(str(silver_dir / "who_iso_mapping"))

    # 1. Agregation hebdomadaire des 4 tables OWID (hors 12 agregats)
    cases_w = (
        add_week_end_sunday(
            spark.read.parquet(str(bronze_dir / "owid_cases_demographics"))
            .filter(~F.col("iso_code").isin(agg_codes))
        )
        .groupBy("iso_code", "week_end_sunday")
        .agg(
            F.sum("new_cases").alias("new_cases_owid"),
            F.sum("new_deaths").alias("new_deaths_owid"),
            F.max("total_cases").alias("total_cases_owid"),
            F.max("total_deaths").alias("total_deaths_owid"),
            F.max("total_cases_per_million").alias("total_cases_per_million_owid"),
            F.max("total_deaths_per_million").alias("total_deaths_per_million_owid"),
        )
    )

    hosp_w = (
        add_week_end_sunday(
            spark.read.parquet(str(bronze_dir / "owid_hospital_icu"))
            .filter(~F.col("iso_code").isin(agg_codes))
        )
        .groupBy("iso_code", "week_end_sunday")
        .agg(
            F.avg("hosp_patients").alias("hosp_patients_avg"),
            F.avg("hosp_patients_per_million").alias("hosp_patients_per_million_avg"),
            F.avg("icu_patients").alias("icu_patients_avg"),
            F.avg("icu_patients_per_million").alias("icu_patients_per_million_avg"),
            F.max("weekly_hosp_admissions").alias("weekly_hosp_admissions"),
            F.max("weekly_hosp_admissions_per_million").alias("weekly_hosp_admissions_per_million"),
            F.max("weekly_icu_admissions").alias("weekly_icu_admissions"),
            F.max("weekly_icu_admissions_per_million").alias("weekly_icu_admissions_per_million"),
        )
    )

    test_w = (
        add_week_end_sunday(
            spark.read.parquet(str(bronze_dir / "owid_testing"))
            .filter(~F.col("iso_code").isin(agg_codes))
        )
        .groupBy("iso_code", "week_end_sunday")
        .agg(
            F.sum("new_tests").alias("new_tests_sum"),
            F.max("total_tests").alias("total_tests"),
            F.max("total_tests_per_thousand").alias("total_tests_per_thousand"),
            F.avg("positive_rate").alias("positive_rate_avg"),
        )
    )

    vacc_w = (
        add_week_end_sunday(
            spark.read.parquet(str(bronze_dir / "owid_vaccinations"))
            .filter(~F.col("iso_code").isin(agg_codes))
        )
        .groupBy("iso_code", "week_end_sunday")
        .agg(
            F.max("people_vaccinated").alias("people_vaccinated_max"),
            F.max("people_fully_vaccinated").alias("people_fully_vaccinated_max"),
            F.max("total_boosters").alias("total_boosters_max"),
            F.sum("new_vaccinations").alias("new_vaccinations_sum"),
            F.max("total_vaccinations").alias("total_vaccinations_max"),
            F.max("people_vaccinated_per_hundred").alias("people_vaccinated_per_hundred_max"),
            F.max("people_fully_vaccinated_per_hundred").alias("people_fully_vaccinated_per_hundred_max"),
            F.max("total_boosters_per_hundred").alias("total_boosters_per_hundred_max"),
        )
    )

    # Jointures 1:0..1 intra-OWID sur (iso_code, week_end_sunday)
    owid_weekly = (
        cases_w
        .join(hosp_w, on=["iso_code", "week_end_sunday"], how="left")
        .join(test_w, on=["iso_code", "week_end_sunday"], how="left")
        .join(vacc_w, on=["iso_code", "week_end_sunday"], how="left")
        .withColumn("in_owid", F.lit(True))
    )

    # 2. Flux OMS hebdomadaire mappe sur iso_code (Broadcast Join)
    who_raw = spark.read.parquet(str(bronze_dir / "who_weekly"))
    who_weekly = (
        who_raw.join(
            F.broadcast(who_map.select("country_who_raw", "iso_code")),
            who_raw["Country"] == F.col("country_who_raw"),
            how="inner",  # exclut les 6 entites maritimes 'OTHER'
        )
        .select(
            "iso_code",
            F.col("Date_reported").alias("week_end_sunday"),
            F.col("New_cases").alias("new_cases_who"),
            F.col("Cumulative_cases").alias("cum_cases_who"),
            F.col("New_deaths").alias("new_deaths_who"),
            F.col("Cumulative_deaths").alias("cum_deaths_who"),
        )
        .withColumn(
            "has_who_correction",
            (F.col("new_cases_who") < 0) | (F.col("new_deaths_who") < 0),
        )
        .withColumn("in_who", F.lit(True))
    )

    # 3. Full Outer Join OWID + OMS -> fact_covid_weekly (86 105 lignes attendues)
    fact_covid_weekly = (
        owid_weekly.join(who_weekly, on=["iso_code", "week_end_sunday"], how="full_outer")
        .withColumn(
            "source_flag",
            F.when(F.col("in_owid") & F.col("in_who"), F.lit("BOTH"))
            .when(F.col("in_owid"), F.lit("OWID_ONLY"))
            .otherwise(F.lit("WHO_ONLY")),
        )
        .withColumn("has_hosp_data", F.col("hosp_patients_avg").isNotNull() | F.col("icu_patients_avg").isNotNull())
        .withColumn("has_testing_data", F.col("new_tests_sum").isNotNull() | F.col("positive_rate_avg").isNotNull())
        .withColumn("has_vacc_data", F.col("people_fully_vaccinated_max").isNotNull())
        .withColumn("has_who_correction", F.coalesce(F.col("has_who_correction"), F.lit(False)))
        .withColumn("year", F.year("week_end_sunday"))
        .drop("in_owid", "in_who")
    )

    (
        fact_covid_weekly.write
        .mode("overwrite")
        .partitionBy("year")
        .parquet(str(silver_dir / "fact_covid_weekly"))
    )

    # 4. Table fact_excess_mortality separee (cadence mixte 'W' / 'M')
    exc = spark.read.parquet(str(bronze_dir / "excess_mortality"))
    w_loc = Window.partitionBy("location").orderBy("date")
    exc_cadence = (
        exc.withColumn("prev_date", F.lag("date").over(w_loc))
        .withColumn("diff_days", F.datediff("date", "prev_date"))
        .groupBy("location")
        .agg(F.expr("percentile_approx(diff_days, 0.5)").alias("median_diff_days"))
        .withColumn("cadence", F.when(F.col("median_diff_days") == 7, F.lit("W")).otherwise(F.lit("M")))
        .select("location", "cadence")
    )

    fact_excess_mortality = (
        exc.join(F.broadcast(exc_cadence), on="location", how="inner")
        .join(
            F.broadcast(dim_pays.select("iso_code", "location_owid")),
            exc["location"] == F.col("location_owid"),
            how="left",
        )
        .select(
            "iso_code",
            "location",
            F.col("date").alias("period_end_date"),
            "cadence",
            "p_scores_all_ages",
            F.year("date").alias("year"),
            F.month("date").alias("month"),
            F.col("iso_code").isNotNull().alias("is_linked_to_dim_pays"),
        )
    )
    fact_excess_mortality.write.mode("overwrite").parquet(str(silver_dir / "fact_excess_mortality"))

    # 5. Table country_coverage (drapeaux de completude pour Streamlit)
    fact_read = spark.read.parquet(str(silver_dir / "fact_covid_weekly"))
    exc_read = spark.read.parquet(str(silver_dir / "fact_excess_mortality"))

    country_coverage = (
        fact_read.groupBy("iso_code")
        .agg(
            F.count("*").alias("total_weeks"),
            F.sum(F.when(F.col("has_hosp_data"), 1).otherwise(0)).alias("weeks_with_hosp"),
            F.sum(F.when(F.col("has_testing_data"), 1).otherwise(0)).alias("weeks_with_testing"),
            F.sum(F.when(F.col("has_vacc_data"), 1).otherwise(0)).alias("weeks_with_vacc"),
            F.max("week_end_sunday").alias("last_week_date"),
        )
        .join(
            exc_read.filter(F.col("iso_code").isNotNull())
            .groupBy("iso_code")
            .agg(
                F.max("cadence").alias("excess_cadence"),
                F.count("*").alias("periods_with_excess"),
            ),
            on="iso_code",
            how="left",
        )
    )
    country_coverage.write.mode("overwrite").parquet(str(silver_dir / "country_coverage"))

    print("=== FAITS SILVER ===")
    print(f"[OK] owid_weekly            : {owid_weekly.count():>7,} lignes")
    print(f"[OK] who_weekly_mapped      : {who_weekly.count():>7,} lignes")
    print(f"[OK] fact_covid_weekly      : {fact_read.count():>7,} lignes")
    print(f"[OK] fact_excess_mortality  : {exc_read.count():>7,} lignes")
    print(f"[OK] country_coverage       : {spark.read.parquet(str(silver_dir / 'country_coverage')).count():>7,} pays")

    spark.stop()


if __name__ == "__main__":
    build_facts()
