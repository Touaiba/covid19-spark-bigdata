from pathlib import Path
from pyspark.sql import functions as F
from src.common.spark_session import get_spark_session, load_config

# 29 correspondances verifiees ISO-2 (OMS) -> ISO-3 (OWID)
MANUAL_ISO2_TO_ISO3 = [
    ("BO", "BOL"), ("BQ", "BES"), ("BN", "BRN"), ("CV", "CPV"), ("CW", "CUW"),
    ("CI", "CIV"), ("KP", "PRK"), ("CD", "COD"), ("FK", "FLK"), ("VA", "VAT"),
    ("IR", "IRN"), ("XK", "OWID_KOS"), ("LA", "LAO"), ("FM", "FSM"), ("NL", "NLD"),
    ("KR", "KOR"), ("MD", "MDA"), ("RU", "RUS"), ("RE", "REU"), ("BL", "BLM"),
    ("SY", "SYR"), ("TL", "TLS"), ("TR", "TUR"), ("GB", "GBR"), ("TZ", "TZA"),
    ("US", "USA"), ("VE", "VEN"), ("VN", "VNM"), ("PS", "PSE"),
]

# Reparation des 5 noms alteres dans covid_who_weekly.csv (escapes Unicode surs en ASCII)
CLEAN_WHO_NAMES = {
    "BL": "Saint Barth\u00e9lemy",
    "CW": "Cura\u00e7ao",
    "CI": "C\u00f4te d'Ivoire",
    "RE": "R\u00e9union",
    "TR": "T\u00fcrkiye",
}


def build_who_clean_expr():
    expr = F.col("Country")
    for code, clean_name in CLEAN_WHO_NAMES.items():
        expr = F.when(F.col("iso2_code") == code, F.lit(clean_name)).otherwise(expr)
    return expr


def build_dimensions() -> None:
    cfg = load_config()
    bronze_dir = Path(cfg["paths"]["bronze_parquet_dir"])
    silver_dir = Path(cfg["paths"]["silver_dir"])
    agg_codes = cfg["rules"]["owid_aggregate_codes"]
    excluded_regions = cfg["rules"]["who_excluded_regions"]

    spark = get_spark_session("covid19-silver-dimensions")

    owid = spark.read.parquet(str(bronze_dir / "owid_cases_demographics"))
    who = spark.read.parquet(str(bronze_dir / "who_weekly"))

    # 1. Base des 243 entites OWID (hors 12 agregats OWID_*)
    dim_owid = (
        owid.filter(~F.col("iso_code").isin(agg_codes))
        .groupBy("iso_code")
        .agg(
            F.max("continent").alias("continent"),
            F.max("location").alias("location_owid"),
            F.max("population").alias("population"),
            F.max("population_density").alias("population_density"),
            F.max("median_age").alias("median_age"),
            F.max("aged_65_older").alias("aged_65_older"),
            F.max("gdp_per_capita").alias("gdp_per_capita"),
        )
    )

    # 2. Entites OMS : garder WHO_region NULL (18 territoires), exclure uniquement 'OTHER' (6 navires)
    who_entities = (
        who.filter(F.col("WHO_region").isNull() | ~F.col("WHO_region").isin(excluded_regions))
        .select("Country_code", "Country", "WHO_region")
        .dropDuplicates()
        .withColumn(
            "iso2_code",
            F.when(F.col("Country") == "Namibia", F.lit("NA")).otherwise(F.col("Country_code")),
        )
        .withColumn("country_who", build_who_clean_expr())
        .select("iso2_code", "Country", "country_who", "WHO_region")
    )

    # 3. Correspondance exacte par nom (205) + mapping manuel ISO-2 -> ISO-3 (29)
    manual_df = spark.createDataFrame(MANUAL_ISO2_TO_ISO3, ["iso2_code", "iso3_manual"])

    who_mapped = (
        who_entities.join(
            dim_owid.select(
                F.col("iso_code").alias("iso3_exact"),
                F.col("location_owid"),
            ),
            who_entities["Country"] == F.col("location_owid"),
            how="left",
        )
        .join(manual_df, on="iso2_code", how="left")
        .withColumn("iso_code", F.coalesce(F.col("iso3_exact"), F.col("iso3_manual")))
        .select(
            "iso_code",
            "iso2_code",
            F.col("Country").alias("country_who_raw"),
            "country_who",
            F.col("WHO_region").alias("who_region"),
        )
    )

    unmapped = who_mapped.filter(F.col("iso_code").isNull()).count()
    assert unmapped == 0, f"{unmapped} entites OMS non mappees !"

    # 4. Table dim_pays (243 lignes, PK unique iso_code)
    dim_pays = (
        dim_owid.join(
            who_mapped.select("iso_code", "iso2_code", "country_who", "who_region"),
            on="iso_code",
            how="left",
        )
        .withColumn("has_who_series", F.col("iso2_code").isNotNull())
    )

    who_mapped.write.mode("overwrite").parquet(str(silver_dir / "who_iso_mapping"))
    dim_pays.write.mode("overwrite").parquet(str(silver_dir / "dim_pays"))

    # 5. Table owid_aggregates isolee (12 codes OWID_*, jamais sommee avec les pays)
    owid_agg = (
        owid.filter(F.col("iso_code").isin(agg_codes))
        .withColumn("week_end_sunday", F.expr("date_add(date, (8 - dayofweek(date)) % 7)"))
        .groupBy("iso_code", "location", "week_end_sunday")
        .agg(
            F.sum("new_cases").alias("new_cases"),
            F.sum("new_deaths").alias("new_deaths"),
            F.max("total_cases").alias("total_cases"),
            F.max("total_deaths").alias("total_deaths"),
            F.max("population").alias("population"),
        )
    )
    owid_agg.write.mode("overwrite").parquet(str(silver_dir / "owid_aggregates"))

    # 6. Calendrier continu dim_temps : 362 dimanches du 2020-01-05 au 2026-12-06
    start_d = cfg["rules"]["calendar_start"]
    end_d = cfg["rules"]["calendar_end"]
    dim_temps = (
        spark.sql(f"SELECT explode(sequence(DATE '{start_d}', DATE '{end_d}', INTERVAL 7 DAYS)) AS week_end_sunday")
        .withColumn("year", F.year("week_end_sunday"))
        .withColumn("quarter", F.quarter("week_end_sunday"))
        .withColumn("month", F.month("week_end_sunday"))
        .withColumn("iso_year", F.year(F.date_sub("week_end_sunday", 3)))
        .withColumn("iso_week", F.weekofyear("week_end_sunday"))
        .withColumn("is_owid_active", F.col("week_end_sunday") <= F.lit("2024-08-18").cast("date"))
    )
    dim_temps.write.mode("overwrite").parquet(str(silver_dir / "dim_temps"))

    print("=== DIMENSIONS SILVER ===")
    print(f"[OK] dim_pays         : {spark.read.parquet(str(silver_dir / 'dim_pays')).count():>6,} lignes")
    print(f"[OK] who_iso_mapping  : {spark.read.parquet(str(silver_dir / 'who_iso_mapping')).count():>6,} entites OMS mappees")
    print(f"[OK] owid_aggregates  : {spark.read.parquet(str(silver_dir / 'owid_aggregates')).count():>6,} lignes")
    print(f"[OK] dim_temps        : {spark.read.parquet(str(silver_dir / 'dim_temps')).count():>6,} dimanches continus")

    spark.stop()


if __name__ == "__main__":
    build_dimensions()
