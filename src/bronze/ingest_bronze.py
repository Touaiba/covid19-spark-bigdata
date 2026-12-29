from pathlib import Path
from pyspark.sql import DataFrame, SparkSession
from src.common.spark_session import get_spark_session, load_config
from src.bronze.schemas import (
    COVERAGE_SCHEMA,
    DAILY_FULL_SCHEMA,
    EXCESS_MORTALITY_SCHEMA,
    HOSPITAL_ICU_SCHEMA,
    OWID_CORE_COLS,
    TESTING_SCHEMA,
    VACCINATIONS_SCHEMA,
    WHO_WEEKLY_SCHEMA,
)


def read_csv_strict(spark: SparkSession, path: Path, schema) -> DataFrame:
    return (
        spark.read
        .option("header", "true")
        .option("mode", "FAILFAST")
        .option("encoding", "UTF-8")
        .option("nullValue", "")
        .schema(schema)
        .csv(str(path))
    )


def run_bronze() -> None:
    cfg = load_config()
    raw_dir = Path(cfg["paths"]["bronze_raw_dir"])
    out_dir = Path(cfg["paths"]["bronze_parquet_dir"])
    files = cfg["files"]

    spark = get_spark_session("covid19-bronze-ingestion")

    sources = [
        ("coverage", files["coverage"], COVERAGE_SCHEMA, None),
        ("owid_cases_demographics", files["daily_full"], DAILY_FULL_SCHEMA, OWID_CORE_COLS),
        ("owid_hospital_icu", files["daily_hospital_icu"], HOSPITAL_ICU_SCHEMA, None),
        ("owid_testing", files["daily_testing"], TESTING_SCHEMA, None),
        ("owid_vaccinations", files["daily_vaccinations"], VACCINATIONS_SCHEMA, None),
        ("excess_mortality", files["excess_mortality"], EXCESS_MORTALITY_SCHEMA, None),
        ("who_weekly", files["who_weekly"], WHO_WEEKLY_SCHEMA, None),
    ]

    print("=== INGESTION BRONZE (CSV -> PARQUET SNAPPY) ===")
    for table_name, filename, schema, select_cols in sources:
        csv_path = raw_dir / filename
        if not csv_path.exists():
            raise FileNotFoundError(f"Fichier manquant : {csv_path}")

        df = read_csv_strict(spark, csv_path, schema)
        if select_cols:
            df = df.select(*select_cols)

        target = out_dir / table_name
        df.write.mode("overwrite").parquet(str(target))
        df_written = spark.read.parquet(str(target))
        print(f"[OK] {table_name:24s} -> {df_written.count():>9,} lignes x {len(df_written.columns):>2} col.")

    spark.stop()


if __name__ == "__main__":
    run_bronze()
