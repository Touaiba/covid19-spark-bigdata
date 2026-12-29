from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# 1. coverage.csv (6 x 10)
COVERAGE_SCHEMA = StructType([
    StructField("table", StringType(), True),
    StructField("first_date", DateType(), True),
    StructField("last_date", DateType(), True),
    StructField("rows", LongType(), True),
    StructField("locations", IntegerType(), True),
    StructField("frequency", StringType(), True),
    StructField("missing_days", IntegerType(), True),
    StructField("first_value_date", DateType(), True),
    StructField("last_value_date", DateType(), True),
    StructField("note", StringType(), True),
])

# 2. covid_daily_full.csv (45 colonnes)
DAILY_FULL_SCHEMA = StructType([
    StructField("iso_code", StringType(), True),
    StructField("continent", StringType(), True),
    StructField("location", StringType(), True),
    StructField("date", DateType(), True),
    StructField("new_cases", DoubleType(), True),
    StructField("new_cases_smoothed", DoubleType(), True),
    StructField("total_cases", DoubleType(), True),
    StructField("new_cases_per_million", DoubleType(), True),
    StructField("new_cases_smoothed_per_million", DoubleType(), True),
    StructField("total_cases_per_million", DoubleType(), True),
    StructField("new_deaths", DoubleType(), True),
    StructField("new_deaths_smoothed", DoubleType(), True),
    StructField("total_deaths", DoubleType(), True),
    StructField("new_deaths_per_million", DoubleType(), True),
    StructField("new_deaths_smoothed_per_million", DoubleType(), True),
    StructField("total_deaths_per_million", DoubleType(), True),
    StructField("new_tests", DoubleType(), True),
    StructField("total_tests", DoubleType(), True),
    StructField("total_tests_per_thousand", DoubleType(), True),
    StructField("new_tests_smoothed", DoubleType(), True),
    StructField("new_tests_smoothed_per_thousand", DoubleType(), True),
    StructField("positive_rate", DoubleType(), True),
    StructField("tests_units", StringType(), True),
    StructField("hosp_patients", DoubleType(), True),
    StructField("hosp_patients_per_million", DoubleType(), True),
    StructField("icu_patients", DoubleType(), True),
    StructField("icu_patients_per_million", DoubleType(), True),
    StructField("weekly_hosp_admissions", DoubleType(), True),
    StructField("weekly_hosp_admissions_per_million", DoubleType(), True),
    StructField("weekly_icu_admissions", DoubleType(), True),
    StructField("weekly_icu_admissions_per_million", DoubleType(), True),
    StructField("people_vaccinated", DoubleType(), True),
    StructField("people_fully_vaccinated", DoubleType(), True),
    StructField("total_boosters", DoubleType(), True),
    StructField("new_vaccinations", DoubleType(), True),
    StructField("total_vaccinations", DoubleType(), True),
    StructField("new_vaccinations_smoothed", DoubleType(), True),
    StructField("people_vaccinated_per_hundred", DoubleType(), True),
    StructField("people_fully_vaccinated_per_hundred", DoubleType(), True),
    StructField("total_boosters_per_hundred", DoubleType(), True),
    StructField("population", LongType(), True),  # max = 7 975 105 024 (OWID_WRL)
    StructField("population_density", DoubleType(), True),
    StructField("median_age", DoubleType(), True),
    StructField("aged_65_older", DoubleType(), True),
    StructField("gdp_per_capita", DoubleType(), True),
])

# 3. covid_daily_hospital_icu.csv (11 colonnes)
HOSPITAL_ICU_SCHEMA = StructType([
    StructField("iso_code", StringType(), True),
    StructField("location", StringType(), True),
    StructField("date", DateType(), True),
    StructField("hosp_patients", DoubleType(), True),
    StructField("hosp_patients_per_million", DoubleType(), True),
    StructField("icu_patients", DoubleType(), True),
    StructField("icu_patients_per_million", DoubleType(), True),
    StructField("weekly_hosp_admissions", DoubleType(), True),
    StructField("weekly_hosp_admissions_per_million", DoubleType(), True),
    StructField("weekly_icu_admissions", DoubleType(), True),
    StructField("weekly_icu_admissions_per_million", DoubleType(), True),
])

# 4. covid_daily_testing.csv (10 colonnes)
TESTING_SCHEMA = StructType([
    StructField("iso_code", StringType(), True),
    StructField("location", StringType(), True),
    StructField("date", DateType(), True),
    StructField("new_tests", DoubleType(), True),
    StructField("total_tests", DoubleType(), True),
    StructField("total_tests_per_thousand", DoubleType(), True),
    StructField("new_tests_smoothed", DoubleType(), True),
    StructField("new_tests_smoothed_per_thousand", DoubleType(), True),
    StructField("positive_rate", DoubleType(), True),
    StructField("tests_units", StringType(), True),
])

# 5. covid_daily_vaccinations.csv (12 colonnes)
VACCINATIONS_SCHEMA = StructType([
    StructField("iso_code", StringType(), True),
    StructField("location", StringType(), True),
    StructField("date", DateType(), True),
    StructField("people_vaccinated", DoubleType(), True),
    StructField("people_fully_vaccinated", DoubleType(), True),
    StructField("total_boosters", DoubleType(), True),
    StructField("new_vaccinations", DoubleType(), True),
    StructField("new_vaccinations_smoothed", DoubleType(), True),
    StructField("total_vaccinations", DoubleType(), True),
    StructField("people_vaccinated_per_hundred", DoubleType(), True),
    StructField("people_fully_vaccinated_per_hundred", DoubleType(), True),
    StructField("total_boosters_per_hundred", DoubleType(), True),
])

# 6. covid_excess_mortality.csv (3 colonnes)
EXCESS_MORTALITY_SCHEMA = StructType([
    StructField("location", StringType(), True),
    StructField("date", DateType(), True),
    StructField("p_scores_all_ages", DoubleType(), True),
])

# 7. covid_who_weekly.csv (8 colonnes)
WHO_WEEKLY_SCHEMA = StructType([
    StructField("Date_reported", DateType(), True),
    StructField("Country_code", StringType(), True),
    StructField("Country", StringType(), True),
    StructField("WHO_region", StringType(), True),
    StructField("New_cases", DoubleType(), True),
    StructField("Cumulative_cases", LongType(), True),
    StructField("New_deaths", DoubleType(), True),
    StructField("Cumulative_deaths", LongType(), True),
])

# Colonnes uniques retenues depuis covid_daily_full.csv (aucune redondance)
OWID_CORE_COLS = [
    "iso_code", "continent", "location", "date",
    "new_cases", "new_cases_smoothed", "total_cases",
    "new_cases_per_million", "new_cases_smoothed_per_million", "total_cases_per_million",
    "new_deaths", "new_deaths_smoothed", "total_deaths",
    "new_deaths_per_million", "new_deaths_smoothed_per_million", "total_deaths_per_million",
    "population", "population_density", "median_age", "aged_65_older", "gdp_per_capita",
]
