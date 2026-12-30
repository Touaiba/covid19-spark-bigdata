-- =====================================================================
-- Requêtes Spark SQL — Couche Gold (Dynamique mondiale de la COVID-19)
-- Groupe G21 : Siraj Eddine Lahriki (P2) / Touaiba Abjeou (P1)
-- Pr. Manar Kassou — IDBI S5, Big Data et Programmation Distribuée
--
-- Source : copie lisible et fidèle des requêtes exécutées dans
-- src/gold/build_gold.py sur les vues temporaires Silver :
--   dim_pays, fact_covid_weekly, fact_excess_mortality
-- (et la vue Gold kpi_socio_eco_summary pour la requête 5).
-- =====================================================================


-- ---------------------------------------------------------------------
-- 1. kpi_weekly_country — KPI 1, 2, 3 (partitionnée par year)
--    Note : dans build_gold.py, la moyenne mobile 4 semaines et le
--    lag inter-hebdomadaire sont exécutés juste après le spark.sql()
--    via l'API Window de PySpark. Ils sont traduits ci-dessous en SQL
--    standard Spark SQL pour une exécution autonome équivalente.
-- ---------------------------------------------------------------------
WITH base AS (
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
    -- NOTE : pas de NOT LIKE 'OWID%' afin de conserver OWID_KOS (Kosovo).
),
with_windows AS (
    SELECT
        *,
        AVG(incidence_per_100k) OVER (
            PARTITION BY iso_code
            ORDER BY week_end_sunday
            ROWS BETWEEN 3 PRECEDING AND CURRENT ROW
        ) AS incidence_ma4_per_100k,
        LAG(new_cases) OVER (
            PARTITION BY iso_code
            ORDER BY week_end_sunday
        ) AS new_cases_lag1
    FROM base
)
SELECT
    iso_code,
    location,
    week_end_sunday,
    year,
    new_cases,
    new_deaths,
    total_cases,
    total_deaths,
    population,
    source_flag,
    has_who_correction,
    incidence_per_100k,
    cfr_pct,
    positivity_pct,
    new_tests_sum,
    has_hosp_data,
    has_testing_data,
    has_vacc_data,
    incidence_ma4_per_100k,
    CASE
        WHEN new_cases_lag1 IS NOT NULL AND new_cases_lag1 > 0
        THEN (new_cases - new_cases_lag1) / new_cases_lag1 * 100
    END AS new_cases_wow_pct
FROM with_windows;


-- ---------------------------------------------------------------------
-- 2. kpi_hospital_vacc — KPI 4, 5
--    Les valeurs nulles restent NULL (jamais remplacées par 0).
-- ---------------------------------------------------------------------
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
WHERE f.has_hosp_data OR f.has_vacc_data;


-- ---------------------------------------------------------------------
-- 3. kpi_excess_mortality — KPI 6 (P-score, cadences W / M séparées)
--    Plan explain() sauvegardé dans reports/gold_explain_groupby.txt
-- ---------------------------------------------------------------------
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
GROUP BY iso_code, location, cadence, year;


-- ---------------------------------------------------------------------
-- 4. kpi_socio_eco_summary — KPI 7 (une ligne par pays)
-- ---------------------------------------------------------------------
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
    d.aged_65_older, d.gdp_per_capita, d.median_age;


-- ---------------------------------------------------------------------
-- 5. kpi_socio_eco_correlations — KPI 7 (corrélations globales)
-- ---------------------------------------------------------------------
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
  AND fully_vaccinated_per_hundred_max IS NOT NULL;


-- ---------------------------------------------------------------------
-- Bonus — Vérification de partition pruning sur kpi_weekly_country
--         Plan explain() sauvegardé dans reports/gold_explain_pruning.txt
-- ---------------------------------------------------------------------
SELECT SUM(new_cases) AS total_cases_2022
FROM kpi_weekly_country
WHERE year = 2022;