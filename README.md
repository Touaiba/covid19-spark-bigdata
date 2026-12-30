# Dynamique mondiale de la COVID-19 (2020–2026)

Pipeline Batch **PySpark** (Bronze / Silver / Gold) et tableau de bord **Streamlit** sur la dynamique mondiale de la COVID-19, à partir des données **Our World in Data (OWID)** et de l'**Organisation mondiale de la Santé (OMS)**.

> **Question métier :** Comment ont évolué la dynamique épidémique, la pression hospitalière et les inégalités de mortalité et de surmortalité face à la COVID-19 entre 2020 et 2026 selon la couverture vaccinale et les facteurs socio-économiques ?

* **Équipe :** Groupe G21 — IDBI S5, EST Tétouan — **Pr. Manar Kassou**
* **Siraj Eddine Lahriki (P2) :** couche Gold (7 KPI, 5 tables, `explain()`), tableau de bord Streamlit, validation manuelle
* **Touaiba Abjeou (P1) :** couches Bronze et Silver, contrôles qualité
* **Échéances :** Livrables le **2 janvier 2027** — Présentation le **7 janvier 2027 à 13h23** (8 minutes)

---

## Données

* **Source :** [Kaggle — Coronavirus (COVID-19) Cases Daily Updates](https://www.kaggle.com/datasets/joebeachcapital/coronavirus-covid-19-cases-daily-updates)
* **Volume :** **7 fichiers CSV**, **1 792 641 lignes** au total, **243 pays et territoires** (`dim_pays`)
* **Emplacement :** placer les 7 CSV dans `data/bronze/` (dossier ignoré par Git, voir `.gitignore`)

| Fichier | Contenu |
| :--- | :--- |
| `coverage.csv` | Métadonnées des 6 autres tables |
| `covid_daily_full.csv` | Cas et décès quotidiens par pays (2020–2024) |
| `covid_daily_hospital_icu.csv` | Patients hospitalisés, réanimation, admissions |
| `covid_daily_testing.csv` | Tests réalisés, taux de positivité |
| `covid_daily_vaccinations.csv` | Personnes vaccinées, complètement vaccinées, rappels |
| `covid_excess_mortality.csv` | Excès de mortalité (P-score) |
| `covid_who_weekly.csv` | Cas et décès hebdomadaires par pays, jusqu'au 13 décembre 2026 (87 120 lignes) |

---

## Architecture

```text
data/bronze/ (7 CSV) ──> Bronze (Parquet) ──> Silver (Parquet) ──> Gold (Parquet)
                                                    │                       │
                                           fact_covid_weekly (86 339)   kpi_weekly_country (86 339)
                                           dim_pays (243)               kpi_hospital_vacc (19 527)
                                           dim_temps (363)              kpi_excess_mortality (650)
                                           fact_excess_mortality        kpi_socio_eco_summary (243)
                                             (18 855)                   kpi_socio_eco_correlations (6)
```

* **Bronze :** ingestion des 7 CSV avec schémas stricts, écriture Parquet (Snappy).
* **Silver :** nettoyage, mapping ISO-3 / ISO-2 (29 corrections manuelles), isolement des 12 agrégats OWID (`2 895` lignes dans `owid_aggregates`), agrégation hebdomadaire au dimanche, jointure complète OWID + OMS. Contrôles qualité : **86 339 lignes** dans `fact_covid_weekly` (`56 172` `BOTH`, `28 770` `WHO_ONLY`, `1 397` `OWID_ONLY`), **0 doublon** sur `(iso_code, week_end_sunday)`.
* **Gold :** calcul des **7 KPI** en PySpark / Spark SQL (5 tables), plans d'exécution `explain()` sauvegardés dans `reports/gold_explain*.txt` (jointure + fenêtres, `GROUP BY` avec `HashAggregate` / `Exchange`, et `PartitionFilters` sur `year = 2022`). Conservation exacte : **Gold = Silver (86 339 / 86 339 lignes)**.
* **Streamlit :** **4 onglets** (*Panorama mondial*, *Hôpitaux et vaccins*, *Surmortalité et équité*, *Audit qualité*) lisant directement les tables Gold en Parquet (plus `country_coverage` en Silver et les résumés JSON de `reports/` pour l'audit qualité et la couverture), **sans Spark à l'exécution**.

---

## Arborescence

```text
.
├── app.py                        # Tableau de bord Streamlit (4 onglets)
├── configs/
│   └── config.yaml               # Chemins, dates, règles et effectifs attendus
├── data/
│   ├── bronze/                   # Les 7 CSV sources (à placer, non versionnés)
│   ├── silver/                   # Tables Silver en Parquet (non versionnées)
│   └── gold/                     # Tables Gold en Parquet (non versionnées)
├── demo_sample.py                # Démo rapide sur échantillon (MAR, FRA, USA)
├── reports/
│   ├── silver_summary.json       # Effectifs et contrôles qualité Silver
│   ├── gold_summary.json         # Effectifs, corrélations et contrôle Maroc
│   ├── gold_explain.txt          # Plan explain() KPI 1-3 (Join + Window)
│   ├── gold_explain_groupby.txt  # Plan explain() GROUP BY (HashAggregate + Exchange)
│   └── gold_explain_pruning.txt  # Plan explain() WHERE year = 2022 (PartitionFilters)
├── requirements.txt
├── run_p1.ps1                    # Bronze + Silver + contrôles qualité
├── sql/
│   └── kpi_queries.sql           # Copie lisible des 5 requêtes Spark SQL
└── src/
    ├── bronze/
    ├── common/                   # Session Spark et configuration
    ├── gold/
    │   └── build_gold.py         # Couche Gold : 7 KPI, 5 tables, explain()
    └── silver/
```

---

## Installation et exécution

**Prérequis :** Python 3.11+, Java (JDK 17), PySpark 4.3.0.
Sur Windows, Spark exige `winutils.exe` et `hadoop.dll` (Hadoop 3.3.6 / 3.4.0) dans `C:\hadoop\bin` avec la variable `HADOOP_HOME=C:\hadoop`.

```powershell
# 1. Environnement virtuel et dépendances
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
# streamlit est déjà inclus dans requirements.txt

# 2. Placer les 7 CSV dans data/bronze/

# 3. Bronze + Silver + contrôles qualité
.\run_p1.ps1

# 4. Gold : 7 KPI, 5 tables, explain()
python -m src.gold.build_gold

# 5. Démo rapide sur échantillon (MAR, FRA, USA) + vérification explain()
python demo_sample.py

# 6. Tableau de bord
streamlit run app.py
# Ouvrir http://localhost:8501
```

---

## Résultats Gold (exécution de référence, 29 décembre 2026)

| Table Gold | Lignes | Contenu |
| :--- | ---: | :--- |
| `kpi_weekly_country` | 86 339 | Incidence / 100 000, moyenne mobile 4 semaines, variation `WoW`, CFR, positivité (partitionnée par `year`) |
| `kpi_hospital_vacc` | 19 527 | Hôpitaux et réanimation / million, ratio réanimation, vaccination / 100 (`46` pays hospitaliers, `221` vaccination) |
| `kpi_excess_mortality` | 650 | Surmortalité (P-score moyen, min, max) par entité, année et cadence (`W` / `M` séparées) |
| `kpi_socio_eco_summary` | 243 | Synthèse par pays et territoire : PIB/habitant, part des 65 ans et plus, décès/million, CFR, vaccination max |
| `kpi_socio_eco_correlations` | 6 | Corrélations globales de Pearson calculées via Spark SQL `corr()` |

### Corrélations globales (Pearson, Spark SQL)

| Indicateurs comparés | Corrélation (`r`) | Pays (`n`) |
| :--- | ---: | ---: |
| Part des 65 ans et plus vs décès / million | +0,6752 | 190 |
| PIB/habitant vs vaccination complète | +0,5725 | 189 |
| Part des 65 ans et plus vs vaccination complète | +0,4171 | 185 |
| PIB/habitant vs décès / million | +0,2819 | 193 |
| Part des 65 ans et plus vs CFR | −0,2170 | 188 |
| PIB/habitant vs CFR | −0,2946 | 192 |

### Contrôle manuel — Maroc (`MAR`, dernière semaine : 13 décembre 2026)

* **Cumuls OMS :** `1 279 115` cas et `16 305` décès (`363` semaines suivies : `0` hôpital, `121` tests, `103` vaccination)
* **CFR final :** `16 305 / 1 279 115 × 100 = 1,2747 %` (arrondi **1,27 %** — identique en Silver et Gold)
* **Décès / million final :** **436,79**
* **Vaccination complète maximale :** **62,8 %**

---

## Points de vigilance

* **Incidences négatives (1 ligne en Gold) :** il s'agit de corrections officielles de l'OMS (révisions à la baisse), et non d'erreurs. Les **31 lignes** `has_who_correction` en Silver (`18` cas, `13` décès) sont conservées sans modification afin de préserver les totaux (`0` CFR négatif en Gold).
* **Valeurs nulles ≠ zéros :** un pays sans série hospitalière (par exemple le Maroc : `0` semaine d'hôpital) n'a pas une charge hospitalière nulle, mais une **absence de données**. Le tableau de bord ne remplace jamais les `NULL` par `0`.
* **Agrégats vs pays réels :** seuls les **12 agrégats OWID nommés** sont isolés (`owid_aggregates`, `2 895` lignes) et exclus de Gold. **`OWID_KOS` (Kosovo)** est bien un pays et est conservé (tout comme d'autres entités `OWID_*` non agrégées).
* **Cadences de surmortalité séparées :** les séries hebdomadaires (`W`, `14 355` lignes Silver, `55` entités) et mensuelles (`M`, `4 500` lignes Silver, `75` entités) ne sont jamais mélangées. Deux entités restent non liées à `dim_pays` : `England & Wales` et `Transnistria`.
* **Prolongation OMS :** les données hebdomadaires courent jusqu'au **13 décembre 2026** (`87 120` lignes brutes), soit une semaine de plus que la version initiale du cahier des charges.
* **Reproductibilité :** les données (`data/`) et les environnements virtuels (`.venv/`) ne sont pas versionnés. Chaque membre de l'équipe place les 7 CSV dans `data/bronze/` avant d'exécuter le pipeline.