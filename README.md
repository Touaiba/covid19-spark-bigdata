Dynamique mondiale de la COVID-19 (2020–2026)
Pipeline Batch PySpark (Bronze / Silver / Gold) et tableau de bord Streamlit sur la
dynamique mondiale de la COVID-19, à partir des données Our World in Data (OWID) et
de l'Organisation mondiale de la Santé (OMS).
Groupe G21 — IDBI S5, EST Tétouan — Pr. Manar Kassou
Siraj Eddine Lahriki — P2 : couche Gold (7 KPI, 5 tables, explain()), Streamlit,
  validation manuelle
Touaiba Abjeou — P1 : Bronze, Silver et contrôles qualité
Livrables : 2 janvier 2027 — Présentation : 7 janvier 2027, 13h23 (10 minutes).
Données
Source : https://www.kaggle.com/datasets/joebeachcapital/coronavirus-covid-19-cases-daily-updates
7 fichiers CSV, 1 792 641 lignes au total :
Fichier
Contenu
coverage.csv
Métadonnées des 6 autres tables
covid_daily_full.csv
Cas et décès quotidiens par pays, 2020–2024
covid_daily_hospital_icu.csv
Patients hospitalisés, réanimation, admissions
covid_daily_testing.csv
Tests réalisés, taux de positivité
covid_daily_vaccinations.csv
Personnes vaccinées, complètement vaccinées, rappels
covid_excess_mortality.csv
Excès de mortalité (P-score)
covid_who_weekly.csv
Cas et décès hebdomadaires par pays, jusqu'au 13 décembre 2026
243 pays. Les 7 fichiers se placent dans data/bronze/ (dossier ignoré par Git,
voir .gitignore).
Architecture
data/bronze/  (7 CSV) ──> Bronze (Parquet) ──> Silver (Parquet) ──> Gold (Parquet)
                                        │                         │
                                   fact_covid_weekly     kpi_weekly_country (86 339 lignes)
                                   dim_pays (243)        kpi_hospital_vacc (19 527 lignes)
                                   dim_temps (363)       kpi_excess_mortality (650 lignes)
                                                         kpi_socio_eco_summary (243 lignes)
                                                         kpi_socio_eco_correlations
Bronze : ingestion des 7 CSV avec schémas stricts, écriture Parquet Snappy.
Silver : nettoyage, mapping ISO-3 / ISO-2 (29 corrections manuelles),
  isolement des 12 agrégats OWID, agrégation hebdomadaire au dimanche,
  jointure complète OWID + OMS. Contrôles qualité : 86 339 lignes dans
  fact_covid_weekly, 0 doublon sur (iso_code, week_end_sunday).
Gold : 7 KPI en Spark SQL, avec explain() du plan d'exécution.
  Gold = Silver, sans perte de lignes (86 339 / 86 339).
Streamlit : 4 vues qui lisent uniquement les tables Gold en Parquet,
  aucun recalcul, pas de Spark à l'exécution.
Arborescence
.
├── app.py                    # Tableau de bord Streamlit (4 vues)
├── configs/
│   └── config.yaml           # Chemins, dates, effectifs attendus
├── data/
│   ├── bronze/               # Les 7 CSV (à placer, non versionnés)
│   ├── silver/               # Tables Silver en Parquet
│   └── gold/                 # Tables Gold en Parquet
├── reports/
│   ├── silver_summary.json   # Effectifs et contrôles qualité Silver
│   ├── gold_summary.json     # Effectifs, corrélations, contrôle Maroc
│   └── gold_explain.txt      # Plan explain() de l'agrégation KPI 1-3
├── requirements.txt
├── run_p1.ps1                # Bronze + Silver + contrôles qualité
└── src/
    ├── bronze/
    ├── common/               # Session Spark, configuration
    ├── gold/
    │   └── build_gold.py     # Couche Gold : 7 KPI, 5 tables, explain()
    └── silver/
Installation et exécution
Prérequis : Python 3.11+, Java (JDK 17), PySpark 4.3.0.
Sur Windows, Spark exige winutils.exe / hadoop.dll (Hadoop 3.3.6 / 3.4.0) dans
C:\hadoop\bin avec HADOOP_HOME=C:\hadoop.
# 1. Environnement virtuel et dépendances
python -m venv covid19-venv
.\covid19-venv\Scripts\Activate.ps1
pip install -r requirements.txt
# streamlit est déjà inclus dans requirements.txt

# 2. Placer les 7 CSV dans data/bronze/

# 3. Bronze + Silver + contrôles qualité
.\run_p1.ps1

# 4. Gold : 7 KPI, 5 tables, explain()
python -m src.gold.build_gold

# 5. Tableau de bord
streamlit run app.py
# Ouvrir http://localhost:8501
Résultats Gold (exécution de référence, 29 décembre 2026)
Table Gold
Lignes
Contenu
kpi_weekly_country
86 339
Incidence / 100 000, CFR, positivité, moyenne mobile 4 semaines, variation semaine / semaine
kpi_hospital_vacc
19 527
Hôpitaux et réanimation / million, ratio réanimation, vaccination / 100 — 46 pays avec données hospitalières, 221 avec vaccination
kpi_excess_mortality
650
Surmortalité (P-score) par pays et par cadence
kpi_socio_eco_summary
243
Synthèse par pays : PIB/habitant, part des 65 ans et plus, CFR, vaccination
kpi_socio_eco_correlations
—
6 corrélations
Corrélations (Pearson) :
Part des 65 ans et plus vs décès / million : +0,68 (190 pays)
PIB/habitant vs vaccination complète : +0,57 (189 pays)
PIB/habitant vs CFR : −0,29 (192 pays)
Contrôle Maroc (dernière semaine : 13 décembre 2026) : 1 279 115 cas,
16 305 décès, CFR final 1,27 %, décès / million 436,79,
vaccination complète maximale 62,8 %.
Points de vigilance
Incidences négatives (1 ligne) : ce sont des corrections officielles
  de l'OMS, pas des erreurs. Les totaux ne sont pas modifiés : la ligne est
  conservée et comptée dans gold_summary.json.
Valeurs nulles ≠ zéros : un pays sans série hospitalière (le Maroc,
  par exemple : 0 semaine d'hôpital) n'a pas une charge hospitalière nulle,
  il n'a pas de données. Le tableau de bord l'affiche comme une absence de
  couverture, pas comme un zéro.
OWID_KOS (Kosovo) est un pays, pas un agrégat : seuls les 12 agrégats
  OWID nommés sont exclus de Gold.
OMS hebdomadaire : les données courent jusqu'au 13 décembre 2026
  (87 120 lignes), une semaine de plus que la version du cahier des charges.
Les fichiers de données (data/) ne sont pas versionnés : chaque membre
  de l'équipe télécharge les 7 CSV et les place dans data/bronze/.