# -*- coding: utf-8 -*-
"""
Streamlit — Dynamique mondiale de la COVID-19 (2020-2026)
Groupe G21 — Siraj Eddine Lahriki (P2) / Touaiba Abjeou (P1)
Pr. Manar Kassou — IDBI S5, Big Data et Programmation Distribuée

Lit UNIQUEMENT les tables Gold en Parquet (data/gold/), aucun recalcul
Spark pendant la navigation. Les données Silver ne sont lues que pour
la vue Audit (country_coverage), si le fichier est présent.

Vues (cahier de charge) :
  1. Panorama mondial 2020-2026
  2. Hôpitaux, réanimation et vaccins
  3. Surmortalité et équité socio-économique
  4. Audit qualité et couverture

Usage (venv activé, depuis la racine du repo) :
    streamlit run app.py
Puis ouvrir http://localhost:8501
"""

from pathlib import Path

import pandas as pd
import streamlit as st

BASE = Path(__file__).parent
GOLD = BASE / "data" / "gold"
REPORTS = BASE / "reports"


@st.cache_data
def load_gold():
    """Lit les 5 tables Gold. Renvoie un dict de DataFrames."""
    out = {}
    for name in [
        "kpi_weekly_country",
        "kpi_hospital_vacc",
        "kpi_excess_mortality",
        "kpi_socio_eco_summary",
        "kpi_socio_eco_correlations",
    ]:
        path = GOLD / name
        out[name] = pd.read_parquet(path)
    out["kpi_weekly_country"]["week_end_sunday"] = pd.to_datetime(
        out["kpi_weekly_country"]["week_end_sunday"]
    )
    out["kpi_hospital_vacc"]["week_end_sunday"] = pd.to_datetime(
        out["kpi_hospital_vacc"]["week_end_sunday"]
    )
    return out


@st.cache_data
def load_coverage():
    """Couverture Silver (optionnelle, vue Audit uniquement)."""
    path = BASE / "data" / "silver" / "country_coverage"
    if path.exists():
        return pd.read_parquet(path)
    return None


def coverage_badge(df, country_iso):
    """Badge de couverture pour un pays : semaines avec données / total."""
    sub = df[df["iso_code"] == country_iso]
    if sub.empty:
        return "Couverture : données indisponibles pour ce pays."
    r = sub.iloc[0]
    return (
        f"Couverture {country_iso} — {int(r['total_weeks'])} semaines au total : "
        f"hôpital {int(r['weeks_with_hosp'])} sem., "
        f"tests {int(r['weeks_with_testing'])} sem., "
        f"vaccination {int(r['weeks_with_vacc'])} sem."
    )


def main():
    st.set_page_config(
        page_title="COVID-19 mondiale 2020-2026 — G21",
        layout="wide",
    )
    st.title("Dynamique mondiale de la COVID-19 (2020-2026)")
    st.caption(
        "Épidémiologie, pression hospitalière, vaccination et surmortalité — "
        "Pipeline PySpark / Spark SQL (Bronze → Silver → Gold), restitution Streamlit. "
        "Groupe G21 : Siraj Eddine Lahriki, Touaiba Abjeou — Pr. Manar Kassou."
    )
    st.warning(
        "Lire les courbes avec leur couverture : une absence de déclaration "
        "n'est pas une absence de cas. Les valeurs nulles ne sont jamais "
        "remplacées par 0. Les incidences négatives sont des corrections "
        "officielles de l'OMS, pas des erreurs."
    )

    try:
        gold = load_gold()
    except Exception as e:  # noqa: BLE001
        st.error(
            "Impossible de lire data/gold/. Lancez d'abord le pipeline :\n\n"
            "`.\\run_p1.ps1` puis `python -m src.gold.build_gold`\n\n"
            f"Détail : {e}"
        )
        return

    weekly = gold["kpi_weekly_country"]
    hosp_vacc = gold["kpi_hospital_vacc"]
    excess = gold["kpi_excess_mortality"]
    socio = gold["kpi_socio_eco_summary"]
    corr = gold["kpi_socio_eco_correlations"]
    coverage = load_coverage()

    # ---- Filtres communs -------------------------------------------------
    st.sidebar.header("Filtres")
    countries = sorted(weekly["location"].dropna().unique().tolist())
    default_countries = [c for c in ["Morocco", "France", "United States"] if c in countries]
    selected = st.sidebar.multiselect(
        "Pays", countries, default=default_countries or countries[:3]
    )
    if not selected:
        st.warning("Choisissez au moins un pays.")
        st.stop()

    min_date = weekly["week_end_sunday"].min().date()
    max_date = weekly["week_end_sunday"].max().date()
    date_range = st.sidebar.date_input(
        "Période", value=(min_date, max_date), min_value=min_date, max_value=max_date
    )
    if len(date_range) == 2:
        start, end = pd.to_datetime(date_range[0]), pd.to_datetime(date_range[1])
    else:
        start, end = weekly["week_end_sunday"].min(), weekly["week_end_sunday"].max()

    w = weekly[
        (weekly["location"].isin(selected))
        & (weekly["week_end_sunday"] >= start)
        & (weekly["week_end_sunday"] <= end)
    ].copy()

    # Bascule OWID / OMS : la source est visible sur chaque point
    st.sidebar.caption(
        "Source : OWID journalier jusqu'en août 2024, puis suivi hebdomadaire "
        "officiel OMS jusqu'au 13 décembre 2026. Colonne source_flag : "
        "OWID_ONLY / BOTH / WHO_ONLY."
    )

    tab1, tab2, tab3, tab4 = st.tabs([
        "1. Panorama mondial",
        "2. Hôpitaux et vaccins",
        "3. Surmortalité et équité",
        "4. Audit qualité",
    ])

    # ---- Vue 1 : Panorama ------------------------------------------------
    with tab1:
        st.header("Panorama mondial 2020-2026")
        col1, col2, col3 = st.columns(3)
        col1.metric("Pays", f"{weekly['iso_code'].nunique()}")
        col2.metric("Semaines", f"{weekly['week_end_sunday'].nunique()}")
        col3.metric(
            "Cas cumulés (dern. semaine, pays sélectionnés)",
            f"{w.groupby('location')['total_cases'].max().sum():,.0f}"
            if not w.empty else "—",
        )

        st.subheader("Incidence hebdomadaire pour 100 000 habitants (moyenne mobile 4 semaines)")
        if w.empty:
            st.info("Sélectionnez au moins un pays.")
        else:
            pivot = w.pivot_table(
                index="week_end_sunday", columns="location",
                values="incidence_ma4_per_100k",
            )
            st.line_chart(pivot)
            st.caption(
                "Lecture prudente : la baisse apparente des cas après 2022 s'explique aussi "
                "par le recul du nombre de pays déclarants actifs à l'OMS (232 en 2022 → 99 en 2026)."
            )

        st.subheader("Variation inter-hebdomadaire des nouveaux cas (%)")
        if not w.empty:
            pivot_wow = w.pivot_table(
                index="week_end_sunday", columns="location",
                values="new_cases_wow_pct",
            )
            st.line_chart(pivot_wow)

        st.subheader("Létalité apparente (CFR, %) et positivité des tests (%)")
        if not w.empty:
            hide_cfr_outliers = st.checkbox(
                "Masquer les valeurs aberrantes de début 2020 (CFR > 20 %)", value=True
            )
            cfr_df = w.copy()
            if hide_cfr_outliers:
                cfr_df.loc[cfr_df["cfr_pct"] > 20, "cfr_pct"] = None
            st.line_chart(
                cfr_df.pivot_table(
                    index="week_end_sunday", columns="location", values="cfr_pct"
                )
            )
           
            if hide_cfr_outliers and (w["cfr_pct"] > 20).any():
                st.caption(
                    "Note d'audit : certaines semaines de début 2020 dépassent 20 % "
                    "(ex. France > 100 000 % en raison d'un très faible dénominateur de cas cumulés). "
                    "Décochez la case pour afficher les valeurs brutes Gold."
                )
        
            st.caption("Positivité moyenne (tests, jusqu'en juin 2022) :")
            st.line_chart(
                w.pivot_table(index="week_end_sunday", columns="location", values="positivity_pct")
            )

        st.subheader("Top 10 — décès par million (fin de période)")
        top = (
            socio.sort_values("deaths_per_million_final", ascending=False)
            .head(10)[["location", "deaths_per_million_final", "cfr_final_pct"]]
        )
        st.bar_chart(
            top,
            x="location",
            y="deaths_per_million_final",
            horizontal=True,
            sort="-deaths_per_million_final",
        )
        st.dataframe(top, width="stretch")

    # ---- Vue 2 : Hôpitaux et vaccins ------------------------------------
    with tab2:
        st.header("Hôpitaux, réanimation et vaccins")
        n_hosp = hosp_vacc[hosp_vacc["has_hosp_data"]]["iso_code"].nunique()
        st.info(
            f"Badge de couverture : les indicateurs hospitaliers ne concernent "
            f"que {n_hosp} pays déclarants (sur 243). Les autres pays n'ont "
            f"pas de données hospitalières — ce n'est pas une charge nulle. "
            f"Exemple : le Maroc a 0 semaine avec données hospitalières."
        )
        hv = hosp_vacc[hosp_vacc["location"].isin(selected)].copy()
        hv = hv[(hv["week_end_sunday"] >= start) & (hv["week_end_sunday"] <= end)]

        st.subheader("Charge hospitalière (patients par million, moyenne hebdomadaire)")
        if hv.empty:
            st.info("Aucune donnée hospitalière / vaccinale pour cette sélection.")
        else:
            hosp_pivot = hv.pivot_table(
                index="week_end_sunday", columns="location",
                values="hosp_patients_per_million_avg",
            )
            if hosp_pivot.notna().any().any():
                st.line_chart(hosp_pivot)
            else:
                st.info(
                    "Aucune donnée hospitalière pour "
                    + ", ".join(selected)
                    + " — ce pays n'a rien déclaré, ce n'est pas une charge nulle. "
                    "Ajoutez la France ou les États-Unis pour voir la courbe."
                )
            st.subheader("Ratio réanimation / hospitalisation (%)")
            icu_pivot = hv.pivot_table(
                index="week_end_sunday", columns="location",
                values="icu_ratio_pct",
            )
            if icu_pivot.notna().any().any():
                st.line_chart(icu_pivot)
            else:
                st.info(
                    "Aucune donnée de réanimation pour "
                    + ", ".join(selected)
                    + " — même raison que ci-dessus."
                )
            st.subheader("Vaccination complète et rappels (pour 100 habitants)")
            vacc_pivot = hv.pivot_table(
                index="week_end_sunday", columns="location",
                values="fully_vaccinated_per_hundred",
            )
            if vacc_pivot.notna().any().any():
                st.caption("Vaccination complète (pour 100 habitants) :")
                st.line_chart(vacc_pivot)
            else:
                st.info("Aucune donnée de vaccination pour cette sélection.")
            boost_pivot = hv.pivot_table(
                index="week_end_sunday", columns="location",
                values="boosters_per_hundred",
            )
            if boost_pivot.notna().any().any():
                st.caption("Rappels / boosters (pour 100 habitants) :")
                st.line_chart(boost_pivot)
            else:
                st.info("Aucune donnée de rappels pour cette sélection.")

        if coverage is not None and selected:
            st.subheader("Couverture par pays sélectionné")
            iso_map = dict(zip(weekly["location"], weekly["iso_code"]))
            for loc in selected:
                iso = iso_map.get(loc)
                if iso:
                    st.write(coverage_badge(coverage, iso))

    # ---- Vue 3 : Surmortalité et équité ---------------------------------
    with tab3:
        st.header("Surmortalité et équité socio-économique")
        st.subheader("P-score de surmortalité — moyenne et pic, par cadence")
        n_w = excess[excess["cadence"] == "W"]["location"].nunique()
        n_m = excess[excess["cadence"] == "M"]["location"].nunique()
        st.caption(
            f"Cadence W : {n_w} entités hebdomadaires. Cadence M : {n_m} entités mensuelles. "
            "Les deux cadences ne sont jamais mélangées."
        )
        cad = st.selectbox("Cadence", ["W", "M"])
        ex = excess[excess["cadence"] == cad].copy()
        top_ex = (
            ex.sort_values("p_score_max", ascending=False)
            .head(15)[["location", "year", "p_score_mean", "p_score_max", "periods_count"]]
        )
        top_ex_chart = top_ex.assign(
            label=top_ex["location"] + " (" + top_ex["year"].astype(str) + ")"
        )
        st.bar_chart(
            top_ex_chart,
            x="label",
            y="p_score_max",
            horizontal=True,
            sort="-p_score_max",
        )
        st.dataframe(top_ex, width="stretch")

        st.subheader("Corrélations (Spark SQL corr, Gold)")
        st.dataframe(corr, width="stretch")
        st.caption(
            "Lecture : plus la part des 65 ans et plus est élevée, plus les "
            "décès par million sont élevés (r ≈ +0,68). Plus le PIB/habitant "
            "est élevé, plus la vaccination est élevée (r ≈ +0,57) et plus "
            "la létalité apparente est basse (r ≈ -0,29). Corrélation n'est "
            "pas causalité."
        )

        st.subheader("PIB/habitant contre vaccination complète (%)")
        st.scatter_chart(
            socio, x="gdp_per_capita", y="fully_vaccinated_per_hundred_max",
        )
        st.subheader("Part des 65 ans et plus contre décès par million")
        st.scatter_chart(
            socio, x="aged_65_older", y="deaths_per_million_final",
        )

    # ---- Vue 4 : Audit ----------------------------------------------------
    with tab4:
        st.header("Audit qualité et couverture")
        st.subheader("Répartition des lignes par source (OWID / OMS)")
        st.dataframe(
            weekly["source_flag"].value_counts().rename_axis("source_flag")
            .reset_index(name="lignes"),
            width="stretch",
        )
        st.write(
            "OWID_ONLY : semaines avec OWID seulement. BOTH : les deux sources. "
            "WHO_ONLY : prolongement OMS 2024-2026, dont la semaine du 13 décembre 2026."
        )

        st.subheader("Les 12 agrégats OWID isolés")
        st.write(
            "OWID_AFR, OWID_ASI, OWID_EUN, OWID_EUR, OWID_HIC, OWID_LIC, "
            "OWID_LMC, OWID_NAM, OWID_OCE, OWID_SAM, OWID_UMC, OWID_WRL — "
            "2 895 lignes hebdomadaires dans data/silver/owid_aggregates, "
            "jamais sommées avec les pays. OWID_KOS (Kosovo) est un vrai pays, "
            "pas un agrégat."
        )

        st.subheader("Corrections ISO et encodage")
        st.write(
            "- Namibie : code ISO-2 forcé à NA (363 lignes OMS concernées).\n"
            "- 5 noms OMS réparés en UTF-8 : Saint Barthélemy, Curaçao, "
            "Côte d'Ivoire, Réunion, Türkiye.\n"
            "- 6 entités maritimes WHO_region='OTHER' exclues.\n"
            "- 2 entités de surmortalité non liées à dim_pays : "
            "England & Wales, Transnistria.\n"
            "- 31 lignes avec correction OMS (New_cases < 0 ou New_deaths < 0 : 18 cas, 13 décès en Silver ; 1 ligne d'incidence négative en Gold) conservées."
        )

        if coverage is not None:
            st.subheader("Complétude par pays (Silver, country_coverage)")
            cov = coverage.sort_values("weeks_with_hosp", ascending=False)
            st.dataframe(cov, width="stretch")
            st.write(
                "Exemple : Maroc — 363 semaines, 0 sem. hôpital, "
                "121 sem. tests, 103 sem. vaccination."
            )
        else:
            st.info("country_coverage (Silver) introuvable — relancez run_p1.ps1.")

        st.subheader("Résumés Gold / Silver")
        for name in ["gold_summary.json", "silver_summary.json"]:
            path = REPORTS / name
            if path.exists():
                st.write(f"**{name}**")
                st.json(path.read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()