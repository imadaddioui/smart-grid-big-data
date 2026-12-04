"""Tableau de bord Smart Grid (ISSE-03) - lit PostgreSQL alimenté par le DAG Airflow."""
import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine

DB_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://postgres:password@localhost:5432/smartgrid")

# Palette catégorielle validée (slots 1 à 4), ordre fixe : la couleur suit l'entité
GROUPES = ["Affluent", "Comfortable", "Adversity", "Inconnu"]
C_GROUPE = dict(zip(GROUPES, ["#257de0", "#f47230", "#00b894", "#f2a600"]))
C_CLUSTER = {"Profil 0": "#257de0", "Profil 1": "#f47230", "Profil 2": "#00b894"}
C_TARIF = {"Std": "#257de0", "ToU": "#f47230", "Inconnu": "#f2a600"}

st.set_page_config(page_title="Smart Grid - Tableau de bord", page_icon="⚡", layout="wide")


@st.cache_resource
def engine():
    return create_engine(DB_URL, pool_pre_ping=True)


@st.cache_data(ttl=30)
def charger(table: str) -> pd.DataFrame | None:
    try:
        return pd.read_sql(f"SELECT * FROM {table}", engine())
    except Exception:
        return None


silver = charger("silver_releves")
daily = charger("gold_consommation_quotidienne")
prof = charger("gold_profils_compteurs")
anom = charger("gold_anomalies")
runs = charger("pipeline_runs")

st.title("⚡ Réseau électrique intelligent")
st.caption("Smart Meters in London · pipeline Kafka → Hudi (Bronze/Silver/Gold) → PostgreSQL, orchestré par Airflow")

if silver is None or silver.empty:
    st.warning("Aucune donnée dans PostgreSQL. Lancer le DAG `smartgrid_pipeline` dans Airflow (http://localhost:8080).")
    st.stop()

silver["ts"] = pd.to_datetime(silver["ts"])
silver["jour"] = pd.to_datetime(silver["jour"])
daily["jour"] = pd.to_datetime(daily["jour"])
if anom is not None and not anom.empty:
    anom["ts"] = pd.to_datetime(anom["ts"])
    anom["jour"] = pd.to_datetime(anom["jour"])

# ---------- filtres (une seule rangée) ----------
f1, f2, f3 = st.columns(3)
groupes = sorted(silver["acorn_groupe"].dropna().unique(), key=lambda g: GROUPES.index(g) if g in GROUPES else 99)
sel_g = f1.multiselect("Groupe ACORN", groupes, default=groupes)
tarifs = sorted(silver["tarif"].dropna().unique())
sel_t = f2.multiselect("Tarif", tarifs, default=tarifs)
jours = sorted(silver["jour"].dt.date.unique())
sel_j = f3.select_slider("Période", options=jours, value=(jours[0], jours[-1]))

ms = silver[silver.acorn_groupe.isin(sel_g) & silver.tarif.isin(sel_t)
            & silver.jour.dt.date.between(*sel_j)]
md = daily[daily.acorn_groupe.isin(sel_g) & daily.tarif.isin(sel_t)
           & daily.jour.dt.date.between(*sel_j)]
if ms.empty:
    st.info("Aucun relevé pour cette sélection.")
    st.stop()
ids = set(ms.meter_id)
mp = prof[prof.meter_id.isin(ids)] if prof is not None else None
ma = anom[anom.meter_id.isin(ids) & anom.jour.dt.date.between(*sel_j)] if anom is not None else None

# ---------- KPI ----------
k = st.columns(5)
k[0].metric("Consommation totale", f"{ms.kwh.sum():,.0f} kWh".replace(",", " "))
k[1].metric("Compteurs", f"{ms.meter_id.nunique()}")
k[2].metric("Relevés", f"{len(ms):,}".replace(",", " "))
k[3].metric("Pic (30 min)", f"{ms.kwh.max():.2f} kWh")
k[4].metric("Anomalies (3σ)", f"{0 if ma is None else len(ma)}")

t1, t2, t3, t4 = st.tabs(["Consommation", "Profils (KMeans)", "Anomalies", "Pipeline"])

with t1:
    c1, c2 = st.columns(2)
    courbe = (ms.assign(heure=ms.ts.dt.strftime("%H:%M"))
              .groupby(["heure", "tarif"], as_index=False).kwh.mean())
    fig = px.line(courbe, x="heure", y="kwh", color="tarif", color_discrete_map=C_TARIF,
                  title="Courbe de charge moyenne par demi-heure",
                  labels={"heure": "Heure", "kwh": "kWh / compteur / 30 min", "tarif": "Tarif"})
    fig.update_traces(line_width=2)
    fig.update_xaxes(nticks=12)
    c1.plotly_chart(fig, use_container_width=True)

    par_j = md.groupby(["jour", "acorn_groupe"], as_index=False).consommation_kwh.sum()
    fig = px.bar(par_j, x="jour", y="consommation_kwh", color="acorn_groupe",
                 color_discrete_map=C_GROUPE, title="Consommation quotidienne par groupe ACORN",
                 labels={"jour": "Jour", "consommation_kwh": "kWh", "acorn_groupe": "Groupe ACORN"})
    fig.update_xaxes(tickformat="%d %b %Y", dtick=86400000)
    fig.update_traces(marker_line_color="rgba(0,0,0,0)")
    c2.plotly_chart(fig, use_container_width=True)

    moy = (ms.groupby("meter_id").kwh.sum().sort_values(ascending=False).head(10)
           .rename("kWh").reset_index())
    fig = px.bar(moy, x="kWh", y="meter_id", orientation="h", title="Top 10 compteurs consommateurs",
                 labels={"meter_id": "Compteur"}, color_discrete_sequence=["#257de0"])
    fig.update_yaxes(autorange="reversed")
    st.plotly_chart(fig, use_container_width=True)

with t2:
    if mp is None or mp.empty:
        st.info("Table gold_profils_compteurs indisponible.")
    else:
        mp = mp.assign(profil="Profil " + mp.cluster.astype(int).astype(str))
        c1, c2 = st.columns([3, 2])
        fig = px.scatter(mp, x="moyenne_jour_kwh", y="moyenne_nuit_kwh", color="profil",
                         color_discrete_map=C_CLUSTER, category_orders={"profil": list(C_CLUSTER)}, hover_data=["meter_id", "acorn_groupe", "tarif"],
                         title="Compteurs : consommation de jour vs de nuit",
                         labels={"moyenne_jour_kwh": "Moyenne jour (kWh)", "moyenne_nuit_kwh": "Moyenne nuit (kWh)",
                                 "profil": "Profil"})
        fig.update_traces(marker=dict(size=10, line=dict(width=2, color="rgba(255,255,255,0.9)")))
        c1.plotly_chart(fig, use_container_width=True)
        resume = (mp.groupby("profil").agg(compteurs=("meter_id", "count"),
                                           moyenne_kwh=("moyenne_kwh", "mean"),
                                           pic_kwh=("pic_kwh", "mean")).round(3).reset_index())
        c2.subheader("Résumé des profils")
        c2.dataframe(resume, hide_index=True, use_container_width=True)
        c2.caption("Profils obtenus par KMeans (k=3) sur moyenne, écart-type, pic, jour et nuit standardisés.")

with t3:
    if ma is None or ma.empty:
        st.success("Aucune anomalie détectée pour cette sélection.")
    else:
        fig = px.scatter(ma, x="ts", y="kwh", color="acorn_groupe", color_discrete_map=C_GROUPE,
                         hover_data=["meter_id", "seuil_anomalie"], title="Relevés au-dessus de moyenne + 3σ",
                         labels={"ts": "Horodatage", "kwh": "kWh (30 min)", "acorn_groupe": "Groupe ACORN"})
        fig.update_traces(marker=dict(size=9, line=dict(width=2, color="rgba(255,255,255,0.9)")))
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(ma.sort_values("kwh", ascending=False)
                     [["meter_id", "ts", "kwh", "seuil_anomalie", "tarif", "acorn_groupe"]].round(3),
                     hide_index=True, use_container_width=True)
    st.caption("Règle statistique simple (pics de consommation), pas une détection de fraude certifiée.")

with t4:
    if runs is None or runs.empty:
        st.info("Aucune exécution enregistrée : lancer le DAG `smartgrid_pipeline`.")
    else:
        runs = runs.sort_values("date_execution", ascending=False)
        dernier = runs.iloc[0]
        if dernier.statut == "SUCCES":
            st.success(f"✔ Dernière exécution réussie : {dernier.date_execution}")
        else:
            st.error(f"✖ Dernière exécution en échec : {dernier.date_execution} - {dernier.detail}")
        st.dataframe(runs.drop(columns=["id"], errors="ignore"), hide_index=True, use_container_width=True)
    with st.expander("Vue tabulaire des données filtrées"):
        st.dataframe(md.sort_values(["jour", "acorn_groupe", "tarif"]), hide_index=True,
                     use_container_width=True)
