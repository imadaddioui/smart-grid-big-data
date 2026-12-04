"""
Données de DÉMONSTRATION pour tester le dashboard sans lancer Spark.
Recalcule en pandas des tables équivalentes à Silver/Gold à partir de data/block_0.csv.
Les clusters sont des terciles de consommation moyenne (pas du KMeans) : ne pas utiliser
ces chiffres dans le rapport. Les vraies tables viennent du DAG Airflow.

Usage : python seed_demo.py [DATABASE_URL]   (défaut : sqlite:///demo.db)
"""
import sys
import pandas as pd
from sqlalchemy import create_engine

url = sys.argv[1] if len(sys.argv) > 1 else "sqlite:///demo.db"
eng = create_engine(url)

df = pd.read_csv("../data/block_0.csv")
df.columns = ["meter_id", "ts", "kwh"]
df["kwh"] = pd.to_numeric(df["kwh"], errors="coerce")
df["ts"] = pd.to_datetime(df["ts"].str[:19])
df = df.dropna()
df = df[(df.ts >= "2013-01-01") & (df.ts < "2013-01-04") & (df.kwh >= 0)].drop_duplicates(["meter_id", "ts"])
df["jour"] = df.ts.dt.date

h = pd.read_csv("../data/informations_households.csv")
h = h.rename(columns={"LCLid": "meter_id", "stdorToU": "tarif", "Acorn": "acorn", "Acorn_grouped": "acorn_groupe"})
h = h[["meter_id", "tarif", "acorn", "acorn_groupe"]].drop_duplicates("meter_id")
for c in ("acorn", "acorn_groupe"):
    h.loc[h[c].isin(["ACORN-", "ACORN-U"]), c] = "Inconnu"
silver = df.merge(h, on="meter_id", how="left")
silver[["tarif", "acorn", "acorn_groupe"]] = silver[["tarif", "acorn", "acorn_groupe"]].fillna("Inconnu")

daily = (silver.groupby(["jour", "acorn_groupe", "tarif"])
         .agg(nombre_releves=("kwh", "size"), nombre_compteurs=("meter_id", "nunique"),
              consommation_kwh=("kwh", "sum"), consommation_moyenne_kwh=("kwh", "mean"),
              pic_kwh=("kwh", "max")).reset_index())

hh = silver.ts.dt.hour
silver["_jour"] = (hh >= 7) & (hh <= 21)
g = silver.groupby("meter_id")
prof = g.agg(nombre_releves=("kwh", "size"), consommation_totale_kwh=("kwh", "sum"),
             moyenne_kwh=("kwh", "mean"), ecart_type_kwh=("kwh", lambda s: s.std(ddof=0)),
             pic_kwh=("kwh", "max"), tarif=("tarif", "first"), acorn_groupe=("acorn_groupe", "first"))
prof["moyenne_jour_kwh"] = silver[silver._jour].groupby("meter_id").kwh.mean()
prof["moyenne_nuit_kwh"] = silver[~silver._jour].groupby("meter_id").kwh.mean()
prof = prof.fillna(0).reset_index()
prof["cluster"] = pd.qcut(prof.moyenne_kwh.rank(method="first"), 3, labels=False)

st = g.kwh.agg(["mean", lambda s: s.std(ddof=0)]).set_axis(["moyenne_compteur", "std_compteur"], axis=1)
a = silver.join(st, on="meter_id")
a["seuil_anomalie"] = a.moyenne_compteur + 3 * a.std_compteur.fillna(0)
anom = a[a.kwh > a.seuil_anomalie][["meter_id", "ts", "jour", "kwh", "moyenne_compteur", "std_compteur",
                                    "seuil_anomalie", "tarif", "acorn_groupe"]].copy()
anom["type_anomalie"] = "pic_consommation_3sigma"

silver = silver[["meter_id", "ts", "jour", "kwh", "tarif", "acorn", "acorn_groupe"]]
for name, t in [("silver_releves", silver), ("gold_consommation_quotidienne", daily),
                ("gold_profils_compteurs", prof), ("gold_anomalies", anom)]:
    t.to_sql(name, eng, if_exists="replace", index=False)
    print(name, len(t))

now = pd.Timestamp.now().floor("s")
pd.DataFrame([
    {"run_id": "demo__echec", "date_execution": now - pd.Timedelta(days=1), "statut": "ECHEC",
     "kafka_messages": None, "silver_lignes": None, "gold_jours": None, "gold_profils": None,
     "gold_anomalies": None, "detail": "DEMO - Tâche en échec : verifier_kafka"},
    {"run_id": "demo__ok", "date_execution": now, "statut": "SUCCES", "kafka_messages": len(df),
     "silver_lignes": len(silver), "gold_jours": len(daily), "gold_profils": len(prof),
     "gold_anomalies": len(anom), "detail": "DEMO - Pipeline complet OK"},
]).to_sql("pipeline_runs", eng, if_exists="replace", index=False)
