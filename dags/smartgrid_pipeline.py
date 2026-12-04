"""
Tache 4 - Orchestration Airflow du pipeline Smart Grid (ISSE-03).

Kafka -> Bronze (Hudi) -> Silver (Hudi) -> Gold (Spark SQL / DataFrames / MLlib)
      -> export PostgreSQL -> controle qualite -> tableau de bord

Les jobs Spark tournent dans le conteneur `spark` : Airflow y lance spark-submit
via le socket Docker (SDK Python `docker`). Les conteneurs sont retrouvés par leur
label docker-compose, donc le nom du projet n'a pas d'importance.
"""
from __future__ import annotations

import re
from datetime import timedelta

import docker
import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.providers.postgres.hooks.postgres import PostgresHook

PG_CONN_ID = "smartgrid_pg"
TOPIC = "releves"

HUDI = "org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0"
KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
PG_PKG = "org.postgresql:postgresql:42.7.3"
S3_PKGS = ["org.apache.hadoop:hadoop-aws:3.3.4",
           "com.amazonaws:aws-java-sdk-bundle:1.12.262"]

TABLES = ["silver_releves", "gold_consommation_quotidienne",
          "gold_profils_compteurs", "gold_anomalies"]

DDL_RUNS = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id SERIAL PRIMARY KEY,
    run_id TEXT,
    date_execution TIMESTAMP DEFAULT NOW(),
    statut TEXT,
    kafka_messages INT,
    silver_lignes INT,
    gold_jours INT,
    gold_profils INT,
    gold_anomalies INT,
    detail TEXT
)"""


# ---------- utilitaires Docker ----------
def _exec(service: str, cmd: list[str]) -> tuple[int, str]:
    """Exécute `cmd` dans le conteneur compose `service`, affiche et renvoie la sortie."""
    client = docker.from_env()
    found = client.containers.list(
        filters={"label": f"com.docker.compose.service={service}", "status": "running"})
    if not found:
        raise AirflowException(f"Conteneur '{service}' introuvable ou arrêté (docker compose up -d).")
    ex = client.api.exec_create(found[0].id, cmd, stdout=True, stderr=True)
    out = []
    buf = ""
    for chunk in client.api.exec_start(ex["Id"], stream=True):
        buf += chunk.decode(errors="replace")
        *lines, buf = buf.split("\n")
        for line in lines:
            out.append(line)
            if " INFO " not in line and line.strip():  # logs Spark INFO masqués
                print(line)
    if buf.strip():
        out.append(buf)
        print(buf)
    code = client.api.exec_inspect(ex["Id"])["ExitCode"]
    return code, "\n".join(out)


def _spark_submit(script: str, packages: list[str]) -> str:
    cmd = ["/opt/spark/bin/spark-submit", "--conf", "spark.jars.ivy=/tmp/ivy",
           "--packages", ",".join(packages + S3_PKGS), f"/opt/jobs/{script}"]
    code, out = _exec("spark", cmd)
    if code != 0:
        raise AirflowException(f"{script} a échoué (code {code}).")
    return out


def _log_run(run_id, statut, detail="", **counts):
    hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
    hook.run(DDL_RUNS)
    hook.run(
        """INSERT INTO pipeline_runs (run_id, statut, kafka_messages, silver_lignes,
               gold_jours, gold_profils, gold_anomalies, detail)
           VALUES (%s,%s,%s,%s,%s,%s,%s,%s)""",
        parameters=(run_id, statut, counts.get("kafka"), counts.get("silver"),
                    counts.get("jours"), counts.get("profils"), counts.get("anomalies"),
                    detail[:1000]))


def _on_failure(context):
    """Trace l'échec dans pipeline_runs pour qu'il apparaisse dans le dashboard."""
    try:
        ti = context["task_instance"]
        _log_run(context["run_id"], "ECHEC", f"Tâche en échec : {ti.task_id}")
    except Exception as e:  # ne jamais masquer l'échec d'origine
        print("Impossible d'écrire l'échec dans pipeline_runs :", e)


# ---------- DAG ----------
@dag(
    dag_id="smartgrid_pipeline",
    description="Smart Grid : Kafka -> Hudi Bronze/Silver/Gold -> PostgreSQL -> dashboard",
    start_date=pendulum.datetime(2026, 11, 1, tz="Africa/Casablanca"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "etudiant4", "on_failure_callback": _on_failure},
    tags=["smartgrid", "hudi", "spark"],
)
def smartgrid_pipeline():

    @task(retries=2, retry_delay=timedelta(seconds=30))
    def verifier_kafka() -> int:
        """Le topic `releves` doit contenir des messages (offsets de fin cumulés)."""
        code, out = _exec("kafka", [
            "/opt/kafka/bin/kafka-run-class.sh", "org.apache.kafka.tools.GetOffsetShell",
            "--bootstrap-server", "localhost:9092", "--topic", TOPIC])
        total = sum(int(m.group(1)) for m in
                    re.finditer(rf"^{TOPIC}:\d+:(\d+)\s*$", out, re.M))
        print(f"Messages dans Kafka ({TOPIC}) : {total}")
        if code != 0 or total == 0:
            raise AirflowException("Topic Kafka vide ou inaccessible : lancer passerelle.py puis simulateur.py.")
        return total

    @task(execution_timeout=timedelta(minutes=30), retries=1, retry_delay=timedelta(minutes=1))
    def bronze():
        _spark_submit("ingestion_hudi.py", [HUDI, KAFKA_PKG])

    @task(execution_timeout=timedelta(minutes=30), retries=1, retry_delay=timedelta(minutes=1))
    def silver():
        _spark_submit("silver.py", [HUDI])

    @task(execution_timeout=timedelta(minutes=30), retries=1, retry_delay=timedelta(minutes=1))
    def gold():
        _spark_submit("gold.py", [HUDI])

    @task(execution_timeout=timedelta(minutes=30), retries=1, retry_delay=timedelta(minutes=1))
    def export_postgres():
        _spark_submit("export_postgres.py", [HUDI, PG_PKG])

    @task
    def controle_qualite(kafka_total: int, **context):
        hook = PostgresHook(postgres_conn_id=PG_CONN_ID)
        n = {t: hook.get_first(f"SELECT COUNT(*) FROM {t}")[0] for t in TABLES}
        compteurs = hook.get_first("SELECT COUNT(DISTINCT meter_id) FROM silver_releves")[0]
        print("Comptages PostgreSQL :", n, "| compteurs :", compteurs)

        erreurs = [f"{t} est vide" for t, v in n.items()
                   if v == 0 and t != "gold_anomalies"]  # 0 anomalie est possible
        if n["silver_releves"] > kafka_total:
            erreurs.append(f"Silver ({n['silver_releves']}) > Kafka ({kafka_total})")
        if n["gold_profils_compteurs"] != compteurs:
            erreurs.append("Un profil Gold par compteur attendu")

        counts = dict(kafka=kafka_total, silver=n["silver_releves"],
                      jours=n["gold_consommation_quotidienne"],
                      profils=n["gold_profils_compteurs"], anomalies=n["gold_anomalies"])
        if erreurs:
            _log_run(context["run_id"], "ECHEC", "; ".join(erreurs), **counts)
            raise AirflowException("Contrôle qualité : " + "; ".join(erreurs))
        _log_run(context["run_id"], "SUCCES", "Pipeline complet OK", **counts)

    k = verifier_kafka()
    b, s, g, e = bronze(), silver(), gold(), export_postgres()
    k >> b >> s >> g >> e >> controle_qualite(k)


smartgrid_pipeline()
