"""
DAG Airflow principal — Transports × Humeur des usagers.
Fréquence : toutes les 5 minutes (perturbations PRIM temps réel).
            + une collecte Bluesky par jour.

Idempotent : chaque run utilise {{ ds }} (logical_date, format YYYY-MM-DD)
comme partition. Relancer un run écrase les données existantes du jour.
"""
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator

# -- Paramètres du DAG -------------------------------------------------------

DEFAULT_ARGS = {
    "owner": "datalake",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

# -- DAG haute fréquence : ingestion PRIM (toutes les 5 min) -----------------

with DAG(
    dag_id="ingest_prim_disruptions",
    description="Collecte les perturbations PRIM toutes les 5 minutes",
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 12, 16),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["raw", "prim", "transport"],
    max_active_runs=1,
) as dag_prim:

    def _ingest_prim(ds: str, **kwargs):
        """Appelé par Airflow avec la logical_date."""
        import sys, os
        # Permet l'import depuis la racine du projet montée dans le container
        project_root = os.environ.get("PROJECT_ROOT", "/opt/airflow/project")
        if project_root not in sys.path:
            sys.path.insert(0, project_root)

        from ingestion.prim_client import ingest_disruptions
        path = ingest_disruptions(logical_date=ds)
        return path

    prim_ingest = PythonOperator(
        task_id="fetch_prim_disruptions",
        python_callable=_ingest_prim,
        op_kwargs={"ds": "{{ ds }}"},
    )

# -- DAG quotidien : ingestion Bluesky (1 fois par jour) ---------------------

with DAG(
    dag_id="ingest_bluesky_posts",
    description="Collecte les posts Bluesky sur les transports (1×/jour)",
    schedule_interval="@daily",
    start_date=datetime(2026, 12, 9),  # 7 jours de backfill max
    catchup=True,   # backfill possible
    default_args=DEFAULT_ARGS,
    tags=["raw", "bluesky", "social"],
    max_active_runs=1,
) as dag_bluesky:

    def _ingest_bluesky(ds: str, **kwargs):
        import sys, os
        project_root = os.environ.get("PROJECT_ROOT", "/opt/airflow/project")
        if project_root not in sys.path:
            sys.path.insert(0, project_root)

        from ingestion.bluesky_client import ingest_posts
        path = ingest_posts(logical_date=ds)
        return path

    bluesky_ingest = PythonOperator(
        task_id="fetch_bluesky_posts",
        python_callable=_ingest_bluesky,
        op_kwargs={"ds": "{{ ds }}"},
    )
