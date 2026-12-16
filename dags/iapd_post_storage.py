"""DAG posterior a HDFS: coordina Pandas y PostgreSQL sin mover datos por XCom."""

import importlib.util
import json
import sys

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path("/opt/iapd")
sys.path.insert(0, str(PROJECT_ROOT))

def _load(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, PROJECT_ROOT / "pipeline" / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def _record_task_failure(context):
    """Notifico al Controller el fallo definitivo del DAG Run."""

    dag_run = context.get("dag_run")
    conf = dag_run.conf if dag_run is not None else {}
    run_id = conf.get("run_id") if isinstance(conf, dict) else None
    task_instance = context.get("task_instance")
    task_id = getattr(task_instance, "task_id", "unknown")
    console_name = {
        "pandas_analysis": "pandas",
        "postgresql_persistence": "postgresql",
    }.get(task_id)
    error = context.get("exception") or "La tarea terminó en estado failed."
    error_text = str(error).replace("\r", " ").replace("\n", " ")
    if not isinstance(run_id, str):
        return
    from app import functions
    functions.append_console_log(
        run_id,
        "airflow",
        f"AIRFLOW | ERROR | tarea_fallida | task_id={task_id} | causa={error_text}",
    )
    if console_name is not None:
        functions.append_console_log(
            run_id,
            console_name,
            f"ERROR | Airflow task={task_id} | causa={error_text}",
        )

def analyze_with_pandas(**context):
    pandas_module = _load("iapd_pandas", "07_pandas.py")
    conf = context["dag_run"].conf or {}
    run_id = conf["run_id"]
    batch_id = int(conf["batch_id"])
    from app import functions
    functions.append_console_log(run_id, "airflow", f"AIRFLOW | tarea iniciada | tarea=pandas_analysis | batch_id={batch_id}")
    analysis = pandas_module.analyze(run_id, batch_id=batch_id)
    if analysis is None:
        raise RuntimeError("Pandas no produjo resultados para el batch confirmado.")
    functions.append_console_log(run_id, "airflow", f"AIRFLOW | tarea finalizada | tarea=pandas_analysis | estado=success | batch_id={batch_id}")

def persist_with_postgresql(**context):
    postgres = _load("iapd_postgresql", "08_postgresql.py")
    conf = context["dag_run"].conf or {}
    run_id = conf["run_id"]
    batch_id = int(conf["batch_id"])
    from app import functions
    functions.append_console_log(run_id, "airflow", f"AIRFLOW | tarea iniciada | tarea=postgresql_persistence | batch_id={batch_id}")
    analysis_path = (
        functions.DATA_DIRECTORY
        / "runs"
        / f"{run_id}_07_pandas_analysis.json"
    )
    try:
        analysis = json.loads(analysis_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        analysis = None
    if analysis is None:
        raise RuntimeError("PostgreSQL no confirmó la persistencia del batch.")
    if not postgres.persist_analysis(run_id, analysis):
        raise RuntimeError("PostgreSQL no confirmó la persistencia del batch.")
    functions.append_console_log(run_id, "airflow", f"AIRFLOW | tarea finalizada | tarea=postgresql_persistence | estado=success | batch_id={batch_id}")

with DAG(
    catchup=False,
    default_args={"retries": 2},
    dag_id="iapd_post_storage",
    is_paused_upon_creation=False,
    max_active_runs=1,
    schedule=None,
    start_date=datetime.now(timezone.utc) - timedelta(days=1),
    tags=["hdfs", "iapd", "post-storage"],
) as dag:
    analyze = PythonOperator(
        do_xcom_push=False,
        task_id="pandas_analysis",
        python_callable=analyze_with_pandas,
        on_failure_callback=_record_task_failure,
    )
    persist = PythonOperator(
        do_xcom_push=False,
        task_id="postgresql_persistence",
        python_callable=persist_with_postgresql,
        on_failure_callback=_record_task_failure,
    )
    analyze >> persist
