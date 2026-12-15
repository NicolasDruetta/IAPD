"""DAG posterior a HDFS: coordina Pandas y PostgreSQL sin mover datos por XCom."""

import importlib.util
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

def detect_hdfs(**context):
    hadoop = _load("iapd_hadoop", "05_apache_hadoop.py")
    conf = context["dag_run"].conf or {}
    run_id = conf["run_id"]
    batch_id = int(conf["batch_id"])
    from app import functions
    functions.append_console_log(run_id, "airflow", f"AIRFLOW | tarea iniciada | tarea=detect_hdfs_parquet | batch_id={batch_id}")
    result = hadoop.verify_batch(run_id, batch_id, log=False)
    functions.append_console_log(run_id, "airflow", f"AIRFLOW | tarea finalizada | tarea=detect_hdfs_parquet | estado=success | batch_id={batch_id}")
    return result

def analyze_with_pandas(**context):
    pandas_module = _load("iapd_pandas", "07_pandas.py")
    conf = context["dag_run"].conf or {}
    from app import functions
    functions.append_console_log(conf["run_id"], "airflow", f"AIRFLOW | tarea iniciada | tarea=pandas_analysis | batch_id={conf['batch_id']}")
    controller_log_path = functions.DATA_DIRECTORY / "runs" / f"{conf['run_id']}_01_python_controller_log.txt"
    controller_message = "Python | iniciando Pandas"
    try:
        controller_log = controller_log_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        controller_log = ""
    if controller_message not in controller_log:
        functions.append_console_log(conf["run_id"], "controller", controller_message)
    analysis = pandas_module.analyze(conf["run_id"], batch_id=int(conf["batch_id"]))
    if analysis is None:
        raise RuntimeError("Pandas no produjo resultados para el batch confirmado.")
    controller_message = "Python | primer análisis Pandas confirmado"
    try:
        controller_log = controller_log_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        controller_log = ""
    if controller_message not in controller_log:
        functions.append_console_log(conf["run_id"], "controller", controller_message)
    context["ti"].xcom_push(key="analysis_ready", value=True)
    functions.append_console_log(conf["run_id"], "airflow", f"AIRFLOW | tarea finalizada | tarea=pandas_analysis | estado=success | batch_id={conf['batch_id']}")

def persist_with_postgresql(**context):
    postgres = _load("iapd_postgresql", "08_postgresql.py")
    conf = context["dag_run"].conf or {}
    from app import functions
    functions.append_console_log(conf["run_id"], "airflow", f"AIRFLOW | tarea iniciada | tarea=postgresql_persistence | batch_id={conf['batch_id']}")
    pandas_module = _load("iapd_pandas_persist", "07_pandas.py")
    analysis = pandas_module.get_analysis(conf["run_id"])
    if analysis is None:
        raise RuntimeError("PostgreSQL no confirmó la persistencia del batch.")
    controller_log_path = functions.DATA_DIRECTORY / "runs" / f"{conf['run_id']}_01_python_controller_log.txt"
    controller_message = "Python | iniciando PostgreSQL"
    try:
        controller_log = controller_log_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        controller_log = ""
    if controller_message not in controller_log:
        functions.append_console_log(conf["run_id"], "controller", controller_message)
    if not postgres.persist_analysis(conf["run_id"], analysis):
        raise RuntimeError("PostgreSQL no confirmó la persistencia del batch.")
    controller_message = "Python | primera persistencia PostgreSQL confirmada"
    try:
        controller_log = controller_log_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        controller_log = ""
    if controller_message not in controller_log:
        functions.append_console_log(conf["run_id"], "controller", controller_message)
    functions.append_console_log(conf["run_id"], "airflow", f"AIRFLOW | tarea finalizada | tarea=postgresql_persistence | estado=success | batch_id={conf['batch_id']}")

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
    analyze = PythonOperator(task_id="pandas_analysis", python_callable=analyze_with_pandas)
    detect = PythonOperator(task_id="detect_hdfs_parquet", python_callable=detect_hdfs)
    persist = PythonOperator(task_id="postgresql_persistence", python_callable=persist_with_postgresql)
    detect >> analyze >> persist
