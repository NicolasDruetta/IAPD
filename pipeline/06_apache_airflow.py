# Autor: Nicolás Druetta.

import json
import os
import urllib.error
import urllib.request

from app import functions
from datetime import datetime, timezone

AIRFLOW_URL = os.getenv("AIRFLOW_API_URL", "http://airflow-webserver:8080")
AIRFLOW_USER = os.getenv("AIRFLOW_USER", "airflow")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "airflow")
DAG_ID = "iapd_post_storage"

def _get_token() -> str:
    """Obtengo el token JWT real del API de Airflow 3."""

    payload = json.dumps(
        {"username": AIRFLOW_USER, "password": AIRFLOW_PASSWORD}
    ).encode("utf-8")
    request = urllib.request.Request(
        f"{AIRFLOW_URL}/auth/token",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        token = json.load(response).get("access_token")
    if not token:
        raise RuntimeError("Airflow no devolvió un token JWT.")
    return str(token)

def trigger_batch(run_id: str, batch_id: int) -> bool:
    """Creo una ejecución real del DAG para un fragmento HDFS confirmado."""

    payload = json.dumps(
        {
            "conf": {"run_id": run_id, "batch_id": batch_id},
            "dag_run_id": f"iapd_{run_id}_{batch_id:020d}",
            "logical_date": datetime.now(timezone.utc).isoformat(),
        }
    ).encode("utf-8")
    request = urllib.request.Request(
        f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns",
        data=payload,
        headers={
            "Authorization": f"Bearer {_get_token()}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    functions.append_console_log(
        run_id,
        "airflow",
        f"AIRFLOW | detección confirmada | dag={DAG_ID} | batch_id={batch_id}",
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            if response.status not in {200, 201}:
                raise RuntimeError(f"Airflow respondió HTTP {response.status}.")
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        if error.code == 409:
            functions.append_console_log(
                run_id,
                "airflow",
                f"AIRFLOW | DAG existente | dag={DAG_ID} | batch_id={batch_id}",
            )
            return True
        functions.append_console_log(
            run_id,
            "airflow",
            f"ERROR | inicio DAG | batch_id={batch_id} | causa=HTTP {error.code} | detalle={detail}",
        )
        raise RuntimeError(
            f"Airflow respondió HTTP {error.code}: {detail}"
        ) from error
    except (OSError, urllib.error.URLError, RuntimeError) as error:
        functions.append_console_log(
            run_id,
            "airflow",
            f"ERROR | inicio DAG | batch_id={batch_id} | causa={error}",
        )
        raise
    functions.append_console_log(
        run_id,
        "airflow",
        f"AIRFLOW | DAG iniciado | dag={DAG_ID} | batch_id={batch_id} | estado=queued",
    )
    return True
