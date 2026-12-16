# Autor: Nicolás Druetta.

import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from app import functions
from datetime import datetime, timezone

AIRFLOW_URL = os.getenv("AIRFLOW_API_URL", "http://airflow-webserver:8080")
AIRFLOW_USER = os.getenv("AIRFLOW_USER", "airflow")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "airflow")
CANCEL_TIMEOUT_SECONDS = 10
DAG_ID = "iapd_post_storage"
_DAG_RUN_LOCK = threading.RLock()
_CANCELLING_RUNS: set[str | None] = set()

def _get_token(timeout: float = 15) -> str:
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
    with urllib.request.urlopen(request, timeout=timeout) as response:
        token = json.load(response).get("access_token")
    if not token:
        raise RuntimeError("Airflow no devolvió un token JWT.")
    return str(token)

def trigger_batch(run_id: str, batch_id: int) -> bool:
    """Creo una ejecución real del DAG para un fragmento HDFS confirmado."""

    dag_run_id = f"iapd_{run_id}_{batch_id:020d}"
    token = _get_token()
    payload = json.dumps(
        {
            "conf": {"run_id": run_id, "batch_id": batch_id},
            "dag_run_id": dag_run_id,
            "logical_date": datetime.now(timezone.utc).isoformat(),
        }
    ).encode("utf-8")
    request = urllib.request.Request(
        f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns",
        data=payload,
        headers={
            "Authorization": f"Bearer {token}",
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
        with _DAG_RUN_LOCK:
            if None in _CANCELLING_RUNS or run_id in _CANCELLING_RUNS:
                raise RuntimeError(
                    f"El RUN {run_id} ya está en proceso de cancelación."
                )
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
        if error.code >= 500:
            encoded_dag_run_id = urllib.parse.quote(dag_run_id, safe="")
            lookup_request = urllib.request.Request(
                f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns/"
                f"{encoded_dag_run_id}",
                headers={"Authorization": f"Bearer {token}"},
            )
            try:
                with urllib.request.urlopen(lookup_request, timeout=15) as response:
                    dag_run = json.load(response)
                if (
                    dag_run.get("dag_run_id") == dag_run_id
                    and dag_run.get("conf")
                    == {"run_id": run_id, "batch_id": batch_id}
                ):
                    functions.append_console_log(
                        run_id,
                        "airflow",
                        "AIRFLOW | DAG confirmado tras respuesta HTTP "
                        f"{error.code} | dag={DAG_ID} | batch_id={batch_id} "
                        f"| estado={dag_run.get('state') or 'desconocido'}",
                    )
                    return True
            except (OSError, urllib.error.URLError, ValueError) as lookup_error:
                detail = (
                    f"{detail} | No se pudo verificar si Airflow creó el DAG Run: "
                    f"{lookup_error}"
                )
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

def cancel_run(
    run_id: str | None, cancel_pending: bool = True, expected_batches: set[int] | None = None
) -> None:
    """Cancelo un RUN detenido o espero que complete si finalizó normalmente."""

    if run_id is None:
        with _DAG_RUN_LOCK:
            _CANCELLING_RUNS.add(None)
    deadline = (
        time.monotonic() + CANCEL_TIMEOUT_SECONDS
        if cancel_pending
        else None
    )
    if cancel_pending:
        if run_id is not None:
            with _DAG_RUN_LOCK:
                _CANCELLING_RUNS.add(run_id)
    token_timeout = 2 if cancel_pending else 15
    if deadline is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                f"Se agotó el plazo de {CANCEL_TIMEOUT_SECONDS} segundos "
                f"para cancelar los DAG Runs del RUN {run_id}."
            )
        token_timeout = min(token_timeout, remaining)
    token = _get_token(token_timeout)
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    run_id_prefix = f"iapd_{run_id}_"
    limit = 100

    while True:
        if deadline is not None and time.monotonic() >= deadline:
            raise RuntimeError(
                f"Se agotó el plazo de {CANCEL_TIMEOUT_SECONDS} segundos "
                f"para cancelar los DAG Runs del RUN {run_id}."
            )
        active_runs = []
        successful_runs = set()
        offset = 0
        while True:
            parameters = {"limit": limit, "offset": offset}
            if run_id is None:
                parameters["state"] = ["queued", "running"]
            query = urllib.parse.urlencode(parameters, doseq=True)
            request = urllib.request.Request(
                f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns?{query}",
                headers=headers,
            )
            try:
                request_timeout = 2 if cancel_pending else 15
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise RuntimeError(
                            f"Se agotó el plazo de {CANCEL_TIMEOUT_SECONDS} "
                            f"segundos para cancelar los DAG Runs del RUN {run_id}."
                        )
                    request_timeout = min(request_timeout, remaining)
                with urllib.request.urlopen(
                    request,
                    timeout=request_timeout,
                ) as response:
                    dag_runs = json.load(response).get("dag_runs", [])
            except (OSError, urllib.error.URLError, ValueError) as error:
                raise RuntimeError(
                    f"No se pudieron consultar los DAG Runs de Airflow: {error}"
                ) from error
            active_runs.extend(
                dag_run
                for dag_run in dag_runs
                if (run_id is None or str(dag_run.get("dag_run_id") or "").startswith(run_id_prefix))
                and dag_run.get("state") in {"queued", "running"}
            )
            if expected_batches is not None:
                successful_runs.update(
                    str(dag_run.get("dag_run_id"))
                    for dag_run in dag_runs
                    if dag_run.get("state") == "success"
                )
            if len(dag_runs) < limit:
                break
            offset += len(dag_runs)

        if not active_runs:
            if run_id is None:
                query = urllib.parse.urlencode({
                    "limit": 1,
                    "state": ["queued", "running", "scheduled", "deferred", "up_for_retry", "up_for_reschedule"],
                }, doseq=True)
                request = urllib.request.Request(
                    f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns/~/taskInstances?{query}",
                    headers=headers,
                )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError("Se agotó el plazo de limpieza de Airflow.")
                try:
                    with urllib.request.urlopen(request, timeout=min(2, remaining)) as response:
                        tasks = json.load(response)["task_instances"]
                except (OSError, urllib.error.URLError, ValueError, KeyError) as error:
                    raise RuntimeError(f"No se pudo verificar la limpieza de Airflow: {error}") from error
                if tasks:
                    active_runs = [
                        {"dag_run_id": task["dag_run_id"], "state": "task_only"}
                        for task in tasks
                    ]
            if not active_runs and expected_batches is not None:
                missing = [
                    batch for batch in sorted(expected_batches)
                    if f"iapd_{run_id}_{batch:020d}" not in successful_runs
                ]
                if missing:
                    raise RuntimeError(f"DAG Runs sin éxito para los batches {missing}.")
            if not active_runs:
                if run_id is None:
                    with _DAG_RUN_LOCK:
                        _CANCELLING_RUNS.discard(None)
                return
        if not cancel_pending:
            time.sleep(0.5)
            continue

        for dag_run in active_runs:
            dag_run_id = str(dag_run["dag_run_id"])
            if run_id is None and dag_run_id.startswith("iapd_"):
                with _DAG_RUN_LOCK:
                    _CANCELLING_RUNS.add(dag_run_id[5:].rsplit("_", 1)[0])
            encoded_run_id = urllib.parse.quote(dag_run_id, safe="")
            task_request = urllib.request.Request(
                f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns/"
                f"{encoded_run_id}/taskInstances?limit=100",
                headers=headers,
            )
            try:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        f"Se agotó el plazo de {CANCEL_TIMEOUT_SECONDS} "
                        f"segundos para cancelar los DAG Runs del RUN {run_id}."
                    )
                with urllib.request.urlopen(
                    task_request,
                    timeout=2,
                ) as response:
                    task_instances = json.load(response).get(
                        "task_instances",
                        [],
                    )
            except (OSError, urllib.error.URLError, ValueError) as error:
                raise RuntimeError(
                    f"No se pudieron consultar las tareas de Airflow "
                    f"para {dag_run_id}: {error}"
                ) from error

            for task_instance in task_instances:
                if task_instance.get("state") not in {
                    "queued", "running", "scheduled", "deferred",
                    "up_for_retry", "up_for_reschedule",
                }:
                    continue
                task_id = urllib.parse.quote(
                    str(task_instance.get("task_id") or ""),
                    safe="",
                )
                patch_task = urllib.request.Request(
                    f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns/"
                    f"{encoded_run_id}/taskInstances/{task_id}",
                    data=json.dumps({"new_state": "failed"}).encode("utf-8"),
                    headers=headers,
                    method="PATCH",
                )
                try:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise RuntimeError(
                            f"Se agotó el plazo de {CANCEL_TIMEOUT_SECONDS} "
                            f"segundos para cancelar los DAG Runs del RUN {run_id}."
                        )
                    with urllib.request.urlopen(
                        patch_task,
                        timeout=2,
                    ):
                        pass
                except (OSError, urllib.error.URLError, ValueError) as error:
                    raise RuntimeError(
                        f"No se pudo detener la tarea {task_id} "
                        f"del DAG Run {dag_run_id}: {error}"
                    ) from error

            if dag_run.get("state") == "task_only":
                continue
            patch_dag_run = urllib.request.Request(
                f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns/"
                f"{encoded_run_id}",
                data=json.dumps({"state": "failed"}).encode("utf-8"),
                headers=headers,
                method="PATCH",
            )
            try:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        f"Se agotó el plazo de {CANCEL_TIMEOUT_SECONDS} "
                        f"segundos para cancelar los DAG Runs del RUN {run_id}."
                    )
                with urllib.request.urlopen(
                    patch_dag_run,
                    timeout=2,
                ):
                    pass
            except (OSError, urllib.error.URLError, ValueError) as error:
                raise RuntimeError(
                    f"No se pudo cancelar el DAG Run {dag_run_id}: {error}"
                ) from error

        if run_id is not None:
            return
