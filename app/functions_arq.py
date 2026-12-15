# Autor: Nicolás Druetta.

"""Funciones y componente de la página de arquitectura."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import streamlit as st

from app import database, renders

DATA_DIRECTORY = Path(__file__).parent.parent / "data"

def _read_log(run_id: str | None, suffix: str) -> str:
    """Leo el log completo de una etapa."""

    if not run_id:
        return ""
    path = DATA_DIRECTORY / "runs" / f"{run_id}_{suffix}"
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return ""

def _last_int(text: str, pattern: str) -> int:
    """Obtengo el último contador confirmado de un log."""

    values = [int(value) for value in re.findall(pattern, text)]
    return values[-1] if values else 0

def _distinct(text: str, pattern: str) -> list[str]:
    """Obtengo valores únicos conservando el orden del log."""

    return list(dict.fromkeys(re.findall(pattern, text)))

def _stage_status(
    stage: str,
    run_id: str | None,
    run_status: str,
    run_active: bool,
    end_reason: str,
    started: bool,
    completed: bool = False,
) -> dict[str, str]:
    """Determino el estado visible de una etapa a partir del RUN y su actividad."""

    if not run_id:
        return {"message": "Esperando ejecución", "class_name": "arq-status-idle"}
    if run_status == "Error":
        error_stage = end_reason.removeprefix("error_")
        stage_names = {
            "controller": "Controller",
            "pipeline": "Controller",
            "alpaca": "Alpaca API",
            "kafka": "Kafka",
            "streaming": "Kafka",
            "spark": "Spark",
            "hadoop": "Hadoop HDFS",
            "airflow": "Airflow",
            "pandas": "Pandas",
            "postgresql": "PostgreSQL",
        }
        cause = stage_names.get(error_stage)
        message = (
            f"Interrumpida por error de {cause}"
            if cause
            else "Interrumpida por error del pipeline"
        )
        return {"message": message, "class_name": "arq-status-error"}
    if run_status == "Completado":
        return {"message": "Finalizada correctamente", "class_name": "arq-status-idle"}
    if run_status == "Detenido":
        return {"message": "Detenida por el usuario", "class_name": "arq-status-idle"}
    if stage == "alpaca" and completed:
        return {"message": "Descarga finalizada", "class_name": "arq-status-idle"}
    if run_active and started:
        return {"message": "En ejecución", "class_name": "arq-status-running"}
    return {"message": "Esperando etapa", "class_name": "arq-status-idle"}

def _cluster_state(spark_log: str) -> dict[str, Any]:
    """Obtengo Workers, Executors, Stages y Tasks observados por Spark."""

    workers = _distinct(spark_log, r"(SPARK WORKER \d+|SPARK EXECUTOR)")
    executors = _distinct(spark_log, r"executor=([^ |]+)")
    stages = _distinct(spark_log, r"\| stage=(\d+)")
    task_ids = _distinct(spark_log, r"\| tasks=([^ |]+)")
    tasks = [
        task_id
        for value in task_ids
        if value and value != "-"
        for task_id in value.split(",")
    ]
    return {
        "workers": workers,
        "executors": executors,
        "stages": stages,
        "tasks": tasks,
    }

def _snapshot_data() -> dict[str, Any]:
    """Leo el estado real del RUN y preparo datos para el componente."""

    cached_data = st.session_state.get("arq_snapshot_data")
    if (
        not renders.is_run_periodic_refresh_active()
        and isinstance(cached_data, dict)
    ):
        return cached_data

    controller = renders.load_page_module("01_python_controller")
    streaming = renders.load_page_module("02_alpaca_stream")
    controller.configure_streaming_module(streaming)
    snapshot = controller.get_run_snapshot()
    run_id = snapshot.get("run_id")
    run_active = bool(snapshot.get("is_active"))
    controller_log = _read_log(run_id, "01_python_controller_log.txt")
    alpaca_log = _read_log(run_id, "02_alpaca_stream_log.txt")
    kafka_log = _read_log(run_id, "03_apache_kafka_log.txt")
    spark_log = _read_log(run_id, "04_apache_spark_log.txt")
    hadoop_log = _read_log(run_id, "05_apache_hadoop_log.txt")
    airflow_log = _read_log(run_id, "06_apache_airflow_log.txt")
    pandas_log = _read_log(run_id, "07_pandas_log.txt")
    analysis = st.session_state.get("analysis_data")
    if analysis is None:
        analysis = database.get_market_analysis(run_id)
        if not run_active:
            st.session_state.analysis_data = analysis
    partition_counts = {str(index): 0 for index in range(3)}
    partition_lines = re.findall(r"particiones=([^ |]+)", kafka_log)
    if partition_lines:
        for item in partition_lines[-1].split(","):
            if ":" in item:
                partition, count = item.split(":", 1)
                partition_counts[partition] = int(count)
    cluster = _cluster_state(spark_log)
    workers = [
        {
            "name": worker,
            "executor": (
                cluster["executors"][index]
                if index < len(cluster["executors"])
                else "No observado"
            ),
            "task": (
                cluster["tasks"][index]
                if index < len(cluster["tasks"])
                else "Sin tarea observada"
            ),
        }
        for index, worker in enumerate(cluster["workers"])
    ]
    if not workers:
        workers = [{
            "name": "No observado",
            "executor": "No observado",
            "task": "Sin tarea observada",
        }]
    counters = renders.functions.get_postgresql_counters(
        DATA_DIRECTORY / "runs" / f"{run_id}_08_postgresql_log.txt"
        if run_id
        else None,
    )
    downloaded = int(snapshot.get("downloaded_event_count") or 0)
    published = _last_int(kafka_log, r"\| total=(\d+)")
    run_status = snapshot.get("status") or "Listo para ejecutar"
    end_reason = str(snapshot.get("end_reason") or "")

    spark_module = renders.load_page_module("04_apache_spark")
    spark_active = spark_module.has_active_query()
    hadoop_batches = len(re.findall(r"HADOOP \| etapa finalizada", hadoop_log))
    parquet_batches = len(re.findall(r"HADOOP \| Parquet almacenado", hadoop_log))
    airflow_started = len(re.findall(r"AIRFLOW \| tarea iniciada", airflow_log))
    airflow_finished = len(re.findall(r"AIRFLOW \| tarea finalizada", airflow_log))
    analyzed_batches = len(re.findall(r"PANDAS \| análisis actualizado", pandas_log))
    pandas_started = (
        "Pandas iniciado" in controller_log
        or "PARQUET | lectura HDFS confirmada" in pandas_log
        or analyzed_batches > 0
    )
    postgres_started = (
        "PostgreSQL iniciado" in controller_log
        or counters["events"] > 0
        or counters["updates"] > 0
    )
    alpaca_status = str(snapshot.get("status") or "")
    alpaca_finished = (
        "DATA | finalizado: Completado" in alpaca_log
        or alpaca_status in {"Completado", "Finalizando"}
    )
    stage_statuses = {
        "controller": _stage_status(
            "controller", run_id, run_status, run_active, end_reason,
            bool(run_id), run_status == "Completado",
        ),
        "alpaca": _stage_status(
            "alpaca", run_id, run_status, run_active, end_reason,
            alpaca_status not in {"", "Listo para ejecutar"} or downloaded > 0,
            alpaca_finished,
        ),
        "memory": _stage_status(
            "memory", run_id, run_status, run_active, end_reason,
            downloaded > 0 or published > 0,
            downloaded > 0 and published >= downloaded,
        ),
        "kafka": _stage_status(
            "kafka", run_id, run_status, run_active, end_reason,
            published > 0,
            downloaded > 0 and published >= downloaded,
        ),
        "streaming": _stage_status(
            "streaming", run_id, run_status, run_active, end_reason,
            spark_active or bool(spark_log),
            not spark_active and bool(spark_log),
        ),
        "spark": _stage_status(
            "spark", run_id, run_status, run_active, end_reason,
            spark_active or bool(spark_log),
            not spark_active and bool(spark_log),
        ),
        "hadoop": _stage_status(
            "hadoop", run_id, run_status, run_active, end_reason,
            "HADOOP | inicio almacenamiento" in hadoop_log or hadoop_batches > 0,
            hadoop_batches > 0,
        ),
        "parquet": _stage_status(
            "parquet", run_id, run_status, run_active, end_reason,
            parquet_batches > 0,
            parquet_batches > 0,
        ),
        "airflow": _stage_status(
            "airflow", run_id, run_status, run_active, end_reason,
            airflow_started > 0,
            airflow_started > 0 and airflow_finished >= airflow_started,
        ),
        "pandas": _stage_status(
            "pandas", run_id, run_status, run_active, end_reason,
            pandas_started,
            analyzed_batches > 0,
        ),
        "postgresql": _stage_status(
            "postgresql", run_id, run_status, run_active, end_reason,
            postgres_started,
            counters["events"] > 0 or counters["updates"] > 0,
        ),
        "streamlit": _stage_status(
            "streamlit", run_id, run_status, run_active, end_reason,
            bool(run_id), run_status == "Completado",
        ),
    }

    data = {
        "run_id": run_id,
        "stage_statuses": stage_statuses,
        "downloaded": downloaded,
        "published": published,
        "pending": max(0, downloaded - published),
        "publish_percent": min(100, published / max(1, downloaded) * 100),
        "batches": len(re.findall(r"KAFKA \| lote=", kafka_log)),
        "partitions": [
            {"name": f"Partition {partition}", "events": count}
            for partition, count in partition_counts.items()
        ],
        "market_time": renders.format_presentation_timestamp(
            snapshot.get("market_timestamp")
        ),
        "processed": _last_int(spark_log, r"LOAD \|.*?registros=(\d+)"),
        "hdfs_batches": hadoop_batches,
        "parquet_batches": parquet_batches,
        "airflow_tasks": airflow_finished,
        "analyzed": _last_int(pandas_log, r"registros_nuevos=(\d+)"),
        "symbols": len(analysis.get("metrics", [])),
        "correlations": len(analysis.get("answers", [])),
        "postgres": counters,
        "workers": workers,
        "worker_count": len(cluster["workers"]),
        "executor_count": len(cluster["executors"]),
        "task_count": len(cluster["tasks"]),
        "stages": "\n".join(cluster["stages"]) or "No observado",
        "microbatch": max(0, len(re.findall(r"LOAD \|", spark_log)) - 1),
    }
    st.session_state.arq_snapshot_data = data
    return data

def load_custom_arq_css() -> None:
    """Cargo los estilos generales y los de arquitectura."""

    assets_directory = Path(__file__).parent.parent / "assets"
    css_custom = (assets_directory / "custom.css").read_text(encoding="utf-8")
    css_arq = (assets_directory / "custom_arq.css").read_text(encoding="utf-8")
    st.markdown(
        f"<style>\n{css_custom}\n{css_arq}\n</style>",
        unsafe_allow_html=True,
    )

def render_architecture(architecture_component: Any) -> None:
    """Muestro y actualizo la arquitectura cada segundo."""

    architecture_component(
        data=_snapshot_data(),
        key="arq-architecture",
        width="stretch",
    )
    if not renders.is_run_periodic_refresh_active():
        st.rerun(scope="app")

_render_architecture_periodically = st.fragment(
    render_architecture,
    run_every="1s",
)

def render_architecture(architecture_component: Any) -> None:
    """Conservo la última arquitectura y la actualizo solo durante un RUN."""

    if st.session_state.get("run_periodic_refresh_active", False):
        _render_architecture_periodically(architecture_component)
    else:
        architecture_component(
            data=_snapshot_data(),
            key="arq-architecture",
            width="stretch",
        )
