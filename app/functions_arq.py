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

def _execution_notice(snapshot: dict[str, Any]) -> str:
    """Construyo el resumen de la ejecución activa o de la última ejecución."""

    if snapshot.get("is_active"):
        elapsed_text = renders.format_elapsed_time(snapshot.get("started_at"))
        return (
            "Stream en tiempo real activo. "
            f"Tiempo de ejecución: {elapsed_text}. "
            "Mostrando los datos confirmados hasta este momento."
        )
    started_at = snapshot.get("started_at")
    ended_at = snapshot.get("ended_at") or started_at
    started_text = renders.format_presentation_timestamp(started_at)
    elapsed_text = renders.format_elapsed_time(started_at, ended_at)
    status = snapshot.get("status") or "Listo"
    if status == "Error":
        status_text = "Finalizado con error."
    elif status == "Detenido" and snapshot.get("end_reason") == "manual_stop":
        status_text = "Detenido manualmente."
    elif status == "Completado":
        status_text = "Finalizado correctamente."
    else:
        status_text = f"{status}."
    return (
        f"Datos de la última ejecución: {started_text}. "
        f"Duración: {elapsed_text}. {status_text} "
        f"Fecha de mercado: {snapshot.get('historical_date') or '-'}. "
        f"RUN ID: {snapshot.get('run_id') or '-'}"
    )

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

    controller = renders.load_page_module("01_python_controller")
    streaming = renders.load_page_module("02_alpaca_stream")
    controller.configure_streaming_module(streaming)
    snapshot = controller.get_run_snapshot()
    run_id = snapshot.get("run_id")
    kafka_log = _read_log(run_id, "03_apache_kafka_log.txt")
    spark_log = _read_log(run_id, "04_apache_spark_log.txt")
    hadoop_log = _read_log(run_id, "05_apache_hadoop_log.txt")
    airflow_log = _read_log(run_id, "06_apache_airflow_log.txt")
    pandas_log = _read_log(run_id, "07_pandas_log.txt")
    analysis = st.session_state.get("analysis_data")
    if analysis is None:
        analysis = database.get_market_analysis(run_id)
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
    return {
        "run_id": run_id or "-",
        "historical_date": snapshot.get("historical_date") or "-",
        "status": "Ejecutando" if snapshot.get("is_active") else snapshot.get("status", "Listo"),
        "status_style": (
            "arq-running"
            if snapshot.get("is_active")
            else "arq-error"
            if snapshot.get("status") == "Error"
            else "arq-stopped"
            if snapshot.get("status") == "Detenido"
            else "arq-success"
        ),
        "error_text": " ".join(str(snapshot.get("error") or "").split()),
        "execution_notice": _execution_notice(snapshot),
        "active": bool(snapshot.get("is_active")),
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
        "hdfs_batches": len(re.findall(r"HADOOP \| etapa finalizada", hadoop_log)),
        "parquet_batches": len(re.findall(r"HADOOP \| Parquet almacenado", hadoop_log)),
        "airflow_tasks": len(re.findall(r"AIRFLOW \| tarea finalizada", airflow_log)),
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

render_architecture = st.fragment(render_architecture, run_every="1s")
