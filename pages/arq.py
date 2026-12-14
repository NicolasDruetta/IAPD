# Autor: Nicolás Druetta.

"""Página Streamlit de arquitectura y ejecución del laboratorio."""

from __future__ import annotations

import re
import streamlit as st

from app import database, renders
from pathlib import Path
from typing import Any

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

ARQ_COMPONENT = st.components.v2.component(
    name="apache_big_data_lab.arq_architecture",
    html=r"""
<div id="arq" class="arq-page">
    <h2 class="arq-title">
        Arquitectura y ejecución en tiempo real
    </h2>
    <p class="arq-muted arq-reference">
        Datos del sistema durante la ejecución; sin reproducción artificial.
    </p>
    <div class="arq-meta">
        <div class="arq-meta-card">
            <span>
                RUN ID
            </span>
            <b data-field="run_id">
            </b>
        </div>
        <div class="arq-meta-card">
            <span>
                Fecha de mercado
            </span>
            <b data-field="historical_date">
            </b>
        </div>
        <div class="arq-meta-card">
            <span>
                Estado
            </span>
            <b data-field="status">
            </b>
        </div>
    </div>
    <div class="arq-notice arq-error" data-field="error_notice">
    </div>
    <div class="arq-notice arq-info" data-field="execution_notice">
    </div>
    <section class="arq-card">
        <h3>
            Controller — Python
        </h3>
        <p class="arq-subtitle">
            Coordina el ciclo de ejecución del sistema
        </p>
        <p class="arq-green">
            RUN activo:
            <span data-field="active_text">
            </span>
            · Heartbeat persistido
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-purple">
        <h3>
            Alpaca
        </h3>
        <p class="arq-subtitle">
            Descarga de datos bursátiles históricos
        </p>
        <strong>
            <span data-field="downloaded">
            </span>
            registros descargados
        </strong>
        <p data-field="download_status">
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-purple">
        <h3>
            Memoria — Buffer de datos
        </h3>
        <p class="arq-subtitle">
            Almacena temporalmente los eventos descargados
        </p>
        <div class="arq-progress">
            <i data-field="progress">
            </i>
        </div>
        <div class="arq-split">
            <span class="arq-green">
                <span data-field="published">
                </span>
                publicados
            </span>
            <span class="arq-amber">
                <span data-field="pending">
                </span>
                pendientes
            </span>
        </div>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-purple">
        <h3>
            Apache Kafka
        </h3>
        <p class="arq-subtitle">
            Publicación y distribución de eventos
        </p>
        <div class="arq-nested">
            <b>
                Topic — Datos bursátiles
            </b>
            <div class="arq-grid-3" data-partitions>
            </div>
        </div>
        <p class="arq-green">
            <span data-field="published">
            </span>
            eventos publicados ·
            <span data-field="batches">
            </span>
            lotes confirmados
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-green">
        <h3>
            Streaming — Stream Replay
        </h3>
        <p class="arq-subtitle">
            Reproducción cronológica de eventos históricos
        </p>
        <p>
            Hora bursátil observada:
            <span data-field="market_time">
            </span>
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-spark">
        <h3>
            Apache Spark — Structured Streaming
        </h3>
        <p class="arq-subtitle">
            Procesamiento distribuido mediante microbatches
        </p>
        <div class="arq-nested">
            <h4>
                Micro-batch
                <span data-field="microbatch">
                </span>
            </h4>
            <p class="arq-muted">
                Particiones de la etapa actual
            </p>
            <div class="arq-grid-8">
                <div>
                    P1
                </div>
                <div>
                    P2
                </div>
                <div>
                    P3
                </div>
                <div>
                    P4
                </div>
                <div>
                    P5
                </div>
                <div>
                    P6
                </div>
                <div>
                    P7
                </div>
                <div>
                    P8
                </div>
            </div>
        </div>
        <div class="arq-spark-layout">
            <div class="arq-driver">
                <h4>
                    Driver
                </h4>
                <p class="arq-subtitle">
                    Coordina la aplicación de Spark
                </p>
                <div class="arq-process">
                    <b>
                        SparkSession
                    </b>
                    <small>
                        Interfaz de alto nivel
                    </small>
                </div>
                <div class="arq-process">
                    <b>
                        SparkContext
                    </b>
                    <small>
                        Conexión con el clúster
                    </small>
                </div>
                <div class="arq-process">
                    <b>
                        Job
                    </b>
                    <small>
                        Trabajo solicitado por una acción
                    </small>
                </div>
                <div class="arq-process">
                    <b>
                        DAG Scheduler
                    </b>
                    <small>
                        Dependencias y Stages
                    </small>
                </div>
                <div class="arq-process">
                    <b>
                        DAG de Stages
                    </b>
                    <div class="arq-log" data-field="stages">
                    </div>
                </div>
                <div class="arq-process">
                    <b>
                        Task Scheduler
                    </b>
                    <small>
                        Asignación según recursos disponibles
                    </small>
                </div>
                <div class="arq-process">
                    <b>
                        Scheduler Backend
                    </b>
                    <small>
                        Envío de Tasks a Executors
                    </small>
                </div>
            </div>
            <div class="arq-manager">
                <h4>
                    Cluster Manager
                </h4>
                <b>
                    Spark Master
                </b>
                <p class="arq-muted">
                    Workers observados:
                    <span data-field="worker_count">
                    </span>
                    <br>
                    Executors observados:
                    <span data-field="executor_count">
                    </span>
                    <br>
                    Cores verificables: No disponible
                </p>
            </div>
        </div>
        <div class="arq-workers" data-workers>
        </div>
        <p class="arq-amber">
            Tasks observadas:
            <span data-field="task_count">
            </span>
            · asignación física Core/Thread no disponible en el estado persistido.
        </p>
        <p class="arq-muted">
            Registros procesados:
            <span data-field="processed">
            </span>
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-green">
        <h3>
            Hadoop HDFS
        </h3>
        <p class="arq-subtitle">
            Almacenamiento distribuido de los resultados de Spark
        </p>
        <strong>
            <span data-field="hdfs_batches">
            </span>
            fragmentos confirmados
        </strong>
        <p class="arq-green">
            Escrituras verificadas en HDFS
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-green">
        <h3>
            Apache Parquet
        </h3>
        <p class="arq-subtitle">
            Formato de los archivos almacenados en HDFS
        </p>
        <strong>
            <span data-field="parquet_batches">
            </span>
            archivos Parquet confirmados
        </strong>
        <p class="arq-green">
            Registros escritos:
            <span data-field="processed">
            </span>
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-purple">
        <h3>
            Apache Airflow
        </h3>
        <p class="arq-subtitle">
            Orquestación posterior a la disponibilidad de Parquet
        </p>
        <strong>
            <span data-field="airflow_tasks">
            </span>
            tareas finalizadas
        </strong>
        <p class="arq-green">
            Dependencias y estados reales del DAG
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-blue">
        <h3>
            Pandas
        </h3>
        <p class="arq-subtitle">
            Lectura, agregación y análisis estadístico
        </p>
        <strong>
            <span data-field="symbols">
            </span>
            símbolos ·
            <span data-field="correlations">
            </span>
            correlaciones
        </strong>
        <p class="arq-green">
            Registros analizados:
            <span data-field="analyzed">
            </span>
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card arq-blue">
        <h3>
            PostgreSQL
        </h3>
        <p class="arq-subtitle">
            Persistencia de métricas y resultados estadísticos
        </p>
        <strong>
            <span data-field="postgres_metrics">
            </span>
            métricas ·
            <span data-field="postgres_answers">
            </span>
            respuestas ·
            <span data-field="postgres_updates">
            </span>
            actualizaciones
        </strong>
        <p class="arq-green">
            Persistencia observada en el log
        </p>
    </section>
    <div class="arq-arrow">
        ↓
    </div>
    <section class="arq-card">
        <h3>
            Streamlit
        </h3>
        <p class="arq-subtitle">
            Lectura de resultados y actualización de la interfaz
        </p>
        <strong>
            Información · Gráficos · Preguntas de investigación
        </strong>
        <p class="arq-green">
            Visualización activa
        </p>
    </section>
</div>
<template data-worker-template>
    <div class="arq-worker">
        <h4 class="worker-name">
        </h4>
        <p class="arq-subtitle">
            Nodo de procesamiento
        </p>
        <div class="arq-thread-pool">
            <b>
                Executor
            </b>
            <span class="executor-name">
            </span>
            <strong>
                Thread Pool
            </strong>
            <div class="arq-slots">
                <div class="arq-slot">
                    <b>
                        Thread / Slot
                    </b>
                    <span class="task-name">
                    </span>
                    <small>
                        Estado observado en logs
                    </small>
                </div>
            </div>
        </div>
        <div class="arq-core">
            <b>
                Core
            </b>
            <small>
                Referencia conceptual
            </small>
        </div>
    </div>
</template>
""",
    isolate_styles=False,
    js=r"""
export default function ({ parentElement, data }) {
    const setText = (field, value) => {
        const element = parentElement.querySelector(
            '[data-field="' + field + '"]',
        );
        if (element) element.textContent = value ?? "-";
    };
    Object.entries(data).forEach(([field, value]) => {
        if (typeof value !== "object") setText(field, value);
    });
    const status = parentElement.querySelector('[data-field="status"]');
    if (status) {
        status.className = data.status_style || "";
    }
    const errorNotice = parentElement.querySelector(
        '[data-field="error_notice"]',
    );
    if (errorNotice) {
        errorNotice.hidden = !data.error_text;
    }
    setText("active_text", data.active ? "sí" : "no");
    setText(
        "download_status",
        data.active ? "Descarga en curso" : "Último estado persistido",
    );
    setText("postgres_metrics", data.postgres?.metrics ?? 0);
    setText("postgres_answers", data.postgres?.answers ?? 0);
    setText("postgres_updates", data.postgres?.updates ?? 0);
    const progress = parentElement.querySelector(
        '[data-field="progress"]',
    );
    if (progress) progress.style.width = (data.publish_percent ?? 0) + "%";

    const partitions = parentElement.querySelector("[data-partitions]");
    partitions.replaceChildren();
    (data.partitions || []).forEach((partition) => {
        const element = document.createElement("div");
        element.innerHTML = "<b>" + partition.name + "</b><span>"
            + Number(partition.events).toLocaleString("es-AR")
            + " eventos</span>";
        partitions.appendChild(element);
    });

    const workers = parentElement.querySelector("[data-workers]");
    const template = parentElement.querySelector("[data-worker-template]");
    workers.replaceChildren();
    (data.workers || []).forEach((worker) => {
        const fragment = template.content.cloneNode(true);
        fragment.querySelector(".worker-name").textContent = worker.name;
        fragment.querySelector(".executor-name").textContent = worker.executor;
        fragment.querySelector(".task-name").textContent = worker.task;
        workers.appendChild(fragment);
    });
    return () => {};
}
""",
);

st.set_page_config(
    page_title="Apache Big Data Lab",
    page_icon="assets/icon.png",
    layout="wide",
)

renders.load_custom_css(); renders.load_arq_css()
system_theme = renders.SYSTEM_THEME_COMPONENT(
    data={},
    default={"dark": None},
    key="system-theme-detector",
    on_dark_change=lambda: None,
)
renders.initialize_state(system_theme)
renders.render_header()
st.divider()

def render_architecture() -> None:
    """Muestro la arquitectura y la actualizo sin recargar toda la página."""

    ARQ_COMPONENT(data=_snapshot_data(), key="arq-architecture", width="stretch")

render_architecture = st.fragment(render_architecture, run_every="1s")
render_architecture()
renders.render_footer()
