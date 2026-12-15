# Autor: Nicolás Druetta.

from __future__ import annotations

import re
import streamlit as st

from app import database, renders
from app import functions_arq
from pathlib import Path
from typing import Any

st.set_page_config(
    page_title="Apache Big Data Lab (Arq)",
    page_icon="assets/icon.png",
    layout="wide",
)

functions_arq.load_custom_arq_css()

system_theme = renders.SYSTEM_THEME_COMPONENT(
    data={},
    default={"dark": None},
    key="system-theme-detector",
    on_dark_change=lambda: None,
)

renders.initialize_state(system_theme)
renders.render_header()
st.divider()
st.subheader("Configuración")
renders.render_config()
st.divider()
st.subheader("Docker Stats")
renders.render_live_indicator("Docker Stats", "live-stats")
functions_arq.render_docker_stats()
st.divider()
st.subheader("Arquitectura")
renders.render_live_indicator("Arquitectura", "live-arq")

ARQ_COMPONENT = st.components.v2.component(
    name="apache_big_data_lab.arq_architecture",
    html=r"""
<div id="arq" class="arq-page">
    <div class="arq-scroll-top" aria-hidden="true">
        <div class="arq-scroll-top-content">
        </div>
    </div>
    <div class="arq-flow">
        <section class="arq-card">
            <div class="arq-card-header">
                <h3>Controller (Python)</h3>
                <p class="arq-stage-status" data-stage-status="controller"></p>
            </div>
            <div class="arq-card-body">
                <p class="arq-subtitle">
                    Coordina el ciclo de ejecución del sistema
                </p>
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-purple">
            <div class="arq-card-header">
                <h3>Alpaca API</h3>
                <p class="arq-stage-status arq-download-status" data-stage-status="alpaca"></p>
            </div>
            <div class="arq-card-body">
                <p class="arq-subtitle">
                    Descarga de datos bursátiles históricos
                </p>
                <strong>
                    <span data-field="downloaded">
                    </span>
                    registros descargados
                </strong>
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-purple">
            <div class="arq-card-header">
                <h3>Memoria</h3>
                <p class="arq-stage-status" data-stage-status="memory"></p>
            </div>
            <div class="arq-card-body">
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
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-purple">
            <div class="arq-card-header">
                <h3>Kafka</h3>
                <p class="arq-stage-status" data-stage-status="kafka"></p>
            </div>
            <div class="arq-card-body">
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
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-green">
            <div class="arq-card-header">
                <h3>Streaming</h3>
                <p class="arq-stage-status" data-stage-status="streaming"></p>
            </div>
            <div class="arq-card-body">
                <p class="arq-subtitle">
                    Reproducción cronológica de eventos históricos
                </p>
                <p>
                    Hora bursátil observada:
                    <span data-field="market_time">
                    </span>
                </p>
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-spark">
            <div class="arq-card-header">
                <h3>Spark</h3>
                <p class="arq-stage-status" data-stage-status="spark"></p>
            </div>
            <div class="arq-card-body">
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
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-green">
            <div class="arq-card-header">
                <h3>Hadoop HDFS</h3>
                <p class="arq-stage-status" data-stage-status="hadoop"></p>
            </div>
            <div class="arq-card-body">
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
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-green">
            <div class="arq-card-header">
                <h3>Parquet</h3>
                <p class="arq-stage-status" data-stage-status="parquet"></p>
            </div>
            <div class="arq-card-body">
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
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-purple">
            <div class="arq-card-header">
                <h3>Airflow</h3>
                <p class="arq-stage-status" data-stage-status="airflow"></p>
            </div>
            <div class="arq-card-body">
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
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-blue">
            <div class="arq-card-header">
                <h3>Pandas</h3>
                <p class="arq-stage-status" data-stage-status="pandas"></p>
            </div>
            <div class="arq-card-body">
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
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card arq-blue">
            <div class="arq-card-header">
                <h3>PostgreSQL</h3>
                <p class="arq-stage-status" data-stage-status="postgresql"></p>
            </div>
            <div class="arq-card-body">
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
            </div>
        </section>
        <div class="arq-arrow">&darr;</div>
        <section class="arq-card">
            <div class="arq-card-header">
                <h3>Streamlit</h3>
                <p class="arq-stage-status" data-stage-status="streamlit"></p>
            </div>
            <div class="arq-card-body">
                <p class="arq-subtitle">
                    Lectura de resultados y actualización de la interfaz
                </p>
                <strong>
                    Información · Gráficos · Preguntas de investigación
                </strong>
                <p class="arq-green">
                    Visualización activa
                </p>
            </div>
        </section>
    </div>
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
</template>""",
    isolate_styles=False,
    js=r"""
export default function ({ parentElement, data }) {
    const flow = parentElement.querySelector(".arq-flow");
    const topScrollbar = parentElement.querySelector(".arq-scroll-top");
    const topScrollbarContent = parentElement.querySelector(
        ".arq-scroll-top-content",
    );
    topScrollbarContent.style.width = flow.scrollWidth + "px";
    topScrollbar.scrollLeft = flow.scrollLeft;
    if (!parentElement.__arqScrollSyncInitialized) {
        topScrollbar.addEventListener("scroll", () => {
            flow.scrollLeft = topScrollbar.scrollLeft;
        });
        flow.addEventListener("scroll", () => {
            topScrollbar.scrollLeft = flow.scrollLeft;
        });
        parentElement.__arqScrollSyncInitialized = true;
    }

    const setText = (field, value) => {
        const element = parentElement.querySelector(
            '[data-field="' + field + '"]',
        );
        if (element) element.textContent = value ?? "-";
    };
    Object.entries(data).forEach(([field, value]) => {
        if (typeof value !== "object") setText(field, value);
    });
    Object.entries(data.stage_statuses || {}).forEach(([stage, status]) => {
        const element = parentElement.querySelector(
            '[data-stage-status="' + stage + '"]',
        );
        if (!element) return;
        element.textContent = status.message;
        element.className = "arq-stage-status"
            + (stage === "alpaca" ? " arq-download-status" : "")
            + (status.class_name ? " " + status.class_name : "");
    });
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

functions_arq.render_architecture(ARQ_COMPONENT)
renders.render_footer()
