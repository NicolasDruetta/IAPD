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
        <div class="arq-row arq-row-top">
            <section class="arq-card arq-controller">
                <div class="arq-card-header">
                    <h3>
                        Controller (Python)
                    </h3>
                    <p class="arq-subtitle">
                        Coordina la ejecución
                    </p>
                    <p class="arq-stage-status" data-stage-status="controller">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Controllers <b>1 por RUN</b></span>
                            <span>Supervisores <b>1 por RUN</b></span>
                            <span>Threads <b>1</b></span>
                            <span>Supervisión <b>1s</b></span>
                        </div>
                    </div>
                    <p>
                        RUN ID:
                        <span data-field="run_id">
                            --
                        </span>
                    </p>
                    <p>
                        Estado del RUN:
                        <span data-field="run_status">
                            --
                        </span>
                    </p>
                    <p>
                        Heartbeat:
                        <span data-field="heartbeat">
                            --
                        </span>
                    </p>
                    <p>
                        Tiempo transcurrido:
                        <span data-field="elapsed">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-purple arq-alpaca">
                <div class="arq-card-header">
                    <h3>
                        Alpaca API
                    </h3>
                    <p class="arq-subtitle">
                        Descarga histórica
                    </p>
                    <p class="arq-stage-status arq-download-status" data-stage-status="alpaca">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Workers HTTP <b>6</b></span>
                            <span>Threads <b>1 descarga + hasta 6 HTTP</b></span>
                            <span>Ventana <b>1 min</b></span>
                            <span>Lote descargado <b>Variable; sin máximo</b></span>
                        </div>
                    </div>
                    <p>
                        Cliente HTTP:
                        <span data-field="http_client">
                            --
                        </span>
                    </p>
                    <p>
                        Símbolos:
                        <span data-field="symbols_requested">
                            --
                        </span>
                    </p>
                    <p>
                        TRADE / QUOTE:
                        <span data-field="event_types">
                            --
                        </span>
                    </p>
                    <p>
                        Registros descargados:
                        <span data-field="downloaded">
                            --
                        </span>
                    </p>
                    <p>
                        Solicitudes HTTP:
                        <span data-field="http_requests">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-purple arq-memory">
                <div class="arq-card-header">
                    <h3>
                        Memoria
                    </h3>
                    <p class="arq-subtitle">
                        Buffer temporal
                    </p>
                    <p class="arq-stage-status" data-stage-status="memory">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Colas <b>2</b></span>
                            <span>Cola de lotes <b>4 lotes</b></span>
                            <span>Cola de resultados <b>1 elemento</b></span>
                            <span>Lotes y eventos <b>Tamaño variable</b></span>
                        </div>
                    </div>
                    <p>
                        Cola de lotes:
                        <span data-field="batch_queue">
                            --
                        </span>
                    </p>
                    <p>
                        Eventos publicados:
                        <span data-field="published">
                            --
                        </span>
                    </p>
                    <p>
                        Eventos pendientes:
                        <span data-field="pending">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-purple arq-kafka">
                <div class="arq-card-header">
                    <h3>
                        Kafka
                    </h3>
                    <p class="arq-subtitle">
                        Publicación de eventos
                    </p>
                    <p class="arq-stage-status" data-stage-status="kafka">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Brokers <b>1</b></span>
                            <span>Producers <b>1</b></span>
                            <span>Topics / particiones <b>1 (iapd-market-events) / 3</b></span>
                            <span>Replicación <b>1</b></span>
                            <span>Lote publicado <b>Variable; por segundo bursátil</b></span>
                            <span>Memoria del broker <b>768 MiB</b></span>
                        </div>
                    </div>
                    <p>
                        Producer:
                        <span data-field="producer">
                            --
                        </span>
                    </p>
                    <p>
                        Broker:
                        <span data-field="broker">
                            --
                        </span>
                    </p>
                    <p>
                        Topic:
                        <span data-field="topic">
                            --
                        </span>
                    </p>
                    <div class="arq-grid-3" data-partitions>
                    </div>
                    <p>
                        Lotes confirmados:
                        <span data-field="batches">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-green arq-streaming">
                <div class="arq-card-header">
                    <h3>
                        Streaming
                    </h3>
                    <p class="arq-subtitle">
                        Reproducción cronológica
                    </p>
                    <p class="arq-stage-status" data-stage-status="streaming">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Consumidores / queries <b>1 por RUN</b></span>
                        </div>
                    </div>
                    <p>
                        Flujo de eventos:<br />
                        <span data-field="stream_state">
                            --
                        </span>
                    </p>
                    <p>
                        Hora bursátil:
                        <span data-field="market_time">
                            --
                        </span>
                    </p>
                    <p>
                        Eventos consumidos:
                        <span data-field="consumed">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-spark arq-spark-summary">
                <div class="arq-card-header">
                    <h3>
                        Spark
                    </h3>
                    <p class="arq-subtitle">
                        Procesamiento distribuido
                    </p>
                    <p class="arq-stage-status" data-stage-status="spark">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Driver <b>1</b></span>
                            <span>Master <b>1</b></span>
                            <span>Workers <b>2</b></span>
                            <span>Executors <b>Hasta 2 configurados</b></span>
                            <span>Cores por Worker <b>1</b></span>
                            <span>Cores por Executor <b>1</b></span>
                            <span>Tasks simultáneas máximas <b>2</b></span>
                            <span>Particiones Kafka <b>3</b></span>
                            <span>Particiones Shuffle <b>2</b></span>
                            <span>Memoria Driver <b>1 GiB</b></span>
                            <span>Memoria Executor <b>512 MiB</b></span>
                            <span>Microbatch <b>Variable; sin máximo</b></span>
                        </div>
                    </div>
                    <p>
                        Microbatch:
                        <span data-field="microbatch">
                            --
                        </span>
                    </p>
                    <p>
                        ETL + EDA:
                        <span data-field="spark_work">
                            --
                        </span>
                    </p>
                    <p>
                        Driver / Workers:
                        <span data-field="spark_nodes">
                            --
                        </span>
                    </p>
                </div>
            </section>
        </div>
        <div class="arq-spark-connector" aria-hidden="true">
            <span class="arq-connector-start"></span>
            <span class="arq-connector-horizontal"></span>
            <span class="arq-connector-end"></span>
        </div>
        <section class="arq-spark-detail">
            <h3>
                Spark — estructura interna
            </h3>
            <div class="arq-card-config arq-spark-config">
                <strong>Configuración</strong>
                <div class="arq-config-grid">
                    <span>Capacidad: Workers <b>2 × 1 core</b></span>
                    <span>Capacidad: Executors <b>Hasta 2 × 1 core</b></span>
                    <span>Tasks simultáneas máximas <b>2</b></span>
                    <span>Actividad efectiva <b>Se muestra en las métricas</b></span>
                </div>
            </div>
            <div class="arq-spark-microbatch">
                <b>
                    Microbatch
                    <span data-field="microbatch">
                        --
                    </span>
                    · Particiones
                </b>
                <div class="arq-grid-3 arq-spark-partitions">
                    <div>
                        --
                    </div>
                    <div>
                        --
                    </div>
                    <div>
                        --
                    </div>
                </div>
            </div>
            <div class="arq-spark-layout">
                <div class="arq-driver">
                    <h4>
                        Driver
                    </h4>
                    <p class="arq-subtitle">
                        Coordina la aplicación Spark
                    </p>
                    <div class="arq-component-config">
                        Driver <b>1</b> · Memoria <b>1 GiB</b> · Thread Pool <b>--</b>
                    </div>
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
                            Jobs
                        </b>
                        <small data-field="spark_jobs">
                            --
                        </small>
                    </div>
                    <div class="arq-process">
                        <b>
                            DAG Scheduler
                        </b>
                        <small>
                            Dependencias entre Stages
                        </small>
                    </div>
                    <div class="arq-process">
                        <b>
                            Task Scheduler
                        </b>
                        <small>
                            Planificación de Tasks
                        </small>
                    </div>
                    <div class="arq-process">
                        <b>
                            Scheduler Backend
                        </b>
                        <small>
                            Envío a Executors
                        </small>
                    </div>
                </div>
                <div class="arq-manager">
                    <h4>
                        Cluster Manager
                    </h4>
                    <p class="arq-subtitle">
                        Administra los recursos del clúster
                    </p>
                    <div class="arq-component-config">
                        Master <b>1</b> · Shuffle partitions <b>2</b>
                    </div>
                    <b>
                        Spark Master
                    </b>
                    <p>
                        Workers:
                        <span data-field="worker_count">
                            --
                        </span>
                    </p>
                    <p>
                        Executors:
                        <span data-field="executor_count">
                            --
                        </span>
                    </p>
                    <p>
                        Cores:
                        <span data-field="spark_cores">
                            --
                        </span>
                    </p>
                    <div class="arq-stage-diagram" aria-label="Últimos DAG de Stages">
                        <b>
                            Últimos DAG de Stages
                        </b>
                        <div
                            class="arq-stage-badges"
                            data-field="stages"
                            role="list"
                            aria-label="Stages detectados"
                        >
                        </div>
                    </div>
                </div>
                <div class="arq-workers" data-workers>
                </div>
            </div>
            <br />
            <p>
                Tasks:
                <span data-field="task_count">
                    --
                </span>
            </p>
            <p>
                Cores asignados:
                <span data-field="spark_cores">
                    --
                </span>
            </p>
            <p>
                Registros procesados:
                <span data-field="processed">
                    --
                </span>
            </p>
        </section>
        <div class="arq-detail-link" aria-hidden="true">
            <span class="arq-connector-start"></span>
            <span class="arq-connector-horizontal"></span>
            <span class="arq-connector-end"></span>
        </div>
        <div class="arq-row arq-row-bottom">
            <section class="arq-card arq-green arq-hadoop">
                <div class="arq-card-header">
                    <h3>
                        Hadoop HDFS
                    </h3>
                    <p class="arq-subtitle">
                        Almacenamiento distribuido
                    </p>
                    <p class="arq-stage-status" data-stage-status="hadoop">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>NameNodes <b>1</b></span>
                            <span>DataNodes <b>1</b></span>
                            <span>Replicación <b>1</b></span>
                        </div>
                    </div>
                    <p>
                        NameNode:
                        <span data-field="namenode">
                            --
                        </span>
                    </p>
                    <p>
                        DataNode:
                        <span data-field="datanode">
                            --
                        </span>
                    </p>
                    <p>
                        Directorio del RUN:
                        <span data-field="hdfs_run_directory">
                            --
                        </span>
                    </p>
                    <p>
                        Lotes verificados:
                        <span data-field="hdfs_batches">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-green arq-parquet">
                <div class="arq-card-header">
                    <h3>
                        Parquet
                    </h3>
                    <p class="arq-subtitle">
                        Formato columnar
                    </p>
                    <p class="arq-stage-status" data-stage-status="parquet">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Formato <b>Parquet</b></span>
                            <span>Particionamiento <b>batch_id en la ruta HDFS</b></span>
                            <span>Archivos por microbatch <b>Variable</b></span>
                        </div>
                    </div>
                    <p>
                        Archivos por microbatch:<br />
                        <span data-field="parquet_per_batch">
                            --
                        </span>
                    </p>
                    <p>
                        Esquema de datos:<br />
                        <span data-field="parquet_schema">
                            --
                        </span>
                    </p>
                    <p>
                        Archivos confirmados:
                        <span data-field="parquet_batches">
                            --
                        </span>
                    </p>
                    <p>
                        Registros escritos:
                        <span data-field="processed">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-purple arq-airflow">
                <div class="arq-card-header">
                    <h3>
                        Airflow
                    </h3>
                    <p class="arq-subtitle">
                        Orquestación de tareas
                    </p>
                    <p class="arq-stage-status" data-stage-status="airflow">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Schedulers <b>1</b></span>
                            <span>Executor <b>LocalExecutor</b></span>
                            <span>DAGs / tareas por DAG <b>1 / 2</b></span>
                            <span>Parallelism <b>1</b></span>
                            <span>Max Active Runs <b>1</b></span>
                            <span>Max Active Tasks Per DAG <b>1</b></span>
                            <span>Reintentos <b>2</b></span>
                        </div>
                    </div>
                    <p>
                        Scheduler:
                        <span data-field="airflow_scheduler">
                            --
                        </span>
                    </p>
                    <p>
                        DAG / DAG Runs:
                        <span data-field="airflow_dag_runs">
                            --
                        </span>
                    </p>
                    <p>
                        Queued / Running:
                        <span data-field="airflow_active">
                            --
                        </span>
                    </p>
                    <p>
                        Success / Failed:
                        <span data-field="airflow_results">
                            --
                        </span>
                    </p>
                    <p>
                        Tasks:
                        <span data-field="airflow_tasks">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-blue arq-pandas">
                <div class="arq-card-header">
                    <h3>
                        Pandas
                    </h3>
                    <p class="arq-subtitle">
                        Análisis de datos
                    </p>
                    <p class="arq-stage-status" data-stage-status="pandas">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Análisis simultáneos <b>Hasta 1 por DAG</b></span>
                            <span>Lotes por tarea <b>1</b></span>
                            <span>Métricas por símbolo <b>6</b></span>
                            <span>Análisis de correlación <b>2</b></span>
                        </div>
                    </div>
                    <p>
                        Lectura de Parquet:
                        <span data-field="pandas_parquet">
                            --
                        </span>
                    </p>
                    <p>
                        DataFrame:
                        <span data-field="pandas_dataframe">
                            --
                        </span>
                    </p>
                    <p>
                        Agregaciones:
                        <span data-field="symbols">
                            --
                        </span>
                    </p>
                    <p>
                        Correlaciones:
                        <span data-field="correlations">
                            --
                        </span>
                    </p>
                    <p>
                        Registros analizados:
                        <span data-field="analyzed">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-blue arq-postgresql">
                <div class="arq-card-header">
                    <h3>
                        PostgreSQL
                    </h3>
                    <p class="arq-subtitle">
                        Persistencia de resultados
                    </p>
                    <p class="arq-stage-status" data-stage-status="postgresql">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Servidores <b>1</b></span>
                            <span>Tablas <b>2</b></span>
                            <span>Persistencias simultáneas <b>Hasta 1 por DAG</b></span>
                        </div>
                    </div>
                    <p>
                        Conexión:
                        <span data-field="postgres_connection">
                            --
                        </span>
                    </p>
                    <p>
                        Tablas:
                        <span data-field="postgres_tables">
                            --
                        </span>
                    </p>
                    <p>
                        INSERT / UPDATE:
                        <span data-field="postgres_operations">
                            --
                        </span>
                    </p>
                    <p>
                        Registros persistidos:
                        <span data-field="postgres_records">
                            --
                        </span>
                    </p>
                </div>
            </section>
            <section class="arq-card arq-streamlit">
                <div class="arq-card-header">
                    <h3>
                        Streamlit
                    </h3>
                    <p class="arq-subtitle">
                        Visualización
                    </p>
                    <p class="arq-stage-status" data-stage-status="streamlit">
                    </p>
                </div>
                <div class="arq-card-body">
                    <div class="arq-card-config">
                        <strong>Configuración</strong>
                        <div class="arq-config-grid">
                            <span>Servicio Streamlit <b>1</b></span>
                            <span>Consolas <b>8</b></span>
                            <span>Gráficos <b>2</b></span>
                            <span>Docker Stats <b>1s durante RUN</b></span>
                            <span>Arquitectura <b>3s durante RUN</b></span>
                            <span>Consola Controller <b>1s durante RUN</b></span>
                            <span>Otras consolas / gráficos <b>3s durante RUN</b></span>
                        </div>
                    </div>
                    <p>
                        Consolas:
                        <span data-field="streamlit_consoles">
                            --
                        </span>
                    </p>
                    <p>
                        Gráficos:
                        <span data-field="streamlit_charts">
                            --
                        </span>
                    </p>
                    <p>
                        Estadísticas:
                        <span data-field="streamlit_stats">
                            --
                        </span>
                    </p>
                    <p>
                        Resultados:
                        <span data-field="streamlit_results">
                            --
                        </span>
                    </p>
                </div>
            </section>
        </div>
    </div>
</div>
<template data-worker-template>
    <div class="arq-worker">
        <h4 class="worker-name">--</h4>
        <p class="arq-subtitle">Nodo de procesamiento</p>
        <div class="arq-component-config">Worker cores <b>1</b> · Memoria <b>768 MiB</b></div>
        <div class="arq-thread-pool">
            <b>Executor</b>
            <span class="executor-name">--</span>
            <div class="arq-component-config">Cores <b>1</b> · Memoria <b>512 MiB</b> · Tasks simultáneas <b>1 por Executor</b></div>
            <strong>Thread Pool</strong>
            <div class="arq-slots">
                <div class="arq-slot">
                    <b>Tareas activas</b>
                    <span class="task-name">--</span>
                    <small class="task-status">--</small>
                </div>
            </div>
        </div>
        <div class="arq-core">
            <b>Slots del Executor</b>
            <small>--</small>
        </div>
    </div>
</template>
""",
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
        const onTopScroll = () => {
            flow.scrollLeft = topScrollbar.scrollLeft;
        };
        const onFlowScroll = () => {
            topScrollbar.scrollLeft = flow.scrollLeft;
        };
        topScrollbar.addEventListener("scroll", onTopScroll);
        flow.addEventListener("scroll", onFlowScroll);
        parentElement.__arqScrollSyncListeners = {
            flow,
            onFlowScroll,
            onTopScroll,
            topScrollbar,
        };
        parentElement.__arqScrollSyncInitialized = true;
    }

    const setText = (field, value) => {
        const elements = parentElement.querySelectorAll(
            '[data-field="' + field + '"]',
        );
        elements.forEach((element) => {
            element.textContent = value ?? "--";
        });
    };
    Object.entries(data).forEach(([field, value]) => {
        if (typeof value !== "object") setText(field, value);
    });
    parentElement.querySelectorAll(".arq-card-body > p").forEach((row) => {
        const fields = [...row.querySelectorAll("[data-field]")];
        if (!fields.length) return;
        const hideRow = fields.every((field) => {
            const value = field.textContent.trim();
            return !value || value === "--";
        });
        row.hidden = hideRow;
        row.style.display = hideRow ? "none" : "";
    });
    const stageList = parentElement.querySelector(
        '[data-field="stages"]',
    );
    stageList.replaceChildren();
    (data.stages?.length ? [...data.stages].reverse() : ["--"]).forEach((stage) => {
        const badge = document.createElement("span");
        badge.className = "arq-stage-badge";
        badge.setAttribute("role", "listitem");
        badge.textContent = stage;
        stageList.appendChild(badge);
    });
    const stageDiagram = stageList.closest(".arq-stage-diagram");
    if (stageDiagram) {
        stageDiagram.hidden = !data.stages?.length;
        stageDiagram.style.display = data.stages?.length ? "" : "none";
    }
    parentElement.querySelectorAll(".arq-process [data-field]").forEach((field) => {
        const process = field.closest(".arq-process");
        const value = field.textContent.trim();
        const hideProcess = !value || value === "--";
        process.hidden = hideProcess;
        process.style.display = hideProcess ? "none" : "";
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
        const eventCount = partition.events == null
            ? "--"
            : Number(partition.events).toLocaleString("es-AR");
        element.innerHTML = "<b>" + partition.name + "</b><span>"
            + eventCount + " eventos</span>";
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
        fragment.querySelector(".task-status").textContent = worker.task_status;
        const taskSlot = fragment.querySelector(".arq-slot");
        const coreSlots = fragment.querySelector(".arq-core");
        taskSlot.hidden = !worker.live;
        taskSlot.style.display = worker.live ? "" : "none";
        coreSlots.hidden = !worker.live;
        coreSlots.style.display = worker.live ? "" : "none";
        coreSlots.querySelector("small").textContent = worker.slot_usage;
        workers.appendChild(fragment);
    });
    return () => {
        const listeners = parentElement.__arqScrollSyncListeners;
        if (listeners) {
            listeners.topScrollbar.removeEventListener("scroll", listeners.onTopScroll);
            listeners.flow.removeEventListener("scroll", listeners.onFlowScroll);
            parentElement.__arqScrollSyncListeners = null;
            parentElement.__arqScrollSyncInitialized = false;
        }
    };
}
""",
);

functions_arq.render_architecture(ARQ_COMPONENT)
functions_arq.watch_run_state()
st.divider()
renders.render_footer()
