# Autor: Nicolás Druetta.

"""Funciones y componente de la página de arquitectura."""

from __future__ import annotations

import http.client
import json
import queue
import re
import socket
import threading
import time

from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import streamlit as st

from app import database, renders

DATA_DIRECTORY = Path(__file__).parent.parent / "data"
DOCKER_SOCKET_PATH = "/var/run/docker.sock"
DOCKER_STATS_HEADERS = (
    "CONTAINER ID",
    "NAME",
    "CPU %",
    "MEM USAGE / LIMIT",
    "MEM %",
    "NET I/O",
    "BLOCK I/O",
    "PIDS",
)
DOCKER_STATS_IDLE_TIMEOUT = 3
DOCKER_STATS_MAX_WORKERS = 11
DOCKER_STATS_REFRESH_SECONDS = 1
_DOCKER_STATS_COLLECTOR_LOCK = threading.Lock()
_DOCKER_STATS_COLLECTOR: _DockerStatsCollector | None = None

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

def _distinct(text: str, pattern: str) -> list[str]:
    """Obtengo valores únicos conservando el orden del log."""

    return list(dict.fromkeys(re.findall(pattern, text)))

def _docker_api_get(
    path: str,
    connection: http.client.HTTPConnection | None = None,
) -> Any:
    """Consulto una ruta de solo lectura de la API del motor Docker."""

    owns_connection = connection is None
    if connection is None:
        connection = _DockerSocketConnection("localhost", timeout=2)
    try:
        connection.request("GET", path, headers={"Host": "docker"})
        response = connection.getresponse()
        body = response.read()
        if response.status != 200:
            raise OSError(f"Docker API respondió {response.status}.")
        return json.loads(body)
    finally:
        if owns_connection:
            connection.close()

def _docker_human_size(value: int, binary: bool = False) -> str:
    """Formateo bytes con unidades compatibles con la salida de Docker."""

    base = 1024 if binary else 1000
    units = ("B", "KiB", "MiB", "GiB", "TiB", "PiB") if binary else (
        "B", "kB", "MB", "GB", "TB", "PB",
    )
    size = max(0, value)
    unit_index = 0
    while size >= base and unit_index < len(units) - 1:
        size /= base
        unit_index += 1
    formatted_size = f"{size:.4g}" if unit_index else str(int(size))
    return f"{formatted_size}{units[unit_index]}"

def _docker_stats_lines(rows: list[tuple[str, ...]]) -> list[str]:
    """Formateo las últimas estadísticas conservando las ocho columnas."""

    formatted_rows = [DOCKER_STATS_HEADERS, *rows]
    widths = [
        max([len(header), *(len(row[index]) for row in formatted_rows[1:])])
        for index, header in enumerate(DOCKER_STATS_HEADERS)
    ]
    return [
        "  ".join(
            value.ljust(widths[index])
            for index, value in enumerate(row)
        ).rstrip()
        for row in formatted_rows
    ]

def _docker_stats_row(
    container: dict[str, Any],
    stats: dict[str, Any],
) -> tuple[str, ...]:
    """Convierto una respuesta real de stats a las columnas de Docker Stats."""

    cpu_stats = stats.get("cpu_stats") or {}
    previous_cpu_stats = stats.get("precpu_stats") or {}
    cpu_usage = cpu_stats.get("cpu_usage") or {}
    previous_cpu_usage = previous_cpu_stats.get("cpu_usage") or {}
    cpu_delta = (
        cpu_usage.get("total_usage", 0)
        - previous_cpu_usage.get("total_usage", 0)
    )
    system_delta = (
        cpu_stats.get("system_cpu_usage", 0)
        - previous_cpu_stats.get("system_cpu_usage", 0)
    )
    online_cpus = cpu_stats.get("online_cpus") or len(
        cpu_usage.get("percpu_usage", []),
    ) or 1
    cpu_percent = (
        cpu_delta / system_delta * online_cpus * 100
        if cpu_delta > 0 and system_delta > 0
        else 0.0
    )

    memory_stats = stats.get("memory_stats") or {}
    memory_detail_stats = memory_stats.get("stats") or {}
    memory_usage = memory_stats.get("usage", 0)
    memory_cache = memory_detail_stats.get(
        "total_inactive_file",
        memory_detail_stats.get("inactive_file", 0),
    )
    memory_usage = max(0, memory_usage - memory_cache)
    memory_limit = memory_stats.get("limit", 0)
    memory_percent = memory_usage / memory_limit * 100 if memory_limit else 0

    network_stats = (stats.get("networks") or {}).values()
    network_input = sum(network.get("rx_bytes", 0) for network in network_stats)
    network_stats = (stats.get("networks") or {}).values()
    network_output = sum(network.get("tx_bytes", 0) for network in network_stats)

    block_stats = stats.get("blkio_stats", {}).get(
        "io_service_bytes_recursive",
    ) or []
    block_input = sum(
        item.get("value", 0)
        for item in block_stats
        if str(item.get("op", "")).lower() == "read"
    )
    block_output = sum(
        item.get("value", 0)
        for item in block_stats
        if str(item.get("op", "")).lower() == "write"
    )

    name = next(iter(container.get("Names") or []), "").lstrip("/")
    return (
        container.get("Id", "")[:12],
        name,
        f"{cpu_percent:.2f}%",
        f"{_docker_human_size(memory_usage, binary=True)} / "
        f"{_docker_human_size(memory_limit, binary=True)}",
        f"{memory_percent:.2f}%",
        f"{_docker_human_size(network_input)} / {_docker_human_size(network_output)}",
        f"{_docker_human_size(block_input)} / {_docker_human_size(block_output)}",
        str((stats.get("pids_stats") or {}).get("current", 0)),
    )

class _DockerSocketConnection(http.client.HTTPConnection):
    """Abro una conexión HTTP local sobre el socket Unix de Docker."""

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(DOCKER_SOCKET_PATH)

class _DockerStatsCollector:
    """Mantengo una sola muestra compartida con consultas concurrentes."""

    def __init__(self) -> None:
        self._stop_event = threading.Event()
        self._state_lock = threading.Lock()
        self._connections: queue.Queue[_DockerSocketConnection] = queue.Queue(
            maxsize=DOCKER_STATS_MAX_WORKERS,
        )
        for _ in range(DOCKER_STATS_MAX_WORKERS):
            self._connections.put(
                _DockerSocketConnection("localhost", timeout=2),
            )
        self._containers: list[dict[str, Any]] = []
        self._rows: dict[str, tuple[str, ...]] = {}
        self._listing_failed = False
        self._last_page_access = time.monotonic()
        self._thread = threading.Thread(
            target=self._run,
            daemon=True,
            name="docker-stats-collector",
        )

    def start(self) -> None:
        """Inicio el recolector compartido en segundo plano."""

        self._thread.start()

    def is_alive(self) -> bool:
        """Indico si el recolector todavía conserva sus recursos."""

        return self._thread.is_alive()

    def touch(self) -> None:
        """Registro que alguna sesión mantiene abierta la página /arq."""

        with self._state_lock:
            if not self._stop_event.is_set():
                self._last_page_access = time.monotonic()

    def stop(self) -> None:
        """Solicito el cierre del ciclo y de las conexiones Docker."""

        self._stop_event.set()

    def snapshot(self) -> list[str]:
        """Devuelvo únicamente la última muestra de cada contenedor."""

        with self._state_lock:
            rows = [
                self._rows.get(
                    container["Id"],
                    self._unavailable_row(container),
                )
                for container in self._containers
            ]
            listing_failed = self._listing_failed
        if listing_failed and not rows:
            rows.append((
                "Docker API",
                "Unavailable",
                "--",
                "--",
                "--",
                "--",
                "--",
                "--",
            ))
        return _docker_stats_lines(rows)

    def _unavailable_row(
        self,
        container: dict[str, Any],
    ) -> tuple[str, ...]:
        """Conservo la fila aunque las métricas de un contenedor no respondan."""

        name = next(iter(container.get("Names") or []), "").lstrip("/")
        return (
            container.get("Id", "")[:12],
            name,
            "--",
            "--",
            "--",
            "--",
            "--",
            "--",
        )

    def _request_json(self, path: str) -> Any:
        """Consulto Docker con una conexión reutilizable del pool."""

        connection = self._connections.get()
        try:
            return _docker_api_get(path, connection)
        except Exception:
            connection.close()
            connection = _DockerSocketConnection("localhost", timeout=2)
            raise
        finally:
            self._connections.put(connection)

    def _collect_cycle(self, executor: ThreadPoolExecutor) -> None:
        """Actualizo todos los contenedores sin ciclos superpuestos."""

        try:
            containers = self._request_json("/containers/json")
            containers = [
                container
                for container in containers
                if (container.get("Labels") or {}).get(
                    "com.docker.compose.project"
                ) == "iapd"
            ]
        except Exception:
            with self._state_lock:
                containers = list(self._containers)
                self._listing_failed = True
                self._rows = {
                    container["Id"]: self._unavailable_row(container)
                    for container in containers
                }
            return
        if self._stop_event.is_set():
            return

        with self._state_lock:
            previous_rows = self._rows
            self._containers = containers
            self._rows = {
                container["Id"]: previous_rows.get(
                    container["Id"],
                    self._unavailable_row(container),
                )
                for container in containers
            }
            self._listing_failed = False

        futures = {
            executor.submit(
                self._request_json,
                f"/containers/{container['Id']}/stats?stream=false",
            ): container
            for container in containers
        }
        latest_rows: dict[str, tuple[str, ...]] = {}
        for future in as_completed(futures):
            container = futures[future]
            try:
                latest_rows[container["Id"]] = _docker_stats_row(
                    container,
                    future.result(),
                )
            except Exception:
                latest_rows[container["Id"]] = self._unavailable_row(container)

        with self._state_lock:
            self._containers = containers
            self._rows = latest_rows
            self._listing_failed = False

    def _run(self) -> None:
        """Consulto cada segundo y cierro al finalizar el RUN o /arq."""

        executor = ThreadPoolExecutor(
            max_workers=DOCKER_STATS_MAX_WORKERS,
            thread_name_prefix="docker-stats",
        )
        try:
            while not self._stop_event.is_set():
                cycle_started = time.monotonic()
                self._collect_cycle(executor)
                with self._state_lock:
                    page_is_open = (
                        time.monotonic() - self._last_page_access
                        < DOCKER_STATS_IDLE_TIMEOUT
                    )
                if not page_is_open:
                    break
                wait_seconds = max(
                    0,
                    DOCKER_STATS_REFRESH_SECONDS
                    - (time.monotonic() - cycle_started),
                )
                if self._stop_event.wait(wait_seconds):
                    break
        finally:
            self._stop_event.set()
            executor.shutdown(wait=True, cancel_futures=True)
            while True:
                try:
                    self._connections.get_nowait().close()
                except queue.Empty:
                    break

def _get_docker_stats_collector() -> _DockerStatsCollector:
    """Obtengo el único recolector compartido entre sesiones de /arq."""

    global _DOCKER_STATS_COLLECTOR
    with _DOCKER_STATS_COLLECTOR_LOCK:
        if (
            _DOCKER_STATS_COLLECTOR is None
            or not _DOCKER_STATS_COLLECTOR.is_alive()
        ):
            _DOCKER_STATS_COLLECTOR = _DockerStatsCollector()
            _DOCKER_STATS_COLLECTOR.start()
        _DOCKER_STATS_COLLECTOR.touch()
        return _DOCKER_STATS_COLLECTOR

def _stop_docker_stats_collector() -> None:
    """Solicito la liberación del recolector compartido."""

    with _DOCKER_STATS_COLLECTOR_LOCK:
        collector = _DOCKER_STATS_COLLECTOR
    if collector is not None:
        collector.stop()

def _last_int(text: str, pattern: str) -> int:
    """Obtengo el último contador confirmado de un log."""

    values = [int(value) for value in re.findall(pattern, text)]
    return values[-1] if values else 0

def _read_log(run_id: str | None, suffix: str) -> str:
    """Leo el log completo de una etapa."""

    if not run_id:
        return ""
    path = DATA_DIRECTORY / "runs" / f"{run_id}_{suffix}"
    try:
        return path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return ""

def _render_docker_stats_periodically() -> None:
    """Actualizo la consola de Docker Stats durante un RUN activo."""

    controller = renders.load_page_module("01_python_controller")
    if not controller.get_run_snapshot().get("is_active"):
        _stop_docker_stats_collector()
        st.rerun(scope="app")
    lines = _get_docker_stats_collector().snapshot()
    with st.container(key="arq-docker-stats"):
        renders.LOG_CONSOLE_COMPONENT(
            data={"lines": lines},
            height=250,
            key="arq-docker-stats-console",
        )

_render_docker_stats_fragment = st.fragment(
    _render_docker_stats_periodically,
    run_every="1s",
)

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
    partition_counts = {str(index): None for index in range(3)}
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
    counters = renders.functions.get_postgresql_counters(
        DATA_DIRECTORY / "runs" / f"{run_id}_08_postgresql_log.txt"
        if run_id
        else None,
    )
    downloaded = int(snapshot.get("downloaded_event_count") or 0)
    published_match = re.findall(r"\| total=(\d+)", kafka_log)
    published = int(published_match[-1]) if published_match else 0
    processed_values = re.findall(r"LOAD \|.*?registros=(\d+)", spark_log)
    analyzed_values = re.findall(r"registros_nuevos=(\d+)", pandas_log)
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
            active_message=(
                "Esperando el primer microbatch"
                if spark_active and not processed_values
                else "Escuchando Kafka"
            ),
            active_class=(
                "arq-status-idle"
                if spark_active and not processed_values
                else "arq-status-running"
            ),
        ),
        "spark": _stage_status(
            "spark", run_id, run_status, run_active, end_reason,
            spark_active or bool(spark_log),
            not spark_active and bool(spark_log),
            active_message=(
                "Esperando el primer microbatch"
                if spark_active and not processed_values
                else "Consulta activa"
            ),
            active_class=(
                "arq-status-idle"
                if spark_active and not processed_values
                else "arq-status-running"
            ),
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
        "run_id": run_id or "--",
        "run_status": run_status if run_id else "--",
        "heartbeat": renders.format_presentation_timestamp(
            snapshot.get("last_heartbeat")
        ) if snapshot.get("last_heartbeat") else "--",
        "elapsed": renders.format_elapsed_time(
            snapshot.get("started_at"), snapshot.get("ended_at")
        ) if snapshot.get("started_at") else "--",
        "stage_statuses": stage_statuses,
        "downloaded": downloaded if run_id else "--",
        "published": published if published_match else "--",
        "pending": max(0, downloaded - published) if published_match else "--",
        "publish_percent": min(100, published / max(1, downloaded) * 100),
        "batches": (
            len(re.findall(r"KAFKA \| lote=", kafka_log))
            if kafka_log
            else "--"
        ),
        "partitions": [
            {"name": f"Partition {partition}", "events": count}
            for partition, count in partition_counts.items()
        ],
        "market_time": renders.format_presentation_timestamp(
            snapshot.get("market_timestamp")
        ) if snapshot.get("market_timestamp") else "--",
        "processed": int(processed_values[-1]) if processed_values else "--",
        "hdfs_batches": hadoop_batches if hadoop_log else "--",
        "parquet_batches": parquet_batches if hadoop_log else "--",
        "airflow_tasks": airflow_finished if airflow_log else "--",
        "postgres_connection": (
            "Observada"
            if counters["events"] > 0 or counters["updates"] > 0
            else "--"
        ),
        "postgres_tables": (
            "market_metrics, market_answers"
            if counters["events"] > 0 or counters["updates"] > 0
            else "--"
        ),
        "postgres_operations": (
            f"{counters['events']} / {counters['updates']}"
            if postgres_started
            else "--"
        ),
        "postgres_records": (
            counters["total"] if postgres_started else "--"
        ),
        "analyzed": int(analyzed_values[-1]) if analyzed_values else "--",
        "symbols": (
            len(analysis.get("metrics", [])) if analysis is not None else "--"
        ),
        "correlations": (
            len(analysis.get("answers", [])) if analysis is not None else "--"
        ),
        "postgres": counters,
        "workers": workers,
        "worker_count": (
            len(cluster["workers"]) if cluster["workers"] else "--"
        ),
        "executor_count": (
            len(cluster["executors"]) if cluster["executors"] else "--"
        ),
        "task_count": len(cluster["tasks"]) if cluster["tasks"] else "--",
        "stages": "\n".join(cluster["stages"]) or "--",
        "microbatch": (
            max(0, len(re.findall(r"LOAD \|", spark_log)) - 1)
            if re.search(r"LOAD \|", spark_log)
            else "--"
        ),
        "stream_state": "Activo" if spark_active else "--",
        "spark_work": "ETL + EDA",
        "spark_nodes": "Driver / Workers",
    }
    st.session_state.arq_snapshot_data = data
    return data

def _stage_status(
    stage: str,
    run_id: str | None,
    run_status: str,
    run_active: bool,
    end_reason: str,
    started: bool,
    completed: bool = False,
    active_message: str = "En ejecución",
    active_class: str = "arq-status-running",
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
        return {"message": active_message, "class_name": active_class}
    return {"message": "Esperando etapa", "class_name": "arq-status-idle"}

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
    """Muestro y actualizo la arquitectura cada tres segundos."""

    architecture_component(
        data=_snapshot_data(),
        key="arq-architecture",
        width="stretch",
    )
    if not renders.is_run_periodic_refresh_active():
        st.rerun(scope="app")

_render_architecture_periodically = st.fragment(
    render_architecture,
    run_every="3s",
)

def render_architecture(architecture_component: Any) -> None:
    """Conservo la última arquitectura y la actualizo solo durante un RUN."""

    _render_architecture_periodically(architecture_component)

def _watch_run_state_periodically() -> None:
    """Detecto desde esta sesión los cambios de estado iniciados en otra página."""

    controller = renders.load_page_module("01_python_controller")
    streaming = renders.load_page_module("02_alpaca_stream")
    controller.configure_streaming_module(streaming)
    run_active = bool(controller.get_run_snapshot().get("is_active"))
    previous_state = st.session_state.get("arq_run_active")
    st.session_state["arq_run_active"] = run_active
    if previous_state is not None and previous_state != run_active:
        st.session_state.pop("arq_snapshot_data", None)
        st.rerun(scope="app")

_run_state_watch_fragment = st.fragment(
    _watch_run_state_periodically,
    run_every="1s",
)

def watch_run_state() -> None:
    """Mantengo la sesión de Arquitectura sincronizada con el RUN global."""

    _run_state_watch_fragment()

def render_docker_stats() -> None:
    """Muestro y actualizo Docker Stats solo durante un RUN activo."""

    controller = renders.load_page_module("01_python_controller")
    run_is_active = bool(
        controller.get_run_snapshot().get("is_active")
    )
    if (
        run_is_active
        and not st.session_state.get("start_pending", False)
    ):
        _render_docker_stats_fragment()
        return
    _stop_docker_stats_collector()
    with _DOCKER_STATS_COLLECTOR_LOCK:
        collector = _DOCKER_STATS_COLLECTOR
    lines = collector.snapshot() if collector is not None else _docker_stats_lines([])
    with st.container(key="arq-docker-stats"):
        renders.LOG_CONSOLE_COMPONENT(
            data={"lines": lines},
            height=250,
            key="arq-docker-stats-console",
        )
