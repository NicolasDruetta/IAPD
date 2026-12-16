# Autor: Nicolás Druetta.

import importlib.util
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from app import functions
from datetime import datetime, timedelta, timezone
from pathlib import Path
from pyspark import SparkContext
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (col,count,from_json)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from typing import Any, Callable
from zoneinfo import ZoneInfo

_BATCH_WRITTEN_CALLBACK: Callable[[str, int, DataFrame], bool] | None = None
_FATAL_ERROR_CALLBACK: Callable[[str, str], None] | None = None
_RUN_STATES: dict[str, dict[str, Any]] = {}
_SPARK_ERROR: str | None = None
_SPARK_LOCK = threading.RLock()
_SPARK_SESSION: SparkSession | None = None
_STARTING_RUNS: set[str] = set()

EVENT_SCHEMA = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("received_at", StringType(), True),
        StructField("timestamp", StringType(), False),
        StructField("symbol", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("price", DoubleType(), True),
        StructField("size", DoubleType(), True),
        StructField("bid_price", DoubleType(), True),
        StructField("bid_size", DoubleType(), True),
        StructField("ask_price", DoubleType(), True),
        StructField("ask_size", DoubleType(), True),
    ]
)
HDFS_ROOT = os.getenv("HDFS_ROOT", "/iapd/runs")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")
KAFKA_BOOTSTRAP_SERVERS = (
    os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092").strip()
    or "kafka:9092"
)
KAFKA_STARTING_OFFSET_LOOKBACK_SECONDS = 5
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "iapd-market-events")
PRESENTATION_TIMEZONE = ZoneInfo("America/Argentina/Cordoba")
SPARK_APP_NAME = "Apache Big Data Lab"
SPARK_BLOCK_MANAGER_PORT = os.getenv("SPARK_BLOCK_MANAGER_PORT", "4042")
SPARK_DRIVER_HOST = os.getenv("SPARK_DRIVER_HOST", "spark-driver")
SPARK_DRIVER_PORT = os.getenv("SPARK_DRIVER_PORT", "4041")
SPARK_MASTER = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
SPARK_UI_URL = os.getenv("SPARK_UI_URL", "http://localhost:4040").rstrip("/")
SPARK_UI_REQUEST_TIMEOUT_SECONDS = 0.75

def configure_failure_callback(
    callback: Callable[[str, str], None] | None,
) -> None:
    """Registro el callback único para errores fatales del RUN."""

    global _FATAL_ERROR_CALLBACK
    _FATAL_ERROR_CALLBACK = callback

def configure_batch_written_callback(
    callback: Callable[[str, int, DataFrame], bool] | None,
) -> None:
    """Registro la coordinación del Controller posterior a Parquet."""

    global _BATCH_WRITTEN_CALLBACK
    _BATCH_WRITTEN_CALLBACK = callback

class _DownstreamStageFailure(RuntimeError):
    """Indica que el Controller ya registró un fallo de otra etapa."""

def _load_hadoop_module() -> Any:
    """Cargo el módulo de verificación HDFS sin mezclarlo con Spark."""

    path = Path(__file__).with_name("05_apache_hadoop.py")
    spec = importlib.util.spec_from_file_location("iapd_hadoop", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def _hdfs_path_exists(path: str) -> bool:
    """Consulto la existencia real de una ruta HDFS desde Spark."""

    spark = _SPARK_SESSION
    if spark is None:
        return False
    jvm = spark.sparkContext._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    return bool(fs.exists(jvm.org.apache.hadoop.fs.Path(path)))

def _hdfs_rename(source: str, target: str) -> None:
    """Publico el fragmento solo después de completar la escritura temporal."""

    spark = _SPARK_SESSION
    if spark is None:
        raise RuntimeError("Spark no está disponible para publicar en HDFS.")
    jvm = spark.sparkContext._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(spark.sparkContext._jsc.hadoopConfiguration())
    if not fs.rename(jvm.org.apache.hadoop.fs.Path(source), jvm.org.apache.hadoop.fs.Path(target)):
        raise RuntimeError(f"HDFS no pudo publicar {source} en {target}.")

def _notify_fatal_error(run_id: str, error: str) -> None:
    """Notifico una sola vez un error que impide continuar el RUN."""

    with _SPARK_LOCK:
        state = _RUN_STATES.get(run_id)
        if state is None or state.get("failure_reported"):
            return
        state["failure_reported"] = True
    if _FATAL_ERROR_CALLBACK is not None:
        _FATAL_ERROR_CALLBACK(run_id, error)

def _spark_ui_json(path: str) -> Any:
    """Leo una respuesta puntual de la API REST nativa de Spark UI."""

    try:
        request = urllib.request.Request(f"{SPARK_UI_URL}{path}")
        with urllib.request.urlopen(
            request,
            timeout=SPARK_UI_REQUEST_TIMEOUT_SECONDS,
        ) as response:
            return json.load(response)
    except (OSError, ValueError, urllib.error.URLError):
        return None

def _completed_stage_keys(application_id: str) -> set[tuple[int, int]]:
    """Obtengo los stages terminados que expone la Spark UI."""

    encoded_application_id = urllib.parse.quote(application_id, safe="")
    stages = _spark_ui_json(
        f"/api/v1/applications/{encoded_application_id}/stages?status=complete"
    )
    if not isinstance(stages, list):
        return set()
    return {
        (int(stage["stageId"]), int(stage.get("attemptId", 0)))
        for stage in stages
        if isinstance(stage, dict) and "stageId" in stage
    }

def _worker_label(host: str) -> str:
    """Identifico el Worker por el hostname real informado por Spark."""

    normalized_host = host.lower()
    if "spark-worker-1" in normalized_host:
        return "Spark Worker 1"
    if "spark-worker-2" in normalized_host:
        return "Spark Worker 2"
    if host:
        return "Spark Executor"
    return "Spark Executor"

def _task_record_count(task: dict[str, Any]) -> tuple[int, bool]:
    """Obtengo registros solo cuando Spark expone una métrica de tarea."""

    metrics = task.get("taskMetrics")
    if not isinstance(metrics, dict):
        return 0, False
    for metric_name in ("inputMetrics", "outputMetrics"):
        metric = metrics.get(metric_name)
        if isinstance(metric, dict) and isinstance(metric.get("recordsRead"), int):
            return int(metric["recordsRead"]), True
        if isinstance(metric, dict) and isinstance(metric.get("recordsWritten"), int):
            return int(metric["recordsWritten"]), True
    return 0, False

def _append_worker_task_logs(
    run_id: str,
    batch_id: int,
    spark: SparkSession,
) -> None:
    """Registro resúmenes reales de tareas terminadas en los Workers."""

    application_id = str(spark.sparkContext.applicationId)
    with _SPARK_LOCK:
        state = _RUN_STATES.get(run_id)
        if state is None:
            return
        observed_stages = state.setdefault("observed_stage_keys", set())
        baseline_stages = set(observed_stages)
    stage_keys = _completed_stage_keys(application_id)
    new_stage_keys = stage_keys - baseline_stages
    if not new_stage_keys:
        with _SPARK_LOCK:
            state = _RUN_STATES.get(run_id)
            if state is not None:
                state["observed_stage_keys"].update(stage_keys)
        return
    encoded_application_id = urllib.parse.quote(application_id, safe="")
    summaries: dict[tuple[str, int, str, str, str], dict[str, Any]] = {}
    fetched_stage_keys: set[tuple[int, int]] = set()
    for stage_id, attempt_id in sorted(new_stage_keys):
        tasks = _spark_ui_json(
            "/api/v1/applications/"
            f"{encoded_application_id}/stages/{stage_id}/{attempt_id}/taskList"
            "?length=10000"
        )
        if not isinstance(tasks, list):
            continue
        fetched_stage_keys.add((stage_id, attempt_id))
        for task in tasks:
            if not isinstance(task, dict):
                continue
            host = str(task.get("host") or "")
            executor_id = str(task.get("executorId") or "-")
            status = str(task.get("status") or "UNKNOWN")
            key = (_worker_label(host), stage_id, executor_id, host, status)
            summary = summaries.setdefault(
                key,
                {"task_ids": [], "records": 0, "has_records": False},
            )
            task_id = task.get("taskId")
            if task_id is not None:
                summary["task_ids"].append(str(task_id))
            records, has_records = _task_record_count(task)
            summary["records"] += records
            summary["has_records"] |= has_records
    for (worker, stage_id, executor_id, host, status), summary in sorted(
        summaries.items()
    ):
        task_id_values = summary["task_ids"]
        if len(task_id_values) > 12:
            task_ids = (
                ",".join(task_id_values[:6])
                + ",...,"
                + ",".join(task_id_values[-6:])
                + f" (+{len(task_id_values) - 12})"
            )
        else:
            task_ids = ",".join(task_id_values)
        message = (
            f"{worker} | TASK | batch_id={batch_id} | stage={stage_id} | "
            f"tasks={task_ids or '-'} | executor={executor_id} | "
            f"host={host or '-'} | estado={status}"
        )
        if summary["has_records"]:
            message += f" | registros={summary['records']}"
        functions.append_console_log(run_id, "spark", message)
    with _SPARK_LOCK:
        state = _RUN_STATES.get(run_id)
        if state is not None:
            state["observed_stage_keys"].update(fetched_stage_keys)

def get_checkpoint(run_id: str | None) -> dict[str, Any] | None:
    """Leo el checkpoint estructurado de un RUN."""

    if run_id is None:
        return None
    path = DATA_DIRECTORY / "runs" / f"{run_id}_01_python_controller_info.jsonl"
    if not path.exists():
        return None
    checkpoint = None
    try:
        with path.open(encoding="utf-8") as info_file:
            for line in info_file:
                record = json.loads(line)
                if record.get("record_type") == "spark_checkpoint":
                    checkpoint = record
        return checkpoint
    except (OSError, json.JSONDecodeError):
        return None

def get_spark_session() -> SparkSession | None:
    """Obtengo una única SparkSession distribuida reutilizable."""

    global _SPARK_ERROR, _SPARK_SESSION
    with _SPARK_LOCK:
        if _SPARK_SESSION is None:
            existing_session = (
                SparkSession._instantiatedSession
                or SparkSession._activeSession
            )
            if existing_session is not None:
                _SPARK_SESSION = existing_session
        if _SPARK_SESSION is not None:
            try:
                is_stopped = _SPARK_SESSION.sparkContext._jsc.sc().isStopped()
            except Exception as error:
                _SPARK_ERROR = f"No se pudo consultar Spark: {error}"
                return _SPARK_SESSION
            else:
                if not is_stopped:
                    return _SPARK_SESSION
                reset_spark_runtime()
        try:
            builder = (
                SparkSession.builder
                .master(SPARK_MASTER)
                .appName(SPARK_APP_NAME)
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.hadoop.fs.defaultFS", HDFS_URI)
                .config("spark.executorEnv.HADOOP_USER_NAME", "hdfs")
            )
            spark_jars = ",".join(
                str(path)
                for path in Path("/opt/spark-jars").glob("*.jar")
            )
            if spark_jars:
                builder = builder.config("spark.jars", spark_jars)
            if SPARK_MASTER.startswith("spark://"):
                builder = (
                    builder
                    .config("spark.driver.host", SPARK_DRIVER_HOST)
                    .config("spark.driver.bindAddress", "0.0.0.0")
                    .config("spark.driver.port", SPARK_DRIVER_PORT)
                    .config("spark.blockManager.port", SPARK_BLOCK_MANAGER_PORT)
                    .config("spark.executor.cores", "1")
                    .config("spark.cores.max", "2")
                    .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1g"))
                    .config("spark.driver.maxResultSize", "128m")
                    .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "512m"))
                    .config("spark.executor.memoryOverhead", "256m")
                )
            _SPARK_SESSION = builder.getOrCreate()
            _SPARK_SESSION.sparkContext.setLogLevel("WARN")
        except Exception as error:
            _SPARK_ERROR = f"No se pudo iniciar Spark: {error}"
        return _SPARK_SESSION

def has_active_query(run_id: str | None = None) -> bool:
    """Compruebo las queries y notifico las que terminan inesperadamente."""

    with _SPARK_LOCK:
        queries = [
            (current_run_id, state, state.get("query"))
            for current_run_id, state in _RUN_STATES.items()
            if state.get("query") is not None
            and (run_id is None or current_run_id == run_id)
        ]
    for current_run_id, state, query in queries:
        try:
            if query.isActive:
                return True
            if state.get("stopping"):
                continue
            query_error = query.exception()
            failure_message = (
                f"Structured Streaming termin\u00f3 inesperadamente: {query_error}"
                if query_error is not None
                else (
                    "Structured Streaming termin\u00f3 inesperadamente sin informar "
                    "una excepci\u00f3n."
                )
            )
        except Exception as error:
            if state.get("stopping"):
                continue
            failure_message = (
                f"No se pudo comprobar el estado de Structured Streaming: {error}"
            )
        functions.append_console_log(
            current_run_id,
            "spark",
            f"ERROR | Structured Streaming | {failure_message}",
        )
        _notify_fatal_error(current_run_id, failure_message)
    return False

def reset_spark_runtime() -> None:
    """Libero una sesión cuyo gateway JVM dejó de responder."""

    global _SPARK_ERROR, _SPARK_SESSION
    gateway = getattr(SparkContext, "_gateway", None)
    session = _SPARK_SESSION
    _SPARK_SESSION = None
    _SPARK_ERROR = None
    try:
        if session is not None:
            session.stop()
    except Exception:
        pass
    SparkSession._instantiatedSession = None
    SparkSession._activeSession = None
    try:
        if gateway is not None:
            gateway.shutdown()
    except Exception:
        pass
    SparkContext._gateway = None
    SparkContext._jvm = None
    SparkContext._active_spark_context = None

def process_batch(run_id: str, data_frame: DataFrame, batch_id: int) -> None:
    """Proceso un microbatch distribuido y escribo su fragmento Parquet."""

    spark_context = _SPARK_SESSION.sparkContext if _SPARK_SESSION is not None else None
    if spark_context is not None:
        spark_context.setJobGroup(
            run_id,
            f"IAPD RUN {run_id} batch {batch_id}",
            interruptOnCancel=True,
        )
    input_frame = data_frame.persist()
    processed_frame = None
    with _SPARK_LOCK:
        state = _RUN_STATES.get(run_id)
        if state is not None:
            if state.get("last_batch_id") is not None and batch_id < state["last_batch_id"]:
                raise RuntimeError(f"El batch {batch_id} es anterior al último confirmado.")
            state["foreach_batch_thread_id"] = threading.get_ident()
    try:
        input_count = input_frame.count()
        if not input_count:
            return
        functions.append_console_log(
            run_id,
            "spark",
            f"SPARK DRIVER | EXTRACT | batch_id={batch_id} | eventos={input_count} | origen=Kafka",
        )
        valid_frame = input_frame.where(
            col("run_id").isNotNull()
            & col("timestamp").isNotNull()
            & col("symbol").isNotNull()
            & col("event_type").isin("TRADE", "QUOTE")
        )
        valid_count = valid_frame.count()
        processed_frame = valid_frame.dropDuplicates([
            "run_id", "timestamp", "symbol", "event_type", "price", "size",
            "bid_price", "bid_size", "ask_price", "ask_size",
        ]).persist()
        processed_count = processed_frame.count()
        trade_count = processed_frame.where(
            col("event_type") == "TRADE"
        ).count()
        quote_count = processed_frame.where(
            col("event_type") == "QUOTE"
        ).count()
        symbol_count = processed_frame.select("symbol").distinct().count()
        if processed_count and (
            _BATCH_WRITTEN_CALLBACK is None
            or not _BATCH_WRITTEN_CALLBACK(run_id, batch_id, processed_frame)
        ):
            raise _DownstreamStageFailure(
                f"El Controller rechazó la escritura del batch {batch_id}."
            )
        with _SPARK_LOCK:
            state = _RUN_STATES[run_id]
            if state.get("last_batch_id") != batch_id:
                state["input_events"] += input_count
                state["processed_events"] += processed_count
                state["invalid_events"] += input_count - valid_count
                state["duplicate_events"] += valid_count - processed_count
                state["processed_events_by_type"]["TRADE"] += trade_count
                state["processed_events_by_type"]["QUOTE"] += quote_count
                state["batch_number"] += 1
                state["last_batch_id"] = batch_id
            if processed_count:
                state["stored_batches"].add(batch_id)
            state["status"] = "completado"
            state["checkpoint"] = {
                "input_events": state["input_events"],
                "invalid_events": state["invalid_events"],
                "duplicate_events": state["duplicate_events"],
                "last_batch_id": state["last_batch_id"],
                "run_id": run_id,
                "processed_events": state["processed_events"],
                "batch_number": state["batch_number"],
                "processed_events_by_type": dict(
                    state["processed_events_by_type"]
                ),
            }
            checkpoint = dict(state["checkpoint"])
        info_path = DATA_DIRECTORY / "runs" / f"{run_id}_01_python_controller_info.jsonl"
        with info_path.open("a", encoding="utf-8") as info_file:
            info_file.write(json.dumps(
                {"record_type": "spark_checkpoint", **checkpoint}, ensure_ascii=False
            ) + "\n")
            info_file.flush()
            os.fsync(info_file.fileno())
        _append_worker_task_logs(run_id, batch_id, _SPARK_SESSION)
        messages = [
            f"SPARK DRIVER | TRANSFORM | batch_id={batch_id} | entrada={input_count} | validos={valid_count} | invalidos={input_count - valid_count} | duplicados_eliminados={valid_count - processed_count}",
            f"SPARK DRIVER | EDA | batch_id={batch_id} | simbolos={symbol_count} | trades={checkpoint['processed_events_by_type']['TRADE']} | quotes={checkpoint['processed_events_by_type']['QUOTE']}",
        ]
        if processed_count:
            messages.insert(1, f"SPARK DRIVER | LOAD | batch_id={batch_id} | ruta={HDFS_URI}{HDFS_ROOT}/{run_id}/batch_{batch_id:020d} | registros={processed_count} | estado=completado")
        for message in messages:
            functions.append_console_log(run_id, "spark", message)
    except _DownstreamStageFailure:
        raise
    except Exception as error:
        with _SPARK_LOCK:
            stopping = bool(
                _RUN_STATES.get(run_id, {}).get("stopping", False)
            )
        if stopping or "InterruptedException" in str(error):
            functions.append_console_log(
                run_id,
                "spark",
                f"STOP | batch_id={batch_id} | microbatch interrumpido",
            )
            raise
        functions.append_console_log(
            run_id, "spark", f"ERROR | batch_id={batch_id} | procesamiento={error}"
        )
        _notify_fatal_error(
            run_id,
            f"error en microbatch {batch_id}: {error}",
        )
        raise
    finally:
        with _SPARK_LOCK:
            state = _RUN_STATES.get(run_id)
            if state is not None:
                state.pop("foreach_batch_thread_id", None)
        input_frame.unpersist()
        if processed_frame is not None:
            processed_frame.unpersist()
        if spark_context is not None:
            for property_name in (
                "spark.jobGroup.id",
                "spark.job.description",
                "spark.job.interruptOnCancel",
            ):
                spark_context.setLocalProperty(property_name, None)

def consolidate_parquet(run_id: str) -> bool:
    """Confirmo que HDFS conserva todos los fragmentos publicados del RUN."""

    hadoop = _load_hadoop_module()
    run_path = f"{HDFS_ROOT}/{run_id}"
    entries = hadoop.client().list(run_path, status=True)
    batches = [
        name
        for name, status in entries
        if name.startswith("batch_") and status.get("type") == "DIRECTORY"
    ]
    if not batches:
        return False
    functions.append_console_log(
        run_id,
        "spark",
        f"SPARK | HDFS confirmado | ruta={run_path} | batches={len(batches)}",
    )
    return True

def start_streaming(run_id: str) -> None:
    """Inicio Structured Streaming Kafka para un RUN sin duplicar queries."""

    with _SPARK_LOCK:
        existing = _RUN_STATES.get(run_id)
        if existing is not None and existing["query"] is not None:
            if existing["query"].isActive:
                return
            query_error = existing["query"].exception()
            functions.append_console_log(
                run_id,
                "spark",
                f"ERROR | Structured Streaming | query={query_error}",
            )
            raise RuntimeError(
                f"La consulta Structured Streaming terminó: {query_error}"
            )
        if run_id in _STARTING_RUNS:
            return
        _STARTING_RUNS.add(run_id)
        checkpoint = get_checkpoint(run_id) or {
            "processed_events": 0,
            "batch_number": 0,
            "processed_events_by_type": {"TRADE": 0, "QUOTE": 0},
        }
        _RUN_STATES[run_id] = {
            "batch_number": int(checkpoint.get("batch_number", 0)),
            "checkpoint": checkpoint,
            "last_batch_id": checkpoint.get("last_batch_id"),
            "stored_batches": set(),
            "invalid_events": int(checkpoint.get("invalid_events", 0)),
            "duplicate_events": int(checkpoint.get("duplicate_events", 0)),
            "input_events": int(
                checkpoint.get(
                    "input_events",
                    checkpoint.get("processed_events", 0),
                )
            ),
            "processed_events": int(checkpoint.get("processed_events", 0)),
            "processed_events_by_type": dict(checkpoint.get("processed_events_by_type", {})),
            "query": None,
            "query_id": None,
            "status": "iniciando",
            "stopping": False,
            "failure_reported": False,
            "observed_stage_keys": set(),
        }
    spark = get_spark_session()
    if spark is None:
        error_message = _SPARK_ERROR or "Spark no disponible."
        with _SPARK_LOCK:
            _STARTING_RUNS.discard(run_id)
            _RUN_STATES[run_id]["status"] = "error"
        functions.append_console_log(run_id, "spark", error_message)
        raise RuntimeError(error_message)
    checkpoint_path = (
        DATA_DIRECTORY / "spark" / f"{run_id}_04_spark_checkpoint"
    ).as_uri()
    starting_timestamp = (
        datetime.strptime(run_id, "%Y%m%d_%H%M%S")
        .replace(tzinfo=PRESENTATION_TIMEZONE)
        .astimezone(timezone.utc)
        - timedelta(seconds=KAFKA_STARTING_OFFSET_LOOKBACK_SECONDS)
    )
    starting_timestamp_milliseconds = int(starting_timestamp.timestamp() * 1000)
    try:
        with _SPARK_LOCK:
            state = _RUN_STATES.get(run_id)
            if state is not None:
                state["observed_stage_keys"] = _completed_stage_keys(
                    str(spark.sparkContext.applicationId)
                )
        events = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingTimestamp", starting_timestamp_milliseconds)
            .option("startingOffsetsByTimestampStrategy", "latest")
            .option("failOnDataLoss", "true")
            .load()
            .select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("event"))
            .select("event.*")
            .where(col("run_id") == run_id)
        )
        query = (
            events.writeStream.foreachBatch(
                lambda data_frame, batch_id: process_batch(run_id, data_frame, batch_id)
            )
            .option("checkpointLocation", checkpoint_path)
            .outputMode("append")
            .start()
        )
    except Exception:
        with _SPARK_LOCK:
            _STARTING_RUNS.discard(run_id)
        raise
    with _SPARK_LOCK:
        _STARTING_RUNS.discard(run_id)
        _RUN_STATES[run_id]["query"] = query
        _RUN_STATES[run_id]["query_id"] = str(query.id)

def finish_streaming(
    run_id: str, published_count: int, end_offsets: dict[int, int]
) -> set[int]:
    """Espero los datos disponibles y verifico offsets, registros y escrituras."""

    with _SPARK_LOCK:
        state = _RUN_STATES.get(run_id)
        query = state.get("query") if state else None
    if not published_count and not end_offsets and query is None:
        return set()
    if published_count and not end_offsets:
        raise RuntimeError("Kafka no informó los offsets finales del RUN.")
    if state is None or query is None or not query.isActive:
        raise RuntimeError("Spark no tiene una consulta activa para completar el RUN.")

    query.processAllAvailable()
    if not query.isActive:
        raise RuntimeError(f"Spark terminó antes de completar el RUN: {query.exception()}")

    checkpoint_path = DATA_DIRECTORY / "spark" / f"{run_id}_04_spark_checkpoint"
    commits = checkpoint_path / "commits"
    committed_ids = [int(path.name) for path in commits.iterdir() if path.name.isdigit()] if commits.exists() else []
    if end_offsets:
        if not committed_ids:
            raise RuntimeError("Spark no confirmó ningún offset del RUN.")
        offsets_path = checkpoint_path / "offsets" / str(max(committed_ids))
        offsets = {}
        for line in offsets_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("{"):
                entry = json.loads(line)
                if KAFKA_TOPIC in entry:
                    offsets = {int(key): int(value) for key, value in entry[KAFKA_TOPIC].items()}
        if any(offsets.get(partition, -1) < offset for partition, offset in end_offsets.items()):
            raise RuntimeError("Spark no alcanzó los offsets finales publicados en Kafka.")

    with _SPARK_LOCK:
        if state["input_events"] != published_count:
            raise RuntimeError(
                f"Conciliación Kafka/Spark fallida: publicados={published_count}, "
                f"recibidos={state['input_events']}."
            )
        if state["processed_events"] + state["invalid_events"] + state["duplicate_events"] != published_count:
            raise RuntimeError("Los registros almacenados y descartados no concilian con Kafka.")
        return set(state["stored_batches"])

def stop_streaming(
    run_id: str | None,
    finalize: bool = False,
) -> bool:
    """Detengo la consulta del RUN y consolido solo cuando corresponde."""

    if run_id is None:
        return False
    with _SPARK_LOCK:
        state = _RUN_STATES.get(run_id)
        if state is None:
            return True
        state["stopping"] = True
        query = state.get("query") if state else None
        called_from_batch = (
            state.get("foreach_batch_thread_id") == threading.get_ident()
        )
    if called_from_batch:
        return False
    spark = _SPARK_SESSION
    if spark is not None:
        try:
            spark.sparkContext.cancelJobGroup(run_id)
        except Exception as error:
            functions.append_console_log(
                run_id,
                "spark",
                f"ERROR | STOP | cancelaci\u00f3n del grupo Spark: {error}",
            )
            return False
    if query is not None:
        try:
            if query.isActive:
                query.stop()
            if query.isActive:
                functions.append_console_log(
                    run_id,
                    "spark",
                    "ERROR | STOP | limpieza pendiente: la consulta Spark sigue activa.",
                )
                return False
        except Exception as error:
            error_text = str(error)
            if "stopped SparkContext" not in error_text:
                functions.append_console_log(
                    run_id,
                    "spark",
                    f"ERROR | STOP | cierre Spark: {error}",
                )
                return False
            with _SPARK_LOCK:
                state = _RUN_STATES.get(run_id)
                if state is not None:
                    state["query"] = None
    if finalize:
        try:
            consolidated = consolidate_parquet(run_id)
        except Exception as error:
            functions.append_console_log(
                run_id,
                "spark",
                f"ERROR | consolidación Parquet: {error}",
            )
            _notify_fatal_error(
                run_id,
                f"error de consolidación Parquet: {error}",
            )
            if not has_active_query():
                reset_spark_runtime()
            with _SPARK_LOCK:
                _RUN_STATES.pop(run_id, None)
            return False
        if not consolidated:
            functions.append_console_log(
                run_id,
                "spark",
                "ERROR | consolidación Parquet no completada; "
                "conservo temporales y checkpoint.",
            )
        if not has_active_query():
            reset_spark_runtime()
        with _SPARK_LOCK:
            _RUN_STATES.pop(run_id, None)
        return consolidated
    if not has_active_query():
        reset_spark_runtime()
    with _SPARK_LOCK:
        _RUN_STATES.pop(run_id, None)
    return True

