# Autor: Nicolás Druetta.

import os
import threading

from app import functions
from hdfs import InsecureClient
from pathlib import PurePosixPath
from typing import Any

HDFS_ROOT = os.getenv("HDFS_ROOT", "/iapd/runs")
HDFS_URI = os.getenv("HDFS_URI", "hdfs://namenode:8020")
HDFS_URL = os.getenv("HDFS_WEB_URL", "http://namenode:9870")
HDFS_USER = os.getenv("HDFS_USER", "hdfs")
_INITIALIZED_RUNS: set[str] = set()
_INITIALIZED_RUNS_LOCK = threading.Lock()

def client() -> InsecureClient:
    """Creo el cliente WebHDFS usado para verificar escrituras confirmadas."""

    return InsecureClient(HDFS_URL, user=HDFS_USER)

def batch_path(run_id: str, batch_id: int) -> str:
    """Devuelvo la ruta aislada del batch dentro de HDFS."""

    return str(PurePosixPath(HDFS_ROOT) / run_id / f"batch_{batch_id:020d}")

def consolidate_parquet(run_id: str) -> bool:
    """Confirmo que HDFS conserva los fragmentos publicados del RUN."""

    run_path = str(PurePosixPath(HDFS_ROOT) / run_id)
    entries = client().list(run_path, status=True)
    batches = [
        name
        for name, status in entries
        if name.startswith("batch_") and status.get("type") == "DIRECTORY"
    ]
    if not batches:
        return False
    functions.append_console_log(
        run_id,
        "hadoop",
        f"HADOOP | HDFS confirmado | ruta={run_path} | batches={len(batches)}",
    )
    return True

def write_batch(data_frame: Any, run_id: str, batch_id: int) -> dict[str, int | str]:
    """Escribo el DataFrame procesado de forma distribuida en HDFS."""

    path = batch_path(run_id, batch_id)
    temporary_path = f"{path}.tmp"
    hdfs = client()
    run_path = str(PurePosixPath(HDFS_ROOT) / run_id)
    with _INITIALIZED_RUNS_LOCK:
        if run_id not in _INITIALIZED_RUNS:
            if hdfs.status(run_path, strict=False) is None:
                hdfs.makedirs(run_path)
            _INITIALIZED_RUNS.add(run_id)
    functions.append_console_log(
        run_id,
        "hadoop",
        f"HADOOP | inicio almacenamiento | ruta={path}",
    )
    if hdfs.status(path, strict=False) is None:
        data_frame.write.mode("overwrite").parquet(f"{HDFS_URI}{temporary_path}")
        hdfs.rename(temporary_path, path)
    return verify_batch(run_id, batch_id)

def verify_batch(run_id: str, batch_id: int, log: bool = True) -> dict[str, int | str]:
    """Confirmo mediante WebHDFS que el fragmento Parquet quedó publicado."""

    path = batch_path(run_id, batch_id)
    hdfs = client()
    if log:
        functions.append_console_log(
            run_id,
            "hadoop",
            f"HADOOP | inicio almacenamiento | ruta={path}",
        )
    entries = hdfs.list(path, status=True)
    parquet_files = [
        (name, status)
        for name, status in entries
        if name.endswith(".parquet") and status.get("type") == "FILE"
    ]
    if not parquet_files:
        raise RuntimeError(f"HDFS no contiene un Parquet completo en {path}.")
    size = sum(int(status.get("length", 0)) for _, status in parquet_files)
    result = {"path": path, "files": len(parquet_files), "bytes": size}
    if log:
        functions.append_console_log(
            run_id,
            "hadoop",
            f"HADOOP | Parquet almacenado | ruta={path} | archivos={len(parquet_files)} | bytes={size} | escritura=confirmada",
        )
        functions.append_console_log(
            run_id,
            "hadoop",
            f"HADOOP | etapa finalizada | batch_id={batch_id}",
        )
    return result
