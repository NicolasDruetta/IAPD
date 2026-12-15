# Autor: Nicolás Druetta.

import os
import re
import threading

from pathlib import Path

_CONSOLE_LOG_LOCK = threading.RLock()
_CONSOLE_LOG_SEQUENCES: dict[tuple[str, str], int] = {}
DATA_DIRECTORY = Path(__file__).parent.parent / "data"

def ensure_pipeline_directories() -> None:
    """Creo las carpetas de trabajo sin modificar las que ya existen."""

    for directory_name in (
        "kafka-config",
        "kafka-secrets",
        "runs",
        "spark",
    ):
        directory = DATA_DIRECTORY / directory_name
        if directory.exists() and not directory.is_dir():
            raise NotADirectoryError(
                f"La ruta existente no es un directorio: {directory}"
            )
        directory.mkdir(parents=True, exist_ok=True)

def append_console_log(
    run_id: str,
    console_name: str,
    line: str | list[str],
) -> None:
    """Persisto y publico una línea numerada de cualquier consola."""

    if console_name == "alpaca":
        file_name = "02_alpaca_stream_log.txt"
    elif console_name == "controller":
        file_name = "01_python_controller_log.txt"
    elif console_name == "kafka":
        file_name = "03_apache_kafka_log.txt"
    elif console_name == "spark":
        file_name = "04_apache_spark_log.txt"
    elif console_name == "hadoop":
        file_name = "05_apache_hadoop_log.txt"
    elif console_name == "airflow":
        file_name = "06_apache_airflow_log.txt"
    elif console_name == "pandas":
        file_name = "07_pandas_log.txt"
    elif console_name == "postgresql":
        file_name = "08_postgresql_log.txt"
    else:
        raise ValueError(f"Consola no válida: {console_name}")
    key = (run_id, console_name)
    path = DATA_DIRECTORY / "runs" / f"{run_id}_{file_name}"
    if console_name == "alpaca" and isinstance(line, list):
        if not line:
            return
        with _CONSOLE_LOG_LOCK:
            sequence = _CONSOLE_LOG_SEQUENCES.get(key)
            if sequence is None:
                sequence = read_console_tail(path, 1)[2]
            persisted_lines = []
            for entry in line:
                sequence += 1
                persisted_lines.append(f"[#{sequence}] {entry}\n")
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as log_file:
                log_file.writelines(persisted_lines)
                log_file.flush()
                os.fsync(log_file.fileno())
            _CONSOLE_LOG_SEQUENCES[key] = sequence
        return
    with _CONSOLE_LOG_LOCK:
        if line.startswith("***"):
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as log_file:
                log_file.write(line[3:] + "\n")
                log_file.flush()
                os.fsync(log_file.fileno())
            return
        sequence = _CONSOLE_LOG_SEQUENCES.get(key)
        if sequence is None:
            sequence = read_console_tail(path, 1)[2]
        sequence += 1
        _CONSOLE_LOG_SEQUENCES[key] = sequence
        persisted_line = f"[#{sequence}] {line}"
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as log_file:
            log_file.write(persisted_line + "\n")
            log_file.flush()
            os.fsync(log_file.fileno())

def console_line_number(line: str) -> int:
    """Obtengo la numeración persistida de una línea de consola."""

    match = re.match(r"\[#(\d+)\]", line)
    return int(match.group(1)) if match else 0

def read_console_tail(
    path: Path,
    line_limit: int = 1000,
) -> tuple[list[str], int, int]:
    """Leo las últimas líneas de un TXT y devuelvo su cursor final."""

    if not path.exists() or line_limit <= 0:
        return [], 0, 0
    records: list[str] = []
    try:
        with path.open("rb") as console_file:
            file_size = console_file.seek(0, os.SEEK_END)
            position = file_size
            pending = b""
            while position > 0 and len(records) < line_limit:
                block_size = min(8192, position)
                position -= block_size
                console_file.seek(position)
                pending = console_file.read(block_size) + pending
                raw_lines = pending.split(b"\n")
                pending = raw_lines.pop(0)
                for raw_line in reversed(raw_lines):
                    if raw_line:
                        records.append(raw_line.decode("utf-8").rstrip("\r"))
                    if len(records) == line_limit:
                        break
            if pending and len(records) < line_limit:
                records.append(pending.decode("utf-8").rstrip("\r"))
    except (OSError, UnicodeDecodeError):
        return [], 0, 0
    records.reverse()
    return records, file_size, console_line_number(records[-1]) if records else 0

def read_console_buffer(
    path: Path,
    file_position: int,
) -> tuple[list[str], int]:
    """Leo solamente las líneas agregadas después del cursor visual."""

    if not path.exists():
        return [], file_position
    try:
        with path.open("rb") as console_file:
            file_size = console_file.seek(0, os.SEEK_END)
            if file_position > file_size:
                file_position = 0
            console_file.seek(file_position)
            content = console_file.read()
    except (OSError, UnicodeDecodeError):
        return [], file_position
    try:
        return content.decode("utf-8").splitlines(), file_size
    except UnicodeDecodeError:
        return [], file_position

def append_console_buffer(
    buffer: list[str],
    lines: list[str],
    line_limit: int = 200,
) -> None:
    """Agrego líneas al buffer visual y conservo solo las más recientes."""

    buffer.extend(lines)
    if len(buffer) > line_limit:
        del buffer[:-line_limit]

def count_processed_data(
    path: Path | None,
    console_name: str,
    lines: list[str] | None = None,
) -> int:
    """Cuento datos procesados sin contar líneas ni lotes del log."""

    if lines is None:
        if path is None or not path.exists():
            return 0
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeDecodeError):
            return 0
    if console_name == "kafka":
        totals = [
            int(value)
            for line in lines
            if "KAFKA | lote=" in line
            for value in re.findall(r"\| total=(\d+)", line)
        ]
        return max(totals, default=0)
    if console_name == "spark":
        return sum(
            int(valid_count) - int(duplicates)
            for line in lines
            if "SPARK DRIVER | TRANSFORM |" in line
            for valid_count, duplicates in re.findall(
                r"validos=(\d+).*?duplicados_eliminados=(\d+)",
                line,
            )
        )
    if console_name == "pandas":
        return sum(
            int(value)
            for line in lines
            if "PARQUET |" in line
            for value in re.findall(r"registros_nuevos=(\d+)", line)
        )
    if console_name == "postgresql":
        return get_postgresql_counters(path, lines=lines)["total"]
    return 0

def get_postgresql_counters(
    path: Path | None,
    lines: list[str] | None = None,
    previous: dict[str, int] | None = None,
) -> dict[str, int]:
    """Leo los últimos contadores confirmados del log PostgreSQL."""

    counters = previous or {
        "events": 0,
        "metrics": 0,
        "answers": 0,
        "total": 0,
        "updates": 0,
    }
    if lines is None:
        if path is None or not path.exists():
            return counters
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeDecodeError):
            return counters
    for line in reversed(lines):
        match = re.search(
            r"eventos_recibidos=(\d+) \| métricas=(\d+) \| respuestas=(\d+) "
            r"\| filas_totales=(\d+) \| actualizaciones=(\d+)",
            line,
        )
        if match:
            events, metrics, answers, total, updates = map(int, match.groups())
            return {
                "events": events,
                "metrics": metrics,
                "answers": answers,
                "total": total,
                "updates": updates,
            }
    return counters
