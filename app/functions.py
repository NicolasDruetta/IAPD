# Autor: Nicolás Druetta.

import os
import re
import threading

from pathlib import Path

_CONSOLE_LOG_LOCK = threading.RLock()
_CONSOLE_LOG_SEQUENCE_RUN_LIMIT = 2
_CONSOLE_LOG_SEQUENCES: dict[tuple[str, str], int] = {}
DATA_DIRECTORY = Path(__file__).parent.parent / "data"
MAX_CONSOLE_UPDATE_BYTES = 1_048_576

def _remember_console_sequence(key: tuple[str, str], sequence: int) -> None:
    """Conservo los contadores del RUN actual y el inmediatamente anterior."""

    _CONSOLE_LOG_SEQUENCES[key] = sequence
    run_ids = list(dict.fromkeys(run_id for run_id, _ in _CONSOLE_LOG_SEQUENCES))
    for old_run_id in run_ids[:-_CONSOLE_LOG_SEQUENCE_RUN_LIMIT]:
        for old_key in tuple(_CONSOLE_LOG_SEQUENCES):
            if old_key[0] == old_run_id:
                del _CONSOLE_LOG_SEQUENCES[old_key]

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
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("a", encoding="utf-8") as log_file:
                for entry in line:
                    sequence += 1
                    log_file.write(f"[#{sequence}] {entry}\n")
                log_file.flush()
                os.fsync(log_file.fileno())
            _remember_console_sequence(key, sequence)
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
        _remember_console_sequence(key, sequence)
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
    byte_limit: int = MAX_CONSOLE_UPDATE_BYTES,
) -> tuple[list[str], int, int]:
    """Leo las últimas líneas de un TXT y devuelvo su cursor final."""

    if not path.exists() or line_limit <= 0:
        return [], 0, 0
    records: list[str] = []
    try:
        with path.open("rb") as console_file:
            file_size = console_file.seek(0, os.SEEK_END)
            read_position = max(0, file_size - max(1, byte_limit))
            console_file.seek(read_position)
            content = console_file.read()
            if read_position > 0:
                first_newline = content.find(b"\n")
                content = content[first_newline + 1:] if first_newline >= 0 else b""
        records = [
            line.decode("utf-8").rstrip("\r")
            for line in content.splitlines()[-line_limit:]
            if line
        ]
    except (OSError, UnicodeDecodeError):
        return [], 0, 0
    return records, file_size, console_line_number(records[-1]) if records else 0

def read_console_buffer(
    path: Path,
    file_position: int,
    byte_limit: int | None = None,
) -> tuple[list[str], int]:
    """Leo solamente las líneas agregadas después del cursor visual."""

    if not path.exists():
        return [], file_position
    try:
        with path.open("rb") as console_file:
            file_size = console_file.seek(0, os.SEEK_END)
            if file_position > file_size:
                file_position = 0
            read_position = file_position
            if byte_limit is not None and file_size - read_position > byte_limit:
                read_position = file_size - byte_limit
                console_file.seek(read_position)
            else:
                console_file.seek(read_position)
            content = console_file.read()
            if read_position > file_position:
                first_newline = content.find(b"\n")
                content = content[first_newline + 1:] if first_newline >= 0 else b""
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
            with path.open("r", encoding="utf-8") as log_file:
                return count_processed_data(
                    None,
                    console_name,
                    lines=(line.rstrip("\r\n") for line in log_file),
                )
        except (OSError, UnicodeDecodeError):
            return 0
    if console_name == "kafka":
        total = 0
        for line in lines:
            if "KAFKA | lote=" in line:
                match = re.search(r"\| total=(\d+)", line)
                if match:
                    total = max(total, int(match.group(1)))
        return total
    if console_name == "spark":
        total = 0
        for line in lines:
            if "SPARK DRIVER | TRANSFORM |" not in line:
                continue
            match = re.search(
                r"validos=(\d+).*?duplicados_eliminados=(\d+)",
                line,
            )
            if match:
                total += int(match.group(1)) - int(match.group(2))
        return total
    if console_name == "pandas":
        total = 0
        for line in lines:
            if "JSON | lotes_acumulados=" in line or "PARQUET | lotes_acumulados=" in line:
                match = re.search(r"registros_nuevos=(\d+)", line)
                if match:
                    total += int(match.group(1))
        return total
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
            lines = read_console_tail(path, 200)[0]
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
