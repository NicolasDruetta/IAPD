# Autor: Nicolás Druetta.

import json
import math
import os
import pandas as pd

from app import functions
from hdfs import InsecureClient
from io import BytesIO
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

DATA_DIRECTORY = Path(__file__).parent.parent / "data"
FEED_NAME = "IEX"
HDFS_ROOT = os.getenv("HDFS_ROOT", "/iapd/runs")
HDFS_URL = os.getenv("HDFS_WEB_URL", "http://namenode:9870")
HDFS_USER = os.getenv("HDFS_USER", "hdfs")
PRESENTATION_TIMEZONE = ZoneInfo("America/Argentina/Cordoba")
_STATUS_CALLBACK: Any = None

def configure_status_callback(callback: Any) -> None:
    """Registro el callback de confirmación del primer análisis real."""

    global _STATUS_CALLBACK
    _STATUS_CALLBACK = callback

def analyze(
    run_id: str,
    feed: str = FEED_NAME,
    batch_id: int | None = None,
) -> dict[str, Any] | None:
    """Proceso solo los Parquet nuevos y recupero el acumulador local del RUN."""

    hdfs = InsecureClient(HDFS_URL, user=HDFS_USER)
    run_path = f"{HDFS_ROOT}/{run_id}"
    state_directory = DATA_DIRECTORY / "pandas" / run_id
    state_path = state_directory / "state.json"
    try:
        persisted = _read_pandas_state(state_path)
        if batch_id is not None:
            batch_ids = [batch_id]
        else:
            batch_ids = sorted(
                int(name.removeprefix("batch_"))
                for name, status in hdfs.list(run_path, status=True)
                if name.startswith("batch_") and status.get("type") == "DIRECTORY"
            )
            last_batch = persisted["last_batch_id"]
            if last_batch is not None:
                batch_ids = [current for current in batch_ids if current > last_batch]
        analysis = None
        for current_batch in batch_ids:
            last_batch = persisted["last_batch_id"]
            if last_batch is not None and current_batch < last_batch:
                raise ValueError(
                    f"El lote {current_batch} es anterior al lote confirmado {last_batch}."
                )
            state = _create_analysis_state()
            state["metrics"] = persisted["metrics"]
            new_batch = current_batch != last_batch
            if _STATUS_CALLBACK is not None:
                _STATUS_CALLBACK(run_id, "Pandas_start")
            if new_batch:
                batch_path = f"batch_{current_batch:020d}"
                path = f"{run_path}/{batch_path}"
                status = hdfs.status(path, strict=False)
                if not status or status.get("type") != "DIRECTORY":
                    return None
                entries = hdfs.list(path)
                parquet_names = sorted(name for name in entries if name.endswith(".parquet"))
                if not parquet_names:
                    raise ValueError(f"El microbatch {current_batch} no contiene archivos Parquet.")
                frames = []
                for parquet_name in parquet_names:
                    parquet_path = f"{path}/{parquet_name}"
                    with hdfs.read(parquet_path) as stream:
                        frames.append(pd.read_parquet(BytesIO(stream.read())))
                    functions.append_console_log(
                        run_id, "pandas", f"PARQUET | lectura HDFS confirmada | ruta={parquet_path}"
                    )
                frame = pd.concat(frames, ignore_index=True)
                _update_analysis_state(state, frame)
            metrics_frame = _build_metrics_frame(state)
            if metrics_frame.empty:
                return None
            metrics, answers = _build_analysis_results(metrics_frame, feed)
            top_volume, _, _ = prepare_chart_data(
                {"activity": {}, "metrics": state["metrics"]}
            )
            analysis = {
                "activity": [],
                "activity_interval": 1,
                "answers": answers,
                "metrics": metrics,
                "top_volume": top_volume,
            }
            if new_batch:
                _save_pandas_state(state_path, persisted, state, current_batch)
                functions.append_console_log(
                    run_id,
                    "pandas",
                    f"JSON | lotes_acumulados={persisted['batches_count']} | lotes_nuevos=1 | registros_nuevos={len(frame)}",
                )
                functions.append_console_log(
                    run_id,
                    "pandas",
                    f"PANDAS | análisis actualizado | símbolos={len(metrics)} | correlaciones={len(answers)} | feed={feed}",
                )
        if analysis is None:
            return get_analysis(run_id)
        analysis_path = DATA_DIRECTORY / "runs" / f"{run_id}_07_pandas_analysis.json"
        _write_json_atomically(analysis_path, analysis)
        if _STATUS_CALLBACK is not None:
            _STATUS_CALLBACK(run_id, "Pandas_success")
        return analysis
    except (OSError, TypeError, ValueError) as error:
        if _STATUS_CALLBACK is not None:
            _STATUS_CALLBACK(run_id, "Pandas_error", str(error))
        functions.append_console_log(run_id, "pandas", f"ERROR | análisis={error}")
        raise

def _read_pandas_state(path: Path) -> dict[str, Any]:
    """Recupero los acumulados confirmados sin leer la actividad histórica."""

    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {
        "activity_end": None,
        "activity_offset": 0,
        "activity_start": None,
        "batches_count": 0,
        "last_batch_id": None,
        "metrics": {},
    }

def _write_json_atomically(path: Path, value: dict[str, Any]) -> None:
    """Publico un JSON completo mediante reemplazo atómico."""

    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = path.with_name(f"{path.name}.tmp")
    with temporary_path.open("w", encoding="utf-8") as output:
        json.dump(value, output, ensure_ascii=False)
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary_path, path)

def _save_pandas_state(
    path: Path,
    persisted: dict[str, Any],
    state: dict[str, Any],
    batch_id: int,
) -> None:
    """Confirmo el prefijo de actividad junto con el estado y el lote."""

    path.parent.mkdir(parents=True, exist_ok=True)
    activity_path = path.with_name("activity.jsonl")
    offset = persisted["activity_offset"]
    with activity_path.open("a+b") as activity_file:
        activity_file.seek(0, os.SEEK_END)
        if activity_file.tell() < offset:
            raise OSError("El historial de actividad es menor que el prefijo confirmado.")
        activity_file.truncate(offset)
        activity_file.seek(0, os.SEEK_END)
        for row in state["activity"].values():
            line = json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n"
            activity_file.write(line.encode("utf-8"))
        activity_file.flush()
        os.fsync(activity_file.fileno())
        offset = activity_file.tell()
    seconds = [row["second"] for row in state["activity"].values()]
    if seconds:
        persisted["activity_start"] = min(
            filter(None, [persisted["activity_start"], min(seconds)])
        )
        persisted["activity_end"] = max(
            filter(None, [persisted["activity_end"], max(seconds)])
        )
    persisted.update({
        "activity_offset": offset,
        "batches_count": persisted["batches_count"] + 1,
        "last_batch_id": batch_id,
        "metrics": state["metrics"],
    })
    _write_json_atomically(path, persisted)

def get_analysis(run_id: str) -> dict[str, Any] | None:
    """Leo el resultado pequeño coordinado entre tareas del DAG."""

    path = DATA_DIRECTORY / "runs" / f"{run_id}_07_pandas_analysis.json"
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None

def prepare_chart_data(
    state: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Preparo los gráficos desde acumulados, sin conservar eventos crudos."""

    metrics = state["metrics"]
    top_volume = [
        {
            "symbol": symbol,
            "total_volume": float(values["total_volume"]),
        }
        for symbol, values in sorted(
            metrics.items(),
            key=lambda item: (-item[1]["total_volume"], item[0]),
        )[:10]
    ]
    activity_frame = pd.DataFrame(state["activity"].values())
    if activity_frame.empty:
        return top_volume, [], 1
    activity_frame["second_value"] = pd.to_datetime(
        activity_frame["second"],
        errors="coerce",
        utc=True,
    )
    activity_frame["events"] = pd.to_numeric(
        activity_frame["events"],
        errors="coerce",
    ).fillna(0).astype(int)
    activity_frame = activity_frame.dropna(subset=["second_value"])
    if activity_frame.empty:
        return top_volume, [], 1
    elapsed_seconds = (
        activity_frame["second_value"].max()
        - activity_frame["second_value"].min()
    ).total_seconds()
    if elapsed_seconds <= 30:
        activity_interval = 1
    elif elapsed_seconds <= 120:
        activity_interval = 5
    elif elapsed_seconds <= 900:
        activity_interval = 30
    elif elapsed_seconds <= 3600:
        activity_interval = 60
    else:
        activity_interval = 300
    activity_frame["second_value"] = (
        activity_frame["second_value"]
        .dt.tz_convert(PRESENTATION_TIMEZONE)
        .dt.floor(f"{activity_interval}s")
    )
    activity_frame = activity_frame.groupby(
        ["second_value", "event_type"],
        as_index=False,
    )["events"].sum().sort_values(
        ["second_value", "event_type"],
        ascending=[True, True],
    )
    prepared_activity = [
        {
            "event_type": str(row.event_type),
            "events": int(row.events),
            "second": row.second_value.isoformat(),
        }
        for row in activity_frame.itertuples(index=False)
    ]
    return top_volume, prepared_activity, activity_interval

def _build_analysis_results(
    metrics_frame: pd.DataFrame,
    feed: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Construyo métricas y respuestas desde acumulados Pandas."""

    metrics = [
        {
            "feed": feed,
            "return_count": _integer_or_none(row.return_count),
            "spread_count": _integer_or_none(row.spread_count),
            "spread_mean": _float_or_none(row.spread_mean),
            "symbol": str(row.symbol),
            "total_volume": _float_or_none(row.total_volume),
            "trade_count": _integer_or_none(row.trade_count),
            "volatility": _float_or_none(row.volatility),
        }
        for row in metrics_frame.itertuples(index=False)
    ]
    answers = [
        _build_answer(
            metrics_frame,
            "volatility",
            feed,
        ),
        _build_answer(
            metrics_frame,
            "spread_mean",
            feed,
        ),
    ]
    return metrics, answers

def _build_answer(
    frame: pd.DataFrame,
    metric_column: str,
    feed: str,
) -> dict[str, Any]:
    """Construyo una respuesta sin interpretar datos insuficientes."""

    eligible = frame[
        frame[metric_column].notna()
        & frame["trade_count"].notna()
        & (frame["trade_count"] > 0)
    ][["trade_count", metric_column]]
    symbol_count = len(eligible)
    correlation = None
    if (
        symbol_count >= 2
        and eligible["trade_count"].nunique() > 1
        and eligible[metric_column].nunique() > 1
    ):
        correlation = float(eligible["trade_count"].corr(eligible[metric_column]))
    return {
        "correlation": correlation,
        "feed": feed,
        "question_id": "volatility" if metric_column == "volatility" else "spread",
        "symbol_count": symbol_count,
    }

def _build_metrics_frame(
    state: dict[str, Any],
) -> pd.DataFrame:
    """Construyo la tabla financiera desde acumulados suficientes."""

    rows = []
    for symbol, values in sorted(state["metrics"].items()):
        return_count = values["return_count"]
        volatility = None
        if return_count >= 2:
            variance = (
                values["return_sum_squares"]
                - values["return_sum"] ** 2 / return_count
            ) / (return_count - 1)
            volatility = math.sqrt(max(variance, 0.0))
        spread_mean = (
            values["spread_sum"] / values["spread_count"]
            if values["spread_count"]
            else None
        )
        rows.append(
            {
                "return_count": return_count,
                "spread_count": values["spread_count"],
                "spread_mean": spread_mean,
                "symbol": symbol,
                "total_volume": values["total_volume"],
                "trade_count": values["trade_count"],
                "volatility": volatility,
            }
        )
    return pd.DataFrame(rows)

def _create_analysis_state() -> dict[str, Any]:
    """Creo el estado pequeño de acumulados, no de eventos crudos."""

    return {"activity": {}, "analysis": None, "batches": set(), "metrics": {}}

def _prepare_events(frame: pd.DataFrame) -> pd.DataFrame:
    """Preparo timestamps y tipos numéricos del microbatch Parquet."""

    prepared = frame.copy()
    prepared["timestamp_value"] = pd.to_datetime(
        prepared["timestamp"],
        errors="coerce",
        utc=True,
    )
    prepared["received_at_value"] = pd.to_datetime(
        prepared["received_at"],
        errors="coerce",
        utc=True,
    )
    for column in [
        "price",
        "size",
        "bid_price",
        "bid_size",
        "ask_price",
        "ask_size",
    ]:
        prepared[column] = pd.to_numeric(
            prepared[column],
            errors="coerce",
        )
    prepared = prepared[
        prepared["timestamp_value"].notna()
        & prepared["symbol"].notna()
        & prepared["event_type"].isin(["TRADE", "QUOTE"])
    ].copy()
    return prepared.sort_values(
        ["symbol", "timestamp_value", "received_at_value", "price", "size"],
        na_position="last",
    )

def _update_analysis_state(
    state: dict[str, Any],
    frame: pd.DataFrame,
) -> None:
    """Actualizo acumulados financieros y temporales con un microbatch."""

    prepared = _prepare_events(frame)
    if prepared.empty:
        return
    for symbol, symbol_frame in prepared.groupby("symbol", sort=True):
        values = state["metrics"].setdefault(
            str(symbol),
            {
                "last_trade_price": None,
                "return_count": 0,
                "return_sum": 0.0,
                "return_sum_squares": 0.0,
                "spread_count": 0,
                "spread_sum": 0.0,
                "total_volume": 0.0,
                "trade_count": 0,
            },
        )
        trades = symbol_frame[symbol_frame["event_type"] == "TRADE"]
        for row in trades.itertuples(index=False):
            values["trade_count"] += 1
            values["total_volume"] += float(row.size) if pd.notna(row.size) else 0.0
            if pd.notna(row.price) and row.price > 0:
                previous_price = values["last_trade_price"]
                if previous_price is not None and previous_price > 0:
                    return_value = float(row.price) / previous_price - 1
                    values["return_count"] += 1
                    values["return_sum"] += return_value
                    values["return_sum_squares"] += return_value * return_value
                values["last_trade_price"] = float(row.price)
        quotes = symbol_frame[
            (symbol_frame["event_type"] == "QUOTE")
            & (symbol_frame["bid_price"] > 0)
            & (symbol_frame["ask_price"] > 0)
            & (symbol_frame["ask_price"] >= symbol_frame["bid_price"])
        ].copy()
        if not quotes.empty:
            mid_price = (quotes["ask_price"] + quotes["bid_price"]) / 2
            spread_values = (
                (quotes["ask_price"] - quotes["bid_price"]) / mid_price
            )
            values["spread_count"] += int(spread_values.count())
            values["spread_sum"] += float(spread_values.sum())
    activity = (
        prepared.assign(second=prepared["timestamp_value"].dt.floor("s"))
        .groupby(["second", "event_type"], as_index=False)
        .size()
        .rename(columns={"size": "events"})
    )
    for row in activity.itertuples(index=False):
        second = row.second.isoformat()
        key = f"{second}|{row.event_type}"
        previous = state["activity"].get(
            key,
            {"event_type": str(row.event_type), "events": 0, "second": second},
        )
        previous["events"] += int(row.events)
        state["activity"][key] = previous

def _float_or_none(value: Any) -> float | None:
    """Convierto valores Pandas a números SQL o nulos."""

    if pd.isna(value):
        return None
    return float(value)

def _integer_or_none(value: Any) -> int | None:
    """Convierto contadores Pandas a enteros SQL o nulos."""

    if pd.isna(value):
        return None
    return int(value)
