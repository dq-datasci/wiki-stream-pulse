"""Escritura de ventanas y alertas en Parquet, consultables con DuckDB mientras el stream corre.

Cada lote se escribe en un archivo temporal y se renombra (operación atómica): el dashboard
nunca lee un archivo a medio escribir, y no hay un archivo de base de datos bloqueado por el
proceso que escribe.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .windows import Window

WINDOW_SCHEMA = pa.schema(
    [
        ("window_start", pa.timestamp("us", tz="UTC")),
        ("window_end", pa.timestamp("us", tz="UTC")),
        ("wiki", pa.string()),
        ("changes", pa.int64()),
        ("bot_changes", pa.int64()),
        ("new_pages", pa.int64()),
        ("bytes_delta", pa.int64()),
        ("partial", pa.bool_()),
    ]
)

ALERT_SCHEMA = pa.schema(
    [
        ("window_start", pa.timestamp("us", tz="UTC")),
        ("series", pa.string()),
        ("value", pa.float64()),
        ("expected", pa.float64()),
        ("z", pa.float64()),
    ]
)


class ParquetSink:
    def __init__(self, root: Path) -> None:
        self.root = root
        (root / "windows").mkdir(parents=True, exist_ok=True)
        (root / "alerts").mkdir(parents=True, exist_ok=True)

    def _write(self, table: pa.Table, folder: str, start) -> Path:
        name = f"{start:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}.parquet"
        final = self.root / folder / name
        tmp = final.with_suffix(".tmp")
        pq.write_table(table, tmp)
        os.replace(tmp, final)
        return final

    def write_windows(self, windows: list[Window]) -> Path | None:
        rows = [
            {
                "window_start": w.start,
                "window_end": w.end,
                "wiki": wiki,
                "changes": c.changes,
                "bot_changes": c.bot_changes,
                "new_pages": c.new_pages,
                "bytes_delta": c.bytes_delta,
                "partial": w.partial,
            }
            for w in windows
            for wiki, c in w.per_wiki.items()
        ]
        if not rows:
            return None
        return self._write(pa.Table.from_pylist(rows, schema=WINDOW_SCHEMA), "windows", windows[0].start)

    def write_alerts(self, alerts: list[dict]) -> Path | None:
        if not alerts:
            return None
        return self._write(pa.Table.from_pylist(alerts, schema=ALERT_SCHEMA), "alerts", alerts[0]["window_start"])
