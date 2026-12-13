"""Fuentes de eventos: el stream SSE en vivo de Wikimedia y la reproducción de una grabación."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import AsyncIterator
from pathlib import Path

import httpx

log = logging.getLogger(__name__)

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
# Wikimedia pide un User-Agent que identifique al cliente: configúralo con tu contacto.
USER_AGENT = os.environ.get("WIKIPULSE_USER_AGENT", "wiki-stream-pulse/0.1 (python-httpx)")


async def sse_events(
    url: str = STREAM_URL,
    *,
    max_retries: int = 10,
    client: httpx.AsyncClient | None = None,
) -> AsyncIterator[str]:
    """Produce el campo `data` de cada evento SSE y se reconecta si se corta la conexión.

    Al reconectar envía `Last-Event-ID` con el último id recibido, así el servidor retoma desde
    ahí: entrega al menos una vez (puede repetir eventos; el agregador los deduplica por id).
    """
    last_id: str | None = None
    retries = 0
    own_client = client is None
    client = client or httpx.AsyncClient(timeout=httpx.Timeout(10.0, read=60.0))
    try:
        while True:
            headers = {"Accept": "text/event-stream", "User-Agent": USER_AGENT}
            if last_id:
                headers["Last-Event-ID"] = last_id
            try:
                async with client.stream("GET", url, headers=headers) as resp:
                    resp.raise_for_status()
                    retries = 0
                    data_lines: list[str] = []
                    pending_id: str | None = None
                    async for line in resp.aiter_lines():
                        if line.startswith("data:"):
                            data_lines.append(line[5:].lstrip())
                        elif line.startswith("id:"):
                            pending_id = line[3:].strip()
                        elif line == "" and data_lines:
                            # El id avanza solo cuando el evento llegó completo.
                            if pending_id is not None:
                                last_id = pending_id
                            yield "\n".join(data_lines)
                            data_lines, pending_id = [], None
            except (TimeoutError, httpx.HTTPError) as exc:
                retries += 1
                if retries > max_retries:
                    raise
                wait = min(2**retries, 60)
                log.warning("Stream cortado (%s); reintento %d en %ds", exc, retries, wait)
                await asyncio.sleep(wait)
    finally:
        if own_client:
            await client.aclose()


async def replay_events(path: Path, *, speed: float = 0.0) -> AsyncIterator[str]:
    """Reproduce una grabación JSONL. Con speed > 0 respeta los tiempos originales (x speed)."""
    from datetime import datetime

    previous: datetime | None = None
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            if speed > 0:
                try:
                    ts = datetime.fromisoformat(json.loads(line)["meta"]["dt"].replace("Z", "+00:00"))
                except (KeyError, ValueError):
                    ts = None
                if ts and previous and ts > previous:
                    await asyncio.sleep((ts - previous).total_seconds() / speed)
                if ts:
                    previous = ts
            yield line
