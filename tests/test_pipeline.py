import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import httpx
import pytest

from wiki_stream_pulse.anomaly import EwmaDetector
from wiki_stream_pulse.events import parse_change
from wiki_stream_pulse.pipeline import Pipeline
from wiki_stream_pulse.sources import replay_events, sse_events
from wiki_stream_pulse.windows import TumblingWindows

SAMPLE = Path(__file__).parents[1] / "data" / "sample" / "recentchange_sample.jsonl"
T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def raw(i: int, seconds: float, wiki: str = "eswiki", kind: str = "edit", bot: bool = False) -> str:
    dt = (T0 + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")
    return json.dumps(
        {
            "meta": {"dt": dt, "id": f"id-{i}", "domain": "x"},
            "type": kind,
            "wiki": wiki,
            "bot": bot,
            "length": {"old": 100, "new": 130},
        }
    )


def test_parse_change_valido_y_malformados():
    c = parse_change(raw(1, 0, kind="new", bot=True))
    assert c is not None and c.wiki == "eswiki" and c.bot and c.bytes_delta == 30 and c.ts == T0
    assert parse_change("{no es json") is None
    assert parse_change(json.dumps({"meta": {"dt": "2026-01-01T00:00:00Z"}})) is None  # sin id ni wiki


def test_ventanas_watermark_tardios_y_duplicados():
    w = TumblingWindows(timedelta(seconds=10), lateness=timedelta(seconds=2))
    closed = []
    for i, s in enumerate([1, 3, 9, 11]):  # ventana [0,10) y empieza [10,20)
        closed += w.add(parse_change(raw(i, s)))
    assert closed == []  # watermark = 11 - 2 = 9 < 10: aún abierta
    assert w.add(parse_change(raw(1, 3))) == []  # duplicado por id
    closed += w.add(parse_change(raw(10, 12.5)))  # watermark 10.5 → cierra [0,10)
    assert len(closed) == 1 and closed[0].total == 3
    w.add(parse_change(raw(11, 5)))  # llega tarde para una ventana ya publicada
    rest = w.flush()
    assert [x.total for x in rest] == [2]
    assert (w.stats.accepted, w.stats.duplicates, w.stats.late) == (5, 1, 1)


def test_ewma_detecta_pico_y_no_falsos_positivos():
    d = EwmaDetector(alpha=0.1, threshold=3.5, warmup=10)
    normal = [100 + (i % 5) - 2 for i in range(40)]
    assert all(d.update(v) is None for v in normal)
    alert = d.update(180)
    assert alert is not None and alert.z > 3.5
    assert d.update(101) is None  # vuelve a lo normal


def test_replay_de_la_muestra_real_conserva_todos_los_eventos(tmp_path):
    pipe = Pipeline(tmp_path, window=timedelta(seconds=10), lateness=timedelta(seconds=5))
    s = asyncio.run(pipe.run(replay_events(SAMPLE)))
    lines = sum(1 for line in SAMPLE.open() if line.strip())
    assert s.received == lines
    assert s.accepted + s.duplicates + s.late + s.malformed == s.received
    total = (
        duckdb.connect().execute(f"SELECT sum(changes) FROM read_parquet('{tmp_path}/windows/*.parquet')").fetchone()[0]
    )
    assert total == s.accepted  # lo escrito en Parquet cuadra con lo aceptado
    starts = (
        duckdb.connect()
        .execute(f"SELECT count(DISTINCT window_start) FROM read_parquet('{tmp_path}/windows/*.parquet')")
        .fetchone()[0]
    )
    assert starts == s.windows


def test_sse_reconecta_con_last_event_id():
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.headers.get("Last-Event-ID"))
        if len(calls) == 1:
            body = 'id: [{"offset":1}]\ndata: {"a": 1}\n\nid: [{"offset":2}]\ndata: {"a"'
            return httpx.Response(200, stream=_Broken(body.encode()))
        return httpx.Response(200, content=b'id: [{"offset":3}]\ndata: {"a": 3}\n\n')

    async def collect():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        out = []
        async for data in sse_events("https://example.test/stream", client=client, max_retries=2):
            out.append(data)
            if len(out) == 2:
                break
        await client.aclose()
        return out

    import wiki_stream_pulse.sources as src

    async def no_sleep(_):
        return None

    original = src.asyncio.sleep
    src.asyncio.sleep = no_sleep
    try:
        out = asyncio.run(collect())
    finally:
        src.asyncio.sleep = original
    assert out == ['{"a": 1}', '{"a": 3}']
    assert calls == [None, '[{"offset":1}]']  # retoma desde el último evento completo


class _Broken(httpx.AsyncByteStream):
    """Entrega el cuerpo y luego simula un corte de red."""

    def __init__(self, body: bytes) -> None:
        self.body = body

    async def __aiter__(self):
        yield self.body
        raise httpx.ReadError("conexión cortada")


@pytest.mark.parametrize("speed", [0.0])
def test_replay_sin_espera(speed):
    async def first():
        async for line in replay_events(SAMPLE, speed=speed):
            return line

    assert parse_change(asyncio.run(first())) is not None


def test_ventanas_parciales_no_alimentan_al_detector(tmp_path):
    pipe = Pipeline(tmp_path, window=timedelta(seconds=10), lateness=timedelta(seconds=1))
    # 3 ventanas: la primera y la última parciales (pocos eventos), la del medio completa
    events = [raw(i, 8 + i * 0.1) for i in range(3)]
    events += [raw(100 + i, 10 + i * 0.05) for i in range(150)]
    events += [raw(500 + i, 21 + i * 0.1) for i in range(2)]

    async def source():
        for e in events:
            yield e

    s = asyncio.run(pipe.run(source()))
    rows = (
        duckdb.connect()
        .execute(f"SELECT window_start, partial FROM read_parquet('{tmp_path}/windows/*.parquet') ORDER BY 1")
        .fetchall()
    )
    assert [p for _, p in rows] == [True, False, True]
    assert pipe.detectors["total_changes"].n == 1  # solo la ventana completa
    assert s.accepted == len(events)
