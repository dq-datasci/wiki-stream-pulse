# Wiki Stream Pulse

**Real-time stream processing over every edit made to Wikipedia and its sister projects.**
About 30 events per second arrive from the public Wikimedia stream. They are grouped into
event-time windows with watermarks, checked for activity spikes, and written to Parquet.
DuckDB and a live Streamlit dashboard query the Parquet while the stream keeps running.

![Live dashboard](docs/dashboard.png)

## Why it is built this way

| Problem in real streams | What the pipeline does |
|---|---|
| Events arrive late or out of order | Tumbling windows on **event time** (`meta.dt`) with a **watermark** (`max seen − lateness`). A window closes once the watermark passes its end; later events are counted as `late`, not silently added, so published numbers never change. |
| The connection drops | SSE reconnection with exponential backoff and `Last-Event-ID`, so the server resumes where it stopped. The ID only advances when an event arrives complete. |
| Reconnecting can repeat events (at-least-once) | Deduplication by event ID within each open window. |
| The first and last windows are incomplete | They are stored with `partial = true` and kept out of the detector and the charts, so they do not look like activity drops. |
| Spikes have to be found without storing history | EWMA mean and variance per series (total and each high-volume wiki). Alerts fire at \|z\| ≥ 3.5 after a warm-up; an outlier updates the baseline with less weight so it does not hide the next one. |
| Writer and reader run as different processes | Each closed window becomes a Parquet file, written to a temp file and atomically renamed. DuckDB reads `*.parquet` without locks or half-written files. |
| Privacy | Only the fields the pipeline needs are kept: no usernames, page titles or comments. |

```mermaid
flowchart LR
  A[Wikimedia EventStreams<br/>SSE · ~30 ev/s] --> B[parse + validate]
  R[JSONL recording<br/>offline replay] --> B
  B --> C[event-time windows<br/>watermark · dedup]
  C --> D[EWMA spike detector]
  C --> E[(Parquet<br/>windows/)]
  D --> F[(Parquet<br/>alerts/)]
  E --> G[DuckDB]
  F --> G
  G --> H[Streamlit live dashboard]
```

## Run it

Requires [uv](https://docs.astral.sh/uv/).

```bash
uv sync --all-extras

# 1) Live stream (stops after 10 minutes; Ctrl+C also closes cleanly)
uv run wikipulse run --out data/output --window 60 --minutes 10

# 2) In another terminal: the dashboard, refreshing every 5 s
uv run streamlit run src/wiki_stream_pulse/dashboard.py -- --out data/output

# No network? Replay the bundled 95-second recording in real time
uv run wikipulse run --replay data/sample/recentchange_sample.jsonl --speed 1 --window 10 --out data/output
```

Wikimedia asks clients to identify themselves: set `WIKIPULSE_USER_AGENT="my-app/1.0 (contact)"`.

Query the results directly:

```sql
-- duckdb
SELECT wiki, sum(changes) AS changes, round(avg(bot_changes / changes), 2) AS bot_share
FROM 'data/output/windows/*.parquet' WHERE NOT partial
GROUP BY wiki ORDER BY changes DESC LIMIT 10;
```

## Tests

`uv run pytest` covers:

- parsing of malformed events;
- windows with late and duplicate events;
- the detector, with no false positives on noise;
- SSE reconnection resuming from the last complete event;
- partial windows;
- an end-to-end replay of real data, whose Parquet totals match the accepted count.

CI runs lint, the tests and the offline replay.

---

## Resumen en español

Pipeline de streaming en tiempo real sobre todas las ediciones de Wikipedia y proyectos hermanos (~30 eventos/s):

- Agrupa en ventanas por **tiempo de evento** con **watermark**.
- Descarta duplicados y cuenta los tardíos.
- Detecta picos con **EWMA**.
- Escribe Parquet de forma atómica, consultable con **DuckDB** mientras corre.
- Muestra un **dashboard en vivo** en Streamlit.

Se reconecta solo con `Last-Event-ID`. No guarda usuarios, títulos ni comentarios. Incluye una grabación real para probarlo sin red.

## License

[MIT](LICENSE) · [David Quintela](https://dq-datasci.github.io). Event data comes from the public [Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service) service and is subject to Wikimedia's terms.
