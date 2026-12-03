# GridPulse ⚡ Real-time GB electricity grid pipeline

![CI](https://github.com/aneeqkakroo/GridPulse/actions/workflows/ci.yml/badge.svg)

A streaming data pipeline that ingests **live Great Britain electricity data**, processes it with **Kafka and Spark Structured Streaming**, and serves a **live Grafana dashboard** showing how green the grid is right now: generation mix, low-carbon share, imports, regional carbon intensity and alerts.

Built to production patterns: data contracts, a dead-letter queue, deduplication with event-time watermarks, idempotent upserts for exactly-once results, chaos testing, unit tests and CI.

![GridPulse dashboard](docs/dashboard.jpg)

*A real December evening: 36% low-carbon, GB exporting 1.3 GW, gas still the largest single source, and Scotland at 0 gCO₂/kWh while South Wales hit 388, drawn on NESO's official region boundaries.*

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Public APIs (no key needed)"]
        E["Elexon BMRS<br/>FUELINST<br/>(5-min generation by fuel)"]
        C["Carbon Intensity API<br/>(30-min, 14 regions)"]
    end

    subgraph Producers["Python producers"]
        PE["elexon.py"]
        PC["carbon.py"]
    end

    subgraph Kafka["Kafka 4.2 (KRaft)"]
        TG[("grid.generation.raw")]
        TC[("grid.carbon.regional.raw")]
        TD[("grid.dlq")]
        TA[("grid.alerts")]
    end

    subgraph Spark["Spark 4.0 Structured Streaming"]
        V["Parse + validate<br/>(data contract)"]
        D["Deduplicate<br/>(1 h watermark)"]
        W["30-min windows<br/>(alerts)"]
    end

    subgraph Storage
        B[("Bronze<br/>raw Parquet")]
        S[("Silver<br/>clean Parquet")]
        PG[("Postgres 18<br/>tables + views")]
    end

    G["Grafana 12<br/>dashboard"]

    E --> PE --> TG
    C --> PC --> TC
    TG & TC --> V
    TG & TC --> B
    V -- invalid --> TD
    V --> D --> S
    D -- "foreachBatch upsert" --> PG
    V --> W --> TA
    W --> PG
    PG --> G
```

| Layer | What happens |
|---|---|
| **Ingest** | Producers poll two APIs, keep a **file-based watermark** so restarts never re-send or skip data, and publish JSON keyed by entity (`fuelType`, `regionid`) with `acks=all` and idempotence. |
| **Bronze** | Every raw message is archived to Parquet, partitioned by day: an audit trail that can be replayed. |
| **Validate** | Messages are parsed against a schema (the data contract). Anything that fails goes to a **dead-letter topic** with the reason and its source offset, so one bad record never stops the pipeline. |
| **Silver** | Valid readings are deduplicated on their natural key with a **1-hour event-time watermark**, which keeps state bounded. |
| **Serve** | `foreachBatch` **upserts** into Postgres (`ON CONFLICT DO UPDATE`, newest wins). SQL views compute 30-minute settlement-period aggregates. |
| **Alert** | Spark raises `WIND_DROP` / `COAL_ONLINE` from 30-minute windows and `HIGH_CARBON` from regional forecasts, to Postgres (the dashboard) and Kafka (for downstream consumers). |

---

## Quick start

Requirements: Docker (Docker Desktop or OrbStack, about 6 GB RAM) and Python 3.12 (only for running tests locally).

```bash
make setup   # creates .env with random passwords + a local venv
make up      # starts Kafka, topics, producers, Spark, Postgres, Grafana
```

| Service | URL |
|---|---|
| Grafana dashboard | http://localhost:3000 (view without login) |
| Kafka UI | http://localhost:8080 |
| Spark UI | http://localhost:4040 |

Data appears within a minute or two. Run `make` to list every command.

---

## Reliability: how the pipeline behaves when things go wrong

| Failure | Defence |
|---|---|
| Producer crashes or restarts | Watermark saved **after** Kafka confirms delivery: at-least-once, never data loss. `restart: unless-stopped` brings it back. |
| Network retry duplicates a message | Producer idempotence (`enable.idempotence=true`) |
| Same data sent twice (re-runs, replays) | Spark `dropDuplicates` on `(fuelType, startTime)`, then the Postgres upsert on the same key |
| Malformed or schema-breaking message | Routed to `grid.dlq` with `error_reason`, topic, partition and offset |
| Data arriving very late | Dropped by the event-time watermark; still kept in bronze for audit |
| Spark crashes mid-batch | Checkpoints + replayable Kafka source + idempotent sink = **effectively exactly-once** |
| Corrected or revised source values | Upsert overwrites, but only if `publish_time` is newer, so an old replay can't undo a correction |

### Chaos testing

```bash
make chaos         # sends malformed, schema-breaking, duplicate and 3-day-late data
make chaos-check   # verifies each defence
```

```
PASS  malformed messages reached the DLQ
PASS  schema violations reached the DLQ
PASS  malformed messages labelled malformed_json
PASS  late reading dropped by the watermark (rows with 999999 MW) (0)
PASS  no duplicate readings in Postgres (rows - unique keys) (0)
PASS  no CHAOS rows leaked into Postgres (0)
All defences held.
```

---

## Design decisions

| Decision | Why |
|---|---|
| **Kafka between producers and Spark** | Decouples ingestion from processing; a durable, replayable log lets consumers fail, restart or be added without losing data. |
| **KRaft mode** (no ZooKeeper) | ZooKeeper was removed in Kafka 4.0; one container runs as both broker and controller. |
| **Key by `fuelType` / `regionid`** | Kafka only orders messages *within* a partition, so each entity's readings stay in order. |
| **`startingOffsets = earliest`** | The first run processes history; after that the checkpoint decides. |
| **DLQ instead of failing or dropping** | Good data keeps flowing and bad data is kept, with the reason, for fixing and replay. |
| **1-hour dedup watermark** | Data normally arrives within 5 minutes; 1 hour gives slack for producer outages while keeping state small. |
| **Aggregation in Postgres views, not Spark** | Chaining Spark's `dropDuplicates` with a window aggregation is only allowed in append mode, which would delay results by about 1.5 hours. Spark guarantees correct, deduplicated rows; SQL views (`date_bin`) aggregate them. |
| **Alert maths is duplicate-insensitive** | Window alerts run on the non-deduplicated stream, so they use `max` and first/last-by-time instead of `avg`, `sum` or `count`. |
| **Carbon data not deduplicated in Spark** | Forecasts get revised; the upsert keeps the *latest* value, while `dropDuplicates` would keep the first. |
| **Choropleth from official boundaries** | Grafana's Dynamic GeoJSON layer joins query rows to shapes by `id`, so the map colours itself from live data. The boundary file is preprocessed once by a script in the repo (reproject, simplify, re-key) rather than edited by hand, so it can be rebuilt when NESO publishes a new version. |
| **Provisioned Grafana** | The data source and dashboard live in git, so `make up` reproduces everything without manual clicking. |

---

## Testing and CI

```bash
make test   # 2 producer tests (local venv) + 12 Spark tests (inside the Spark image, which has Java)
make lint   # ruff
```

Spark logic lives in pure DataFrame functions ([`streaming/transforms.py`](streaming/transforms.py)), separate from sources and sinks. Structured Streaming uses the same API for batch and streaming, so it's tested on small static DataFrames: contract validation, DLQ shape, deduplication, and every alert rule both firing and not firing (including *"wind drop is not fooled by duplicate readings"*).

[GitHub Actions](.github/workflows/ci.yml) runs lint and all tests (with Java and PySpark) on every push, and validates `compose.yaml`.

---

## Project structure

```
producers/      elexon.py, carbon.py, chaos.py, common.py (Kafka producer + file watermark)
streaming/      stream_job.py (wiring), transforms.py (pure logic), sinks.py (Postgres/Kafka)
sql/            schema, settlement-period views, alerts table
grafana/        provisioned data source + dashboard JSON
docker/         Spark (with psycopg) and producer images
tests/          pytest suites for producers and Spark transforms
scripts/        chaos_check.sh
```

## Data sources

- [Elexon BMRS Insights API](https://bmrs.elexon.co.uk/api-documentation): `FUELINST`, instantaneous GB generation by fuel type, every 5 minutes
- [National Grid ESO Carbon Intensity API](https://carbonintensity.org.uk/): regional carbon intensity forecasts, every 30 minutes
- [NESO GIS Boundaries for GB DNO Licence Areas](https://www.neso.energy/data-portal/gis-boundaries-gb-dno-license-areas) (2024-05-03), under the NESO Open Data Licence: region shapes for the map. [`scripts/build_region_map.py`](scripts/build_region_map.py) reprojects them from British National Grid (EPSG:27700) to WGS84, simplifies them (2.9 MB → 137 KB) and maps NESO's licence-area codes to the API's region IDs.

## What I'd add next

- **Cloud deployment:** Azure Event Hubs (Kafka-compatible endpoint) + Databricks running the same Spark job, provisioned with Terraform
- **Schema Registry** (Avro/Protobuf) to enforce data contracts at the producer, not only in Spark
- A **read-only Postgres role** for Grafana, and migrations managed with Flyway or Alembic
- **Replay tooling** for the DLQ: fix a record and re-publish it to the source topic
