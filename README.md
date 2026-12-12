# Bangkok PM2.5 Data Pipeline (`bkk-pm25-pipeline`)

[![CI](https://github.com/DomeGitHub101/bkk-pm25-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/DomeGitHub101/bkk-pm25-pipeline/actions/workflows/ci.yml)

A containerized, end-to-end ELT data pipeline for Bangkok air quality monitoring. It ingests hourly PM2.5 readings from Thailand's Pollution Control Department (**Air4Thai** API) into **PostgreSQL 16**, transforms and validates them through a **Medallion architecture** (`raw` → `core` → `mart`) covering **all 50 districts of Bangkok (เขต)**, orchestrates hourly runs with **Apache Airflow 3**, and serves a live **FastAPI + Leaflet** choropleth map dashboard.

---

## Problem Statement

Air4Thai publishes a single nationwide JSON snapshot of the latest hour across 173 stations, with no history endpoint and several real-world data quirks: Bangkok districts are buried inside free-text Thai addresses, missing sensor readings are encoded as `-1`, some stations report midnight as `24:00`, two of Bangkok's 50 districts lack their own monitoring station, and the server presents an incomplete TLS certificate chain.

`bkk-pm25-pipeline` solves this with a reproducible, analytics-ready ELT pipeline featuring:
- **Immutable raw snapshots** (`raw.air4thai_snapshot`) archiving every untouched JSONB API response so historical parsing changes can always be replayed.
- **Layered PostgreSQL modeling** (`raw` → `core` → `mart`) normalizing stations and hourly readings into SQL marts for all 50 Bangkok districts — including rolling 24-hour averages aligned with Thailand's 37.5 µg/m³ standard.
- **Automated data quality gates & CI** combining a pure-Python `validate` task, `pytest` unit tests, and **GitHub Actions CI** that builds the full SQL schema against a live PostgreSQL 16 service container.
- **Containerized orchestration & serving** via **Apache Airflow 3** (`bkk_pm25_pipeline` DAG) and a read-only **FastAPI + Leaflet** web dashboard running together on Docker Compose.

---

## Architecture

```mermaid
flowchart LR
    API["Air4Thai API (173 stations nationwide)"] -->|"hourly (15 * * * *)"| Ext
    subgraph Airflow["Apache Airflow 3 (bkk_pm25_pipeline DAG)"]
        Ext["1. extract"] --> Trn["2. transform"] --> Val["3. validate"] --> Ld["4. load"]
    end
    Ext -->|"raw JSONB"| Raw["Postgres 16: raw (air4thai_snapshot)"]
    Ld -->|"idempotent upsert"| Core["Postgres 16: core (dim_station, fact_pm25_hourly)"]
    Seed["dim_district (50 Bangkok districts)"] --> Mart
    Core -->|"SQL views & functions"| Mart["Postgres 16: mart (50-district views & 24h rollups)"]
    Mart -->|"read-only SQL"| Dash["FastAPI + Leaflet Dashboard (:8050)"]
```

| Schema | Layer | Contents |
| :--- | :--- | :--- |
| `raw` | Bronze | `air4thai_snapshot` — untouched hourly JSONB payloads from Air4Thai for full auditability and replayability. |
| `core` | Silver | `dim_district` (50 seeded Bangkok districts + centroids), `dim_station` (cleaned station metadata), and `fact_pm25_hourly` (deduplicated hourly readings). |
| `mart` | Gold (Views & Functions) | `v_district_station_map`, `v_district_pm25_hourly`, `v_district_pm25_latest`, `v_district_pm25_24h`, `v_district_pm25_rolling24h`, `v_district_pm25_daily`, and `pm25_by_district()`. |

### DAG Tasks (`bkk_pm25_pipeline`)

| Task | Responsibility |
| :--- | :--- |
| `extract` | Calls the Air4Thai JSON API using a vendored CA bundle (TLS verification kept on) and inserts the full payload into `raw.air4thai_snapshot`. |
| `transform` | Filters Bangkok stations, parses Thai district names (`"แขวงคลองจั่น, เขตบางกะปิ,กรุงเทพฯ"` → `บางกะปิ`), converts `-1` sentinels to `NULL`, and normalizes `24:00` timestamps into `Asia/Bangkok` ISO timestamps. |
| `validate` | Enforces data quality rules (minimum 30 Bangkok stations, non-null unique `station_id`, PM2.5 within `0–1000` µg/m³). Fails the run before bad data reaches `core`. |
| `load` | Performs idempotent `INSERT ... ON CONFLICT DO UPDATE` upserts into `core.dim_station` and `core.fact_pm25_hourly`. |

---

## Data Model

```mermaid
erDiagram
    RAW_AIR4THAI_SNAPSHOT {
        bigserial snapshot_id PK
        timestamptz fetched_at
        jsonb payload
    }

    DIM_DISTRICT {
        smallint district_code PK
        text name_th UK
        text name_en UK
        float8 lat
        float8 lon
    }

    DIM_STATION {
        text station_id PK
        text name_th
        text name_en
        text area_th
        text district_th
        float8 lat
        float8 lon
        timestamptz last_seen_at
    }

    FACT_PM25_HOURLY {
        text station_id PK,FK
        timestamptz measured_at PK
        numeric pm25
        smallint aqi
        smallint color_id
        bigint snapshot_id FK
        timestamptz loaded_at
    }

    V_DISTRICT_PM25_HOURLY {
        smallint district_code
        text district_th
        timestamptz measured_at
        numeric pm25
        text level
        int n_stations
        text method
    }

    V_DISTRICT_PM25_24H {
        smallint district_code
        text district_th
        numeric pm25_24h
        text level_24h
        numeric max_1h
        int n_hours
    }

    V_DISTRICT_PM25_DAILY {
        smallint district_code
        date day
        numeric pm25_avg
        text level
        numeric pm25_max
        int hours_over_37_5
    }

    RAW_AIR4THAI_SNAPSHOT ||--o{ FACT_PM25_HOURLY : "traces"
    DIM_STATION ||--o{ FACT_PM25_HOURLY : "records"
    DIM_DISTRICT ||--o{ V_DISTRICT_PM25_HOURLY : "maps via station or nearest"
    FACT_PM25_HOURLY }o--o{ V_DISTRICT_PM25_HOURLY : "aggregates hourly"
    V_DISTRICT_PM25_HOURLY ||--o{ V_DISTRICT_PM25_24H : "trailing 24h avg"
    V_DISTRICT_PM25_HOURLY ||--o{ V_DISTRICT_PM25_DAILY : "aggregates daily"
```

### Mart Grains & Views
- **`mart.v_district_pm25_hourly`**: One row per `(district_code, measured_at)` with averaged PM2.5, Thai PCD level label, contributing station IDs, and `method` (`in_district` vs `nearest_station`).
- **`mart.v_district_pm25_latest`**: One row per Bangkok district (all 50) showing the latest reading within the past 6 hours, ordered worst-first.
- **`mart.v_district_pm25_24h` & `mart.v_district_pm25_rolling24h`**: 24-hour trailing averages for comparing against Thailand's 37.5 µg/m³ standard, exposing `n_hours` for transparency.
- **`mart.v_district_pm25_daily`**: Calendar-day summary (`Asia/Bangkok`) per district with daily average, peak hourly PM2.5, and `hours_over_37_5`.
- **`mart.pm25_by_district(name, hours)`**: Helper table function accepting either Thai or English district names (e.g. `'บางนา'` or `'Chatuchak'`).

### Example Queries

More queries are available in [`sql/queries/examples.sql`](sql/queries/examples.sql).

```sql
-- Query one district over the last 24h (Thai or English name)
SELECT * FROM mart.pm25_by_district('บางนา');

-- All 50 districts right now, worst first
SELECT district_th, pm25, level, method FROM mart.v_district_pm25_latest;

-- Hours above the Thai 24h standard (37.5 µg/m³) in the last 7 days
SELECT district_th, count(*) AS hours_over_standard
FROM mart.v_district_pm25_hourly
WHERE measured_at >= now() - interval '7 days' AND pm25 > 37.5
GROUP BY district_th
ORDER BY 2 DESC;
```

> PM2.5 levels follow the Thai Pollution Control Department (PCD) 2023 bands:
> `0–15` ดีมาก · `15.1–25` ดี · `25.1–37.5` ปานกลาง · `37.6–75` เริ่มมีผลกระทบต่อสุขภาพ · `>75` มีผลกระทบต่อสุขภาพ

---

## Quickstart

### Requirements
- Docker & Docker Compose (Docker Desktop)
- Python 3.12+ (optional, for running local `pytest` unit tests)

### 1. Start the Pipeline & Dashboard

```bash
cp .env.example .env                # set AIRFLOW_JWT_SECRET and optional host ports
docker compose up -d                # starts Postgres 16, Airflow 3, and FastAPI Dashboard
```

- **Airflow UI**: `http://localhost:8080` (default login: `airflow` / `airflow`). The `bkk_pm25_pipeline` DAG starts unpaused and runs hourly at minute 15 (`15 * * * *`). Click ▶ to trigger an immediate run.
- **Interactive Dashboard**: `http://localhost:8050` — 50-district Leaflet choropleth map, district ranking, and hourly + 24h rolling trend charts (auto-refreshes every 5 minutes).
- **PostgreSQL Warehouse**: Connect via `psql` or any GUI client (DBeaver, pgAdmin, Metabase) on `localhost:5433` (database / user / password: `pm25`).

```bash
docker compose exec postgres psql -U pm25 -d pm25
```

> If ports `8080`, `5433`, or `8050` are already in use, override `AIRFLOW_PORT`, `PM25_DB_PORT`, or `DASHBOARD_PORT` in `.env`.

### 2. Upgrading an Existing Database

Init scripts in `sql/init/` run automatically only when the Postgres volume is first created. To apply newer mart views to an already running database:

```bash
docker compose exec postgres psql -U pm25 -d airflow -f /docker-entrypoint-initdb.d/05_mart_24h.sql
```

---

## Project Structure

```text
bkk-pm25-pipeline/
├── .github/workflows/ci.yml           # GitHub Actions CI (pytest + Postgres 16 schema build)
├── dags/
│   ├── bkk_pm25_dag.py                # Hourly Airflow 3 TaskFlow DAG (extract -> transform -> validate -> load)
│   └── pm25/
│       ├── transform.py               # Pure-Python parsing, cleaning, and data quality rules
│       └── certs/                     # Vendored Let's Encrypt intermediates for Air4Thai TLS
├── dashboard/
│   ├── Dockerfile                     # Container image for the read-only dashboard service
│   ├── app.py                         # FastAPI JSON API (/api/latest, /api/district/{code}, /api/bangkok)
│   └── static/
│       ├── index.html                 # Leaflet choropleth map, 50-district ranking, and SVG trend chart
│       └── bkk_districts.geojson      # Simplified boundaries for all 50 Bangkok districts
├── docs/images/                       # README visual screenshots & architecture diagram
├── sql/
│   ├── init/
│   │   ├── 01_database.sql            # Creates pm25 role and database
│   │   ├── 02_schema.sql              # raw, core, and mart schemas + base tables & indexes
│   │   ├── 03_seed_districts.sql      # Seeds all 50 Bangkok districts with approximate centroids
│   │   ├── 04_mart.sql                # District mapping, hourly/latest views, and pm25_by_district()
│   │   └── 05_mart_24h.sql            # Rolling 24h, current 24h, and daily summary views
│   └── queries/examples.sql           # Ready-to-run analytical SQL queries
├── tests/
│   ├── fixtures/air4thai_sample.json  # Sample Air4Thai JSON payload fixture
│   └── test_transform.py              # pytest unit tests for parsing, midnight handling, and validation
├── docker-compose.yml                 # PostgreSQL 16 + Airflow 3 + FastAPI Dashboard stack
└── pyproject.toml                     # pytest configuration
```

---

## Data Quality & Testing

Quality is enforced across transformation logic, runtime pipeline execution, and database schema builds:

- **`pytest` (`tests/test_transform.py`)**: Unit tests covering Thai district regex extraction, `-1`/blank sentinel conversion, `24:00` midnight rollover to `Asia/Bangkok` timestamps, Bangkok station filtering, and validation error/warning conditions.
- **Airflow `validate` Task**: Runtime data quality gate checking minimum station count (`>= 30`), missing/duplicate `station_id`, and physical PM2.5 bounds (`0–1000` µg/m³) — halting the run before corrupt records reach `core`.
- **GitHub Actions CI (`.github/workflows/ci.yml`)**: Runs `pytest -v` and applies all `sql/init/*.sql` scripts sequentially against a fresh **PostgreSQL 16** service container on every push and pull request.

```bash
pip install pytest
pytest -v
```

---

## Known Data Quirks & Design Decisions

- **Covering 50 districts with 59 stations**: 48 districts have at least one station of their own (averaged in `v_district_pm25_hourly`); districts without a station (currently `บางคอแหลม` and `บึงกุ่ม`) fall back to the nearest station by great-circle distance to the district centroid. The `method` column (`in_district` vs `nearest_station`) keeps this transparent.
- **24-hour standard vs. hourly spikes**: Thailand's PCD PM2.5 standard (`37.5 µg/m³`) is defined as a 24-hour average. `v_district_pm25_24h` and `v_district_pm25_rolling24h` compute trailing 24h averages and expose `n_hours` so partial-day averages are clearly distinguishable.
- **Incomplete Air4Thai TLS certificate chain**: The Air4Thai server omits its Let's Encrypt intermediate certificates. Instead of disabling TLS verification (`verify=False`), the missing intermediates are vendored in [`dags/pm25/certs/`](dags/pm25/certs/) and combined with `certifi`'s CA bundle at runtime.
- **Missing readings (`-1`) & `24:00` timestamps**: Air4Thai encodes offline sensors as `-1` (normalized to `NULL`) and occasionally reports midnight as `24:00` (rolled over cleanly to `00:00` of the next day in `Asia/Bangkok`).
- **`catchup=False` & flexible district mapping**: Because Air4Thai exposes only the latest hour, backfilling is disabled (`catchup=False`). `core.dim_station.district_th` intentionally omits a foreign key so unexpected station addresses log a warning in `validate` without breaking the hourly load.

---

## Screenshots

### Interactive Bangkok PM2.5 Dashboard (`FastAPI + Leaflet`)
Live 50-district choropleth map, KPI summary cards, 50-district PM2.5 ranking, and hourly vs. 24-hour rolling average trend chart compared against Thailand's `37.5 µg/m³` standard:

![Bangkok PM2.5 Dashboard](docs/images/dashboard.png)

### End-to-End Pipeline & Medallion Architecture
Full hourly flow from the Air4Thai API through Apache Airflow 3 (`extract` → `transform` → `validate` → `load`), PostgreSQL 16 (`raw` → `core` → `mart`), and downstream serving:

![Bangkok PM2.5 Pipeline Architecture](docs/images/pipeline-architecture.png)

---

## Roadmap

- [x] Interactive dashboard with 50-district choropleth map (`dashboard/`: FastAPI + Leaflet)
- [x] Daily aggregate + rolling 24-hour average views (`sql/init/05_mart_24h.sql`)
- [ ] Alerting (LINE / Discord) when a district's 24h average exceeds `37.5 µg/m³`
- [ ] Migrate SQL mart transformations to **dbt** with automated schema & data tests
- [ ] Cloud deployment (GCS + BigQuery) provisioned with **Terraform**

---

## Data Source

- Air quality data © Pollution Control Department, Thailand ([Air4Thai](http://air4thai.pcd.go.th)).
- District centroids are approximate and used only for nearest-station fallback.
- District boundaries on the dashboard map: Royal Thai Survey Department via [OCHA HDX](https://data.humdata.org/dataset/thailand-administrative-boundaries) (CC BY-IGO), simplified.

---

## สรุปโปรเจกต์ภาษาไทย

**`bkk-pm25-pipeline`** คือโปรเจกต์ Data Engineering แบบ **ELT Data Pipeline** รายชั่วโมงสำหรับติดตามค่าฝุ่น PM2.5 ครบทั้ง **50 เขตของกรุงเทพมหานคร** ตั้งแต่การดึงข้อมูลจาก API กรมควบคุมมลพิษ (**Air4Thai**) การจัดเก็บและแปลงข้อมูลแบบ Medallion Architecture ไปจนถึงการแสดงผลบนแผนที่แบบ Interactive โดยมีองค์ประกอบหลักดังนี้:

- **Ingestion & Orchestration (`dags/`, `docker-compose.yml`):** ใช้ **Apache Airflow 3** รัน DAG `bkk_pm25_pipeline` ทุกชั่วโมง (`extract` → `transform` → `validate` → `load`) พร้อมจัดเก็บ Raw JSONB ต้นฉบับไว้ใน `raw.air4thai_snapshot` เพื่อให้สามารถรันย้อนหลัง (replay) ได้เสมอ และจัดการปัญหา TLS certificate chain ของ Air4Thai โดยไม่ปิดการตรวจสอบ SSL
- **Data Warehouse Modeling (`sql/init/`):** ออกแบบ **PostgreSQL 16** เป็น 3 เลเยอร์ ได้แก่ `raw` (Bronze), `core` (Silver: `dim_district`, `dim_station`, `fact_pm25_hourly`), และ `mart` (Gold: วิวรายชั่วโมง, ล่าสุด, ค่าเฉลี่ย 24 ชั่วโมงย้อนหลังเทียบมาตรฐาน 37.5 µg/m³, สรุปรายวัน และฟังก์ชัน `pm25_by_district()`) พร้อมระบบ fallback หาสถานีใกล้เคียงที่สุดสำหรับเขตที่ไม่มีสถานีวัด
- **Data Quality & CI (`tests/`, `.github/workflows/ci.yml`):** ตรวจสอบคุณภาพข้อมูลทั้งตอนรันจริงผ่าน Task `validate` (เช็กจำนวนสถานีขั้นต่ำ, ID ซ้ำ และช่วงค่า PM2.5 0–1000 µg/m³) และมี Unit Test ด้วย `pytest` พร้อมรันทดสอบสร้าง Schema บน PostgreSQL 16 อัตโนมัติผ่าน **GitHub Actions CI**
- **Interactive Dashboard (`dashboard/`):** ให้บริการ Web Dashboard ด้วย **FastAPI + Leaflet** แสดงแผนที่ Choropleth ทั้ง 50 เขต อันดับค่าฝุ่น และกราฟแนวโน้มรายชั่วโมงเทียบค่าเฉลี่ย 24 ชั่วโมง
