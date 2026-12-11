# CampusData — Architecture

**Member:** Nathaniel Odion (Sole Engineer)  
**Version / commit:** S1 draft v1.0.0 / 2  
**Status:** Proposed design

## 1. Need and users

The Campus Data Team uses CampusData to monitor room-level air quality. Currently, the team manually copies data from CSV files produced by room sensors, resulting in duplicate entries and errors. The application allows users to upload CSV files for automated data extraction, view ingestion errors and monitor each room’s indicators, and also supports Kafka streaming. The data retained in PostgreSQL includes the room, measurement timestamp, CO₂ level, temperature and humidity. Authentication is excluded from the prototype; the declared dataset owner is stored as descriptive information only.

- **Expected result:** accurate, deduplicated room-level measurements, accessible error reports and reliable CO₂, temperature and humidity indicators.
- **Scope:** US01–US11, including durable deployment and Kafka streaming.
- **Excluded:** authentication, real sensors, AI and dataset editing.
- **Demo:** create dataset → upload reference CSV → observe 63 accepted readings → filter A101 → re-upload and observe 63 duplicates → demonstrate Kafka ingestion.
- **Error case:** invalid CSV header → failed ingestion, zero inserted readings; retry allowed.

## 2. Backlog and acceptance criteria

All stories are mandatory. Nathaniel Odion is responsible for implementation, testing, documentation and deployment.

| ID | As a user/operator, I want to… | Priority | Given / When / Then | Owner | Tests |
|---|---|---|---|---|---|
| US01 | Create datasets to organise readings | Must | Valid name → create → 201; duplicate → 409 | Nathaniel | F01–F05 |
| US02 | Browse datasets and counts | Must | Existing datasets → list/detail → newest first, correct counts; unknown ID → 404 | Nathaniel | F06–F07 |
| US03 | Delete unwanted datasets | Must | Populated dataset → confirm → 204 and cascade; cancel → no request | Nathaniel | F08–F09, F30 |
| US04 | Upload CSV asynchronously | Must | Valid CSV → upload → 202 + Location; invalid type/size/empty → 415/413/422 | Nathaniel | F10–F12 |
| US05 | Process uploads in background | Must | Pending reference file → worker → succeeded, 63 accepted; invalid header → failed | Nathaniel | F13, F16, F19 |
| US06 | Inspect rejected rows | Must | Mixed fixture → process → 4 accepted, 7 rejected, 1 duplicate; maximum 20 error details | Nathaniel | F14, F17–F18 |
| US07 | Avoid duplicate readings | Must | Reference file already ingested → repeat → 63 duplicates, count unchanged | Nathaniel | F15, F25 |
| US08 | Filter room indicators | Must | Reference data → filter A101 → 21 readings, mean CO₂ 636.1; invalid period → 422 | Nathaniel | F23–F24 |
| US09 | Retry failed uploads | Must | Failed ingestion → retry → pending, report reset; other states → 409 | Nathaniel | F20–F22 |
| US10 | Preserve data across restarts | Must | Witness dataset → restart/recreate → same ID, 63 readings, checksum 46504 | Nathaniel | F25–F27, I04–I10, I18 |
| US11 | Ingest continuous sensor data | Must | Fresh stream → 30 messages → 24 accepted, 3 rejected, 3 duplicates; restart consumer → lag returns to zero | Nathaniel | F32–F34, I22–I23 |

| Stories | Build tasks | Validation tasks | Documentation |
|---|---|---|---|
| US01–03 | Dataset routes, forms, cascade | Creation, list, deletion tests | Dataset proofs |
| US04–07 | Upload, worker, validator, unique key | Fixtures, rollback, repeat upload | Ingestion proofs |
| US08–09 | Statistics, filters, retry | Filter and transition tests | Statistics/retry proofs |
| US10 | Health, volumes, deployments, restore | Restart, outage, restore checks | Infrastructure proofs |
| US11 | Producer, consumer, offsets | Stream fixture and recovery | Kafka proofs |

## 3. Mockups and interactions

**Dataset overview**

```text
CampusData                          [Version]
Name* [____________]  Owner [Team________]
Description [____________________________]
[Create dataset]          [Status / error]
-------------------------------------------
Dataset       Owner   Count   Actions
Building A   Team    63      [Open] [Delete]
```

**Dataset workspace** (no dataset edit route)

```text
[Back] Building A — 63 readings
[Choose CSV] [Upload]      [Status / error]
File       Status    OK  Bad  Dup  Action
sample.csv succeeded 63  0    0    [Report]
bad.csv    failed    -   -    -    [Retry]
-------------------------------------------
Room [All] From [____] To [____] [Filter]
Room | Count | CO2 avg/min/max | Temp | RH | Last
A101 | 21    | 636.1/430/1092 | ...  | ...| ...
```

| State | Behaviour |
|---|---|
| Empty | Show no datasets/uploads/readings and next action |
| Loading | Show loading text; disable active submit control |
| Success | Refresh affected list, count and indicators; poll pending upload to terminal state |
| Error | Show reason; retain form, filters and selected file where possible |
| Delete | Confirm with dataset name/count; cancel sends no DELETE; 204 refreshes list |

Use labelled controls, visible keyboard focus, logical tab order and accessible status messages. Render server text safely. Poll every 2 seconds, maximum 60 attempts (proposed); allow manual refresh.

## 4. Architecture and flows

### Components

```mermaid
flowchart LR
    B[Browser] --> W[Web / Nginx :8080]
    subgraph Private network
      W -->|/api| A[FastAPI :8000]
      A --> D[(PostgreSQL :5432)]
      J[CSV worker] --> D
      S[Simulator] --> K[(Kafka :9092)]
      K --> C[Stream consumer]
      C --> D
      D --- P[(DB volume)]
      K --- Q[(Kafka volume)]
    end
```

### Dataset creation and refused duplicate

```mermaid
sequenceDiagram
    participant U as Browser
    participant A as API
    participant D as PostgreSQL
    U->>A: POST /api/datasets
    A->>D: INSERT
    alt Unique name
        A->>D: COMMIT
        A-->>U: 201 Created
    else Duplicate name
        A->>D: ROLLBACK
        A-->>U: 409 Conflict
    end
```

### CSV ingestion and rollback

```mermaid
sequenceDiagram
    participant U as Browser
    participant A as API
    participant D as PostgreSQL
    participant W as Worker

    U->>A: Upload CSV
    A->>D: Save CSV bytes with pending status
    A->>D: COMMIT
    A-->>U: 202 Accepted + Location

    W->>D: Lock and set status to running
    W->>D: COMMIT

    alt Valid file
        W->>D: Insert unique readings and save report
        W->>D: COMMIT
    else Fatal file error
        W->>D: ROLLBACK
        W->>D: Save failed status in new transaction
        W->>D: COMMIT
    end

    U->>A: GET ingestion
    A->>D: Retrieve ingestion status and report
    D-->>A: Ingestion details
    A-->>U: Current status and report

    opt Retry a non-failed ingestion
        U->>A: POST retry
        A->>D: Lock and check status
        A->>D: ROLLBACK
        A-->>U: 409 Conflict
    end
```

### Kafka ingestion

```mermaid
sequenceDiagram
    participant S as Simulator
    participant K as Kafka
    participant C as Consumer
    participant D as PostgreSQL

    S->>K: Publish JSON to campus.measurements
    K->>C: Deliver record
    C->>C: Validate record
    C->>D: Insert unique readings and update report

    alt Database transaction succeeds
        C->>D: COMMIT
        C->>K: Commit offset
    else Database transaction fails
        C->>D: ROLLBACK
        Note over C,K: Offset not committed, retry record
    end
```

### Deployment

```mermaid
flowchart TB
    subgraph Laptop
        B[Browser / terminal]
        subgraph Compose network campusdata
            W[web:8080] --> A[api:8000] --> D[(db:5432 / pgdata)]
            J[worker] --> D
            S[simulator] --> K[(kafka:9092 / kafkadata)] --> C[stream] --> D
        end
        subgraph k3d cluster / campusdata namespace
            I[Ingress :80] --> L[Web / API x2]
            L --> P[(DB PVC)]
            X[CSV CronJob / Stream] --> P
            Y[Simulator / Kafka PVC] --> X
        end
        B -->|:8080| W
        B -->|:8081| I
    end
    subgraph AWS EC2 / K3s
        T[Ingress :80] --> V[Web / API x2] --> R[(DB PVC)]
        H[CSV CronJob / Stream] --> R
        G[Simulator / Kafka PVC] --> H
    end
    B -->|SSH :22 tunnel localhost:8082| T
    R -.-> Backup[(Off-VM backup)]
```

| Context | User entry | API access | DB from API | Storage |
|---|---|---|---|---|
| Development | localhost:8080 | host.docker.internal:8000 | localhost:5432 | devpgdata; dev Kafka volume |
| Compose | localhost:8080 | api:8000 | db:5432 | pgdata, kafkadata |
| k3d | localhost:8081 → :80 | api:8000 | db:5432 | Local-path PVCs |
| AWS/K3s | localhost:8082 via SSH | api:8000 | db:5432 | VM-backed PVCs + off-VM DB dump |

Development runs API/worker on host and DB/Kafka in Docker. Compose uses a worker loop; Kubernetes uses a one-minute CSV CronJob and continuous stream Deployments. Only web is exposed in full Compose; AWS access uses restricted SSH. Kafka is private (`kafka:9092`; development loopback). Configuration uses environment variables, ConfigMaps and Secrets; never commit credentials.

## 5. Data and contract

### Data dictionary

All fields are NOT NULL unless marked nullable. Types and constraints are planned, subject to code verification.

| Table / column | Type | Constraint / default |
|---|---|---|
| datasets.id | UUID | PK; server UUID v4 |
| name | VARCHAR(120) | UNIQUE; trimmed, 3–120 chars |
| description | TEXT | Nullable; max 2000 chars; NULL |
| owner | VARCHAR(60) | Trimmed, 2–60 chars; `Team` |
| created_at | TIMESTAMPTZ | Server UTC now |
| ingestions.id | UUID | PK; server UUID v4 |
| dataset_id | UUID | FK datasets; ON DELETE CASCADE |
| filename | VARCHAR(255) | Required; no path separators |
| status | VARCHAR(10) | CHECK pending/running/succeeded/failed; pending |
| content | BYTEA | Original CSV; max 1 MiB; never exposed |
| rows_total, rows_accepted, rows_rejected, rows_duplicate | INTEGER (each) | Nullable; NULL initially; CHECK nonnegative |
| errors | JSONB | Default []; maximum 20 details |
| error_message | TEXT | Nullable; NULL |
| created_at | TIMESTAMPTZ | Server UTC now |
| started_at, finished_at | TIMESTAMPTZ | Nullable; NULL |
| measurements.id | BIGINT | PK; DB identity |
| dataset_id | UUID | FK datasets; ON DELETE CASCADE |
| ingestion_id | UUID | FK ingestions; ON DELETE CASCADE |
| room | VARCHAR(30) | Trimmed, 1–30 chars |
| measured_at | TIMESTAMPTZ | Input with timezone |
| co2_ppm | INTEGER | CHECK 250–10000 |
| temperature_c | NUMERIC(4,1) | CHECK -30–60 |
| humidity_pct | NUMERIC(4,1) | CHECK 0–100 |

**Deduplication:** `UNIQUE (dataset_id, room, measured_at)`; use `ON CONFLICT DO NOTHING`. Both ingestion and measurement belong to the same dataset. API timestamps use UTC; measurement count is computed. Successful reports satisfy total = accepted + rejected + duplicate.

### CSV validation

Raw UTF-8 `text/csv`, maximum 1 MiB and 10,000 rows. Exact header:

```csv
room,measured_at,co2_ppm,temperature_c,humidity_pct
A101,2026-10-05T09:00:00+02:00,712,20.8,46.3
```

Check nonempty rows in order: five columns; room 1–30 chars; timezone-aware timestamp; no more than 5 minutes in future; integer CO₂ 250–10000; finite temperature -30–60; finite humidity 0–100. Record first error per row, maximum 20 details. Invalid UTF-8, header, missing data or excessive rows fail the whole file; invalid individual rows do not.

### Status matrix

| Current | Event | Next / result |
|---|---|---|
| None | Upload | pending; 202 |
| pending | Worker claims | running |
| running | Commit results | succeeded |
| running | Fatal error | failed; rollback then save failure |
| failed | Retry | pending; reset counters, errors and processing dates; 200 |
| Any other state | Retry | Unchanged; 409 |

### Kafka

Topic `campus.measurements`, keyed by room, three partitions. JSON contains the same five measurement fields as CSV. Malformed JSON or wrong keys → `Invalid message`; otherwise reuse row validation. The consumer creates `Sensor stream (Kafka)` (owner `Sensors`) with permanent `succeeded` ingestion `kafka:campus.measurements`, empty content and cumulative counters. Commit offsets only after SQL commit. Replays can increase duplicate/rejected counters but cannot duplicate measurements. Retention: 24 hours; no exactly-once guarantee.

### API routes

| Method | Route | Success |
|---|---|---|
| GET / POST | `/api/datasets` | 200 list / 201 created |
| GET / DELETE | `/api/datasets/{id}` | 200 / 204 |
| GET / POST | `/api/datasets/{id}/ingestions` | 200 list (status filter) / 202 upload (`filename` query) |
| GET | `/api/ingestions/{id}` | 200 report (no content bytes) |
| POST | `/api/ingestions/{id}/retry` | 200 pending |
| GET | `/api/datasets/{id}/stats` | 200 room indicators |
| GET | `/api/version` | 200 version |
| GET | `/health/live` | 200, independent of DB |
| GET | `/health/ready` | 200 or 503 if DB/schema unavailable |

Stats: filter by exact room and `[from,to)`; reject from >= to. Group by room; count, CO₂ avg/min/max, temperature/humidity avg, latest timestamp. Round averages to one decimal; empty result `rooms: []`.

### HTTP examples

Illustrative abbreviated responses; `{id}` represents a valid UUID.

```http
POST /api/datasets
Content-Type: application/json

{"name":"Building A","owner":"Team"}

201 Created
{"id":"{id}","name":"Building A","measurement_count":0,...}
```

```http
POST /api/datasets/{id}/ingestions?filename=sample.csv
Content-Type: text/csv

[raw CSV bytes]

202 Accepted
Location: /api/ingestions/{ingestion_id}
{"id":"{ingestion_id}","status":"pending",...}
```

| Request / condition | Response |
|---|---|
| POST `/api/ingestions/{id}/retry` when succeeded | 409 `{"detail":"Ingestion cannot be retried"}` |
| POST upload with body > 1,048,576 bytes | 413 `{"detail":"File too large"}` |
| DELETE `/api/datasets/{id}` | 204, no body |

| Error | Meaning |
|---|---|
| 404 | Dataset or ingestion missing |
| 409 | Duplicate dataset name or refused retry |
| 413 | File exceeds size limit |
| 415 | Expected text/csv |
| 422 | Invalid parameters, body or empty file |
| 503 | Database unavailable |
| 500 | Unexpected failure; rollback, log sanitized details, generic client response |

### Reference test expectations

| Fixture | Total | Accepted | Rejected | Duplicate |
|---|---:|---:|---:|---:|
| Reference CSV | 63 | 63 | 0 | 0 |
| Mixed errors | 12 | 4 | 7 | 1 |
| Repeat reference CSV | 63 | 0 | 0 | 63 |
| Fresh Kafka stream | 30 | 24 | 3 | 3 |

Invalid header must fail with zero inserted measurements. These are expected results, not executed tests.

## 6. Code layout and transactions

| Planned module | Responsibility / invariant | Dependencies | Tests |
|---|---|---|---|
| main.py | Routes, version, health | FastAPI, database | F26–F27 |
| database.py | Engine, session lifecycle | SQLAlchemy | F05, F25 |
| models.py | Schema, cascade, unique key | SQLAlchemy | F08, F15 |
| schemas.py | Validation, serialization | Pydantic | F01–F05, F10 |
| routes.py | HTTP request/response | schemas, services | F10–F12, F20–F24 |
| services.py | Dataset, retry, stats transactions | models, database | F05, F20–F24 |
| ingestion.py | Shared pure CSV/row checks | Standard library | F14, F16–F18, F32 |
| worker.py | Claim and process CSV | ingestion, database | F13, F16, F19, I21 |
| stream.py / simulator.py | Kafka consumer / producer | Kafka client, ingestion, DB | F32–F34, I22–I23 |
| init_db.py | Explicit schema creation | models, database | F26 |
| web/ | UI and Fetch API | Browser | F28–F31 |
| compose*.yaml, k8s/ | Deployment and persistence | Images, volumes | I01–I23 |

- One session per request/job; close in `finally` or context manager. Services own mutation commit/rollback.
- Worker claims with `FOR UPDATE SKIP LOCKED`; commit running separately. Process measurements and report atomically; rollback on failure and record failed in a new transaction.
- Retry locks ingestion with `FOR UPDATE`; check status before reset. Stream serializes report updates with row locks; commit DB before Kafka offset.
- Run `init_db` explicitly before traffic. `create_all()` creates missing tables, not migrations of existing schemas.


## 7. Risks and measures

| Risk | User effect | Detection | Measure | Remaining limit |
|---|---|---|---|---|
| API failure | Unavailable UI | Health/logs | Two API replicas in Kubernetes | Single node |
| DB failure | Reads/writes fail | Readiness 503 | Rollback; reconnect; retain Kafka offsets | No DB HA |
| Node loss | Data loss | PVC/witness checks | Off-VM DB backup and restore test | Kafka backlog not in DB dump |
| Exposed secret | Unauthorized access | Git/log review | Runtime secrets, restricted SSH | No app authentication |
| Forgotten cloud resource | Charges | AWS inventory | Delete VM and unused resources; verify | Account-dependent cost |
| Worker crash | Stuck running upload | Status age/logs | Preserve bytes; document remediation | No auto stale-job recovery |
| Kafka outage/replay | Delayed readings or repeated counters | Consumer lag | Durable broker; resume offsets; unique key | 24 h retention |