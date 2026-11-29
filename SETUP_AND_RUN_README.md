# CreditFlow — Complete Setup, Runbook & Manual Testing Guide

This guide walks through the full project structure, where streamed data and analytics are stored, how the dashboard refreshes, and every step to start, manually test, and verify the streaming platform.

---

## 1. Folder Structure & File Responsibilities

```text
real_time_credit_risk_monitoring_platform/
├── .github/
│   └── workflows/
│       └── ci.yml                  # GitHub Actions CI: runs Python compile, tests (PySpark, Postgres, Redis, API), and Docker build on every push
├── dashboard/
│   └── app.py                      # Streamlit + Plotly dashboard reading precomputed analytics from Redis and manifests from PostgreSQL
├── source/
│   ├── data/
│   │   └── application_train.csv   # Raw Kaggle Home Credit training dataset used to build simulator payloads
│   ├── feature_selection.ipynb     # Notebook that selects 36 raw + 7 derived features and exports selected_features_simulator.csv
│   └── simulator.py                # Reads selected_features_simulator.csv and POSTs loan application events to FastAPI
├── src/
│   ├── __init__.py                 # Exports configuration dataclasses from src.config
│   ├── api.py                      # FastAPI factory (create_api) exposing /health, /application-event, /validate, /analytics/latest, /pipeline/status
│   ├── base_stream.py              # Abstract BaseKafkaStream class encapsulating PySpark Kafka readStream, JSON parsing, trigger, and foreachBatch
│   ├── compute.py                  # CreditRiskETL, CreditRiskAnalytics, and ComputeStream (PySpark ETL/analytics -> Redis)
│   ├── config.py                   # Immutable dataclasses (KafkaConfig, PostgresConfig, RedisConfig, SparkConfig, stream configs, PipelineConfig)
│   ├── db_store.py                 # BatchManifest, PostgresStore (idempotent upserts), and DataStoreStream (Kafka -> PostgreSQL)
│   ├── kafka_client.py             # ApplicationEventProducer wrapping KafkaProducer with lazy connection and UTC event timestamps
│   ├── pipeline.py                 # SparkSessionFactory and CreditFlowPipeline (starts ValidationStream, then DataStoreStream & ComputeStream with restart supervision)
│   ├── schema.py                   # FieldRule and CreditSchema (43 feature contracts + PySpark StructType builders)
│   ├── serving.py                  # RedisAnalyticsStore (publishes and fetches latest analytics JSON, batch trend history, and heartbeat)
│   └── validation.py               # RequestValidator (FastAPI JSON), BatchValidator / validate_batch (PySpark), and ValidationStream
├── tests/
│   └── test_creditflow.py          # Unit and integration tests covering config, schemas, API routes, simulator, pipeline wiring, Postgres, Redis, and PySpark
├── .gitignore                      # Git ignore rules (excludes virtualenvs, CSVs, checkpoints, caches; keeps tests/ tracked)
├── app.py                          # Main execution entrypoint importing src/ classes (supports --mode pipeline | api | all and uvicorn app:app)
├── docker-compose.yml              # Spins up Kafka (KRaft), topic init, PostgreSQL 16, Redis 7, FastAPI API, PySpark pipeline, and Streamlit dashboard
├── Dockerfile                      # Python 3.13 + OpenJDK JRE image for running API, PySpark streaming pipeline, and dashboard
├── README.md                       # High-level architecture and design overview
├── requirements.txt                # Python dependencies for API, PySpark, Kafka, PostgreSQL, Redis, Streamlit, and testing
├── SETUP_AND_RUN_README.md         # This step-by-step runbook and file reference
└── temp_commands                   # Reference Kafka CLI commands for topic creation and console consumption
```

---

## 2. Where Data Is Stored & Dashboard Refresh Details

### Storage & Serving Platforms
1. **Apache Kafka (`apache/kafka:3.9.0`)** — Durable event transport:
   - `application-event-risk-monitoring`: Raw validated HTTP payloads published by FastAPI (`app.py`).
   - `validated-event`: Clean, schema-checked records published by `ValidationStream` (consumed independently by `DataStoreStream` and `ComputeStream`).
   - *(Dead-letter flow is disabled.)*
2. **PostgreSQL 16 (`postgres:16-alpine`, database `creditflow`)** — Persistent SQL storage via `DataStoreStream` (`creditflow-storage` consumer group):
   - `validated_applications`: Stores each application idempotently (`ON CONFLICT (application_id) DO UPDATE`) with key metrics and full `payload_json` (`JSONB`).
   - `batch_manifests`: Stores per-batch accounting (`batch_id`, `source_topic`, `record_count_received`, `record_count_processed`, `record_count_rejected`, timestamps, `status`, `output_location`).
3. **Parquet State Store (`checkpoints/compute_state/batch_*`)** — Managed by `ComputeStream` (`creditflow-compute` consumer group) to persist deduplicated enriched batches so PySpark computes cumulative portfolio analytics across micro-batches.
4. **Redis 7 (`redis:7-alpine`)** — Fast serving layer via `RedisAnalyticsStore`:
   - `creditflow:analytics:latest`: Full precomputed JSON snapshot (`overview`, `product_analysis`, `customer_segmentation`, `portfolio_analytics`, `pipeline_status`, `trends`), TTL `86400s` (24 hours).
   - `creditflow:pipeline:history`: Rolling list of recent batch trend points (up to `100` entries).
   - `creditflow:health`: Last publish UTC timestamp.

### Dashboard Tool & Refresh Interval
- **Dashboard Tool:** **Streamlit** + **Plotly Express** (`dashboard/app.py`, `CreditRiskDashboard`).
- **Dashboard Reload Time:** Auto-refresh is **enabled by default every 10 seconds** (adjustable in the left sidebar from **5 to 60 seconds**, plus a **"Refresh now"** button).
- **Stream Micro-Batch Intervals:**
  - `ValidationStream`: every **10 seconds**
  - `DataStoreStream`: every **30 seconds**
  - `ComputeStream`: every **30 seconds**

---

## 3. Prerequisites

1. **Docker Desktop** (includes Docker Engine + `docker compose`).
2. **Python 3.13+** with the project virtual environment (for running `source/simulator.py` and local tests).
3. *(Only if running PySpark outside Docker)* **Java 17 (OpenJDK)** and all packages from `requirements.txt` installed. Inside Docker, Java and all packages are pre-installed via `Dockerfile`.

---

## 4. Step-by-Step Guide to Start Streaming

### Step 1: Generate the Simulator Input CSV (One-Time)
`source/simulator.py` reads `source/data/selected_features_simulator.csv`.
1. Open `source/feature_selection.ipynb` and run all cells to generate `source/data/selected_features_simulator.csv` from `source/data/application_train.csv`.
2. Verify the file exists:
   ```powershell
   Test-Path source\data\selected_features_simulator.csv
   ```

### Step 2: Build and Start the Full Platform with Docker Compose
From the repository root:
```bash
docker compose up --build -d
```
This starts:
- `kafka` (port `9092`, internal `kafka:29092`)
- `kafka-init` (automatically creates `application-event-risk-monitoring` and `validated-event`)
- `postgres` (port `5432`)
- `redis` (port `6379`)
- `api` (`http://localhost:8000`)
- `pipeline` (runs `python app.py --mode pipeline`: `ValidationStream`, then `DataStoreStream` and `ComputeStream`)
- `dashboard` (`http://localhost:8501`)

### Step 3: Verify All Containers and Topics Are Healthy
```bash
docker compose ps
```
Verify the Kafka topics exist:
```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```
Expected output includes:
- `application-event-risk-monitoring`
- `validated-event`

Check the PySpark pipeline logs to confirm all 3 streams started (`validation_stream` warms up 5s, then `data_store_stream` and `compute_stream` start):
```bash
docker compose logs -f pipeline
```

Check FastAPI health:
```bash
curl http://localhost:8000/health
```
Expected response:
```json
{"status":"ok","service":"CreditFlow API","postgres":true,"redis":true}
```

### Step 4: Alternative — Running Python Services Locally (Hybrid Mode)
If you prefer running `api`, `pipeline`, and `dashboard` directly on your machine (requires Java 17 and `pip install -r requirements.txt`) while keeping Kafka, Postgres, and Redis in Docker:
1. Start only infrastructure containers:
   ```bash
   docker compose up -d kafka kafka-init postgres redis
   ```
2. Terminal 1 — Start the FastAPI server:
   ```bash
   python app.py --mode api --host 0.0.0.0 --port 8000
   ```
3. Terminal 2 — Start the PySpark streaming pipeline:
   ```bash
   python app.py --mode pipeline
   ```
4. Terminal 3 — Start the Streamlit dashboard:
   ```bash
   streamlit run dashboard/app.py
   ```

---

## 5. Step-by-Step Guide to Test the Flow Manually

### Test 1: Validate Rejection of Bad Payloads (HTTP 400)
Send an invalid payload (`AMT_CREDIT` is negative):
```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8000/application-event" `
  -ContentType "application/json" `
  -Body '{"application_id":"APP-BAD-1","input_features":{"AMT_CREDIT":-100}}'
```
Expected: HTTP **400 Bad Request** listing schema validation errors. Nothing is published to Kafka.

### Test 2: Send a Single Valid Application Event (HTTP 201)
Use `/validate` or `/application-event` via Swagger UI (`http://localhost:8000/docs`) or PowerShell/curl:
```powershell
$body = @{
  application_id = "APP-MANUAL-001"
  input_features = @{
    AMT_CREDIT = 406597.5
    AMT_ANNUITY = 24700.5
    AMT_GOODS_PRICE = 351000.0
    AMT_INCOME_TOTAL = 202500.0
    DAYS_BIRTH = -9461
    DAYS_EMPLOYED = -637
    DAYS_REGISTRATION = -3648.0
    DAYS_ID_PUBLISH = -2120
    NAME_CONTRACT_TYPE = "Cash loans"
    CODE_GENDER = "M"
    FLAG_OWN_CAR = "N"
    FLAG_OWN_REALTY = "Y"
    CNT_CHILDREN = 0
    NAME_INCOME_TYPE = "Working"
    NAME_EDUCATION_TYPE = "Secondary / secondary special"
    NAME_FAMILY_STATUS = "Single / not married"
    NAME_HOUSING_TYPE = "House / apartment"
    REGION_RATING_CLIENT = 2
    REGION_RATING_CLIENT_W_CITY = 2
    DEBT_TO_INCOME = 2.0079
    ANNUITY_TO_INCOME = 0.122
    LOAN_TO_VALUE = 1.1584
    AGE_YEARS = 25.9
    YEARS_EMPLOYED = 1.7
    TOTAL_DPD_SOCIAL_CIRCLE = 0.0
    TOTAL_BUREAU_ENQUIRIES = 1.0
  }
} | ConvertTo-Json -Depth 5

Invoke-RestMethod -Method Post -Uri "http://localhost:8000/application-event" -ContentType "application/json" -Body $body
```
Expected response:
```json
{"status":"published","application_id":"APP-MANUAL-001","topic":"application-event-risk-monitoring"}
```

### Test 3: Watch Events Flow Through Kafka Topics
In two separate terminals, inspect both topics:
```bash
# Raw events arriving from FastAPI
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic application-event-risk-monitoring --from-beginning --bootstrap-server localhost:9092

# Validated events emitted by ValidationStream (within ~10s)
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic validated-event --from-beginning --bootstrap-server localhost:9092
```

### Test 4: Stream Batch Events Using the Simulator
Run the simulator for 200 applications with a 100ms delay:
```bash
python source/simulator.py --limit 200 --delay 0.1
```
Watch `docker compose logs -f pipeline` to observe:
- `Validation batch_id=... received=... valid=... rejected=0 topic=validated-event` (every 10s)
- `DataStore batch_id=storage-... received=... stored=...` (every 30s)
- `Compute batch_id=compute-... received=... processed=... duration_ms=...` (every 30s)

### Test 5: Verify Data Stored in PostgreSQL
```bash
docker exec -it creditflow-postgres psql -U creditflow -d creditflow -c "SELECT COUNT(*) AS total_apps FROM validated_applications;"
docker exec -it creditflow-postgres psql -U creditflow -d creditflow -c "SELECT application_id, amt_credit, name_contract_type, debt_to_income, batch_id FROM validated_applications LIMIT 10;"
docker exec -it creditflow-postgres psql -U creditflow -d creditflow -c "SELECT batch_id, record_count_received, record_count_processed, status, processing_completed_at FROM batch_manifests ORDER BY processing_completed_at DESC LIMIT 5;"
```

### Test 6: Verify Precomputed Analytics in Redis & API
```bash
docker exec -it creditflow-redis redis-cli GET creditflow:health
docker exec -it creditflow-redis redis-cli GET creditflow:analytics:latest
docker exec -it creditflow-redis redis-cli LRANGE creditflow:pipeline:history -5 -1
```
And via FastAPI:
```bash
curl http://localhost:8000/analytics/latest
curl http://localhost:8000/pipeline/status
```

### Test 7: View the Live Dashboard
Open **`http://localhost:8501`** in your browser and confirm all 5 sections update automatically every **10 seconds**:
1. **Overview** (total applications, total/average requested credit, average DTI, latest batch)
2. **Product Analysis** (contract type breakdown & region risk rating)
3. **Customer Segmentation** (income bands, employment status, bureau enquiry & DPD distributions)
4. **Portfolio Analytics** (descriptive rule-based segment exposure, batch trends, top occupations)
5. **Pipeline Status** (latest compute & PostgreSQL manifest stats + recent batch table)

---

## 6. Running Automated Tests & CI

### Run Locally
```bash
python -m unittest discover -s tests -v
```
*(Or `pytest -v tests/test_creditflow.py` once `pytest` is installed. Note: PostgreSQL, Redis, and PySpark integration tests run automatically whenever those services and Java 17 are available.)*

### GitHub Actions CI
Every `git push` or pull request automatically triggers `.github/workflows/ci.yml`, which:
1. Starts PostgreSQL 16 and Redis 7 service containers.
2. Sets up Java 17 and Python 3.13 with `requirements.txt`.
3. Runs `py_compile`, dashboard/app import checks, and `pytest -v tests/test_creditflow.py` (testing FastAPI, `RequestValidator`, `Simulator`, `CreditFlowPipeline`, `PostgresStore`, `RedisAnalyticsStore`, `BatchValidator`, `CreditRiskETL`, and `CreditRiskAnalytics`).
4. Validates `docker compose config` and runs `docker build -t creditflow:ci .`.

---

## 7. Stopping & Cleaning Up

Stop containers while preserving database & checkpoint volumes:
```bash
docker compose down
```
Stop containers and wipe all stored Postgres data and Spark checkpoints for a fresh start:
```bash
docker compose down -v
```
