# CreditFlow Manual Testing & Validation Report

This document records the manual end-to-end testing performed for CreditFlow: request submission, Kafka transport, event validation, Spark processing, Redis analytics, and the Streamlit dashboard.

> **Result at the latest verification:** The clean five-application test passed through Redis and the dashboard. A sixth application (`APP-MANUAL-006`) was then submitted, but the Redis snapshot supplied after that submission still showed the original five-application snapshot (`compute-1`, refreshed at `2026-11-29T13:04:05.709569+00:00`). Therefore, the sixth application's dashboard/analytics update was **not confirmed in the captured output**. See [Sixth application follow-up](#8-sixth-application-follow-up) for the expected values and checks.

## 1. Tested data flow

```text
HTTP POST /application-event
        ↓
application-event-risk-monitoring (raw Kafka topic)
        ↓
ValidationStream (schema and value validation)
        ↓
validated-event (validated Kafka topic)
        ├── DataStoreStream → PostgreSQL
        └── ComputeStream (PySpark ETL and portfolio analytics)
                          ↓
                 Redis analytics snapshot
                          ↓
                 Streamlit dashboard
```

The API's `published` response confirms publication to the raw Kafka topic. It does not by itself confirm validation, Spark processing, persistence, or a lending decision.

## 2. Environment used

- Windows with PowerShell for API requests and Docker Compose commands.
- Docker Compose services for Kafka, PostgreSQL, Redis, FastAPI, Spark pipeline, and Streamlit.
- FastAPI: <http://localhost:8000>
- Swagger UI: <http://localhost:8000/docs>
- Dashboard: <http://localhost:8501>
- Raw Kafka topic: `application-event-risk-monitoring`
- Validated Kafka topic: `validated-event`
- Redis keys: `creditflow:analytics:latest`, `creditflow:pipeline:history`, and `creditflow:health`

The Python virtual environment is useful for local Python services and tests, but it does not change the terminal shell. PowerShell syntax such as `$body` and `Invoke-RestMethod` must be run in PowerShell, not `cmd.exe`.

## 3. Start the platform

From the repository root in PowerShell:

```powershell
docker compose up --build -d
docker compose ps
```

Check API health:

```powershell
Invoke-RestMethod http://localhost:8000/health
```

Or visit <http://localhost:8000/health> in a browser. The runbook's expected healthy response indicates the API is up and its configured PostgreSQL and Redis checks succeeded.

## 4. API and Swagger manual tests

### Swagger UI

1. Open <http://localhost:8000/docs>.
2. Expand `POST /application-event` and click **Try it out**.
3. Provide a JSON body containing both a top-level `application_id` and an `input_features` object.
4. Click **Execute** and inspect the response status and body.

The `application_id` is required at the top level. Omitting it produces a request validation error before the event is published.

### PowerShell request

The same endpoint can be tested from PowerShell. Example shape:

```powershell
$payload = @{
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
}

$json = $payload | ConvertTo-Json -Depth 6
Invoke-RestMethod `
  -Method Post `
  -Uri "http://localhost:8000/application-event" `
  -ContentType "application/json" `
  -Body $json
```

Observed successful response:

```text
status    application_id topic
published APP-MANUAL-001 application-event-risk-monitoring
```

A payload missing `application_id` returned a validation error. The invalid-feature test (negative `AMT_CREDIT`) in [SETUP_AND_RUN_README.md](SETUP_AND_RUN_README.md) is expected to be rejected by application validation; do not treat a successful HTTP publication as a successful downstream processing result.

## 5. Kafka and validation stream checks

The raw and validated topics were inspected with Kafka console consumers. From PowerShell:

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic application-event-risk-monitoring --from-beginning --bootstrap-server localhost:9092
```

In another terminal:

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --topic validated-event --from-beginning --bootstrap-server localhost:9092
```

Validated records were observed on `validated-event`, including application IDs and flattened feature values. The configured validation micro-batch interval is approximately 10 seconds. The validation pipeline logs can also be followed with:

```powershell
docker compose logs -f pipeline
```

Look for validation batch messages reporting received, valid, and rejected counts. Dead-letter handling is disabled in this configuration, so invalid records are skipped and logged rather than routed to a dead-letter topic.

## 6. Clean five-application Spark → Redis test

For an isolated test, the platform was reset and restarted:

```powershell
docker compose down -v
docker compose up --build -d
```

> **Destructive reset:** `docker compose down -v` removes named volumes, including PostgreSQL data and Spark checkpoints/state. Use only when it is acceptable to delete those persisted test data. Clearing a Kafka topic alone is insufficient for a completely clean analytics test if old Spark checkpoint/state data remains.

Five distinct application IDs were submitted. All shared the schema-valid baseline values below; the listed fields were varied per record. Omitted nullable features use the schema defaults or null values as applicable.

| ID | Credit | Annuity | Income | Contract | Region | DTI | DPD | Enquiries | Employment days | Occupation | External scores |
|---|---:|---:|---:|---|---:|---:|---:|---:|---:|---|---|
| `CF-RESET-001` | 100,000 | 5,000 | 50,000 | Cash loans | 1 | 1.5 | 0 | 0 | -1,000 | Laborers | 0.8, 0.6, 0.4 |
| `CF-RESET-002` | 200,000 | 10,000 | 150,000 | Revolving loans | 2 | 2.5 | 1 | 3 | -2,000 | Sales | null, null, null |
| `CF-RESET-003` | 300,000 | 20,000 | 250,000 | Cash loans | 2 | 3.0 | 2 | 1 | -3,650 | Managers | 0.3, 0.6, 0.9 |
| `CF-RESET-004` | 400,000 | 30,000 | 400,000 | Cash loans | 3 | 1.0 | 0 | 6 | 365,243 | null (Not Disclosed) | 0.9, 0.9, 0.9 |
| `CF-RESET-005` | 500,000 | 10,000 | 100,000 | Revolving loans | 1 | 3.5 | 0 | 0 | -3,000 | Laborers | null, null, null |

Common baseline values included `AMT_GOODS_PRICE` 120,000 (overridden to 220,000, 330,000, 440,000, and 550,000 for records 2–5), `DAYS_BIRTH` -12,000 (overridden per record), `DAYS_REGISTRATION` -2,000, `DAYS_ID_PUBLISH` -1,000, gender `M`, car `N`, realty `Y`, zero children, and the valid required categorical fields shown in the request example. Income type was `Working`, except `CF-RESET-002`, which used `Commercial associate`.

### Independently recomputed five-record results

These expected totals were computed from the five listed unique records and compared to the Redis snapshot.

| Metric | Expected and observed |
|---|---:|
| Distinct applications | 5 |
| Total credit | 1,500,000.00 |
| Average credit | 300,000.00 |
| Average income | 190,000.00 |
| Average annuity | 15,000.00 |
| Average DTI | 2.3000 |
| Compute batch received / processed / rejected | 5 / 5 / 0 |

Product group totals matched: Cash loans had 3 applications and 800,000 total credit; Revolving loans had 2 applications and 700,000 total credit. Region ratings 1, 2, and 3 had respectively 2, 2, and 1 applications, with total credit of 600,000, 500,000, and 400,000.

The observed DPD distribution was `0: 3`, `1: 1`, `2+: 1`. The portfolio segment results matched the code's rule-based logic:

| Segment | Applications | Share | Exposure |
|---|---:|---:|---:|
| Elevated Leverage & Enquiries | 3 | 60% | 1,100,000.00 |
| High Delinquency / Multi-Enquiry Signal | 1 | 20% | 300,000.00 |
| Low Burden Profile | 1 | 20% | 100,000.00 |

The segment averages, external-score aggregates, income/employment distributions, enquiry distribution, and occupation totals in the Redis snapshot were also checked against the five inputs and matched. These are descriptive rule-based analytics, not loan decisions or a trained predictive model output.

## 7. Redis verification

Pipeline logs:

```powershell
docker compose logs -f pipeline
```

Redis analytics and trend history:

```powershell
docker exec creditflow-redis redis-cli GET creditflow:health
docker exec creditflow-redis redis-cli GET creditflow:analytics:latest
docker exec creditflow-redis redis-cli LRANGE creditflow:pipeline:history -5 -1
```

The five-record run produced a `compute-1` trend with 5 batch applications, 1,500,000 requested credit, and 5 total portfolio applications. The Redis analytics snapshot also reported 5 received, 5 processed, and 0 rejected records. The compute micro-batch interval is approximately 30 seconds; actual processing can take longer due to Spark startup and work.

### PostgreSQL storage check (pending capture)

PostgreSQL persistence via `DataStoreStream` (`validated_applications` and `batch_manifests`) was not captured in this manual session. To verify PostgreSQL directly, run:

```powershell
docker exec -it creditflow-postgres psql -U creditflow -d creditflow -c "SELECT COUNT(*) AS total_apps FROM validated_applications;"
docker exec -it creditflow-postgres psql -U creditflow -d creditflow -c "SELECT batch_id, record_count_received, record_count_processed, status, processing_completed_at FROM batch_manifests ORDER BY processing_completed_at DESC LIMIT 5;"
```

## 8. Sixth application follow-up

After the five-record run, a sixth unique ID, `APP-MANUAL-006`, was submitted with the same feature values as the earlier manual sample:

- Credit: 406,597.50
- Annuity: 24,700.50
- Income: 202,500.00
- Contract: Cash loans
- Region rating: 2
- DTI: 2.0079
- DPD: 0
- Enquiries: 1
- Employment days: -637
- No occupation or external-score features were supplied

The Redis value provided after the sixth submission still showed **5 applications**, the original five-record totals, `compute-1`, and the original `13:04:05.709569+00:00` refresh timestamp. That is stale relative to the sixth submission and means the sixth application's downstream inclusion was **not demonstrated by this output**. Because `ValidationStream` triggers every 10 seconds and `ComputeStream` triggers every 30 seconds, an event can take up to ~40 seconds end-to-end before Redis refreshes. Other possible causes include a validation/compute consumer or pipeline issue, or a pipeline still using an earlier state. Do not claim that the sixth update passed until a new snapshot confirms it.

If the sixth event is incorporated exactly once alongside the five existing unique applications, expected results are:

| Metric | Expected with six applications |
|---|---:|
| Applications | 6 |
| Total credit | 1,906,597.50 |
| Average credit | 317,766.25 |
| Average income | 192,083.33 |
| Average annuity | 16,616.75 |
| Average DTI | 2.2513 |
| DPD distribution | `0: 4`, `1: 1`, `2+: 1` |
| Enquiry distribution | `0: 2`, `1-2: 2`, `3-5: 1`, `6+: 1` |

The sixth record has DTI 2.0079 and DPD 0, so under the implemented ETL rules it belongs to **Moderate Burden**. Expected portfolio summary with six records:

| Segment | Applications | Share | Exposure |
|---|---:|---:|---:|
| Elevated Leverage & Enquiries | 3 | 50.00% | 1,100,000.00 |
| High Delinquency / Multi-Enquiry Signal | 1 | 16.67% | 300,000.00 |
| Moderate Burden | 1 | 16.67% | 406,597.50 |
| Low Burden Profile | 1 | 16.67% | 100,000.00 |

To verify the sixth event, check whether it reached validation, whether a later compute batch ran, and whether Redis refreshed:

```powershell
docker compose logs --tail 200 pipeline
docker exec creditflow-redis redis-cli LRANGE creditflow:pipeline:history -5 -1
docker exec creditflow-redis redis-cli GET creditflow:analytics:latest
```

Confirm the validated topic contains `APP-MANUAL-006`, a later compute log/batch processed it, and the Redis snapshot's `total_applications` is 6 with updated totals. Then refresh the dashboard and verify the corresponding values there. If Redis remains unchanged, inspect container health and logs:

```powershell
docker compose ps
docker compose logs --tail 100 api
docker compose logs --tail 200 pipeline
docker compose logs --tail 100 dashboard
```

## 9. Dashboard manual verification

Open <http://localhost:8501>. The Streamlit dashboard is configured to refresh automatically every 10 seconds by default; the interval can be changed in the sidebar and there is a **Refresh now** control.

The five-record snapshot was checked against the dashboard sections:

1. **Overview:** application count, total and average requested credit, average income/annuity/DTI, and latest batch.
2. **Product Analysis:** contract-type and region-rating breakdowns.
3. **Customer Segmentation:** income, employment, enquiry, and DPD distributions.
4. **Portfolio Analytics:** rule-based segment exposure, trends, and occupations.
5. **Pipeline Status:** latest compute/manifest status and recent batches.

Dashboard configuration and reload behavior were manually tested. The user then submitted the sixth application and checked whether values changed; however, the Redis output captured afterward was still the original five-record snapshot. Therefore, dashboard refresh behavior was tested, but a successful visible analytics update for application six remains pending confirmation.

If the dashboard is unavailable or stale:

```powershell
docker compose ps
docker compose logs --tail 100 dashboard
```

First confirm Redis has a newer snapshot; the dashboard cannot display analytics that the pipeline has not published.

## 10. Reset and cleanup

Stop services but preserve named volumes:

```powershell
docker compose down
```

Delete persistent volumes, PostgreSQL records, and Spark checkpoint/state for a fresh test (destructive):

```powershell
docker compose down -v
```

For the project’s automated tests, follow [SETUP_AND_RUN_README.md](SETUP_AND_RUN_README.md) and run:

```powershell
python -m unittest discover -s tests -v
# or with pytest:
python -m pytest -v tests/test_creditflow.py
```

This report records the **manual** tests and observed results above; it does not assert that the automated test suite was run as part of this manual session.
