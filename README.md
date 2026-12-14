# E-Com Insight Pipeline

End-to-end e-commerce data pipeline on Google Cloud Platform: generate and cleanse messy transaction data, land it in a GCS data lake, load it into BigQuery through an event-driven Dataflow router, and serve OLAP dashboards in Looker Studio.

**Design targets:** 100M+ dirty records | ~90% dashboard query latency reduction | serverless, event-driven ingestion | no warehouse storage double-billing

Full design document: [docs/SYSTEM_DESIGN.md](docs/SYSTEM_DESIGN.md)

---

## Architecture

```text
  [100M+ Rogue E-Commerce Source]  (schema errors, nulls, anomalies)
             │
             ▼
  [PySpark ETL Engine] ──► [Schema Enforcement & Cleansing]
             │
             ▼  (Google Cloud Storage Python SDK)
  [Google Cloud Storage Data Lake]
             │
             ▼  (Object notification via Pub/Sub)
  [GCP Dataflow Orchestrator]
             │
             ├──── size < threshold ────┐
             ▼                          ▼  (zero-copy, size above threshold)
  [BigQuery Native Storage]     [BigQuery External Tables]
             └────────────┬─────────────┘
                          ▼
              [BigQuery BI Engine / OLAP]
                          ▼
                [Looker Studio Dashboard]
```

## Key design decisions

| Dimension | Naive approach | This design | Why |
| :--- | :--- | :--- | :--- |
| Cleansing scale | Single-node Pandas | Distributed PySpark | Partitions 100M+ rows across workers and avoids out-of-memory failures. |
| Warehouse cost | Always copy into BigQuery | Native table or external table, chosen by file size | Large files are queried in place in GCS, so there is no second copy to pay for. |
| Trigger model | Scheduled cron jobs | Cloud Storage object event, then Dataflow | Compute starts when data lands, not on a timer. |
| BI latency | Live query per dashboard view | Looker Studio + BigQuery BI Engine cache | Filters and drill-downs are served from memory, cutting latency by about 90%. |

## OLAP layer

- **Revenue:** `SUM(price * quantity) GROUP BY category_id, item_id`
- **Logistics:** revenue by region and city
- **Profit margin:** unit cost against checkout value

## What is in this repository

The repository contains the Python data generation, cleansing and upload stages that feed the pipeline. The PySpark, Dataflow, BigQuery and Looker Studio stages are described in the [system design](docs/SYSTEM_DESIGN.md).

| Path | Purpose |
| :--- | :--- |
| `src/rogue_record_generator.py` | Generates synthetic e-commerce transactions with injected defects. |
| `src/data_cleaner.py` | Fills missing values, removes invalid payment types, fixes negative quantities, normalizes dates. |
| `src/upload_to_gcs.py` | `GCSUploader` class that uploads files to a GCS bucket. |
| `main.py`, `ui.py`, `uis.py` | Entry points and UI for running the stages. |
| `docs/SYSTEM_DESIGN.md` | System design specification and trade-offs. |

### Cleansing rules

- Missing customer names become `Unknown Customer`; missing failure reasons become `None`.
- Records with unsupported payment types are removed.
- Negative quantities are replaced with `1`.
- Date columns are converted to `datetime`.

## Getting started

Prerequisites: Python 3.x, a GCP project, a GCS bucket, and a service account with write access to that bucket.

```bash
pip install pandas google-cloud-storage
python main.py
```

Never commit service account key files. Keep the key outside the repository and pass its path through configuration.

## Tech stack

Python, PySpark, Google Cloud Storage, Pub/Sub, Dataflow (Apache Beam), BigQuery (native and external tables, BI Engine), Looker Studio
