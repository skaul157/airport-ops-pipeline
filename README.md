# Airport Operations Data Pipeline

A reusable, personal reference project for experimenting with airport analytics using **entirely fictional data**. It demonstrates Bronze, Silver and Gold processing, data-quality tests and reconciliation. It is not affiliated with an airport, airline or employer and is not a production-ready service.

## Run the local reference demo

Requirements: Python 3.10 or newer. No credentials, packages, cloud account, Java, Spark or external data required.

```sh
python scripts/local_demo.py --out demo-output --rows 1000 --seed 42
python -m unittest discover -s tests -v
```

Use a new directory whenever you rerun the demo; the command refuses to overwrite existing output. For a quick smoke test, set `--rows 100`. Inputs generated from the same seed and row count are deterministic. Every airport, flight, gate and incident identifier is fictional.

### Outputs

| Layer | Files | Purpose |
| --- | --- | --- |
| Bronze | flights.csv, incidents.jsonl | Unmodified generated fixtures; CSV and newline-delimited JSON |
| Silver | flights_enriched.csv | Validated flights, incident counts and on-time flags |
| Gold | avg_delay_by_dest.csv, on_time_stats.csv, incident_rate_by_gate.csv, baggage_throughput.csv | Aggregate analytics |
| Validation | validation.json | Count, baggage and incident reconciliation; quality checks |

The on-time rule is intentionally a simple demo rule: both departure and arrival delay must be at most 15 minutes (inclusive). It is not an official airline KPI. Incident rate counts incidents per flight handled, not a percentage, and can exceed one. Dates are the UTC scheduled departure date. Missing values, mismatched timestamps/delays, duplicate identifiers, negative baggage, out-of-range delays and orphan incidents fail validation. No output is written until the generated data validates.

## Reference cloud architecture (illustrative; not deployed)

The older scripts and configuration samples show how the same logical pipeline might run using Azure, Delta Lake, and Databricks. They are retained as examples rather than a verified production implementation. No cloud resources are provisioned or validated by the local demo.

```mermaid
flowchart LR
    %% Ingestion sources
    subgraph Static_Sources ["Static Data Sources"]
        FTP[FTP / SFTP]
        Database[Relational DB]
        API[REST API]
        FTP --> DF
        Database --> DF
        API --> DF
    end

    subgraph Streaming_Sources ["Stream Data Sources"]
        IoT[IoT / Sensor]
        IoT --> EH
    end

    %% Ingestion services
    DF["Azure Data Factory"]
    EH["Azure Event Hub"]

    %% Storage layers
    Raw["Delta Lake Bronze"]
    Silver["Delta Lake Silver"]
    Gold["Delta Lake Gold"]

    %% Processing
    DB_Batch["Azure Databricks (Batch)"]
    DB_Stream["Azure Databricks (Streaming)"]
    DB_Proc["Azure Databricks (Processing)"]

    %% Serving
    Synapse["Azure Synapse / SQL"]
    BI["Power BI / Apps"]
    DQ["Monitoring & DQ (Great Expectations / Azure Monitor)"]

    %% Flows
    DF -->|"Batch ingest"| Raw
    EH -->|"Real‑time ingest"| DB_Stream
    Raw -->|"Cleanse"| DB_Batch
    DB_Stream -->|"Parse & enrich"| Silver
    DB_Batch -->|"Parse & enrich"| Silver
    Silver -->|"Aggregate"| DB_Proc -->|"Publish"| Gold
    Gold --> Synapse
    Gold --> BI
    Silver --> DQ
    DB_Stream --> DQ
    DB_Batch --> DQ

    classDef ingest fill:#e7f3fe,stroke:#0078D4;
    classDef process fill:#fdebd0,stroke:#E16D00;
    classDef storage fill:#fff9db,stroke:#C8AB37;
    classDef serving fill:#f5e8f7,stroke:#5C2D91;
    classDef dq fill:#e8f5e9,stroke:#2E7D32;

    class DF,EH,FTP,Database,API,IoT ingest;
    class Raw,Silver,Gold storage;
    class DB_Batch,DB_Stream,DB_Proc process;
    class Synapse,BI serving;
    class DQ dq;
```

The personal repo includes PySpark ingestion and transform scripts, a legacy Great Expectations data-quality example, a sample Azure Data Factory definition, Terraform and visualization examples. Their dependency compatibility, cloud identity and network configuration, security, and end-to-end deployment have **not** been verified for this release. Existing sample scripts may overwrite their configured destinations. Do not point them at live data or production infrastructure. The local reference demo is separate and has no cloud connectivity.

## Roadmap

- Add a pinned Spark/Delta-compatible local integration path and test it separately.
- Support caller-provided anonymized flight fixtures and explicit schema contracts.
- Add late/duplicate event handling, streaming examples, and safe failure recovery.
- Improve accessible documentation and examples based on real community feedback.

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md). The proposed release uses the [MIT license](LICENSE). Only original or authorized compatible material is included; no employer code or real operational data is intended to be part of this release.

