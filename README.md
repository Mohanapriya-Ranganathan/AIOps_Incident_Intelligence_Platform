# AIOps Incident Intelligence Platform

Streaming, log mining, machine learning and generative AI for IT operations.

A local prototype that replays historical system logs as a live stream, aims to detect incidents early and helps diagnose them with evidence. **This project is in development.** See [Status](#status) for what works today.

## The problem

Systems write millions of log lines a day, yet teams often learn about incidents from customers. The project asks:

- Which events are normal, and which patterns signal trouble?
- Can we detect an incident from the logs before it becomes an outage?
- How quickly can we point to the likely root cause?
- Can an AI assistant propose the right procedure, with evidence?

## Status

| Stage | Status |
| --- | --- |
| Environment and Redpanda setup | Done |
| Log replay producer | Done |
| Bronze, Silver and Gold layers (HDFS) | Done |
| One-command pipeline (`run_pipeline.py`) | Done |
| Data tests and dbt models | Planned |
| Log template mining with Drain3 | Planned |
| Incident detection models and MLflow | Planned |
| Runbooks and AI copilot | Planned |
| Streamlit app | Planned |

## Architecture

Solid arrows are built. Dotted arrows are planned.

```mermaid
flowchart LR
    A[HDFS logs] --> B[Producer] --> C[Redpanda] --> D[Bronze] --> E[Silver] --> F[Gold]
    F -.-> G[Incident detection]
    R[Runbooks] -.-> H[AI copilot]
    G -.-> H
    G -.-> S[Streamlit app]
    H -.-> S
```

## Planned components

**Data mining.** Drain3 will turn raw lines into event templates. Event counts, clusters and event sequences will show what tends to happen before a failure.

**Incident detection.** An Isolation Forest or PCA baseline will be compared with a LightGBM model, using a time-based split. Precision, recall, F1 and detection delay will be tracked in MLflow, with SHAP explanations.

**AI copilot.** For each alert, it will retrieve related log lines and runbooks, then report a summary, likely cause, steps and confidence. It only suggests; a person decides. Every claim must cite a log line or runbook.

**Streamlit app.** Four pages: live overview, incidents, incident and copilot, and model performance.

## Acceptance criteria

| Criterion | Result |
| --- | --- |
| Replay to dashboard runs end to end with one command | Not yet measured |
| No lost or duplicated messages, proven by tests | Not yet measured |
| Model beats the unsupervised baseline on a time-based split | Not yet measured |
| Copilot finds the right cause in at least 70% of test incidents (20 planned), always with sources | Not yet measured |

## Tech stack

| Area | In use | Planned |
| --- | --- | --- |
| Streaming and storage | Python, Docker, Redpanda (Kafka API), PyArrow, DuckDB, Parquet | dbt, Dagster or Prefect |
| Mining and ML | | Drain3, scikit-learn, LightGBM, SHAP, MLflow |
| AI and app | | LLM API, embeddings, vector store, Streamlit |

## Project structure

```
.
├── consumers/bronze_consumer.py
├── replay/producer.py
├── transforms/
│   ├── silver_transform.py
│   └── gold_transform.py
├── data/              # raw, bronze, silver, gold
├── output/            # producer metrics
├── docker-compose.yml
├── requirements.txt
└── run_pipeline.py
```

## Setup

You need Python, Git and Docker Desktop. On Windows, Docker Desktop uses WSL 2 (`wsl --install`).

```powershell
git clone https://github.com/Mohanapriya-Ranganathan/AIOps_Incident_Intelligence_Platform.git
cd AIOps_Incident_Intelligence_Platform
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Data

Download the HDFS_v1 dataset from [Loghub](https://github.com/logpai/loghub) and place the log file at:

```
data/raw/HDFS_v1/HDFS.log
```

Raw data is not committed to the repository.

## Run the pipeline

Start Redpanda and Redpanda Console, then create the topic (first run only):

```powershell
docker compose up -d
docker compose exec redpanda rpk topic create raw-logs
```

Run all stages on 500 log lines:

```powershell
python run_pipeline.py --limit 500 --dataset hdfs
```

For a larger sample, raise both limits:

```powershell
python run_pipeline.py --limit 10000 --bronze-max-messages 10000
```

| Option | Purpose |
| --- | --- |
| `--skip-docker` | Do not start Redpanda (it must already be running) |
| `--skip-silver` | Reuse the existing Silver file |
| `--skip-gold` | Stop after Silver |
| `--rate` | Set the replay rate |

## Check the results

| Result | Location |
| --- | --- |
| Messages | Redpanda Console, http://localhost:8080 |
| Producer metrics | `output/producer_metrics.json` |
| Bronze data | `data/bronze/` |
| Silver data | `data/silver/hdfs_logs_silver.parquet` |
| Gold data and metrics | `data/gold/` |

## Start again with an empty topic

Old messages left in the topic can be picked up by the next run. To clear them:

```powershell
docker compose exec redpanda rpk topic delete raw-logs
docker compose exec redpanda rpk topic create raw-logs
```

## Roadmap

1. Extract log templates with Drain3 and build event counts per HDFS block.
2. Train and compare the detection models.
3. Write 15–20 runbooks from public Hadoop documentation and build the copilot.
4. Build the Streamlit app.
5. Add data tests, dbt models, orchestration and the BGL dataset.

## Data citation

This project uses public datasets from [Loghub](https://github.com/logpai/loghub), free for research and academic use with citation.

- Jieming Zhu, Shilin He, Pinjia He, Jinyang Liu, Michael R. Lyu. *Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics.* ISSRE, 2023.
- Wei Xu, Ling Huang, Armando Fox, David Patterson, Michael Jordan. *Detecting Large-Scale System Problems by Mining Console Logs.* SOSP, 2009.
- Adam J. Oliner, Jon Stearley. *What Supercomputers Say: A Study of Five System Logs.* DSN, 2007.

## License

MIT. See [LICENSE](LICENSE).
