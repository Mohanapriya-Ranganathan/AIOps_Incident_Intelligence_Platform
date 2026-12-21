# AIOps-Incident-Intelligence-Platform

Streaming, log mining, machine learning and generative AI for IT operations

An end-to-end local **AIOps (Artificial Intelligence for IT Operations)** prototype that replays historical system logs as a live stream, processes them through Bronze, Silver, and Gold layers, mines log templates and failure patterns, scores incident risk with machine learning, and provides a runbook-grounded AI copilot inside a four-page Streamlit application.

---

## Project Overview

* **Goal:** Shift from reactive firefighting to early incident detection and evidence-backed diagnosis using live-replayed logs, anomaly/failure models, and a RAG-enabled AI copilot.
* **Data Used:** Public **HDFS** and **BGL** datasets from **Loghub** [github.com/logpai/loghub](https://github.com/logpai/loghub) plus 15–20 incident runbooks written from public Hadoop documentation (strictly public data; no private or client logs).
* **Core Stack:** Python, Docker, Redpanda (Kafka API), DuckDB, dbt (`dbt-duckdb`), Polars, Drain3, scikit-learn, LightGBM, SHAP, MLflow, a vector store + LLM API, and Streamlit.
* **Deliverables:** Git repository, mining notebook, ML model + model card + MLflow runs, AI copilot evaluation results (20 labelled incidents), 4-page Streamlit app, 3-page design document, and 20-minute presentation.

---

## Citation

This project uses public system log datasets (**HDFS** and **BGL**) from **Loghub** (`https://github.com/logpai/loghub`, Zenodo DOI: `10.5281/zenodo.8196385`). Please cite the following works when referencing this dataset usage:

* **Loghub:** Jieming Zhu, Shilin He, Pinjia He, Jinyang Liu, and Michael R. Lyu. *Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics*. In *Proceedings of the IEEE International Symposium on Software Reliability Engineering (ISSRE)*, 2023.
* **HDFS Dataset:** Wei Xu, Ling Huang, Armando Fox, David Patterson, and Michael Jordan. *Detecting Large-Scale System Problems by Mining Console Logs*. In *Proceedings of the 22nd ACM Symposium on Operating Systems Principles (SOSP)*, 2009
* **BGL Dataset:** Adam J. Oliner, Jon Stearley. [What Supercomputers Say: A Study of Five System Logs](http://ieeexplore.ieee.org/document/4273008/), in Proc. of IEEE/IFIP International Conference on Dependable Systems and Networks (DSN), 2007.

**___________________________________________________________________________________________________________________________________________________________________________________________________________________________**

## Procedure

1. Set up virtual environments (***.venv and .env***)
2. Download **public dataset** HDFS and BGL log files from Github
3. Check the sample log file in python notebook
4. Install ***wsl --install*** on windows machine, to run Linux tools like Redpanda on windows install WSL and check the status ***wsl --status***
5. Install Docker Desktop from website and check *****docker version*** ** shows **Client** (`29.10.1`) and **Server** (`Docker Desktop 4.102.0`, Linux engine) connections
6. Run *****docker compose -f .\streaming\docker_compose.yml up -d** *** to download the Redpanda and Redpanda Console images, set up their network and
   storage volume, and start both containers running in the background.
7. Run ***docker compose -f .\streaming\docker_compose.yml ps*** to confirm `aiops-redpanda` (ports `9092` and `29092`) and
   `aiops-redpanda-console` (port `8080`) are active and ready for your log events.
8. Create replay/producer.py file(it simulates live log streaming by reading lines from a static log file on disk and sending them into **Redpanda** as messages.) and install ***python -m pip install kafka-python-ng***
9. Check kafka is installed correctly, ***python -c "from kafka import KafkaProducer; print('OK')"***
10. Send 100 raw files to redconsole ***python .\replay\producer.py --file .\data\raw\HDFS_v1\HDFS.log --dataset hdfs --limit 100***
11. Check *****python -c "import pyarrow, duckdb; print('OK')"*** ** prints `OK`.
12. Create bronze_consumer.py file to read the message from Redpanda console and run the file to store messages from Redpanda to data/bronze parquet files ******python consumers\bronze_consumer.py --topic raw-logs --max-messages 100*** ***
13. Read the data from bronze parquet files in pipelines_op.ipynb to verify the content of the file
14. Create transforms/silver_transform.py file to read the data from bronze layer to turn raw, semi-structured Bronze log lines into clean, typed, deduplicated columns
    that downstream Gold incident logic can query reliably and run the file **python transforms\silver_transform.py**
15. Create transforms/gold_transform.py file to read the data from silver layer to featured columns and run the file **python transforms\_goldtransform.py**

"I developed a data ingestion pipeline using Python and Redpanda. First, I created a Kafka Producer that reads raw log files from the local filesystem, converts individual log lines into structured JSON events, adds metadata such as event IDs and dataset names, and publishes them to a Kafka topic.

Then, I developed a Kafka Consumer that retrieves messages from the topic, extracts the required fields, and uses PyArrow to convert the records into Parquet format. Finally, I store the output in the Bronze layer as part of a Medallion Architecture."

"I developed a data ingestion pipeline using Python and Redpanda. First, I created a Kafka Producer that reads raw log files from the local filesystem, converts individual log lines into structured JSON events, adds metadata such as event IDs and dataset names, and publishes them to a Kafka topic.

Then, I developed a Kafka Consumer that retrieves messages from the topic, extracts the required fields, and uses PyArrow to convert the records into Parquet format. Finally, I store the output in the Bronze layer as part of a Medallion Architecture."

==============================================================================================================================================

**Create replay/producer.py**

**To run run_pipeline.py**

1. Check Python installation --> python --version

2. Install required Python library --> python -m pip install kafka-python

3. Check Docker installation --> docker --version

4. Check Docker Compose --> docker compose version

5. Start Redpanda and Redpanda Console --> docker compose up -d

6. Check container status **--> **docker compose ps
7. Wait for Redpanda to become ready --> docker compose exec redpanda rpk cluster health --watch
8.  2. Check existing topics
      Run in PowerShell:
      docker compose exec redpanda rpk topic list
   3. Delete the existing raw-logs topic
      docker compose exec redpanda rpk topic delete raw-logs
   4. Recreate the topic
      docker compose exec redpanda rpk topic create raw-logs
   5. Verify the topic
      docker compose exec redpanda rpk topic describe raw-logs
9. Create Kafka topic --> docker compose exec redpanda rpk topic create raw-logs
10. Run producer for 500 records --> python run_pipeline.py --limit 500

10. Verify records published to Kafka --> docker compose exec redpanda rpk topic consume raw-logs

After the 500-record run completes, verify these three things:

1. Producer metrics: output/producer_metrics.json
2. Execution log: output/producer_pipeline.log
3. Kafka messages: raw-logs topic in Redpanda Console at http://localhost:8080.

**Create consumers/bronze.consumer.py**

If Redpanda is already running:  python run_pipeline.py --limit 500 --dataset hdfs --skip-docker

Create transforms/silver_transform.py and transforms/gold_transform.py, run


Your Silver and Gold transformations use DuckDB, so first check the installed DuckDB version.

### Step 1: Check DuckDB version

Run in your activated `.venv`:

```
python -c "import duckdb; print('DuckDB version:', duckdb.__version__)"
```

### Step 2: Upgrade DuckDB and PyArrow

```
python -m pip install --upgrade duckdb pyarrow
```

Verify the versions:

```
python -c "import duckdb, pyarrow; print('DuckDB:', duckdb.__version__); print('PyArrow:', pyarrow.__version__)"
```

### Step 3: Test ZSTD support

```
python -c "import duckdb; con=duckdb.connect(); con.execute(""COPY (SELECT 1 AS test) TO 'zstd_test.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)""); print('ZSTD compression supported')"
```

If successful, remove the test file:

```
Remove-Item .\zstd_test.parquet
```

### Step 4: Retry Silver and Gold

```
python .\transforms\silver_transform.py
```

If Silver succeeds:

```
python .\transforms\gold_transform.py
```


**python .\transforms\gold_transform.py**

**python .\transforms\gold_transform.py**

**To run complete pipeline/**

.\.venv\Scripts\Activate.ps1

python -m py_compile run_pipeline.py

python run_pipeline.py --limit 500 --dataset hdfs

### Verify all outputs

Get-ChildItem .\data\bronze\ -Recurse -Filter *.parquet

Get-ChildItem .\data\silver\

Get-ChildItem .\data\gold\

Get-Content .\data\gold\gold_metrics.json
