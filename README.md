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
5. Install Docker Desktop from website and check ***docker version* ** shows **Client** (`29.10.1`) and **Server** (`Docker Desktop 4.102.0`, Linux engine) connections
6. Run ***docker compose -f .\streaming\docker_compose.yml up -d `to download the Redpanda and Redpanda Console images, set up their network and storage volume, and start both containers running in the background.`***
7. Run ***docker compose -f .\streaming\docker_compose.yml ps*** to confirm `aiops-redpanda` (ports `9092` and `29092`) and `aiops-redpanda-console` (port `8080`) are active and ready for your log events.
8. Create replay/producer.py file(it simulates live log streaming by reading lines from a static log file on disk and sending them into **Redpanda** as messages.) and install ***python -m pip install kafka-python-ng***
9. Check kafka is installed correctly, ***python -c "from kafka import KafkaProducer; print('OK')"***
10. Send 100 raw files to redconsole ***python .\replay\producer.py --file .\data\raw\HDFS_v1\HDFS.log --dataset hdfs --limit 100***
