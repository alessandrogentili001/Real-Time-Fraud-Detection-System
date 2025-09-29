# Real‑Time Fraud Detection System

End‑to‑end streaming ML system for fraud detection with:
- Data generation via Kafka producer
- Batch training orchestrated by Airflow with MLflow tracking and MinIO artifact storage
- Real‑time inference with Spark Structured Streaming
- Containerized stack (Docker Compose)


## What’s inside

- Airflow (webserver, scheduler, workers, triggerer) + Postgres + Redis
- MLflow Tracking Server backed by Postgres; artifacts on MinIO (S3‑compatible)
- Kafka data producer (Confluent Kafka client)
- Spark inference service reading from Kafka and writing predictions back to Kafka

Key paths
- `src/docker-compose.yml` – services and wiring
- `src/dags/` – Airflow DAG and training code
- `src/inference/` – Spark streaming inference service
- `src/producer/` – Kafka producer for synthetic transactions
- `src/config.yaml` – shared pipeline configuration
- `models/` – local model artifacts (mounted into services)


## Prerequisites

- Docker and Docker Compose
- Linux/macOS with ≥4 GB RAM available to Docker
- Outbound internet access (to reach Confluent Cloud, Maven repos, etc.)


## Configure

1) Environment variables (.env)

Create a `.env` file in `src/` with the following (adjust values):

```
# Required by Airflow on Linux to avoid root‑owned files
AIRFLOW_UID=$(id -u)

# Confluent Cloud / Kafka
KAFKA_BOOTSTRAP_SERVERS=pkc-xxxx.us-east-2.aws.confluent.cloud:9092
KAFKA_USERNAME=********
KAFKA_PASSWORD=********
KAFKA_TOPIC=transactions

# MinIO / S3 for MLflow artifacts
MINIO_USERNAME=minioadmin
MINIO_PASSWORD=minioadmin
AWS_ACCESS_KEY_ID=minioadmin
AWS_SECRET_ACCESS_KEY=minioadmin

# Optional: other app secrets
# ...
```

Notes
- Airflow services mount `src/.env` into containers at `/app/.env`.
- MLflow and MinIO use `AWS_*` and `MINIO_*` values for artifact storage.
- Keep `.env` out of version control.

2) App config (src/config.yaml)

`src/config.yaml` defines Kafka topics/creds, MLflow endpoints, Spark packages, and model path:
- `mlflow.tracking_uri`: `http://mlflow-server:5500`
- `mlflow.s3_endpoint_url`: `http://minio:9000`
- `kafka.topic`: input topic (`transactions`)
- `kafka.output_topic`: output predictions topic (`fraud_predictions`)
- `model.path`: where inference loads a serialized model (mounted as `/app/models/...`).


## Quick start

From the repository root:

```bash
cd src
docker compose up -d --build
```

First run checklist
- Wait for Postgres, Redis, MLflow, MinIO, and Airflow to become healthy.
- Airflow UI: http://localhost:8080 (user: `airflow`, pass: `airflow`)
- MLflow UI: http://localhost:5500
- MinIO Console: http://localhost:9001 (login: `MINIO_USERNAME`/`MINIO_PASSWORD`)

The following services auto‑start via Compose:
- producer (2 replicas) sends synthetic transactions to Kafka
- inference service runs Spark Structured Streaming
- Airflow webserver/scheduler/workers are up; the `fraud_detection_training` DAG is present


## Operating the system

Data generation (Kafka producer)
- The `producer` service continuously publishes validated transactions to topic `transactions` using Confluent Kafka.

Real‑time inference (Spark)
- The `inference` service reads the `transactions` topic, engineers features, scores with a broadcasted model, and writes to topic `fraud_predictions`.
- Model file path comes from `src/config.yaml` (`model.path`, default `/app/models/fraud_detection_model.pkl`). The host `models/` folder is mounted into containers.

Batch training (Airflow)
- DAG: `fraud_detection_training` (daily at 03:00). You can trigger it manually from the Airflow UI.
- Steps: validate environment → train (Kafka read, feature creation, XGBoost with SMOTE + hyperparameter search, PR curve/CM artifacts to MLflow) → cleanup.
- Results: metrics and artifacts tracked in MLflow; optional serialized model to `/app/models` for inference.

Accessing UIs
- Airflow: http://localhost:8080 → trigger/monitor the training DAG
- MLflow: http://localhost:5500 → experiments, runs, artifacts, models
- MinIO Console: http://localhost:9001 → browse artifacts (bucket `mlflow`)


## Repository layout

```
src/
	docker-compose.yml     # stack definition
	airflow/               # Airflow image build (requirements, Dockerfile)
	dags/
		fraud_detection_training_dag.py
		fraud_detection_training.py
	inference/             # Spark streaming inference (Dockerfile, main.py)
	mlflow/                # MLflow server (Dockerfile, requirements)
	producer/              # Kafka producer (Dockerfile, main.py)
	config.yaml            # shared app config
models/
	fraud_detection_model.pkl  # example local model file
```


## Troubleshooting

- Model file not found in inference
	- Ensure `models/fraud_detection_model.pkl` exists on the host. The folder is mounted into containers at `/app/models`.
	- Alternatively, download/export a model from MLflow and place it at the configured path.

- Airflow cannot write to `/app/models`
	- On Linux, set `AIRFLOW_UID` in `src/.env` (see template above) before `docker compose up`.
	- Ensure the host `models/` directory exists and is writable by your UID.

- Kafka connectivity/auth
	- Training expects `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` to be present in `src/.env`.
	- Producer/inference also rely on Kafka creds (Confluent Cloud uses `SASL_SSL` + `PLAIN`).

- Empty training data
	- If the `transactions` topic has no messages, training fails fast. Start/verify the `producer` service.

- MLflow/MinIO artifacts not visible
	- Check `.env` values for `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `MINIO_USERNAME`, `MINIO_PASSWORD`.
	- The `mc` helper service creates the `mlflow` bucket on startup; re‑create the stack if needed.

- Inference .env mapping
	- If the inference service doesn’t see environment variables, verify the volume mapping for `.env` in `docker-compose.yml`. Mapping a directory to `/app/.env` is not valid—map the file (e.g., `./.env:/app/.env`).

- Dependency/version mismatch loading models
	- Training and inference pin `scikit-learn==1.4.2` and `joblib==1.3.2`. If you load a model trained elsewhere, ensure compatible versions.

- Rebuild after changes
	- Run from `src/`: `docker compose build --no-cache && docker compose up -d`.


## Notes

- Default Airflow credentials are for local development only. Change for any shared environment.
- Secrets in `src/config.yaml` are for local testing; prefer `.env` for sensitive values.

