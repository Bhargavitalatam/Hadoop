# Hadoop CDR Batch Analytics Pipeline

A production-grade, automated batch analytics pipeline for telecommunications Call Detail Records (CDRs) using **Apache Spark**, **Hadoop HDFS**, and **Docker**.

## 🏗️ Architecture
- **Distributed Processing**: Apache Spark (1 Master, 1 Worker) for high-concurrency analytical jobs.
- **Distributed Storage**: Hadoop HDFS (1 NameNode, 1 DataNode) for scalable raw and processed data storage.
- **Orchestration**: A custom **Pipeline Coordinator** service that automates cluster synchronization and job execution.
- **Transformation Layer**: A configuration-driven `QueryCompiler` that maps logical business queries to physical Spark execution plans.

## 🚀 Requirement Fulfillment
1. **Requirement 1**: Zero-manual-step deployment via `docker-compose up --build`.
2. **Requirement 2**: High-volume data generation (**2,000,000+ records**) with artificial **Whale Caller** skew (10%).
3. **Requirement 3**: Top 100 Callers by Spend report.
4. **Requirement 4**: Hourly Tower Utilization Heatmap.
5. **Requirement 5**: 3-Sigma Anomaly Detection with **Custom Partitioning**.
6. **Requirement 6**: Global Revenue Reconciliation report.
7. **Requirement 7**: Logical-to-Physical job runner (`run_pipeline.sh`).
8. **Requirement 8**: Automated execution audits via `_MANIFEST.json`.

## 🛠️ Setup & Execution

### 1. Initialize the Environment
Copy the example environment file and start the cluster:
```powershell
cp .env.example .env
docker-compose up --build
```
*Note: The **pipeline-coordinator** will automatically trigger the full suite on first run.*

### 2. Targeted Job Execution
Use the logical query runner to trigger specific physical jobs:
```bash
# Top 100 Callers
./run_pipeline.sh top_callers

# Tower Utilization Heatmap
./run_pipeline.sh tower_heatmap

# Anomaly Detection (3-Sigma)
./run_pipeline.sh anomalous_calls

# Revenue Reconciliation
./run_pipeline.sh revenue_recon
```

## 📊 Verification
The project includes a suite of verification scripts in `app/scripts/` to validate every contract programmatically:
- `verify_generator.py`: Checks 2M records and whale skew.
- `verify_top_callers.py`: Checks line count, schema, and sorting.
- `verify_heatmap.py`: Checks hour range and schema.
- `verify_anomalies.py`: Checks 3rd-sigma mathematical condition.
- `verify_manifest.py`: Validates JSON audit trails.

## 🧠 Design Decisions

### Data Skew Handling (Salting)
Telecom data is inherently skewed due to "Whale Callers" (e.g., service bots or high-volume users). To prevent **Executor Stragglers**, I implemented a **Salting Technique**:
- **Mechanism**: Every incoming record is appended with a random integer (0-9).
- **Two-Stage Aggregation**: We first aggregate by `(caller_id, salt)`. This breaks the massive single-key volume into 10 independent shards distributed across the cluster. The final aggregation then rolls up these partial results.
- **Benefit**: This eliminates the "shuffle bottleneck" where one executor waits for hours while processing a single high-volume key.

### Custom Partitioning
For **Anomaly Detection**, statistical accuracy depends on having 100% of a user's history on a single node. 
- **Mechanism**: I used explicit **Hash Partitioning** via `df.repartition("caller_id")`.
- **Reasoning**: Unlike default random shuffling, this ensures **Data Colocation**. By ensuring all records for a specific `caller_id` are in the same partition, the Spark Window functions can calculate the Mean and Standard Deviation without additional network shuffles, significantly improving performance for the anomalous detection job.

## 📂 Project Structure
```text
Hadoop/
├── app/
│   ├── spark/        # Core PySpark jobs & Query Compiler
│   └── scripts/      # Automation entrypoints & Verification suite
├── data/             # Persistent HDFS data & Generation wrapper
├── Dockerfile        # Application coordinator image
├── docker-compose.yml# Service orchestration
├── .env.example      # Configuration template
├── run_pipeline.sh   # Logical query entrypoint
└── README.md         # This document
```
