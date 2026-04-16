#!/bin/bash
# CDR Analytics Pipeline Runner
# Requirement 7 Fulfillment

if [ -z "$1" ]; then
    echo "Usage: ./run_pipeline.sh <query_name>"
    echo "Supported names: top_callers, tower_heatmap, anomalous_calls, revenue_recon"
    exit 1
fi

QUERY=$1
RUN_ID=$(date +"%Y%m%d_%H%M%S")

# Validate Input
case $QUERY in
  top_callers|tower_heatmap|anomalous_calls|revenue_recon)
    echo "Triggering logical query: $QUERY (Run ID: $RUN_ID)"
    ;;
  *)
    echo "Error: Unknown query name '$QUERY'"
    echo "Supported names: top_callers, tower_heatmap, anomalous_calls, revenue_recon"
    exit 1
    ;;
esac

# Execute Physical Job
# Note: This enters the coordinator container and triggers the job
# or runs directly from the coordinator if executed inside.
# For simplicity in this env, we call spark-submit assuming Spark is in PATH
spark-submit --master spark://spark-master:7077 \
  --deploy-mode client \
  /app/app/spark/cdr_analytics.py \
  hdfs://namenode:9000/data/raw/cdr_data.csv \
  hdfs://namenode:9000/data/analytics/ \
  /app/app/spark/transform_config.json \
  "$RUN_ID" \
  "$QUERY"
