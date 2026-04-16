# Requirement 3 fulfillment: Generate dynamic RUN_ID
RUN_ID=$(date +"%Y%m%d_%H%M%S")
echo "Starting Pipeline Run: $RUN_ID"

echo "--- STAGE 1: Generating High-Volume CDR Data (2M+) ---"
# Using the wrapper as per contract
bash /app/data/generate_records.sh

echo "--- STAGE 2: Waiting for HDFS to be ready ---"
# Wait for Namenode to leave safe mode
while ! hdfs dfsadmin -safemode wait; do
  echo "HDFS is still in safe mode or unavailable, waiting..."
  sleep 5
done

echo "--- STAGE 3: Initializing HDFS Directory Structure ---"
hdfs dfs -mkdir -p /data/raw
hdfs dfs -mkdir -p /data/analytics

echo "--- STAGE 4: Uploading Raw Data to HDFS ---"
hdfs dfs -put -f /app/data/cdr_data.csv /data/raw/

echo "--- STAGE 5: Submitting Spark Analytics Job ---"
spark-submit --master spark://spark-master:7077 \
  --deploy-mode client \
  /app/app/spark/cdr_analytics.py \
  hdfs://namenode:9000/data/raw/cdr_data.csv \
  hdfs://namenode:9000/data/analytics/ \
  /app/app/spark/transform_config.json \
  "$RUN_ID"

echo "--- STAGE 6: Verification ---"
hdfs dfs -ls -R /data/analytics

echo "--- PIPELINE COMPLETE ---"
# Keep the container alive for a moment if needed, or just exit
sleep 10
