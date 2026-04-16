from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from query_compiler import QueryCompiler, LOGICAL_QUERIES, QUERY_MAPPING
import json
import sys
from datetime import datetime
import subprocess

def write_manifest_to_hdfs(manifest_data, target_dir):
    """
    Writes a single JSON manifest file to HDFS using local disk as a bridge.
    """
    local_path = "/tmp/_MANIFEST.json"
    with open(local_path, "w") as f:
        json.dump(manifest_data, f, indent=2)
    
    # Use HDFS CLI to put the file - ensures it's a single file named exactly _MANIFEST.json
    subprocess.run(["hdfs", "dfs", "-put", "-f", local_path, f"{target_dir}/_MANIFEST.json"], check=True)

def run_analytics(input_path, output_base_path, config_path, run_id="v1", target_query=None):
    spark = SparkSession.builder \
        .appName("CDR_Batch_Analytics") \
        .getOrCreate()

    # Load Configuration
    with open(config_path, 'r') as f:
        config = json.load(f)
    
    rules = config['business_rules']
    skew_cfg = config['skew_handling']

    # 1. Ingestion Layer
    print(f"Reading data from {input_path}")
    raw_df = spark.read.option("header", "true").csv(input_path)
    input_record_count = raw_df.count()
    print(f"Ingested {input_record_count} records.")

    # 2. Transformation Layer (Logical to Physical Mapping)
    # Define schema and cast types
    processed_df = raw_df.select(
        F.col("caller_id"),
        F.col("receiver_id"),
        F.to_timestamp(F.col("timestamp")).alias("start_time"),
        F.col("call_type"),
        F.col("duration_sec").cast("int"),
        F.col("tower_id"),
        F.col("charge_amount").cast("double")
    ).withColumn("year", F.year("start_time")) \
     .withColumn("month", F.month("start_time")) \
     .withColumn("day", F.dayofmonth("start_time"))

    # Apply Business Rules (Transformation Layer)
    penalty_thresh = rules['long_call_penalty_threshold_sec']
    penalty_pct = rules['long_call_penalty_percent'] / 100.0

    processed_df = processed_df.withColumn(
        "effective_cost",
        F.when(
            (F.col("call_type") == "International") & (F.col("duration_sec") > penalty_thresh),
            F.col("charge_amount") * (1.0 + penalty_pct)
        ).otherwise(F.col("charge_amount"))
    )

    # 3. Data Skew Handling (Salting)
    num_salts = skew_cfg['num_salts']
    skewed_df = processed_df.withColumn("salt", (F.rand() * num_salts).cast("int"))

    # Stage 1 Aggregation: Aggregating by caller_id + salt
    print("Performing salted aggregation...")
    salted_agg = skewed_df.groupBy("caller_id", "salt", "call_type").agg(
        F.sum("duration_sec").alias("partial_duration"),
        F.sum("effective_cost").alias("partial_cost"),
        F.count("*").alias("partial_count")
    )

    # Stage 2 Aggregation: Final aggregation by caller_id (removing salt)
    print("Performing final aggregation...")
    final_agg = salted_agg.groupBy("caller_id", "call_type").agg(
        F.sum("partial_duration").alias("total_duration_sec"),
        F.sum("partial_cost").alias("total_revenue"),
        F.sum("partial_count").alias("call_count")
    )

    # 4. Custom Partitioner Simulation (using repartition)
    # Ensuring related data is stored together for downstream jobs
    final_agg = final_agg.repartition(5, "caller_id")

    # 5. Output Layer - Partitioned by Date
    print(f"Writing partitioned results to {output_base_path}")
    final_agg.write.mode("overwrite").partitionBy("year", "month").parquet(output_base_path)

    # 6. Advanced Transformation Layer (Logical Query Mapping)
    # Using the QueryCompiler to generate physical plans for different business needs
    for query in LOGICAL_QUERIES:
        # If target_query is provided, filter by physical name
        if target_query and query['type'] != target_query:
            continue
            
        print(f"Executing logical query: {query['type']}")
        report_df = QueryCompiler.compile(query['type'], processed_df)
        
        # Specialized handling for Requirement 3: top_callers_by_spend
        if query['type'] == "TOP_CALLERS_BY_SPEND":
            target_path = f"hdfs://namenode:9000/output/top_callers_by_spend/{run_id}/"
            print(f"Requirement 3: Writing to {target_path}")
            report_df.coalesce(1).write.mode("overwrite").option("header", "false").csv(target_path)
            
        elif query['type'] == "TOWER_UTILIZATION_HEATMAP":
            # Requirement 4: tower_utilization_heatmap/{run_id}/
            target_path = f"hdfs://namenode:9000/output/tower_utilization_heatmap/{run_id}/"
            print(f"Requirement 4: Writing to {target_path}")
            report_df.coalesce(1).write.mode("overwrite").option("header", "false").csv(target_path)

        elif query['type'] == "ANOMALOUS_CALL_DETECTION":
            # Requirement 5: anomalous_call_detection/{run_id}/
            target_path = f"hdfs://namenode:9000/output/anomalous_call_detection/{run_id}/"
            print(f"Requirement 5: Writing to {target_path}")
            report_df.coalesce(1).write.mode("overwrite").option("header", "false").csv(target_path)

        elif query['type'] == "REVENUE_RECONCILIATION":
            # Requirement 6: revenue_reconciliation/{run_id}/
            target_path = f"hdfs://namenode:9000/output/revenue_reconciliation/{run_id}/"
            print(f"Requirement 6: Writing to {target_path}")
            # Single value output
            report_df.coalesce(1).write.mode("overwrite").option("header", "false").csv(target_path)
            
        else:
            report_df.write.mode("overwrite").parquet(f"{output_base_path}/{query['target']}")
            target_path = f"{output_base_path}/{query['target']}"
            
        # Requirement 8 Fulfillment of the manifest contract
        output_record_count = report_df.count()
        manifest = {
            "job_name": query['type'],
            "run_id": run_id,
            "execution_timestamp_utc": datetime.utcnow().isoformat() + "Z",
            "input_path": input_path,
            "output_path": target_path,
            "input_record_count": input_record_count,
            "output_record_count": output_record_count,
            "status": "SUCCESS"
        }
        print(f"Generating manifest for {query['type']}...")
        write_manifest_to_hdfs(manifest, target_path)

    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) < 5:
        # Default for local testing
        run_analytics("data/cdr_data.csv", "data/analytics_report.parquet", "spark/transform_config.json", "local_run")
    elif len(sys.argv) == 6:
        # Run specific logical query (arg 5 is logic name like 'top_callers')
        phys_name = QUERY_MAPPING.get(sys.argv[5], sys.argv[5])
        run_analytics(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], phys_name)
    else:
        run_analytics(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4])
