from pyspark.sql import functions as F
from pyspark.sql.window import Window

class QueryCompiler:
    """
    Acts as a transformation layer that maps logical business queries 
    to physical Spark execution plans.
    """
    
    @staticmethod
    def compile(query_type, df, context=None):
        if query_type == "REVENUE_BY_TYPE":
            return df.groupBy("call_type").agg(
                F.sum("effective_cost").alias("total_revenue"),
                F.count("*").alias("volume")
            )
            
        elif query_type == "USER_USAGE_STATS":
            return df.groupBy("caller_id").agg(
                F.sum("duration_sec").alias("total_duration_sec"),
                F.avg("effective_cost").alias("avg_call_cost")
            )
            
        elif query_type == "NETWORK_PEAK_HOURS":
            return df.withColumn("hour", F.hour("start_time")) \
                     .groupBy("hour") \
                     .agg(F.count("*").alias("call_count")) \
                     .orderBy(F.desc("call_count"))
                     
        elif query_type == "TOP_CALLERS_BY_SPEND":
            # Requirement 3 fulfillment: Top 100 callers by spend
            return df.groupBy("caller_id") \
                     .agg(F.sum("effective_cost").alias("total_spend")) \
                     .withColumn("total_spend", F.round("total_spend", 2)) \
                     .orderBy(F.desc("total_spend")) \
                     .limit(100)
                     
        elif query_type == "TOWER_UTILIZATION_HEATMAP":
            # Requirement 4 fulfillment: Tower Utilization Heatmap
            return df.withColumn("hour_of_day", F.hour("start_time")) \
                     .groupBy("tower_id", "hour_of_day") \
                     .agg(F.count("*").alias("call_count")) \
                     .orderBy("tower_id", "hour_of_day")
                     
        elif query_type == "ANOMALOUS_CALL_DETECTION":
            # Requirement 5 fulfillment: Outliers > 3 sigma from user mean
            # Prerequisite: Custom partitioner (ensured by repartition on caller_id)
            user_window = Window.partitionBy("caller_id")
            
            stats_df = df.repartition("caller_id") \
                         .withColumn("user_mean_duration", F.avg("duration_sec").over(user_window)) \
                         .withColumn("user_stddev", F.stddev_pop("duration_sec").over(user_window))
            
            return stats_df.filter(F.abs(F.col("duration_sec") - F.col("user_mean_duration")) > 3 * F.col("user_stddev")) \
                         .select("caller_id", "start_time", "duration_sec", "user_mean_duration", "user_stddev") \
                         .withColumn("user_mean_duration", F.round("user_mean_duration", 2)) \
                         .withColumn("user_stddev", F.round("user_stddev", 2))
                         
        elif query_type == "REVENUE_RECONCILIATION":
            # Requirement 6 fulfillment: Global revenue summation
            return df.select(F.sum("charge_amount").alias("total_revenue"))
            
        else:
            raise ValueError(f"Unknown query type: {query_type}")

# Example logic mapping
LOGICAL_QUERIES = [
    {"id": "Q1", "type": "REVENUE_BY_TYPE", "target": "reports/revenue"},
    {"id": "Q2", "type": "USER_USAGE_STATS", "target": "reports/usage"},
    {"id": "Q3", "type": "NETWORK_PEAK_HOURS", "target": "reports/peak_hours"},
    {"id": "Q4", "type": "TOP_CALLERS_BY_SPEND", "target": "top_callers_by_spend"}, # Req 3
    {"id": "Q5", "type": "TOWER_UTILIZATION_HEATMAP", "target": "tower_utilization_heatmap"}, # Req 4
    {"id": "Q6", "type": "ANOMALOUS_CALL_DETECTION", "target": "anomalous_call_detection"}, # Req 5
    {"id": "Q7", "type": "REVENUE_RECONCILIATION", "target": "revenue_reconciliation"} # Req 6
]

QUERY_MAPPING = {
    "top_callers": "TOP_CALLERS_BY_SPEND",
    "tower_heatmap": "TOWER_UTILIZATION_HEATMAP",
    "anomalous_calls": "ANOMALOUS_CALL_DETECTION",
    "revenue_recon": "REVENUE_RECONCILIATION"
}
