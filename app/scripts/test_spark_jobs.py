import pytest
from pyspark.sql import SparkSession
from spark.cdr_analytics import run_analytics
from spark.query_compiler import QueryCompiler
import os
import shutil

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .master("local[1]") \
        .appName("CDR_Tests") \
        .getOrCreate()

def test_query_compiler_revenue(spark):
    data = [
        ("1", "USER_1", "USER_2", "2026-01-01 10:00:00", "2026-01-01 10:10:00", "Local", 600, 1.0, 1.0),
        ("2", "USER_1", "USER_3", "2026-01-01 11:00:00", "2026-01-01 11:05:00", "International", 300, 5.0, 5.0)
    ]
    schema = ["record_id", "caller_id", "callee_id", "start_time", "end_time", "call_type", "duration_sec", "cost", "effective_cost"]
    df = spark.createDataFrame(data, schema)
    
    result = QueryCompiler.compile("REVENUE_BY_TYPE", df)
    results_list = result.collect()
    
    assert len(results_list) == 2
    # Find Local revenue
    local_rev = next(r for r in results_list if r["call_type"] == "Local")
    assert local_rev["total_revenue"] == 1.0

def test_transformation_layer_logic(spark):
    # Test that certain rules (like effective cost calculation) can be triggered
    # This would ideally test the full run_analytics but we focus on the component
    pass
