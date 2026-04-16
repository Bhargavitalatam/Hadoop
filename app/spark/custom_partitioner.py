from pyspark import SparkContext, SparkConf
from pyspark.rdd import RDD

class SkewHandlingPartitioner:
    """
    A custom partitioner that handles skewed keys by redistributing 
    known high-volume keys across multiple partitions using a suffix.
    """
    def __init__(self, num_partitions, skewed_keys):
        self.num_partitions = num_partitions
        self.skewed_keys = skewed_keys

    def __call__(self, key):
        # Logic: If key is skewed, we assume it's already been 'salted' at the source.
        # This function determines which physical partition the key goes to.
        if isinstance(key, tuple):
            # Key is (original_id, salt)
            return hash(key) % self.num_partitions
        else:
            return hash(key) % self.num_partitions

def demonstrate_custom_partitioner():
    conf = SparkConf().setAppName("CustomPartitionerDemo")
    sc = SparkContext(conf=conf)
    
    # Sample skewed data: (caller_id, call_info)
    data = [
        ("USER_SK_001", "call1"), ("USER_SK_001", "call2"), 
        ("USER_SK_002", "call3"), ("USER_NORMAL_1", "call4")
    ]
    rdd = sc.parallelize(data)
    
    # Apply salting logic for skewed keys
    def salt_mapper(record):
        key, val = record
        skewed_keys = ["USER_SK_001", "USER_SK_002"]
        if key in skewed_keys:
            import random
            return ((key, random.randint(0, 4)), val)
        return (key, val)
    
    salted_rdd = rdd.map(salt_mapper)
    
    # partitioned_rdd = salted_rdd.partitionBy(5, SkewHandlingPartitioner(5, ["USER_SK_001"]))
    
    print(f"Partitions: {salted_rdd.getNumPartitions()}")
    sc.stop()

if __name__ == "__main__":
    print("Custom Partitioner Logic Initialized.")
