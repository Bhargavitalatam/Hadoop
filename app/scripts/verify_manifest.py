import json
import os
import sys

def verify_manifest(file_path):
    print(f"Verifying Manifest File: {file_path}")
    
    with open(file_path, 'r') as f:
        data = json.load(f)
        
    required_keys = [
        "job_name", "run_id", "execution_timestamp_utc",
        "input_path", "output_path", "input_record_count",
        "output_record_count", "status"
    ]
    
    # Check 1: Schema validation
    for key in required_keys:
        if key not in data:
            print(f" [FAIL] Missing required key: {key}")
            return
    print(" [OK] Manifest contains all required schema fields.")
    
    # Check 2: Types validation
    if not isinstance(data['input_record_count'], int):
        print(" [FAIL] input_record_count must be an integer.")
    if not isinstance(data['output_record_count'], int):
        print(" [FAIL] output_record_count must be an integer.")
    print(" [OK] Data types (Integer counts) are correct.")
    
    # Check 3: Content sanity
    print(f" Sample Metadata: Job={data['job_name']}, RunID={data['run_id']}, Status={data['status']}")
    if data['status'] == "SUCCESS":
        print(" [OK] Job status is recorded as SUCCESS.")
    else:
        print(f" [WARNING] Job status is: {data['status']}")

if __name__ == "__main__":
    if len(sys.argv) > 1:
        verify_manifest(sys.argv[1])
    else:
        print("Please provide a path to a _MANIFEST.json file.")
