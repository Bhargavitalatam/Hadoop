import csv
import sys
import os

def verify_top_report(file_path):
    print(f"Verifying Top Callers report: {file_path}")
    
    records = []
    
    with open(file_path, mode='r') as file:
        # Note: Report has NO header as per contract
        reader = csv.reader(file)
        for row in reader:
            if not row: continue
            # Format: caller_id, total_spend
            caller_id = row[0]
            total_spend = float(row[1])
            records.append((caller_id, total_spend))
            
    # Check 1: 100 lines
    count = len(records)
    print(f"Total Records: {count}")
    if count == 100:
        print(" [OK] Exactly 100 records found.")
    else:
        print(f" [FAIL] Found {count} records instead of 100.")

    # Check 2: Sorted Descending
    is_sorted = all(records[i][1] >= records[i+1][1] for i in range(len(records)-1))
    if is_sorted:
        print(" [OK] Records are correctly sorted by total_spend in descending order.")
    else:
        print(" [FAIL] Records are NOT correctly sorted.")
        
    # Check 3: Schema Match
    print(f"Top Record Sample: {records[0]}")
    if isinstance(records[0][0], str) and isinstance(records[0][1], float):
        print(" [OK] Schema matches (String, Float).")
    else:
        print(" [FAIL] Schema mismatch.")

if __name__ == "__main__":
    if len(sys.argv) > 1:
        verify_top_report(sys.argv[1])
    else:
        # Local test fallback
        test_file = "data/top_callers_sample.csv"
        if os.path.exists(test_file):
            verify_top_report(test_file)
        else:
            print("Please provide a path to the report file.")
