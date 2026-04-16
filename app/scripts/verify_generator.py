import csv
from collections import Counter

def verify_contract(file_path="data/cdr_data.csv"):
    print(f"Verifying contract for {file_path}...")
    
    total_count = 0
    callers = Counter()
    
    with open(file_path, mode='r') as file:
        reader = csv.DictReader(file)
        for row in reader:
            total_count += 1
            callers[row['caller_id']] += 1
            
    print(f"Total Records: {total_count}")
    
    # Check 1: Count >= 2,000,000
    if total_count >= 2000000:
        print(" [OK] Record count fulfills contract (>= 2,000,000).")
    else:
        print(" [FAIL] Record count too low.")
        
    # Check 2: Whale Caller >= 10%
    most_common_caller, count = callers.most_common(1)[0]
    percentage = (count / total_count) * 100
    
    print(f"Whale Caller: {most_common_caller} with {count} records ({percentage:.2f}%)")
    
    if percentage >= 10.0:
        print(f" [OK] Whale caller presence fulfills contract (>= 10%). ID: {most_common_caller}")
    else:
        print(" [FAIL] No whale caller found with >= 10% share.")

if __name__ == "__main__":
    verify_contract()
