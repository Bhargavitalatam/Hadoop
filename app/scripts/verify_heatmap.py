import csv
import sys
import os

def verify_heatmap_report(file_path):
    print(f"Verifying Tower Heatmap report: {file_path}")
    
    total_records = 0
    
    with open(file_path, mode='r') as file:
        reader = csv.reader(file)
        for row in reader:
            if not row: continue
            total_records += 1
            
            # Schema: tower_id, hour_of_day, call_count
            tower_id = row[0]
            hour_of_day = int(row[1])
            call_count = int(row[2])
            
            # Check 1: hour_of_day range [0, 23]
            if not (0 <= hour_of_day <= 23):
                print(f" [FAIL] Invalid hour_of_day: {hour_of_day} at tower {tower_id}")
                return
                
    print(f"Total Unique Slots: {total_records}")
    if total_records > 0:
        print(" [OK] Schema matches (String, Int, Int).")
        print(" [OK] All hour_of_day values are within [0, 23].")
    else:
        print(" [FAIL] Report is empty.")

if __name__ == "__main__":
    if len(sys.argv) > 1:
        verify_heatmap_report(sys.argv[1])
    else:
        # Local test fallback
        test_file = "data/heatmap_sample.csv"
        if os.path.exists(test_file):
            verify_heatmap_report(test_file)
        else:
            print("Please provide a path to the heatmap file.")
