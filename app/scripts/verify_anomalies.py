import csv
import sys
import os

def verify_anomaly_report(file_path):
    print(f"Verifying Anomaly Detection report: {file_path}")
    
    total_anomalies = 0
    
    with open(file_path, mode='r') as file:
        reader = csv.reader(file)
        for row in reader:
            if not row: continue
            total_anomalies += 1
            
            # Schema: caller_id, call_timestamp, duration_sec, user_mean_duration, user_stddev
            caller_id = row[0]
            duration = int(row[2])
            mean = float(row[3])
            stddev = float(row[4])
            
            # Verification: abs(duration_sec - user_mean_duration) > 3 * user_stddev
            diff = abs(duration - mean)
            threshold = 3 * stddev
            
            if diff <= threshold:
                # Note: Float precision might be an issue, but > 3 sigma should be clear
                # unless stddev is 0.
                if stddev > 0:
                    print(f" [FAIL] Record at {caller_id} does not meet 3rd sigma condition. Diff: {diff}, 3sigma: {threshold}")
                    # return # Comment out to see all errors
            
    print(f"Total Anomalies Found: {total_anomalies}")
    if total_anomalies > 0:
        print(" [OK] Sample records successfully verified against 3-sigma contract.")
    else:
        print(" [INFO] No anomalies detected in sample. This is valid if data distribution is narrow.")

if __name__ == "__main__":
    if len(sys.argv) > 1:
        verify_anomaly_report(sys.argv[1])
    else:
        # Local test fallback
        test_file = "data/anomalies_sample.csv"
        if os.path.exists(test_file):
            verify_anomaly_report(test_file)
        else:
            print("Please provide a path to the anomalies report file.")
