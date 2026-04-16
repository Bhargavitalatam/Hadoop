import csv
import random
import uuid
from datetime import datetime, timedelta

def generate_cdr_data(num_records=100000, output_path="data/raw_cdr.csv"):
    call_types = ["Local", "International", "Data", "SMS"]
    
    # Skew simulation: define 3 "heavy hitters" who make 30% of calls
    heavy_hitters = ["USER_SK_001", "USER_SK_002", "USER_SK_003"]
    normal_users = [f"USER_{i:03d}" for i in range(10, 500)]
    
    start_date = datetime(2026, 4, 1, 0, 0, 0)
    
    with open(output_path, mode='w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(["record_id", "caller_id", "callee_id", "start_time", "end_time", "call_type", "duration_sec", "cost"])
        
        for i in range(num_records):
            # Select caller based on skew probability
            if random.random() < 0.30:
                caller_id = random.choice(heavy_hitters)
            else:
                caller_id = random.choice(normal_users)
                
            callee_id = random.choice(normal_users + heavy_hitters)
            
            # Ensure caller != callee
            while callee_id == caller_id:
                callee_id = random.choice(normal_users + heavy_hitters)
                
            call_type = random.choice(call_types)
            duration_sec = random.randint(10, 3600) if call_type != "SMS" else 0
            
            # Start time spread over a week
            offset = random.randint(0, 60 * 60 * 24 * 7)
            call_start = start_date + timedelta(seconds=offset)
            call_end = call_start + timedelta(seconds=duration_sec)
            
            # Basic cost calculation (randomized for now, refined in pipeline)
            cost = round(random.uniform(0.1, 5.0), 2) if call_type != "Data" else round(random.uniform(0.5, 20.0), 2)
            
            writer.writerow([
                str(uuid.uuid4()),
                caller_id,
                callee_id,
                call_start.strftime("%Y-%m-%d %H:%M:%S"),
                call_end.strftime("%Y-%m-%d %H:%M:%S"),
                call_type,
                duration_sec,
                cost
            ])

    print(f"Generated {num_records} records in {output_path}")

if __name__ == "__main__":
    generate_cdr_data()
