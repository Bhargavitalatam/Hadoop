import csv
import random
from datetime import datetime, timedelta
import os

def generate_records(num_total=2000100, output_path="data/cdr_data.csv"):
    """
    Generates 2M+ CDR records with a 'whale caller' accounting for >10%.
    """
    whale_id = "WHALE_CALL_001"
    whale_count = 210000  # 10.5% of 2M
    remaining_count = num_total - whale_count
    
    call_types = ["VOICE", "SMS", "DATA"]
    tower_ids = [f"TOWER_{i:03d}" for i in range(1, 100)]
    other_users = [f"USER_{i:04d}" for i in range(1, 5000)]
    
    start_date = datetime(2026, 4, 1, 0, 0, 0)
    
    # Ensure data directory exists
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    
    print(f"Generating {num_total} records to {output_path}...")
    
    with open(output_path, mode='w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(["caller_id", "receiver_id", "duration_sec", "tower_id", "timestamp", "call_type", "charge_amount"])
        
        # 1. Generate Whale Caller Records
        for _ in range(whale_count):
            writer.writerow([
                whale_id,
                random.choice(other_users),
                random.randint(10, 3600),
                random.choice(tower_ids),
                (start_date + timedelta(seconds=random.randint(0, 604800))).isoformat(),
                random.choice(call_types),
                round(random.uniform(0.1, 10.0), 2)
            ])
            
        # 2. Generate Remaining Records
        for i in range(remaining_count):
            caller = random.choice(other_users)
            writer.writerow([
                caller,
                random.choice(other_users + [whale_id]),
                random.randint(1, 4000),
                random.choice(tower_ids),
                (start_date + timedelta(seconds=random.randint(0, 604800))).isoformat(),
                random.choice(call_types),
                round(random.uniform(0.1, 15.0), 2)
            ])
            
            # Progress print every 500k
            if (i + whale_count) % 500000 == 0:
                print(f"Progress: {i + whale_count} records generated...")

    print(f"Completion: {num_total} records generated successfully.")

if __name__ == "__main__":
    generate_records()
