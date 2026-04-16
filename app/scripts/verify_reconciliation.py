import sys
import os

def verify_reconciliation_report(file_path):
    print(f"Verifying Revenue Reconciliation report: {file_path}")
    
    with open(file_path, mode='r') as file:
        content = file.read().strip()
        
    if not content:
        print(" [FAIL] Report is empty.")
        return
        
    try:
        total_revenue = float(content)
        print(f"Detected Total Revenue: {total_revenue}")
        print(" [OK] Output contains a single floating-point number as required.")
    except ValueError:
        print(f" [FAIL] Output '{content}' is not a single valid floating-point number.")

if __name__ == "__main__":
    if len(sys.argv) > 1:
        verify_reconciliation_report(sys.argv[1])
    else:
        # Local test fallback
        test_file = "data/reconciliation_sample.csv"
        if os.path.exists(test_file):
            verify_reconciliation_report(test_file)
        else:
            print("Please provide a path to the reconciliation file.")
