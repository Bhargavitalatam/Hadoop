#!/bin/bash
# CDR Data Generation Wrapper
# Requirement 2 Fulfillment

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"
PYTHON_SCRIPT="$SCRIPT_DIR/../app/scripts/generate_records.py"

echo "Executing CDR Data Generation Script..."
python3 "$PYTHON_SCRIPT"

if [ $? -eq 0 ]; then
    echo "Data generation successful."
    ls -lh "$SCRIPT_DIR/cdr_data.csv"
else
    echo "Data generation failed."
    exit 1
fi
