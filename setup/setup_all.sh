#!/usr/bin/env bash
#
# setup_all.sh - Run all setup scripts for the RTM benchmark
#
# Creates AWS resources (S3, Lambda, Kinesis, IAM) and Databricks UC resources
# (schema, managed volume, service principal, secrets scope).
#
# Usage:
#   bash setup/setup_all.sh
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

echo "============================================================"
echo "RTM Benchmark - Full Setup"
echo "============================================================"
echo ""

# Check for .env file
if [ ! -f "$PROJECT_DIR/.env" ]; then
    echo "ERROR: .env file not found at $PROJECT_DIR/.env"
    echo "Copy .env.example and fill in your configuration:"
    echo "  cp $PROJECT_DIR/.env.example $PROJECT_DIR/.env"
    exit 1
fi

echo "Using .env file: $PROJECT_DIR/.env"
echo ""

# Step 1: AWS Setup
echo "============================================================"
echo "PHASE 1: AWS Resource Setup"
echo "  (S3 bucket, Lambda function, Kinesis stream, IAM user)"
echo "============================================================"
echo ""

python "$PROJECT_DIR/setup/aws_setup.py"
AWS_EXIT=$?

if [ $AWS_EXIT -ne 0 ]; then
    echo ""
    echo "ERROR: AWS setup failed (exit code $AWS_EXIT)"
    echo "Fix the issues above and re-run this script."
    exit 1
fi

echo ""
echo "AWS setup completed successfully."
echo ""

# Step 2: UC Setup
echo "============================================================"
echo "PHASE 2: Databricks Unity Catalog Setup"
echo "  (Schema, managed volume, service principal, secrets scope)"
echo "============================================================"
echo ""

python "$PROJECT_DIR/setup/uc_setup.py"
UC_EXIT=$?

if [ $UC_EXIT -ne 0 ]; then
    echo ""
    echo "ERROR: UC setup failed (exit code $UC_EXIT)"
    echo "Fix the issues above and re-run this script."
    exit 1
fi

echo ""
echo "UC setup completed successfully."
echo ""

# Summary
echo "============================================================"
echo "SETUP COMPLETE"
echo "============================================================"
echo ""
echo "All resources have been created. Next steps:"
echo ""
echo "  1. Deploy the DAB bundle:"
echo "     databricks bundle deploy --target dev"
echo ""
echo "  2. Run infrastructure smoke test:"
echo "     python benchmark/smoke_test.py"
echo ""
echo "  3. Run E2E smoke test (2 files):"
echo "     python benchmark/smoke_test_e2e.py"
echo ""
echo "  4. Run the full benchmark:"
echo "     python benchmark/run_benchmark.py --clean --num-small 20 --num-large 5"
echo ""
