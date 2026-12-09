#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m unittest discover -s tests -v
python3 demo.py
python3 -m txn_broker.acceptance \
  --profile quick \
  --report artifacts/transaction-acceptance-report.json
