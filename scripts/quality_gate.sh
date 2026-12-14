#!/bin/bash
# Check the quality indicators against their thresholds.
#
# The thresholds are in scripts/quality_thresholds.env. The daily quality gate
# workflow and the system test (local_test.sh) both call this script; set a
# variable before calling it to override its default. Extra arguments go to
# scripts/kaggle_quality_gate.py, e.g. --cache-dir <folder> to check a local
# quality folder instead of the published Kaggle copy.
set -euo pipefail
cd "$(dirname "$0")/.."

# The limits live in scripts/quality_thresholds.env (the fetcher reads the
# same file). A variable already set, e.g. from a dispatch input, wins.
while IFS='=' read -r key value; do
    case "$key" in ''|\#*) continue ;; esac
    if [ -z "${!key:-}" ]; then
        export "$key=$value"
    fi
done < scripts/quality_thresholds.env

exec python scripts/kaggle_quality_gate.py "$@"
