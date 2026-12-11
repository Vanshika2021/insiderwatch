#!/usr/bin/env bash
# Copy the dashboard export from the cluster to dashboard/data/ (run on your laptop).
# First, on the cluster (after jobs/export_dashboard.py has run):
#   hdfs dfs -get -f /user/va2652_nyu_edu/insider/shared/full/export/dashboard ~/iw_dashboard_export
set -euo pipefail
cd "$(dirname "$0")"
ZONE=us-central1-f; PROJECT=hpc-dataproc-19b8; HOST=nyu-dataproc-m
rm -rf data.tmp && mkdir -p data.tmp
gcloud compute scp --recurse "$HOST:~/iw_dashboard_export/*" data.tmp/ \
  --tunnel-through-iap --zone "$ZONE" --project "$PROJECT"
rm -rf data && mv data.tmp data
find data -name '*.crc' -delete
du -sh data/*
