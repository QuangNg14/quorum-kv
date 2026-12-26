#!/usr/bin/env bash
# Prepares a codespace: builds the image and downloads the others, so that the demo starts at once.
set -euo pipefail
cd "$(dirname "$0")/.."
until docker info >/dev/null 2>&1; do sleep 1; done # the daemon starts together with the container
docker build -t quorum-kv .
docker compose pull --quiet prometheus grafana
