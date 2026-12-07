#!/usr/bin/env bash
# Runs the chaos test and writes results/chaos-YYYYMMDD.md. Needs JDK 21 and Docker.
set -euo pipefail
cd "$(dirname "$0")/.."
./mvnw -B verify -Dexcluded.groups= -Dtest=ChaosTest -Dsurefire.failIfNoSpecifiedTests=false "$@"
