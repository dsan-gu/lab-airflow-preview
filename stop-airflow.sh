#!/bin/bash

################################################################################
# Airflow Cleanup Script
#
# This script terminates the Airflow server and its components that are launched
# by setup-airflow.sh
#
# Usage: ./stop-airflow.sh
################################################################################

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

log_info() {
    echo -e "${BLUE}[INFO]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $(date '+%Y-%m-%d %H:%M:%S') - $1"
}

log_info "Re-running airflow commands from start-airflow.sh, but with the --stop option, to terminate each of the four main processes"

pkill -f "airflow api-server"
pkill -f "airflow scheduler"
pkill -f "airflow dag-processor"
pkill -f "airflow triggerer"

# airflow triggerer --stop
# airflow dag-processor --stop
# airflow scheduler --stop
# airflow api-server --stop
