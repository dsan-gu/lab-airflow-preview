#!/bin/bash

################################################################################
# Airflow Automated Setup Script
#
# This script automates the setup of an Airflow environment on AWS EC2
#
# Usage: ./setup-airflow.sh
#
# Example: ./setup-airflow.sh
#
# Logs are saved to: airflow-setup.log
################################################################################

set -e  # Exit on any error

# Setup logging
LOG_FILE="airflow-setup-$(date +%Y%m%d-%H%M%S).log"
exec > >(tee -a "$LOG_FILE") 2>&1

echo "Logging to: $LOG_FILE"
echo "Started at: $(date)"
echo ""

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Logging functions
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

log_step() {
    echo ""
    echo -e "${GREEN}========================================${NC}"
    echo -e "${GREEN}$1${NC}"
    echo -e "${GREEN}========================================${NC}"
}

# Trap errors and log them
trap 'log_error "Script failed at line $LINENO. Check $LOG_FILE for details."' ERR

# Main Airflow setup commands

################################################################################
# Part 1: Installation with constraints file
################################################################################

log_step "Part 1: Installing Airflow with custom constraints file"

# See https://airflow.apache.org/docs/apache-airflow/stable/start.html for details
mkdir -p "$(pwd)/airflow-home/"
export AIRFLOW_HOME="$(pwd)/airflow-home/"
export AIRFLOW_VERSION=3.1.1
export AIRFLOW__LOGGING__LOGGING_LEVEL=WARNING
export AIRFLOW__LOGGING__CREATE_LATEST_LOG_LINK=False

# Should be 3.10 (if using pyproject.toml via uv), but this command can be copied-and-pasted
# to work regardless of Python version
export PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
export CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
uv pip install "apache-airflow[postgres,celery]==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"

################################################################################
# Part 2: Initializing Airflow
################################################################################

log_step "Part 2: Initializing Airflow"

log_info "Initializing Airflow metastore"

airflow db migrate

log_info "Setting logging level to WARNING"

sed -i 's/logging_level = INFO/logging_level = WARNING/g' airflow-home/airflow.cfg

log_info "Copying the Part 1 DAG, 01_fetch_weather.py, into airflow-home/dags"

mkdir -p airflow-home/dags
cp 01_fetch_weather.py airflow-home/dags

################################################################################
# Part 3: Launching Airflow components
################################################################################

log_step "Launching Airflow components"

log_info "Terminating any existing processes using port 8080..."

PORT_PIDS=$(lsof -ti :$PORT 2>/dev/null || true)
if [[ -n "$PORT_PIDS" ]]; then
  log_info "Killing PID(s): $PORT_PIDS"
  kill -9 $PORT_PIDS || true
else
  log_info "No process found using port 8080"
fi

log_info "Launching the key Airflow components -- api-server, scheduler, dag-processor, and triggerer -- as forked processes, using '&' at the end of each command"

# Launch API Server on port 8080
airflow api-server --port 8080 &
SERVER_PID=$!

# Launch scheduler
airflow scheduler &
SCHED_PID=$!

# Launch DAG processor
airflow dag-processor &
DAG_PID=$!

# Launch triggerer
airflow triggerer &
TRIG_PID=$!

################################################################################
# Part 4: Waiting for API server to come online
################################################################################

log_step "Waiting for Airflow API server to accept connections..."

# Wait until port 8080 is detected in use
until lsof -i :8080 >/dev/null 2>&1; do
  sleep 1
done

################################################################################
# Final Summary
################################################################################

log_step "✓ Airflow Setup Complete!"

echo ""
echo "=================================================="
echo "           ACCESS INFORMATION"
echo "=================================================="
echo ""
echo "Airflow Web UI: http://localhost:8080"
echo ""
echo "=================================================="
echo "           CONFIGURATION FILES"
echo "=================================================="
echo ""
echo "Auth manager configuration: ~/airflow/simple_auth_manager_passwords.json.generated"
echo ""
echo "=================================================="
echo "           NEXT STEPS"
echo "=================================================="
echo ""
echo "1. Check the auth manager configuration json file for your admin username and password"
echo ""
echo "2. Access Airflow Web UI at http://localhost:8080 and verify that the following services have 'Healthy' status listed on the homepage:"
echo "   * 'MetaDatabase'"
echo "   * 'Scheduler'"
echo "   * 'Triggerer'"
echo "   * 'DagProcessor'"
echo ""
echo "3. Use the Airflow Web UI to manually launch a run of the provided example DAG, 01_fetch_weather.py"
echo ""
echo "4. To terminate the Airflow environment, use the cleanup script cleanup-airflow.sh"
echo ""
echo "=================================================="
echo "           LOG FILE"
echo "=================================================="
echo ""
echo "Full setup log saved to: $LOG_FILE"
echo "If you encounter issues, check this log file for detailed error messages."
echo ""
log_success "Setup script completed successfully!"
log_info "Total setup time: $((SECONDS / 60)) minutes $((SECONDS % 60)) seconds"
