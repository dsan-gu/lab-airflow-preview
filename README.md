# Lab: ETL Pipelines with Airflow on AWS EC2 Cluster

## Overview

In his final book, 2024's *Genesis: Artificial Intelligence, Hope, and the Human Spirit*, tech visionary Henry Kissinger joined forces with former Google CEO Eric Schmidt and a third guy to explore how AI "enables the achievement of higher, more difficult, and grander problems than those currently solvable by the human brain" (40). With their trademark concern for the disadvantaged, Kissinger and friends describe an exhilarating technology-driven future, wherein

> Distributed AI systems might be designed to connect, via mass-manufactured robots and AI-optimized infrastructural systems, to the unconnected [...] enabling the provision of food, clothing, and shelter to the half of humanity that still lacks those basic necessities. Alternatively, using new sustainable synthetic materials, AIs could build cities around the world to provide shelter, regulate temperature, ensure access to power and digital connections, and provide clean water, food, medicine, and sanitation. (113)

How might we take some initial steps towards this brighter horizon, with its AI versions of already-existing-but-underfunded institutions like food banks and homeless shelters? We take our DSAN 6000 skills in hand, dear students, and begin forging bridges to the future!

To this end, in this assignment your aim will be to utilize the methods we've covered this week -- the use of Apache Airflow for ETL Pipeline orchestration -- to see how we might **E**xtract raw data from New York City's [Department of Homeless Services (DHS)](https://www.nyc.gov/site/dhs/about/stats-and-reports.page), **T**ransform it into machine-readable form, and **L**oad it into a database of daily shelter counts. You will then draw on this database for always-up-to-date features to use as inputs to an ML model whose goal is to improve the provision of shelter and food, the regulation of temperature, and the access to power and digital connections that these shelters currently work to provide, albeit with limited resources and a lack of AI-optimized infrastructural systems or new sustainable synthetic materials.

## Prerequisites

- AWS Account with appropriate IAM permissions
- Access to an EC2 instance (Linux) to run the setup scripts
- Basic familiarity with Python and the Apache Airflow Python API and Web UI
- Understanding of Extract, Transform, and Load (ETL) Pipeline orchestration
- Familiarity with machine learning concepts, for training the downstream prediction model

## Dataset Overview

**Dataset 1:** NYC DHS's [Daily Report](https://www.nyc.gov/assets/dhs/downloads/pdf/dailyreport.pdf): Provided in raw PDF format; deleted and re-posted (with new values) nightly
**Dataset 2:** Hourly weather data obtained from the [NOAA's Data Access Service API](https://www.ncei.noaa.gov/support/access-data-service-api-user-documentation): Historical hourly weather data for readings from NYC's Central Park weather station

## Environment Setup

### (1) Python Environment Setup

```bash
# Install uv if not already installed
curl -LsSf https://astral.sh/uv/install.sh | sh

# Clone the lab repository
git clone <your-repo-url>
cd lab-airflow

# Create virtual environment and install dependencies
uv sync

# Activate the virtual environment
source .venv/bin/activate
```

### (2) Airflow Ecosystem Launch

The script `start-airflow.sh` sets environment variables and then launches each piece of the Airflow "ecosystem" (metastore DB, API server, scheduler, DAG processor, and triggerer). Once this script has executed successfully, you will be able to access the Airflow Web UI by visiting `http://localhost:8080` in your browser.

To stop the Airflow processes launched by `start-airflow.sh`, run `stop-airflow.sh`.

Remember to `sync` and activate the `lab-airflow` virtual environment using `uv` before running these scripts, otherwise they will not work!
