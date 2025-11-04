#!/usr/bin/env python3
"""
Problem 1 (Code Provided): Airflow DAG for fetching NYC homeless shelter report
for a given day, parsing the adult, child, and total counts, storing these
counts, and then (for non-backfill runs) training and evaluating a
day-in-month-based shelter population prediction model.

In this problem, the model is purposefully bad -- it uses just the day number
within the month (1 for the first day of the month, 2 for the second day, etc.)
as the only feature available to predict population. In Problem 2, therefore,
your job will be to *improve* this model by extracting richer data from a
historical weather API.
"""

# Python imports
from urllib import request

# 3rd party imports
import pandas as pd
import pendulum
import pdfplumber

# Airflow imports
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.
 
def _extract_raw_report(**kwargs):
  s3_base_url = kwargs['s3_base_url']
  year = kwargs['year']
  month = kwargs['month']
  day = kwargs['day']
  url = (
    s3_base_url,
    f"/{year}-{month:0>2}-{day:0>2}.pdf"
  )
  output_path = "/tmp/dailyreport.pdf"
  request.urlretrieve(url, output_path)

# Helper functions for _transform_counts()
def parse_totals_table(
    extracted_table: list,
    table_header: str,
) -> pd.DataFrame:
  finalized_rows = [
      [val.split('\n') for val in row]
      for row in extracted_table
      if table_header not in row
  ]
  return pd.DataFrame(
      finalized_rows,
      columns=['category', 'count']
  )

def find_totals_table(
    extracted_table_list: list,
    table_header: str,
) -> list | None:
  for cur_table in extracted_table_list:
    first_row = cur_table[0]
    if table_header in first_row:
      return cur_table
  # If we get here, no totals table was detected
  return None

def _transform_counts(**kwargs):
  year = kwargs['year']
  month = kwargs['month']
  day = kwargs['day']
  counts_table_header = kwargs['counts_table_header']
  with pdfplumber.open("/tmp/dailyreport.pdf") as pdf:
    extracted_tables = pdf.pages[0].extract_tables()

  totals_table = find_totals_table(
    extracted_tables,
    counts_table_header,
  )
  if totals_table is None:
    totals_df = pd.DataFrame({
      'var': ['Adults','Children','Total Individuals'],
      'value': [pd.NA, pd.NA, pd.NA],
    })
  else:
    totals_df = parse_totals_table(
      totals_table,
      counts_table_header,
    )
  date_df = pd.DataFrame({
    'var': ['year','month','day'],
    'value': [year, month, day],
  })
  final_df = pd.concat([date_df, totals_df])
  final_df.to_parquet('/tmp/daily_counts.parquet')

def _gen_sql_query(**kwargs):
  totals_df = pd.read_parquet('/tmp/daily_counts.parquet')
  values_col = totals_df['value'].values
  values_str = ",".join(values_col)
  query = f"INSERT INTO shelter_counts VALUES ({values_str});"
  with open('/tmp/insert_counts.sql', 'w', encoding='utf-8') as outfile:
    outfile.write(query)

naive_shelter_dag = DAG(
  dag_id="01_shelter_model_naive",
  start_date=pendulum.datetime(2025, 1, 1, 0, 0, 0),
  end_date=pendulum.datetime(2025, 12, 31, 23, 59, 59)
  schedule ="@daily",
)

with naive_shelter_dag:
  # Each Operator will serve as the specific content of a Task
  extract_raw_report = PythonOperator(
    task_id="extract_raw_report",
    python_callable=_extract_raw_report,
    op_kwargs={
      'year': '{{ data_interval_start.year }}',
      'month': '{{ data_interval_start.month }}',
      'day': '{{ data_interval_start.day }}',
      's3_base_url': 'https://nyc-shelters.s3.us-east-1.amazonaws.com'
    },
  )
  transform_counts = PythonOperator(
    task_id="transform_counts",
    python_callable=_transform_counts,
    op_kwargs={
      'year': '{{ data_interval_start.year }}',
      'month': '{{ data_interval_start.month }}',
      'day': '{{ data_interval_start.day }}',
      'counts_table_header': 'TOTAL SHELTER CENSUS'
    },
  )
  gen_query = PythonOperator(
    task_id="gen_query",
    python_callable=_gen_sql_query,
  )
  load_into_db = SQLExecuteQueryOperator(
    task_id="load_into_db",
    conn_id='daily_counts_db',
    sql='/tmp/insert_counts.sql',
    split_statements=True,
    return_last=False,
  )
  # Define dependencies between Tasks using >> and <<
  extract_raw_report >> transform_counts >> load_into_db
