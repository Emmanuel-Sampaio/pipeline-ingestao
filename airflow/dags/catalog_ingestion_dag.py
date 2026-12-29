"""
On-demand ingestion DAG, triggered by the Lambda through the REST API.

There is no schedule: the pace is set by files landing in the auxiliary bucket.
The file to process arrives in the DAG run `conf`:

    {"input_file": "s3://aux-bucket/mclientes_i20261229T101500.csv",
     "database": "estudos"}

Equivalent manual trigger, to test without the Lambda:

    airflow dags trigger catalog_ingestion \
        --conf '{"input_file":"s3://aux-bucket/mclientes_i20261229.csv","database":"estudos"}'

Requires the provider: apache-airflow-providers-amazon
"""

from __future__ import annotations

import re
from datetime import timedelta

from airflow.decorators import task
from airflow.exceptions import AirflowFailException
from airflow.models.dag import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.utils.dates import days_ago

GLUE_JOB_NAME = "ingestao-csv-parquet"

# Mirrors the pattern enforced by the Glue job: the table name runs only up to
# the first underscore, so "mAlunos_setimo_ano_i123.csv" is rejected rather than
# quietly routed somewhere unexpected.
FILE_PATTERN = re.compile(r"^m(?P<table>[^_]+)_i(?P<stamp>\d+)\.csv$", re.IGNORECASE)

default_args = {
    "owner": "data",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="catalog_ingestion",
    description="CSV in the auxiliary bucket -> partitioned Parquet at the table location",
    default_args=default_args,
    start_date=days_ago(1),
    schedule=None,
    catchup=False,
    max_active_runs=4,
    tags=["ingestion", "glue", "catalog"],
) as dag:

    @task
    def validate_input(**context):
        """
        Reject a malformed file name before spending a Glue job run.

        Failing here costs seconds; failing inside Glue costs the job's minimum
        billed runtime.
        """
        conf = (context["dag_run"].conf or {}) if context.get("dag_run") else {}

        input_file = conf.get("input_file")
        database = conf.get("database")
        if not input_file or not database:
            raise AirflowFailException(
                f"conf must carry 'input_file' and 'database'; received: {conf!r}"
            )

        file_name = input_file.rsplit("/", 1)[-1]
        matched = FILE_PATTERN.match(file_name)
        if not matched:
            raise AirflowFailException(
                f"file name {file_name!r} does not match 'm<table>_i<timestamp>.csv'; "
                "the table name must not contain underscores"
            )

        table = matched.group("table").lower()
        print(f"input_file={input_file} database={database} table={table}")
        return {"input_file": input_file, "database": database, "table": table}

    validated = validate_input()

    ingest = GlueJobOperator(
        task_id="ingest_into_catalog",
        job_name=GLUE_JOB_NAME,
        script_args={
            "--input_file": "{{ ti.xcom_pull(task_ids='validate_input')['input_file'] }}",
            "--database": "{{ ti.xcom_pull(task_ids='validate_input')['database'] }}",
        },
        # Wait for the run so a job failure fails the task.
        wait_for_completion=True,
        verbose=True,
    )

    validated >> ingest
