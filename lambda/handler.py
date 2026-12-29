"""
Lambda triggered by an S3 ObjectCreated event on the auxiliary bucket.

Single responsibility: translate the S3 event into a pipeline trigger, passing
along which file arrived. It does NOT process data.

Two modes, selected by the MODE environment variable:

    airflow      -> POST to the Airflow REST API creating a DAG run (the
                    original design). Requires Airflow to be reachable over the
                    network from the Lambda.
    glue_direct  -> start_job_run straight on Glue, with no orchestrator. Useful
                    for exercising the tail of the pipeline while Airflow is not
                    yet hosted.

Environment variables:
    MODE                 "airflow" (default) or "glue_direct"
    GLUE_DATABASE        target catalog database              (required)
    AIRFLOW_URL          e.g. https://airflow.example.com      (airflow mode)
    AIRFLOW_DAG_ID       e.g. catalog_ingestion               (airflow mode)
    AIRFLOW_TOKEN        Bearer token for the REST API        (airflow mode)
    GLUE_JOB_NAME        job name                             (glue_direct mode)
"""

import json
import os
import urllib.error
import urllib.parse
import urllib.request

import boto3

TIMEOUT_SECONDS = 15


def _required(name):
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"missing environment variable: {name}")
    return value


def files_from_event(event):
    """Extract the (bucket, key) pairs from the S3 event, URL-decoded."""
    extracted = []
    for record in event.get("Records", []):
        s3 = record.get("s3", {})
        bucket = s3.get("bucket", {}).get("name")
        key = s3.get("object", {}).get("key")
        if not bucket or not key:
            continue
        # S3 delivers the key URL-encoded: "a+b.csv" resolves to the wrong name
        # unless it is decoded.
        extracted.append((bucket, urllib.parse.unquote_plus(key)))
    return extracted


def trigger_airflow(input_file, database):
    """Create a DAG run through the Airflow REST API."""
    base = _required("AIRFLOW_URL").rstrip("/")
    dag_id = _required("AIRFLOW_DAG_ID")
    token = _required("AIRFLOW_TOKEN")

    url = f"{base}/api/v1/dags/{dag_id}/dagRuns"
    body = json.dumps({"conf": {"input_file": input_file, "database": database}}).encode(
        "utf-8"
    )

    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
        },
    )

    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            payload = json.loads(response.read() or b"{}")
            return {"dag_run_id": payload.get("dag_run_id"), "status": response.status}
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Airflow returned {error.code}: {detail}") from error


def trigger_glue(input_file, database):
    """Run the Glue job directly, with no orchestrator in between."""
    job_name = _required("GLUE_JOB_NAME")
    glue = boto3.client("glue")
    run = glue.start_job_run(
        JobName=job_name,
        Arguments={"--input_file": input_file, "--database": database},
    )
    return {"job_run_id": run["JobRunId"]}


def lambda_handler(event, context):
    database = _required("GLUE_DATABASE")
    mode = os.environ.get("MODE", "airflow").lower()

    files = files_from_event(event)
    if not files:
        print("[warn] event carried no S3 objects, nothing to do")
        return {"processed": 0}

    results = []
    for bucket, key in files:
        if not key.lower().endswith(".csv"):
            print(f"[info] skipping non-CSV: {key}")
            continue

        input_file = f"s3://{bucket}/{key}"
        print(f"[info] triggering mode={mode} for {input_file}")

        if mode == "glue_direct":
            result = trigger_glue(input_file, database)
        else:
            result = trigger_airflow(input_file, database)

        print(f"[info] triggered: {result}")
        results.append({"file": input_file, **result})

    return {"processed": len(results), "details": results}
