# Catalog-driven ingestion pipeline

Generic CSV-to-Parquet ingestion where **the file name decides the destination
table** and the **AWS Glue Data Catalog decides where and with which schema the
data is written**.

The payoff: one job serves N tables. Ingesting a new table takes no code — you
catalogue it and name the file accordingly.

## Architecture

```
Landing zone (file system)
      │  m<table_name>_i<timestamp>.csv
      │  aws s3 cp
      ▼
S3 — auxiliary bucket
      │  ObjectCreated event (.csv suffix)
      ▼
Lambda  ──────────────────┐
      │ REST API          │ start_job_run
      ▼                   │ (glue_direct mode)
Airflow DAG               │
      │ GlueJobOperator   │
      ▼                   ▼
            Glue job (PySpark)
                 │
                 │ 1. parse <table_name> out of the file name
                 │ 2. get_table in the catalog -> Location, schema, partitions
                 │ 3. read the CSV using the catalog schema
                 │ 4. write Parquet to <Location>/<partitions>/
                 │ 5. register the partition in the catalog
                 ▼
         S3 — datalake (queryable in Athena)
```

## File naming contract

```
m<table_name>_i<timestamp>.csv
│ │           │
│ │           └── extraction timestamp
│ └── table name, exactly as catalogued — NO underscores
└── fixed prefix
```

The pattern is `^m(?P<table>[^_]+)_i(?P<stamp>\d+)\.csv$`. The table group is
`[^_]+`, so **the name is read only up to the first underscore**:

| File | Result |
|---|---|
| `mAlunos_i20261229.csv` | ingests into table `alunos` |
| `mclientes_i20261229.csv` | ingests into table `clientes` |
| `mAlunos_setimo_ano_i20261229.csv` | **rejected** — table name contains underscores |
| `clientes_i20261229.csv` | **rejected** — missing the `m` prefix |

Rejecting the ambiguous case is deliberate. Allowing underscores would make
`mAlunos_setimo_ano_i123.csv` parseable as several different tables depending on
where the split happens; failing is better than guessing wrong and writing data
into the wrong location.

## Design decisions

**A missing table is a hard failure.** The job never creates tables. An
unknown name means either a typo in the file or a table nobody declared yet, and
auto-creating would hide both mistakes — along with whatever schema the CSV
happened to have that day.

**The schema comes from the catalog, not from inference.** Reading with
`inferSchema` lets types drift between loads: a column holding only digits
becomes `int` this week and `string` the next. Using the declared columns keeps
the contract stable.

**Partitioning follows what the table declares.** The job reads
`PartitionKeys` from the catalog and derives the values from the ingestion date.
A table with `dt` gets `dt=20261229/`; one with `year/month/day` gets
`year=2026/month=12/day=29/`. The same code path serves both, with no branching.

**Hive-style partitions (`key=value`).** Writing into a plain `20261229/`
folder puts the data in S3 but leaves it **invisible** to Athena: without the
key=value pair the catalog cannot tell which partition a directory belongs to.
The job also registers the partition explicitly via `create_partition` —
writing the Parquet is not enough to make the data queryable.

**The Lambda does not process data.** It only translates the S3 event into a
trigger, passing along which file arrived. Processing stays in Glue, where Spark
lives and where failures are observable.

**Name validation happens before Glue.** The DAG rejects a malformed name in
a Python task that takes seconds, instead of spending a job run's minimum billed
runtime to discover the same error.

## About Airflow

The Lambda has two modes, via the `MODE` environment variable:

| Mode | Behaviour | When |
|---|---|---|
| `airflow` | `POST /api/v1/dags/{id}/dagRuns` on the REST API | full orchestration, with retries and visibility |
| `glue_direct` | `start_job_run` on Glue | exercise the tail of the pipeline with no Airflow running |

**MWAA (managed Airflow) is not used here.** Beyond the cost — the smallest
environment runs past US$300/month — the study account this was built on has no
subscription for the service (`SubscriptionRequiredException`). For `airflow`
mode the scheduler must be self-hosted and reachable from the Lambda; running
only in local Docker, it never receives the call.

## About DataSync

An earlier design moved the file from the landing zone to S3 with DataSync. It
was dropped: reading from a file system requires a **DataSync agent**, and AWS
requires the agent to run on an instance of **at least `2xlarge` (8 vCPU,
32 GiB RAM)**. Agentless DataSync exists, but only between AWS storage services
(EFS/FSx/S3), which would mean putting the landing zone on EFS.

For small, individual files a plain `aws s3 cp` at the end of the extraction
reaches the same place with fewer moving parts and less latency. DataSync starts
to pay off with many files, integrity verification and resumable transfers.

## Layout

```
glue/ingestion_job.py             PySpark job — the core
lambda/handler.py                 S3 event -> Airflow or Glue
airflow/dags/
  catalog_ingestion_dag.py        on-demand DAG, driven by conf
infra/
  deploy.ps1                      idempotent provisioning
  iam/*.json                      policies with __KEY__ placeholders
  example-table.json              sample catalogued table
.env.example                      configuration template
```

## Running it

```powershell
# 1. configure
cp .env.example .env    # fill in ACCOUNT, REGION, buckets and DATABASE

# 2. provision (buckets, roles, Glue job, Lambda, S3 trigger)
.\infra\deploy.ps1

# 3. catalogue the destination table, if it does not exist yet, with the
#    partition keys you want and Location pointing into the datalake bucket

# 4. test
aws s3 cp sample.csv s3://<aux-bucket>/mclientes_i20261229120000.csv
```

To re-upload code only, leaving the infrastructure alone:

```powershell
.\infra\deploy.ps1 -CodeOnly
```

**Concurrency has to be raised explicitly.** Glue defaults a job to
`MaxConcurrentRuns = 1`. Several files landing at once each trigger their own
run, and the extras come back as `ConcurrentRunsExceededException` — then
disappear for good once the Lambda's async retries are spent. The deploy sets
`MAX_CONCURRENT_RUNS` (default 4) to match the DAG's `max_active_runs`.

## Validated run

End-to-end on a real account, all three paths exercised:

| Input | Outcome |
|---|---|
| `mclientes_i…csv` (5 rows) | **SUCCEEDED** — wrote `dt=20261229/part-00000-….snappy.parquet`, partition registered, 85s |
| `mAlunos_setimo_ano_i…csv` | **FAILED** — `does not match the required pattern … must not contain underscores` |
| `mfantasma_i…csv` | **FAILED** — `Table 'fantasma' does not exist … this job never creates tables` |

Athena over the successful load returned:

| dt | cidade | qtd | total |
|---|---|---|---|
| 20261229 | Recife | 2 | 1290.25 |
| 20261229 | Natal | 1 | 1200.0 |
| 20261229 | Fortaleza | 2 | 193.25 |

The sums confirm the amount column landed as a real `double` rather than a
string.

## Requirements

- AWS CLI v2, authenticated
- Glue 4.0 (Spark 3.3)
- Airflow 2.x with `apache-airflow-providers-amazon` (only for `airflow` mode)

## Known gaps

- No deduplication: re-ingesting the same file on the same day appends the rows
  again to the partition. Fixing it needs a business key plus `MERGE`
  (Iceberg/Delta) or partition overwrite.
- Complex types (`array`, `struct`, `map`) are not supported from CSV; the job
  warns and treats the column as a string.
- The input file is neither moved nor archived after processing.
- A table name cannot contain underscores, by construction. Existing tables
  named `sales_raw` or similar cannot be targeted without renaming them or
  relaxing the pattern.
- When `start_job_run` fails for a reason the Lambda cannot fix, the event is
  lost after the two async retries. A dead-letter queue on the Lambda would make
  those drops visible.
