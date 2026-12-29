"""
Glue job: generic CSV-to-Parquet ingestion driven by the Glue Data Catalog.

The core idea: the FILE NAME states the destination table, and the CATALOG
states where that table lives and what its schema is. A single job therefore
serves N tables with no code change per table.

    Input : s3://<auxiliary-bucket>/m<table_name>_i<timestamp>.csv
    Output: <table Location from the catalog>/<partitions>/part-*.parquet

Job arguments:
    --database        Glue Catalog database to look the table up in
    --input_file      full S3 URI of the incoming CSV
    --delimiter       (optional) CSV delimiter, defaults to ","
    --has_header      (optional) "true" or "false", defaults to "true"
"""

import re
import sys
from datetime import datetime, timezone

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from botocore.exceptions import ClientError
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# m<table>_i<timestamp>.csv
#
# The table group is [^_]+ on purpose: the table name runs only up to the FIRST
# underscore. This makes the contract unambiguous -- "mAlunos_i123.csv" targets
# the table "alunos", while "mAlunos_setimo_ano_i123.csv" is rejected instead of
# being silently parsed as some other table.
FILE_PATTERN = re.compile(r"^m(?P<table>[^_]+)_i(?P<stamp>\d+)\.csv$", re.IGNORECASE)


class IngestionError(RuntimeError):
    """Raised for any condition that must fail the job loudly."""


def parse_file_name(s3_key):
    """Extract (table, stamp) from the file name. Fails loudly when it cannot."""
    file_name = s3_key.rsplit("/", 1)[-1]
    matched = FILE_PATTERN.match(file_name)
    if not matched:
        raise IngestionError(
            f"File name {file_name!r} does not match the required pattern "
            "'m<table>_i<timestamp>.csv'. The table name must not contain "
            "underscores: it is read only up to the first '_'."
        )
    return matched.group("table").lower(), matched.group("stamp")


def to_spark_type(hive_type):
    """Translate a catalog (Hive) type into the matching Spark type."""
    declared = hive_type.strip().lower()

    if declared.startswith("decimal"):
        matched = re.match(r"decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)", declared)
        if matched:
            return DecimalType(int(matched.group(1)), int(matched.group(2)))
        return DecimalType(38, 18)

    if declared.startswith(("varchar", "char")):
        return StringType()

    equivalents = {
        "string": StringType(),
        "int": IntegerType(),
        "integer": IntegerType(),
        "smallint": IntegerType(),
        "tinyint": IntegerType(),
        "bigint": LongType(),
        "long": LongType(),
        "double": DoubleType(),
        "float": FloatType(),
        "boolean": BooleanType(),
        "date": DateType(),
        "timestamp": TimestampType(),
    }
    if declared not in equivalents:
        # Complex types (array, struct, map) cannot be built from flat CSV.
        print(f"[warn] type '{hive_type}' is not mapped, reading it as string")
    return equivalents.get(declared, StringType())


def schema_from_catalog(columns):
    """Build the StructType from the columns declared on the table."""
    return StructType(
        [StructField(c["Name"], to_spark_type(c["Type"]), True) for c in columns]
    )


def partition_values(keys, moment):
    """
    Resolve each partition key from the ingestion date.

    Supports the common layouts: a single column (dt/date) or a decomposition
    into year/month/day. The job honours whatever the TABLE declares, so the
    same logic serves tables partitioned in different ways.
    """
    available = {
        "dt": moment.strftime("%Y%m%d"),
        "date": moment.strftime("%Y%m%d"),
        "data": moment.strftime("%Y%m%d"),
        "ingestion_date": moment.strftime("%Y%m%d"),
        "data_ingestao": moment.strftime("%Y%m%d"),
        "year": moment.strftime("%Y"),
        "ano": moment.strftime("%Y"),
        "month": moment.strftime("%m"),
        "mes": moment.strftime("%m"),
        "day": moment.strftime("%d"),
        "dia": moment.strftime("%d"),
        "hour": moment.strftime("%H"),
        "hora": moment.strftime("%H"),
    }

    resolved = {}
    for key in keys:
        lowered = key.lower()
        if lowered not in available:
            raise IngestionError(
                f"Partition key '{key}' cannot be derived from the ingestion "
                f"date. Supported keys: {sorted(available)}"
            )
        resolved[key] = available[lowered]
    return resolved


def register_partition(glue, database, table, descriptor, keys, values):
    """
    Create the partition in the catalog pointing at the directory just written.

    Writing Parquet to S3 does NOT make the data queryable on its own: without
    this step Athena cannot see the new partition.
    """
    if not keys:
        return "table has no partitions, nothing to register"

    suffix = "/".join(f"{k}={values[k]}" for k in keys)
    partition_location = f"{descriptor['Location'].rstrip('/')}/{suffix}"

    partition_descriptor = dict(descriptor)
    partition_descriptor["Location"] = partition_location

    try:
        glue.create_partition(
            DatabaseName=database,
            TableName=table,
            PartitionInput={
                "Values": [values[k] for k in keys],
                "StorageDescriptor": partition_descriptor,
            },
        )
        return f"partition registered: {suffix}"
    except ClientError as error:
        if error.response["Error"]["Code"] == "AlreadyExistsException":
            # Re-ingesting on the same day: the partition exists, and that is fine.
            return f"partition already existed: {suffix}"
        raise


def fetch_table(glue, database, table):
    """
    Look the table up in the catalog.

    A missing table is a hard failure by design: the pipeline ingests only into
    tables that were catalogued deliberately, so an unknown name means either a
    typo in the file or a table that nobody declared yet. Creating it on the fly
    would hide both mistakes.
    """
    try:
        return glue.get_table(DatabaseName=database, Name=table)["Table"]
    except ClientError as error:
        if error.response["Error"]["Code"] == "EntityNotFoundException":
            raise IngestionError(
                f"Table '{table}' does not exist in database '{database}'. "
                "The file name must match a table that is already catalogued; "
                "this job never creates tables."
            ) from error
        raise


def _optional(name, default):
    """Read an optional argument from sys.argv without failing when absent."""
    flag = f"--{name}"
    if flag in sys.argv:
        index = sys.argv.index(flag)
        if index + 1 < len(sys.argv):
            return sys.argv[index + 1]
    return default


def main():
    args = getResolvedOptions(sys.argv, ["JOB_NAME", "database", "input_file"])
    delimiter = _optional("delimiter", ",")
    has_header = _optional("has_header", "true").lower() == "true"

    database = args["database"]
    input_file = args["input_file"]

    spark_context = SparkContext()
    glue_context = GlueContext(spark_context)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    table, stamp = parse_file_name(input_file)
    print(f"[info] input={input_file}")
    print(f"[info] target table='{table}' stamp='{stamp}'")

    glue = boto3.client("glue")
    definition = fetch_table(glue, database, table)
    descriptor = definition["StorageDescriptor"]
    target = descriptor["Location"].rstrip("/")
    keys = [k["Name"] for k in definition.get("PartitionKeys") or []]

    print(f"[info] table location : {target}")
    print(f"[info] partition keys : {keys or '(none)'}")

    # The schema comes from the catalog rather than from inference, so types do
    # not drift between loads just because the file contents changed.
    schema = schema_from_catalog(descriptor["Columns"])

    frame = (
        spark.read.option("header", "true" if has_header else "false")
        .option("sep", delimiter)
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(input_file)
    )

    moment = datetime.now(timezone.utc)
    values = partition_values(keys, moment)
    for key, value in values.items():
        frame = frame.withColumn(key, F.lit(value))

    total = frame.count()
    print(f"[info] rows read: {total}")
    if total == 0:
        print("[warn] empty file, nothing will be written")
        job.commit()
        return

    writer = frame.write.mode("append").format("parquet")
    if keys:
        writer = writer.partitionBy(*keys)
    writer.save(target)
    print(f"[info] parquet written to {target}")

    print(f"[info] {register_partition(glue, database, table, descriptor, keys, values)}")
    job.commit()


if __name__ == "__main__":
    main()
