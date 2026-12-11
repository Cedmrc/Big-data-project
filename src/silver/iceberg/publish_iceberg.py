import json
import os
from argparse import ArgumentParser
from pathlib import Path
from subprocess import check_output
from uuid import uuid4

from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NoSuchTableError, TableAlreadyExistsError
from pyiceberg.schema import Schema
from pyiceberg.table import StaticTable
from pyiceberg.types import DecimalType, LongType, NestedField, StringType
from pyspark.sql import SparkSession, functions as F


TABLE = ("silver", "beer_ratings")
EXPECTED_TOTALS = (3197, 111, 745812)
SPARK_TYPES = [
    ("beer_name", "string"),
    ("brewery", "string"),
    ("style", "string"),
    ("review_overall", "decimal(7,6)"),
    ("number_of_reviews", "bigint"),
]
ICEBERG_SCHEMA = Schema(
    NestedField(1, "beer_name", StringType()),
    NestedField(2, "brewery", StringType()),
    NestedField(3, "style", StringType()),
    NestedField(4, "review_overall", DecimalType(7, 6)),
    NestedField(5, "number_of_reviews", LongType()),
)


def s3_file_io():
    profile = json.loads(check_output(
        ["aws", "configure", "export-credentials", "--profile", "default", "--format", "process"],
        text=True,
    ))
    settings = {
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        "pyarrow.use-large-types-on-read": "false",
        "s3.endpoint": os.environ["BEER_S3_ENDPOINT"],
        "s3.region": "us-east-1",
        "s3.force-virtual-addressing": "false",
        "s3.access-key-id": profile["AccessKeyId"],
        "s3.secret-access-key": profile["SecretAccessKey"],
    }
    if token := profile.get("SessionToken"):
        settings["s3.session-token"] = token
    return settings


def read_silver(spark, bucket):
    uri = f"s3a://{bucket}/bigdata_project/silver/beer_ratings.parquet"
    print(f"Silver source {uri}", flush=True)
    source = spark.read.parquet(uri)
    if source.dtypes != SPARK_TYPES:
        raise ValueError(f"Unexpected Silver schema: {source.dtypes}")
    totals = tuple(source.agg(
        F.count("*"),
        F.countDistinct("style"),
        F.sum("number_of_reviews"),
    ).first())
    if totals != EXPECTED_TOTALS:
        raise ValueError(f"Unexpected Silver totals: {totals}; expected {EXPECTED_TOTALS}")
    return source


def write_snapshot(spark, source, table_prefix, settings):
    location = f"{table_prefix}{uuid4().hex}"
    data_location = f"{location}/data/"
    spark_path = data_location.replace("s3://", "s3a://", 1)
    source.write.mode("errorifexists").parquet(spark_path)
    files = sorted(
        path.replace("s3a://", "s3://", 1)
        for path in spark.read.parquet(spark_path).inputFiles()
    )
    if not files or any(not path.startswith(data_location) for path in files):
        raise RuntimeError("Spark did not return data files under the expected Iceberg location.")

    print(f"Spark wrote {len(files)} Parquet data file(s) to {data_location}", flush=True)
    with InMemoryCatalog("beer_stage", **settings) as catalog:
        catalog.create_namespace(TABLE[:1])
        with catalog.create_table_transaction(
            TABLE, schema=ICEBERG_SCHEMA, location=location, properties={"format-version": "2"}
        ) as transaction:
            transaction.add_files(files)
        return catalog.load_table(TABLE).metadata_location


def snapshot_id(table):
    snapshot = table.current_snapshot()
    if snapshot is None or table.metadata.format_version != 2:
        raise RuntimeError("Expected a committed Iceberg v2 snapshot.")
    return snapshot.snapshot_id


def validate_snapshot(spark, source, table):
    data = table.scan(snapshot_id=snapshot_id(table)).to_arrow()
    result = spark.createDataFrame(data, schema=source.schema)
    # EXCEPT ALL preserves duplicates when comparing both directions.
    if source.exceptAll(result).take(1) or result.exceptAll(source).take(1):
        raise RuntimeError("The Iceberg snapshot does not contain the same rows as Silver.")
    rows, styles, reviews = EXPECTED_TOTALS
    print(f"Rows {rows} | distinct styles {styles} | total reviews {reviews}", flush=True)
    print("PASS: the Iceberg snapshot matches every Silver Parquet row.", flush=True)


def save_snapshot(state, table):
    temporary = state.with_suffix(".tmp")
    temporary.write_text(json.dumps({
        "metadata_location": table.metadata_location,
        "snapshot_id": snapshot_id(table),
    }) + "\n", encoding="utf-8")
    temporary.replace(state)


def register_in_polaris(metadata_location, settings):
    base_uri = os.environ["POLARIS_URI"].rstrip("/")
    catalog_name = os.environ["POLARIS_CATALOG"]
    with RestCatalog("beer_polaris", **settings, **{
        "uri": f"{base_uri}/api/catalog",
        "warehouse": catalog_name,
        "credential": os.environ["POLARIS_DEV_CREDENTIAL"],
        "oauth2-server-uri": f"{base_uri}/api/catalog/v1/oauth/tokens",
        "scope": "PRINCIPAL_ROLE:ALL",
        "header.Polaris-Realm": "POLARIS",
        # The client already has direct SeaweedFS credentials.
        "header.X-Iceberg-Access-Delegation": "",
        "rest.client.connection-timeout-ms": "10000",
        "rest.client.socket-timeout-ms": "60000",
    }) as catalog:
        catalog.create_namespace_if_not_exists(TABLE[:1])
        try:
            table = catalog.load_table(TABLE)
        except NoSuchTableError:
            try:
                catalog.register_table(TABLE, metadata_location)
            except TableAlreadyExistsError:
                # Verify which snapshot the concurrent registration actually published.
                pass
            table = catalog.load_table(TABLE)
        if table.metadata_location != metadata_location:
            raise RuntimeError(f"{catalog_name}.silver.beer_ratings already points to {table.metadata_location}.")
        print(f"Polaris service {base_uri}", flush=True)
        print(f"Polaris table {catalog_name}.silver.beer_ratings", flush=True)
        return snapshot_id(table)


def main():
    parser = ArgumentParser(description="Publish the beer Silver Iceberg snapshot with Spark 4.3.")
    parser.add_argument("action", choices=("convert", "register"))
    parser.add_argument("bucket")
    parser.add_argument("state", type=Path)
    args = parser.parse_args()
    saved = json.loads(args.state.read_text(encoding="utf-8")) if args.state.exists() else None
    if args.action == "register" and saved is None:
        parser.error("Run convert in this Onyxia service before register.")

    spark = SparkSession.builder.appName(f"Beer Silver Iceberg {args.action}").getOrCreate()
    try:
        if not spark.version.startswith("4.3."):
            raise RuntimeError(f"This runner requires Spark 4.3.x; found {spark.version}.")
        spark.sparkContext.setLogLevel("WARN")
        print(f"Spark version {spark.version} | application {spark.sparkContext.applicationId}", flush=True)

        source = read_silver(spark, args.bucket)
        settings = s3_file_io()
        prefix = f"s3://{args.bucket}/warehouse/silver/beer_ratings-"
        metadata_location = saved["metadata_location"] if saved else write_snapshot(spark, source, prefix, settings)
        if not metadata_location.startswith(prefix) or not metadata_location.endswith(".metadata.json"):
            raise ValueError(f"Unexpected Iceberg metadata location: {metadata_location}")

        table = StaticTable.from_metadata(metadata_location, settings)
        current_id = snapshot_id(table)
        if saved and current_id != saved["snapshot_id"]:
            raise RuntimeError("The current Iceberg snapshot differs from the saved snapshot ID.")

        print(f"Iceberg metadata {table.metadata_location}", flush=True)
        print(f"Iceberg snapshot {current_id}", flush=True)
        validate_snapshot(spark, source, table)
        if args.action == "convert":
            save_snapshot(args.state, table)
            print(f"Saved metadata pointer {args.state}", flush=True)
        else:
            published_id = register_in_polaris(metadata_location, settings)
            if published_id != current_id:
                raise RuntimeError("Polaris returned a different Iceberg snapshot ID.")
            print(f"Polaris snapshot {published_id}", flush=True)
            print("PASS: Polaris serves the same Iceberg snapshot.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
