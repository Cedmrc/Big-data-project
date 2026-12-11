# Automate the Gold ranking with Apache Hop

Use the existing Onyxia PySpark service with Java 21, the `default` AWS profile, and access to the `beer-trino` service in the same namespace. The Silver Iceberg table must already be registered in Polaris.

```bash
bash src/hop/install_hop.sh
bash src/hop/run_hop_gold.sh
```

The installer pins Hop 2.20.0 and Trino JDBC 484. It installs them under `~/work/.beer-hop/`.

The `produce_gold.hwf` workflow checks the current Silver snapshot and prepares the shared Gold SQL. An SQL action executes that file in Trino over JDBC. The `export_gold.hpl` pipeline reads the Gold table using a Table Input transform and writes the ranked CSV using a Text File Output transform. The workflow reuses the Gold validation and S3 publication steps after the export succeeds.

A successful run refreshes `polaris.gold.beer_style_ratings` and `s3://BUCKET/bigdata_project/gold/beer_style_ratings.csv`. The output contains 91 styles. The local run directory printed at launch contains the Hop log and exported CSV. Rerun the same command to rebuild the ranking from the current Silver snapshot.

The project can also be inspected in Hop GUI by importing `metadata.json` and opening the workflow and pipeline. The environment variables set by the launcher resolve the local paths.
