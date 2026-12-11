# Beer ratings Silver in Iceberg

Run these commands from the repository root in the Onyxia PySpark 4.3 service with the configured `default` AWS profile.

```bash
BUCKET="$KUBERNETES_NAMESPACE"
bash src/silver/iceberg/run_iceberg.sh convert "$BUCKET"
bash src/silver/iceberg/run_iceberg.sh register "$BUCKET"
```

Spark reads the dbt Silver Parquet and writes fresh Parquet data files in the personal warehouse. PyIceberg commits those files to an Iceberg v2 snapshot. The registration command submits its metadata location to the Polaris REST API and reloads the registered table. Both commands compare all snapshot rows with the source in Spark. The expected totals for this input are 3,197 rows, 111 distinct styles, and 745,812 reviews.

The runner keeps the metadata pointer under `~/work/.beer-iceberg-spark43/` between commands. Repeating the conversion validates the saved snapshot. Repeating registration verifies the table already registered with that metadata. Keep the same Onyxia service for both commands.

The register command uses the `beer-polaris` Kubernetes service and its client secret when available. The lab Polaris service is also supported through the existing lab client credential. The default Polaris catalog takes the bucket name and uses `s3://BUCKET/warehouse/` for table storage. The table is `silver.beer_ratings`.
