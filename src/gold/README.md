# Gold beer style ranking

Run the following from the repository root in the Onyxia terminal. The namespace must contain the beer Polaris service, its Kubernetes Secrets and the registered `silver.beer_ratings` table. The `default` AWS profile must have access to the namespace's S3 bucket.

```bash
NS="$KUBERNETES_NAMESPACE"
kubectl -n "$NS" apply -f k8s/trino/gold-trino.yaml
kubectl -n "$NS" rollout status deployment/beer-trino --timeout=10m
bash src/gold/run_gold.sh
```

Trino reads the current Silver snapshot through the Polaris Iceberg REST catalog. It groups beers by style, keeps styles with at least 20 beers, and divides the total rating weighted by review count by the total review count. It orders by the score before rounding, uses the style name to break ties and stores scores at six decimal places.

The Iceberg result is `polaris.gold.beer_style_ratings`. Its ordered CSV is `s3://BUCKET/bigdata_project/gold/beer_style_ratings.csv`. The runner checks the 91 ranks, compares Wild Ale with the independent Bronze CSV calculation, and verifies the uploaded CSV by downloading it. The CLI displays the top five styles, completion time and namespace for execution evidence.

Run the same build command to recompute the Gold ranking from the current Silver snapshot. Trino commits the table replacement as an Iceberg snapshot and republishes the CSV after verification. After updating the Trino configuration or refreshing its S3 Secret, restart the Deployment to apply the change.
