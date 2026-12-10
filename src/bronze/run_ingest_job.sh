#!/usr/bin/env bash
set -euo pipefail

namespace="${KUBERNETES_NAMESPACE:?Run from an Onyxia service with a Kubernetes namespace}"
archive="${1:?Usage: bash src/bronze/run_ingest_job.sh PATH_TO_KAGGLE_ZIP}"
credentials="${AWS_SHARED_CREDENTIALS_FILE:-$HOME/.aws/credentials}"

if [[ ! -r "$archive" || ! -r "$credentials" ]]; then
  printf '%s\n' 'The Kaggle ZIP and a readable Onyxia AWS credentials file are required.' >&2
  exit 1
fi

kubectl -n "$namespace" create configmap beer-bronze-input \
  --from-file=archive.zip="$archive" \
  --from-file=ingest_beer_csv.py=src/bronze/ingest_beer_csv.py \
  --dry-run=client -o yaml |
  kubectl -n "$namespace" apply --server-side -f -

kubectl -n "$namespace" create secret generic beer-s3-profile \
  --from-file=credentials="$credentials" --dry-run=client -o yaml |
  kubectl -n "$namespace" apply --server-side -f -

job="$(kubectl -n "$namespace" create -f k8s/beer-bronze-job.yaml -o name)"
printf 'Kubernetes resource %s\n' "$job"
if ! kubectl -n "$namespace" wait --for=condition=complete "$job" --timeout=300s; then
  kubectl -n "$namespace" describe "$job"
  kubectl -n "$namespace" logs "$job" || true
  exit 1
fi

kubectl -n "$namespace" get "$job"
kubectl -n "$namespace" logs "$job"
TZ=Europe/Paris date -Iseconds
printf 'Onyxia namespace %s\n' "$namespace"
