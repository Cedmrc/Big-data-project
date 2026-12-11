#!/usr/bin/env bash
set -euo pipefail

namespace="${KUBERNETES_NAMESPACE:?Run from an Onyxia service}"
bucket="${1:?Usage: bash src/polaris/deploy_polaris.sh BUCKET}"
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
charts="$(mktemp -d)"
cp "$root/k8s/polaris/Chart.yaml" "$root/k8s/polaris/values.yaml" "$charts/"

python3 "$root/src/polaris/provision.py" secrets "$bucket"
helm repo add apache-polaris https://downloads.apache.org/polaris/helm-chart --force-update
helm dependency update "$charts"
helm upgrade --install beer-polaris "$charts" -n "$namespace" --wait --timeout 7m
kubectl -n "$namespace" rollout status deployment/beer-polaris --timeout=90s
kubectl -n "$namespace" get service beer-polaris
python3 "$root/src/polaris/provision.py" catalog "$bucket"
TZ=Europe/Paris date -Iseconds
printf 'Onyxia namespace %s\n' "$namespace"
