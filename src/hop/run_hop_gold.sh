#!/usr/bin/env bash
set -euo pipefail

namespace="${KUBERNETES_NAMESPACE:?Run from an Onyxia service}"
root="$HOME/work/.beer-hop"
hop_dir="$root/hop-2.20.0"
repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

if [[ ! -f "$hop_dir/hop-run.sh" || ! -f "$root/jdbc/trino-jdbc-484.jar" ]]; then
  printf '%s\n' 'Run bash src/hop/install_hop.sh first.' >&2
  exit 1
fi

export HOP_CONFIG_FOLDER="$root/config"
export HOP_AUDIT_FOLDER="$root/audit"
export HOP_SHARED_JDBC_FOLDERS="$root/jdbc"
export HOP_OPTIONS="-Xms128m -Xmx512m -Dfile.encoding=UTF-8 -Duser.language=en -Duser.country=US"
export BEER_HOP_REPO="$repo"
mkdir -p "$HOP_CONFIG_FOLDER" "$HOP_AUDIT_FOLDER" "$root/runs"
BEER_HOP_RUN_DIR="$(mktemp -d "$root/runs/gold.XXXXXX")"
export BEER_HOP_RUN_DIR
log="$BEER_HOP_RUN_DIR/hop.log"

printf 'Hop run directory %s\n' "$BEER_HOP_RUN_DIR"
bash "$hop_dir/hop-run.sh" \
  --file "$repo/src/hop/produce_gold.hwf" \
  --metadata-export "$repo/src/hop/metadata.json" \
  --system-properties "BEER_HOP_REPO=$repo,BEER_HOP_RUN_DIR=$BEER_HOP_RUN_DIR" --runconfig beer-gold-local --level BASIC --logfile "$log"

if [[ ! -f "$BEER_HOP_RUN_DIR/published" ]]; then
  printf 'The workflow did not confirm S3 publication. See %s\n' "$log" >&2
  exit 1
fi

printf 'Gold table polaris.gold.beer_style_ratings\n'
printf 'Gold CSV s3://%s/bigdata_project/gold/beer_style_ratings.csv\n' "$namespace"
printf 'Hop log %s\n' "$log"
printf '%s\n' 'PASS: Apache Hop rebuilt, exported, verified and published the Gold ranking.'
TZ=Europe/Paris date -Iseconds
printf 'Onyxia namespace %s\n' "$namespace"
