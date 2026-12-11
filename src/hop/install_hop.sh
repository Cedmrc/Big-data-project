#!/usr/bin/env bash
set -euo pipefail

root="$HOME/work/.beer-hop"
hop_dir="$root/hop-2.20.0"
hop_zip=apache-hop-client-2.20.0.zip
hop_sha512=a205bb198eeb11cac121b1c7e9cb82f8a97e586aaa0f48056ffd8bb5d4f5e8bb09a66ba3e841f156baae02f3074fd6f19af98391ad23c04fe6d2e136586a558c
jdbc="$root/jdbc/trino-jdbc-484.jar"

mkdir -p "$root/jdbc"
exec 9>"$root/install.lock"
flock 9
stage="$(mktemp -d "$root/download.XXXXXX")"
trap 'rm -rf -- "$stage"' EXIT

download() {
  curl --fail --location --show-error --retry 3 --connect-timeout 15 \
    --output "$2" "$1"
}

if [[ ! -f "$hop_dir/hop-run.sh" ]]; then
  printf '%s\n' 'Downloading Apache Hop 2.20.0.'
  if ! download "https://downloads.apache.org/hop/2.20.0/$hop_zip" "$stage/$hop_zip"; then
    download "https://archive.apache.org/dist/hop/2.20.0/$hop_zip" "$stage/$hop_zip"
  fi
  printf '%s  %s\n' "$hop_sha512" "$stage/$hop_zip" | sha512sum --check
  python3 -m zipfile -e "$stage/$hop_zip" "$stage/extracted"
  script="$(find "$stage/extracted" -type f -name hop-run.sh -print -quit)"
  if [[ -z "$script" ]]; then
    printf '%s\n' 'The Hop archive does not contain hop-run.sh.' >&2
    exit 1
  fi
  mv -T -- "$(dirname "$script")" "$hop_dir"
fi

if [[ ! -f "$jdbc" ]]; then
  printf '%s\n' 'Downloading the Trino 484 JDBC driver.'
  download "https://repo.maven.apache.org/maven2/io/trino/trino-jdbc/484/trino-jdbc-484.jar" "$stage/trino-jdbc-484.jar"
  python3 -m zipfile -t "$stage/trino-jdbc-484.jar"
  mv -- "$stage/trino-jdbc-484.jar" "$jdbc"
fi

printf 'Apache Hop 2.20.0 %s\n' "$hop_dir"
printf 'Trino JDBC 484 %s\n' "$jdbc"
