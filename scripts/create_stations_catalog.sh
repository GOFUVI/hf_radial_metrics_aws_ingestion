#!/bin/bash
# -----------------------------------------------------------------------------
# create_stations_catalog.sh
# -----------------------------------------------------------------------------
# Description:
#   Scan one-level subdirectories of an S3 prefix representing multiple stations for STAC catalog.json files,
#   build a STAC catalog locally using those station catalogs and upload the catalog to S3.
# Usage:
#   ./create_stations_catalog.sh --stations-prefix STATIONS_PREFIX [--catalog-id CATALOG_ID]
#       [--stations-dir LOCAL_DIR] [--validate]
#       [--profile PROFILE] [--log-dir LOG_DIR] [--help]
# Options:
#   --stations-prefix STATIONS_PREFIX  S3 prefix representing stations root (e.g., s3://bucket/path/stations/).
#   --catalog-id CATALOG_ID            Catalog ID for the root catalog (default: "HF-Radar stations").
#   --stations-dir LOCAL_DIR           Use a local directory of station catalogs instead of downloading from S3.
#   --validate                        Validate the generated catalog with PySTAC (default: disabled).
#   --profile PROFILE                 AWS CLI profile to use (default: default).
#   --log-dir LOG_DIR                 Directory for log file (default: current working directory).
#   --help                            Display this help and exit.
# Requirements:
#   - bash shell
#   - AWS CLI
#   - Docker
# Example:
#   ./create_stations_catalog.sh --stations-prefix s3://my-bucket/stations/ --profile myprofile
# -----------------------------------------------------------------------------

set -euo pipefail

usage() {
    cat <<EOT
Usage: $0 --stations-prefix STATIONS_PREFIX [--catalog-id CATALOG_ID]
              [--stations-dir LOCAL_DIR] [--validate]
              [--profile PROFILE] [--log-dir LOG_DIR] [--help]
Options:
  --stations-prefix STATIONS_PREFIX  S3 prefix representing stations root.
  --catalog-id CATALOG_ID            Catalog ID for the root catalog (default: "HF-Radar stations").
  --stations-dir LOCAL_DIR           Local directory with pre-downloaded station catalogs.
  --validate                        Enable validation of the resulting catalog.
  --profile PROFILE                 AWS CLI profile (default: default).
  --log-dir LOG_DIR                 Directory for logs (default: current working directory).
  --help                            Display this help and exit.
EOT
}

run_aws() {
    echo "Running: aws $*" >> "$LOG_FILE"
    output=$(aws "$@" 2>&1)
    rc=$?
    echo "$output" >> "$LOG_FILE"
    if [ $rc -ne 0 ]; then
        return $rc
    fi
    echo "$output"
    return 0
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="$(pwd)"
PROFILE="default"
STATIONS_PREFIX=""
CATALOG_ID="HF-Radar stations"
STATIONS_DIR=""
VALIDATE=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --stations-prefix)
            STATIONS_PREFIX="$2"; shift 2;;
        --profile)
            PROFILE="$2"; shift 2;;
        --log-dir)
            LOG_DIR="$2"; shift 2;;
        --catalog-id)
            CATALOG_ID="$2"; shift 2;;
        --stations-dir)
            STATIONS_DIR="$2"; shift 2;;
        --validate)
            VALIDATE=true; shift;;
        --help)
            usage; exit 0;;
        *)
            echo "Unknown option: $1" >&2; usage; exit 1;;
    esac
done

mkdir -p "$LOG_DIR"
SCRIPT_NAME=$(basename "$0")
LOG_FILE="${LOG_DIR}/${SCRIPT_NAME}.log"
rm -f "$LOG_FILE"
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') - $*" | tee -a "$LOG_FILE"; }

if [ -z "$STATIONS_PREFIX" ]; then
    echo "Error: --stations-prefix is required" >&2
    usage; exit 1
fi

# Ensure trailing slash
[[ "$STATIONS_PREFIX" != */ ]] && STATIONS_PREFIX="${STATIONS_PREFIX}/"

catalogs=()
if [ -n "$STATIONS_DIR" ]; then
    # Resolve local stations dir to an absolute path for Docker volume mounting
    if [ -d "$STATIONS_DIR" ]; then
        WORK_DIR="$(cd "$STATIONS_DIR" && pwd)"
    else
        log "Local stations directory not found: $STATIONS_DIR"
        exit 1
    fi
    log "Scanning local directory $STATIONS_DIR for station catalogs..."
    shopt -s nullglob
    for d in "$WORK_DIR"/*/; do
        dir=$(basename "$d")
        if [ -f "$d/catalog.json" ]; then
            log "Found station catalog: $d/catalog.json"
            catalogs+=("/data/${dir}/catalog.json")
        fi
    done
    shopt -u nullglob
else
    log "Scanning $STATIONS_PREFIX for station catalogs..."
    subdirs=$(run_aws s3 ls "$STATIONS_PREFIX" --profile "$PROFILE" | awk '/PRE/ {print $2}')
    WORK_DIR=$(mktemp -d)
    trap 'rm -rf "$WORK_DIR"' EXIT
    for dir in $subdirs; do
        candidate="${STATIONS_PREFIX}${dir}catalog.json"
        if run_aws s3 ls "$candidate" --profile "$PROFILE" >/dev/null 2>&1; then
            station_id="${dir%/}"
            log "Found station catalog: $candidate"
            mkdir -p "$WORK_DIR/$station_id"
            # Copy station catalog, collections, and item JSONs while skipping asset files
            run_aws s3 cp "${STATIONS_PREFIX}${dir}" "$WORK_DIR/$station_id" \
                --recursive --exclude "*" --include "*.json" --profile "$PROFILE" >/dev/null
            python - "$WORK_DIR/$station_id/catalog.json" "$station_id" <<'PY'
import json, sys
path, sid = sys.argv[1:3]
with open(path) as f:
    data = json.load(f)
data['id'] = sid
data['links'] = [lnk for lnk in data.get('links', []) if lnk.get('rel') != 'self']
with open(path, 'w') as f:
    json.dump(data, f)
PY
            catalogs+=("/data/${station_id}/catalog.json")
        fi
    done
fi

if [ ${#catalogs[@]} -eq 0 ]; then
    if [ -n "$STATIONS_DIR" ]; then
        log "No catalog.json files found in $STATIONS_DIR"
    else
        log "No catalog.json files found under $STATIONS_PREFIX"
    fi
    exit 1
fi

IMAGE_NAME="station-catalog-builder"

log "Building Docker image..."
docker build -f "$SCRIPT_DIR/Dockerfile.station_catalog" -t "$IMAGE_NAME" "$SCRIPT_DIR" >> "$LOG_FILE" 2>&1

log "Building STAC catalog..."
if [ "$VALIDATE" = true ]; then
    docker_cmd=(docker run --rm -v "$WORK_DIR:/data" "$IMAGE_NAME" /data "$CATALOG_ID" "${catalogs[@]}" --validate)
else
    docker_cmd=(docker run --rm -v "$WORK_DIR:/data" "$IMAGE_NAME" /data "$CATALOG_ID" "${catalogs[@]}")
fi

if "${docker_cmd[@]}" 2>&1 | tee -a "$LOG_FILE"; then
    log "Uploading catalog to ${STATIONS_PREFIX}catalog.json"
    run_aws s3 cp "$WORK_DIR/catalog.json" "${STATIONS_PREFIX}catalog.json" --profile "$PROFILE" >/dev/null
    log "Catalog saved to ${STATIONS_PREFIX}catalog.json"
else
    log "Failed to build STAC catalog. See $LOG_FILE for details" >&2
    exit 1
fi
