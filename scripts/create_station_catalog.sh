#!/bin/bash
# -----------------------------------------------------------------------------
# create_station_catalog.sh
# -----------------------------------------------------------------------------
# Description:
#   Scan one-level subdirectories of a station S3 prefix for STAC collection.json files,
#   build a STAC catalog locally using those collections and upload the catalog to S3.
# Usage:
#   ./create_station_catalog.sh --station-prefix STATION_PREFIX [--station-id STATION_ID]
#       [--data-dir LOCAL_DIR] [--validate] [--profile PROFILE] [--log-dir LOG_DIR] [--help]
# Options:
#   --station-prefix STATION_PREFIX   S3 prefix representing station root (e.g., s3://bucket/path/station/).
#   --station-id STATION_ID           Catalog ID for the station (default: "HF-Radar site").
#   --data-dir LOCAL_DIR              Use an existing local directory of collections instead of downloading from S3.
#   --validate                        Validate the generated catalog with PySTAC (default: disabled).
#   --profile PROFILE                 AWS CLI profile to use (default: default).
#   --log-dir LOG_DIR                 Directory for log file (default: current working directory).
#   --help                            Display this help and exit.
# Requirements:
#   - bash shell
#   - AWS CLI
#   - Docker
# Example:
#   ./create_station_catalog.sh --station-prefix s3://my-bucket/stations/vila/ --profile myprofile
# -----------------------------------------------------------------------------

set -euo pipefail

usage() {
    cat <<EOT
    Usage: $0 --station-prefix STATION_PREFIX [--station-id STATION_ID]
              [--data-dir LOCAL_DIR] [--validate]
              [--profile PROFILE] [--log-dir LOG_DIR] [--help]
Options:
  --station-prefix STATION_PREFIX   S3 prefix representing station root.
  --station-id STATION_ID           Catalog ID for the station (default: "HF-Radar site").
  --data-dir LOCAL_DIR              Local directory with pre-downloaded collections.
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
STATION_PREFIX=""
STATION_ID=""
CATALOG_ID="HF-Radar site"
DATA_DIR=""
VALIDATE=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --station-prefix)
            STATION_PREFIX="$2"; shift 2;;
        --profile)
            PROFILE="$2"; shift 2;;
        --log-dir)
            LOG_DIR="$2"; shift 2;;
        --station-id)
            CATALOG_ID="$2"; shift 2;;
        --data-dir)
            DATA_DIR="$2"; shift 2;;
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

if [ -z "$STATION_PREFIX" ]; then
    echo "Error: --station-prefix is required" >&2
    usage; exit 1
fi

# Ensure trailing slash and extract station identifier
[[ "$STATION_PREFIX" != */ ]] && STATION_PREFIX="${STATION_PREFIX}/"
STATION_ID=$(basename "${STATION_PREFIX%/}")

collections=()
if [ -n "$DATA_DIR" ]; then
    # Resolve local data dir to an absolute path for Docker volume mounting
    if [ -d "$DATA_DIR" ]; then
        WORK_DIR="$(cd "$DATA_DIR" && pwd)"
    else
        log "Local data directory not found: $DATA_DIR"
        exit 1
    fi
    STATION_DIR="/data"
    log "Scanning local directory $DATA_DIR for collections..."
    # Enumerate immediate subdirectories in a portable way (BSD/macOS compatible)
    shopt -s nullglob
    for d in "$WORK_DIR"/*/; do
        dir=$(basename "$d")
        if [ -f "$WORK_DIR/$dir/collection.json" ]; then
            log "Found collection: $WORK_DIR/$dir/collection.json"
            collections+=("/data/${dir}/collection.json")
        fi
    done
    shopt -u nullglob
else
    log "Scanning $STATION_PREFIX for collections..."
    subdirs=$(run_aws s3 ls "$STATION_PREFIX" --profile "$PROFILE" | awk '/PRE/ {print $2}')
    WORK_DIR=$(mktemp -d)
    trap 'rm -rf "$WORK_DIR"' EXIT
    mkdir -p "$WORK_DIR/$STATION_ID"
    STATION_DIR="/data/${STATION_ID}"
    for dir in $subdirs; do
        candidate="${STATION_PREFIX}${dir}collection.json"
        if run_aws s3 ls "$candidate" --profile "$PROFILE" >/dev/null 2>&1; then
            log "Found collection: $candidate"
            mkdir -p "$WORK_DIR/$STATION_ID/$dir"
            # Copy collection and item JSONs while skipping asset files
            run_aws s3 cp "${STATION_PREFIX}${dir}" "$WORK_DIR/$STATION_ID/$dir" \
                --recursive --exclude "*" --include "*.json" --profile "$PROFILE" >/dev/null
            collections+=("/data/${STATION_ID}/${dir}collection.json")
        fi
    done
fi

if [ ${#collections[@]} -eq 0 ]; then
    if [ -n "$DATA_DIR" ]; then
        log "No collection.json files found in $DATA_DIR"
    else
        log "No collection.json files found under $STATION_PREFIX"
    fi
    exit 1
fi

IMAGE_NAME="station-catalog-builder"

log "Building Docker image..."
docker build -f "$SCRIPT_DIR/Dockerfile.station_catalog" -t "$IMAGE_NAME" "$SCRIPT_DIR" >> "$LOG_FILE" 2>&1

log "Building STAC catalog..."
# Build the docker command without expanding an unset array under set -u
if [ "$VALIDATE" = true ]; then
    docker_cmd=(docker run --rm -v "$WORK_DIR:/data" "$IMAGE_NAME" "$STATION_DIR" "$CATALOG_ID" "${collections[@]}" --validate)
else
    docker_cmd=(docker run --rm -v "$WORK_DIR:/data" "$IMAGE_NAME" "$STATION_DIR" "$CATALOG_ID" "${collections[@]}")
fi

if "${docker_cmd[@]}" 2>&1 | tee -a "$LOG_FILE"; then
    log "Uploading catalog to ${STATION_PREFIX}catalog.json"
    if [ -n "$DATA_DIR" ]; then
        CATALOG_PATH="$WORK_DIR/catalog.json"
    else
        CATALOG_PATH="$WORK_DIR/${STATION_ID}/catalog.json"
    fi
    run_aws s3 cp "$CATALOG_PATH" "${STATION_PREFIX}catalog.json" --profile "$PROFILE" >/dev/null
    log "Catalog saved to ${STATION_PREFIX}catalog.json"
else
    log "Failed to build STAC catalog. See $LOG_FILE for details" >&2
    exit 1
fi
