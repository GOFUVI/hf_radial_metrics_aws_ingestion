#!/bin/bash
# -----------------------------------------------------------------------------
# generate_station_stac.sh
# -----------------------------------------------------------------------------
# Description:
#   Download Parquet assets for a station in a given time range, build STAC items
#   and collection locally using Docker, and upload the resulting catalog to S3.
#
# Usage:
#   ./generate_station_stac.sh --bucket-name BUCKET --parquet-prefix PREFIX \
#     --station STATION --start START_TS --end END_TS --output-dir DIR \
#     --site-longitude LON --site-latitude LAT --max-range MAX --bear-values RANGES \
#     [--collection COLLECTION_ID] [--stac-item-properties-json FILE] \
#     [--stac-collection-properties-json FILE] [--profile PROFILE] \
#     [--log-dir LOG_DIR] [--help]
# -----------------------------------------------------------------------------
set -euo pipefail

usage() {
    cat <<EOT
Usage: $0 --bucket-name BUCKET --parquet-prefix PREFIX --station STATION \\
          --start START_TS --end END_TS --output-dir DIR \\
          --site-longitude LON --site-latitude LAT --max-range MAX \\
          --bear-values RANGES [OPTIONS]

Options:
  --bucket-name BUCKET              S3 bucket with Parquet assets.
  --parquet-prefix PREFIX           Prefix under the bucket where Parquet data resides.
  --station STATION                 Station identifier.
  --start START_TS                  Start timestamp (YYYY-mm-ddTHH:MM:SS[Z]).
  --end END_TS                      End timestamp (YYYY-mm-ddTHH:MM:SS[Z]).
  --output-dir DIR                  Local directory to store downloaded assets and STAC output.
  --site-longitude LON              Station longitude.
  --site-latitude LAT               Station latitude.
  --max-range MAX                   Maximum range filter used during ingestion.
  --bear-values RANGES              Comma-separated bearing ranges (min-max) used during ingestion.
  --collection COLLECTION_ID        Optional explicit STAC collection identifier.
  --stac-item-properties-json FILE  Extra STAC item properties JSON.
  --stac-collection-properties-json FILE  Extra STAC collection properties JSON.
  --overwrite BOOL                  Whether to overwrite existing item JSONs (default: false).
  --skip-initial-sync               Skip initial S3 -> local data sync (use existing /data).
  --profile PROFILE                 AWS profile (default: default).
  --log-dir LOG_DIR                 Directory for logs (default: current directory).
  --help                            Show this help.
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
PROFILE="default"
LOG_DIR="$(pwd)"
BUCKET=""
PREFIX=""
STATION=""
START_TS=""
END_TS=""
OUT_DIR=""
SITE_LON=""
SITE_LAT=""
MAX_RANGE=""
BEAR_VALUES=""
COLLECTION=""
ITEM_PROPS=""
COLL_PROPS=""

OVERWRITE="false"
SKIP_INITIAL_SYNC="false"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --bucket-name) BUCKET="$2"; shift 2;;
        --parquet-prefix) PREFIX="$2"; shift 2;;
        --station) STATION="$2"; shift 2;;
        --start) START_TS="$2"; shift 2;;
        --end) END_TS="$2"; shift 2;;
        --output-dir) OUT_DIR="$2"; shift 2;;
        --site-longitude) SITE_LON="$2"; shift 2;;
        --site-latitude) SITE_LAT="$2"; shift 2;;
        --max-range) MAX_RANGE="$2"; shift 2;;
        --bear-values) BEAR_VALUES="$2"; shift 2;;
        --collection) COLLECTION="$2"; shift 2;;
        --stac-item-properties-json) ITEM_PROPS="$2"; shift 2;;
        --stac-collection-properties-json) COLL_PROPS="$2"; shift 2;;
        --overwrite) OVERWRITE="$2"; shift 2;;
        --skip-initial-sync) SKIP_INITIAL_SYNC="true"; shift 1;;
        --profile) PROFILE="$2"; shift 2;;
        --log-dir) LOG_DIR="$2"; shift 2;;
        --help) usage; exit 0;;
        *) echo "Unknown option: $1" >&2; usage; exit 1;;
    esac
done

mkdir -p "$LOG_DIR"
SCRIPT_NAME=$(basename "$0")
LOG_FILE="${LOG_DIR}/${SCRIPT_NAME}.log"
rm -f "$LOG_FILE"
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') - $*" | tee -a "$LOG_FILE"; }

if [ -z "$BUCKET" ] || [ -z "$PREFIX" ] || [ -z "$STATION" ] || [ -z "$START_TS" ] || [ -z "$END_TS" ] || [ -z "$OUT_DIR" ] || [ -z "$SITE_LON" ] || [ -z "$SITE_LAT" ] || [ -z "$MAX_RANGE" ] || [ -z "$BEAR_VALUES" ]; then
    echo "Missing required arguments" >&2
    usage
    exit 1
fi

mkdir -p "$OUT_DIR"

# Cross-platform helpers for date parsing/formatting (GNU/BSD/Python)
to_epoch() {
    # Converts ISO8601 "YYYY-mm-ddTHH:MM:SS[Z]" to epoch seconds (UTC)
    local ts="$1"
    # Prefer gdate if available
    if command -v gdate >/dev/null 2>&1; then
        gdate -u -d "$ts" +%s 2>/dev/null && return 0
    fi
    # Try GNU date
    if date -u -d "@0" +%s >/dev/null 2>&1; then
        date -u -d "$ts" +%s 2>/dev/null && return 0
    fi
    # Try BSD date with explicit format (macOS)
    local fmt="%Y-%m-%dT%H:%M:%S"
    if [[ "$ts" == *Z ]]; then
        fmt="%Y-%m-%dT%H:%M:%SZ"
    fi
    if date -u -j -f "$fmt" "$ts" +%s >/dev/null 2>&1; then
        date -u -j -f "$fmt" "$ts" +%s && return 0
    fi
    # Python fallback
    if command -v python3 >/dev/null 2>&1; then
        python3 - "$ts" <<'PY'
import sys, datetime
s = sys.argv[1]
for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S"):
    try:
        dt = datetime.datetime.strptime(s, fmt)
        dt = dt.replace(tzinfo=datetime.timezone.utc)
        print(int(dt.timestamp()))
        sys.exit(0)
    except Exception:
        pass
print("Failed to parse timestamp: {}".format(s), file=sys.stderr)
sys.exit(1)
PY
        return $?
    fi
    echo "Error: No suitable date parser found (need gdate/GNU date/BSD date/python3)" >&2
    return 1
}

# Formats epoch seconds to ISO8601 UTC without trailing Z: "YYYY-mm-ddTHH:%M:%S"
from_epoch_iso() {
    local epoch="$1"
    if command -v gdate >/dev/null 2>&1; then
        gdate -u -d "@$epoch" +"%Y-%m-%dT%H:%M:%S" 2>/dev/null && return 0
    fi
    if date -u -d "@$epoch" +"%Y-%m-%dT%H:%M:%S" >/dev/null 2>&1; then
        date -u -d "@$epoch" +"%Y-%m-%dT%H:%M:%S" && return 0
    fi
    if date -u -r "$epoch" +"%Y-%m-%dT%H:%M:%S" >/dev/null 2>&1; then
        date -u -r "$epoch" +"%Y-%m-%dT%H:%M:%S" && return 0
    fi
    if command -v python3 >/dev/null 2>&1; then
        python3 - "$epoch" <<'PY'
import sys, datetime
e = int(sys.argv[1])
dt = datetime.datetime.utcfromtimestamp(e)
print(dt.strftime("%Y-%m-%dT%H:%M:%S"))
PY
        return $?
    fi
    echo "Error: No suitable date formatter found (need gdate/GNU date/BSD date/python3)" >&2
    return 1
}

# Download all assets in a single pass and filter locally during STAC generation
start_epoch=$(to_epoch "$START_TS")
end_epoch=$(to_epoch "$END_TS")
if [ $end_epoch -lt $start_epoch ]; then
    echo "End timestamp must be after start" >&2; exit 1
fi

if [ "$SKIP_INITIAL_SYNC" = "true" ]; then
    log "Skipping initial S3 -> local sync as requested"
else
    for dataset in radial_metrics/pos_bragg=0 radial_metrics/pos_bragg=1 header rng_info; do
        src="s3://$BUCKET/$PREFIX/${dataset}/"
        dest="$OUT_DIR/${dataset}/"
        log "Syncing $src"
        run_aws s3 sync "$src" "$dest" --profile "$PROFILE" >/dev/null || true
    done
fi

# Build Docker image for STAC generation
IMAGE="stac-generator"
log "Building Docker image $IMAGE"
if ! docker build -f "$SCRIPT_DIR/Dockerfile.stac_generation" -t "$IMAGE" "$SCRIPT_DIR" >> "$LOG_FILE" 2>&1; then
    echo "Docker build failed. Last 120 log lines:" | tee -a "$LOG_FILE"
    tail -n 120 "$LOG_FILE" || true
    exit 1
fi

# Prepare optional JSON properties inside output dir for container access
ITEM_ARG=""
if [ -n "$ITEM_PROPS" ]; then
    cp "$ITEM_PROPS" "$OUT_DIR/item_props.json"
    ITEM_ARG="--stac-item-properties-json /data/item_props.json"
fi
COLL_ARG=""
if [ -n "$COLL_PROPS" ]; then
    cp "$COLL_PROPS" "$OUT_DIR/coll_props.json"
    COLL_ARG="--stac-collection-properties-json /data/coll_props.json"
fi

COLLECTION_ARG=""
if [ -n "$COLLECTION" ]; then
    COLLECTION_ARG="--collection $COLLECTION"
fi

# Normalize timestamps (container expects no trailing Z)
START_NOZ=$(from_epoch_iso "$start_epoch")
END_NOZ=$(from_epoch_iso "$end_epoch")

log "Generating STAC metadata"
# Ensure absolute path for Docker volume mount (more robust on macOS)
DOCKER_DATA_DIR=$(cd "$OUT_DIR" && pwd)
log "Mounting $DOCKER_DATA_DIR to /data inside container"
if [ -n "$ITEM_PROPS" ] && [ ! -f "$OUT_DIR/item_props.json" ]; then
    echo "Missing prepared item_props.json in $OUT_DIR" | tee -a "$LOG_FILE"
    exit 1
fi
if [ -n "$COLL_PROPS" ] && [ ! -f "$OUT_DIR/coll_props.json" ]; then
    echo "Missing prepared coll_props.json in $OUT_DIR" | tee -a "$LOG_FILE"
    exit 1
fi

if ! docker run --rm -e OVERWRITE="$OVERWRITE" -v "$DOCKER_DATA_DIR:/data" "$IMAGE" \
    --data-dir /data --bucket-name "$BUCKET" --parquet-prefix "$PREFIX" \
    --station "$STATION" --start "$START_NOZ" --end "$END_NOZ" \
    --site-longitude "$SITE_LON" --site-latitude "$SITE_LAT" \
    --max-range "$MAX_RANGE" --bear-values "$BEAR_VALUES" \
    $COLLECTION_ARG $ITEM_ARG $COLL_ARG >> "$LOG_FILE" 2>&1; then
    echo "Docker run failed. Last 120 log lines:" | tee -a "$LOG_FILE"
    tail -n 120 "$LOG_FILE" || true
    exit 1
fi

# Upload generated STAC back to S3
# Determine local STAC dir and remote root, mirroring Python's collection id logic
if [ -n "$COLLECTION" ]; then
    COLLECTION_ID="$COLLECTION"
else
    # Use normalized timestamps passed to container (no 'Z') and strip ':'
    DEFAULT_ID="${STATION}_${START_NOZ}_${END_NOZ}"
    COLLECTION_ID="${DEFAULT_ID//:/}"
fi
LOCAL_STAC_DIR="$OUT_DIR/$COLLECTION_ID/"
STAC_ROOT="s3://$BUCKET/$PREFIX/$COLLECTION_ID/"
log "Uploading STAC catalog from $LOCAL_STAC_DIR to $STAC_ROOT"
run_aws s3 sync "$LOCAL_STAC_DIR" "$STAC_ROOT" --profile "$PROFILE" >/dev/null
log "STAC catalog uploaded"
