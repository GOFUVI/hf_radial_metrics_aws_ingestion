#!/usr/bin/env bash
#
# create_site_stats_table.sh
#
# Description:
#   Creates an Athena table 'site_stats' in the given database, with columns longitude, latitude,
#   and geometry (WKB) representing the site location
#   using values provided via command-line options.
#
# Usage:
#   $0 --profile PROFILE --database DATABASE --site-longitude LONGITUDE --site-latitude LATITUDE [--region REGION] [--output-location OUTPUT_LOCATION] [--table-location TABLE_LOCATION] [--help]
#
# Required:
#   --profile PROFILE         AWS CLI profile
#   --database DATABASE       Athena database name
#   --site-longitude LONGITUDE Site longitude value
#   --site-latitude LATITUDE   Site latitude value
# Optional:
#   --region REGION           AWS region (default: eu-west-3)
#   --output-location S3 path for Athena query results (default: s3://jlhc-hf-eolus/athena/query-results/)
#   --table-location S3 path for table data (default: s3://jlhc-hf-eolus/${DATABASE}_parquet/site_stats)
#   --help                    Show this help and exit

set -euo pipefail

usage() {
  cat <<EOF
Usage: $0 --profile PROFILE --database DATABASE --site-longitude LONGITUDE --site-latitude LATITUDE [--region REGION] [--output-location OUTPUT_LOCATION] [--table-location TABLE_LOCATION] [--help]

Required:
  --profile PROFILE         AWS CLI profile
  --database DATABASE       Athena database name
  --site-longitude LONGITUDE Site longitude value
  --site-latitude LATITUDE   Site latitude value
Optional:
  --region REGION           AWS region (default: eu-west-3)
  --output-location S3 path for Athena query results (default: s3://jlhc-hf-eolus/athena/query-results/)
  --table-location S3 path for table data (default: s3://jlhc-hf-eolus/\${DATABASE}_parquet/site_stats)
  --help                    Show this help and exit
EOF
}

# Default parameter values
PROFILE=""
DATABASE=""
SITE_LONGITUDE=""
SITE_LATITUDE=""
REGION="eu-west-3"
OUTPUT_LOCATION="s3://jlhc-hf-eolus/athena/query-results/"
TABLE_LOCATION=""

# Preserve original working directory
ORIG_PWD=$(pwd)

# Parse command-line options
SHORTOPTS=
LONGOPTS=profile:,database:,site-longitude:,site-latitude:,region:,output-location:,table-location:,help
PARSED_OPTS=$(getopt --options="$SHORTOPTS" --longoptions="$LONGOPTS" --name "$0" -- "$@")
if [ $? -ne 0 ]; then
  usage
  exit 2
fi
eval set -- "$PARSED_OPTS"

while true; do
  case "$1" in
    --profile)
      PROFILE="$2"; shift 2 ;;
    --database)
      DATABASE="$2"; shift 2 ;;
    --site-longitude)
      SITE_LONGITUDE="$2"; shift 2 ;;
    --site-latitude)
      SITE_LATITUDE="$2"; shift 2 ;;
    --region)
      REGION="$2"; shift 2 ;;
    --output-location)
      OUTPUT_LOCATION="$2"; shift 2 ;;
    --table-location)
      TABLE_LOCATION="$2"; shift 2 ;;
    --help)
      usage; exit 0 ;;
    --)
      shift; break ;;
    *)
      echo "Unexpected option: $1"; usage; exit 3 ;;
  esac
done

# Validate required parameters
if [ -z "$PROFILE" ] || [ -z "$DATABASE" ] || [ -z "$SITE_LONGITUDE" ] || [ -z "$SITE_LATITUDE" ]; then
  usage
  exit 1
fi

# Assign default table location if not provided
if [[ -z "${TABLE_LOCATION:-}" ]]; then
  TABLE_LOCATION="s3://jlhc-hf-eolus/${DATABASE}_parquet/site_stats"
fi

wait_for_query() {
  local qid="$1"
  while true; do
    local status
    status=$(aws athena get-query-execution \
      --region "$REGION" \
      --profile "$PROFILE" \
      --query-execution-id "$qid" \
      --output text \
      --query "QueryExecution.Status.State")
    echo "[ATHENA] Query $qid status: $status" >&2
    case "$status" in
      SUCCEEDED) return 0 ;; 
      FAILED|CANCELLED)
        reason=$(aws athena get-query-execution \
          --region "$REGION" \
          --profile "$PROFILE" \
          --query-execution-id "$qid" \
          --output text \
          --query "QueryExecution.Status.StateChangeReason")
        echo "[ATHENA] Query $qid failed or was cancelled. Reason: $reason" >&2
        return 1 ;;
      *) sleep 2 ;;
    esac
  done
}

# Drop existing table if it exists
DROP_QUERY="DROP TABLE IF EXISTS ${DATABASE}.site_stats"
echo "[ATHENA] Running drop table query: $DROP_QUERY" >&2
DROP_QID=$(aws athena start-query-execution \
  --region "$REGION" \
  --profile "$PROFILE" \
  --query-execution-context "Database=$DATABASE" \
  --result-configuration "OutputLocation=$OUTPUT_LOCATION" \
  --query-string "$DROP_QUERY" \
  --output text \
  --query "QueryExecutionId")
echo "[ATHENA] Drop QueryExecutionId: $DROP_QID" >&2
wait_for_query "$DROP_QID"

# Remove existing data in S3 location before CTAS
echo "[ATHENA] Removing existing data from S3 location: $TABLE_LOCATION" >&2
aws s3 rm --recursive \
  --region "$REGION" \
  --profile "$PROFILE" \
  "$TABLE_LOCATION" >&2

# Create table with CTAS, specifying external location
CTAS_QUERY="CREATE TABLE ${DATABASE}.site_stats WITH (format='PARQUET', external_location='${TABLE_LOCATION}') AS SELECT CAST(${SITE_LONGITUDE} AS DOUBLE) AS longitude, CAST(${SITE_LATITUDE} AS DOUBLE) AS latitude, ST_AsBinary(ST_Point(CAST(${SITE_LONGITUDE} AS DOUBLE), CAST(${SITE_LATITUDE} AS DOUBLE))) AS geometry"
echo "[ATHENA] Running CTAS query: $CTAS_QUERY" >&2
CTAS_QID=$(aws athena start-query-execution \
  --region "$REGION" \
  --profile "$PROFILE" \
  --query-execution-context "Database=$DATABASE" \
  --result-configuration "OutputLocation=$OUTPUT_LOCATION" \
  --query-string "$CTAS_QUERY" \
  --output text \
  --query "QueryExecutionId")
echo "[ATHENA] CTAS QueryExecutionId: $CTAS_QID" >&2

if wait_for_query "$CTAS_QID"; then
  echo "Table site_stats created successfully in database $DATABASE." >&2
  exit 0
else
  echo "Failed to create table site_stats." >&2
  exit 1
fi