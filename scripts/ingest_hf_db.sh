#!/bin/bash
# -----------------------------------------------------------------------------
# ingest_hf_db.sh
# -----------------------------------------------------------------------------
# Description:
#   Register previously generated HF-Radar Parquet assets into an AWS Athena
#   database. The assets are expected to be located in an S3 prefix produced by
#   the companion ingest_hf.sh script. Row identifiers in the tables are
#   generated via hashes of timestamp, geometry, pos_bragg, and SPDC when
#   present and remain stable across multiple runs.
#
# Usage:
#   ./ingest_hf_db.sh \
#     --db-name DB_NAME \
#     --bucket-name BUCKET_NAME \
#     --assets-prefix ASSETS_PREFIX \
#     [--columns COLUMNS] \
#     [--profile PROFILE] \
#     [--log-dir LOG_DIR] \
#     [--help]
#
# Options:
#   --db-name DB_NAME         Athena database name (default: HF_RADIAL_METRICS).
#   --bucket-name BUCKET      S3 bucket containing the Parquet assets.
#   --assets-prefix PREFIX    S3 prefix under bucket for the assets produced by
#                             ingest_hf.sh. Radial metrics Parquet files are
#                             expected under a radial_metrics/ subdirectory of this
#                             prefix.
#   --columns COLUMNS         Optional comma-separated list of radial_metrics
#                             columns to import. LOND and LATD used for geometry
#                             and dropped if not included; pos_bragg is always
#                             included for partitioning.
#   --profile PROFILE         AWS CLI profile (default: default).
#   --log-dir LOG_DIR         Directory for logs and temporary files (default:
#                             current working directory).
#   --help                    Display this help and exit.
#
# Requirements:
#   - bash shell
#   - AWS CLI
#   - jq
# -----------------------------------------------------------------------------

usage() {
    cat <<EOF
    Usage: $0 --db-name DB_NAME --bucket-name BUCKET_NAME --assets-prefix ASSETS_PREFIX [--columns COLUMNS] [--profile PROFILE] [--log-dir LOG_DIR] [--help]
Options:
  --db-name DB_NAME         Athena database name (default: HF_RADIAL_METRICS).
  --bucket-name BUCKET      S3 bucket containing the Parquet assets.
  --assets-prefix PREFIX    S3 prefix under bucket for the assets produced by ingest_hf.sh.
                          Radial metrics Parquet files are expected under a
                          radial_metrics/ subdirectory of this prefix.
  --columns COLUMNS         Optional comma-separated list of radial_metrics columns to import. LOND and LATD used for geometry and dropped if not included; pos_bragg is always included for partitioning.
  --profile PROFILE         AWS CLI profile (default: default).
  --log-dir LOG_DIR         Directory for logs and temporary files (default: current working directory).
  --help                    Display this help and exit.
EOF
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

wait_for_query() {
    qid="$1"
    log "Waiting for Athena query $qid to complete..."
    while true; do
        output=$(run_aws athena get-query-execution --query-execution-id "$qid" --region $REGION --profile $PROFILE)
        status=$(echo "$output" | jq -r '.QueryExecution.Status.State')
        if [ "$status" = "SUCCEEDED" ]; then
            log "Athena query $qid succeeded."
            break
        elif [ "$status" = "FAILED" ] || [ "$status" = "CANCELLED" ]; then
            log "Athena query $qid failed with status $status."
            exit 1
        else
            log "Athena query $qid status: $status. Waiting..."
            sleep 5
        fi
    done
}

ORIG_PWD="$(pwd)"
PROFILE="default"
BUCKET_NAME=""
ASSETS_PREFIX=""
COLUMNS=""
DB_NAME="HF_RADIAL_METRICS"

SHORTOPTS=
LONGOPTS=db-name:,bucket-name:,assets-prefix:,columns:,profile:,log-dir:,help
PARSED_OPTS=$(getopt --options="$SHORTOPTS" --longoptions="$LONGOPTS" --name "$0" -- "$@")
if [ $? -ne 0 ]; then
    usage
    exit 2
fi
eval set -- "$PARSED_OPTS"
while true; do
    case "$1" in
        --db-name)
            DB_NAME="$2"; shift 2;;
        --bucket-name)
            BUCKET_NAME="$2"; shift 2;;
        --assets-prefix)
            ASSETS_PREFIX="$2"; shift 2;;
        --columns)
            COLUMNS="$2"; shift 2;;
        --profile)
            PROFILE="$2"; shift 2;;
        --log-dir)
            LOG_DIR="$2"; shift 2;;
        --help)
            usage; exit 0;;
        --)
            shift; break;;
        *)
            echo "Unexpected option: $1"; usage; exit 3;;
    esac
done

if [ -z "$LOG_DIR" ]; then
    LOG_DIR="$ORIG_PWD"
elif [[ "$LOG_DIR" != /* ]]; then
    LOG_DIR="$ORIG_PWD/$LOG_DIR"
fi
mkdir -p "$LOG_DIR"
SCRIPT_NAME=$(basename "$0")
LOG_FILE="${LOG_DIR}/${SCRIPT_NAME}.log"
rm -f "$LOG_FILE"
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') - $*" | tee -a "$LOG_FILE"; }

if [ -z "$BUCKET_NAME" ]; then
    echo "Error: --bucket-name is required" >&2
    usage; exit 1
fi
if [ -z "$ASSETS_PREFIX" ]; then
    echo "Error: --assets-prefix is required" >&2
    usage; exit 1
fi

REGION="eu-west-3"
PARQUET_PREFIX="$ASSETS_PREFIX"

log "Using database: $DB_NAME"
log "Using assets prefix: $ASSETS_PREFIX"
log "Columns: ${COLUMNS:-"(default set)"}"
log "AWS profile: $PROFILE"

log "Checking if database $DB_NAME exists..."
output=$(run_aws glue get-database --region $REGION --name "$DB_NAME" --profile $PROFILE 2>/dev/null)
exit_code=$?
if [ $exit_code -eq 0 ]; then
    log "Database $DB_NAME already exists; dropping tables and database."
    tables=$(run_aws glue get-tables --region $REGION --database-name "$DB_NAME" --profile $PROFILE | jq -r '.TableList[].Name')
    for table in $tables; do
        log "Deleting table $table"
        run_aws glue delete-table --region $REGION --database-name "$DB_NAME" --name "$table" --profile $PROFILE
    done
    log "Deleting database $DB_NAME"
    run_aws glue delete-database --region $REGION --name "$DB_NAME" --profile $PROFILE
fi
log "Creating database $DB_NAME in Glue Data Catalog..."
run_aws glue create-database --region $REGION --database-input "{\"Name\":\"$DB_NAME\"}" --profile $PROFILE

output=$(run_aws athena start-query-execution \
    --region $REGION \
    --query-execution-context Database="$DB_NAME" \
    --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
    --profile $PROFILE \
    --query-string "CREATE EXTERNAL TABLE IF NOT EXISTS $DB_NAME.header (rowid BIGINT, metakey STRING, metavalue STRING, geometry BINARY) PARTITIONED BY (timestamp TIMESTAMP) STORED AS PARQUET LOCATION 's3://$BUCKET_NAME/${PARQUET_PREFIX}/header/'" )
qid=$(echo "$output" | jq -r '.QueryExecutionId')
wait_for_query "$qid"

if [ -n "$COLUMNS" ]; then
    IFS=',' read -r -a selected_cols <<< "$COLUMNS"
    non_part_cols=(rowid)
    for col in "${selected_cols[@]}"; do
        non_part_cols+=("$col")
    done
    non_part_cols+=(geometry)
else
    non_part_cols=(rowid LOND LATD SPRC SPDC RNGE BEAR Pwr geometry)
fi

col_type() {
    case "$1" in
        rowid) echo BIGINT ;;
        geometry) echo BINARY ;;
        LOND|LATD|RNGE|BEAR|VELO|VELU|VELV|HEAD|MSP1|MDP1|MDP2|MSW1|MDW1|MDW2|MSR1|MDR1|MDR2|MA1S|MA2S|MA3S|MSA1|MDA1|MDA2|MEGR|MPKR|MOFR|MP13|MP23|Pwr)
            echo DOUBLE ;;
        SPRC|SPDC|VFLG|MSEL|MDRJ|PPFG|PWFG)
            echo INT ;;
        *) echo STRING ;;
    esac
}

sql="CREATE EXTERNAL TABLE IF NOT EXISTS $DB_NAME.radial_metrics ("
for col in "${non_part_cols[@]}"; do
    type=$(col_type "$col")
    sql+=$'\n        '$col' '$type','
done
sql=${sql%,}
sql+="
)
PARTITIONED BY (
    pos_bragg INT,
    timestamp TIMESTAMP
)
STORED AS PARQUET
LOCATION 's3://$BUCKET_NAME/${PARQUET_PREFIX}/radial_metrics/'
"

output=$(run_aws athena start-query-execution \
    --region $REGION \
    --profile $PROFILE \
    --query-execution-context Database="$DB_NAME" \
    --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
    --query-string "$sql" )
qid=$(echo "$output" | jq -r '.QueryExecutionId')
wait_for_query "$qid"

output=$(run_aws athena start-query-execution \
    --region $REGION \
    --profile $PROFILE \
    --query-execution-context Database="$DB_NAME" \
    --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
    --query-string "CREATE EXTERNAL TABLE IF NOT EXISTS $DB_NAME.rng_info (
        rowid BIGINT,
        SPRC INT,
        RNGC DOUBLE,
        NF01 DOUBLE,
        NF02 DOUBLE,
        NF03 DOUBLE,
        ALM1 DOUBLE,
        ALM2 DOUBLE,
        ALM3 DOUBLE,
        ALM4 DOUBLE,
        NVSC INT,
        NVDC INT,
        NVAC INT,
        geometry BINARY
    )
    PARTITIONED BY (timestamp TIMESTAMP)
    STORED AS PARQUET
    LOCATION 's3://$BUCKET_NAME/${PARQUET_PREFIX}/rng_info/'" )
qid=$(echo "$output" | jq -r '.QueryExecutionId')
wait_for_query "$qid"

output=$(run_aws athena start-query-execution \
    --region $REGION \
    --query-execution-context Database="$DB_NAME" \
    --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
    --profile $PROFILE \
    --query-string "MSCK REPAIR TABLE $DB_NAME.radial_metrics" )
qid=$(echo "$output" | jq -r '.QueryExecutionId')
wait_for_query "$qid"

output=$(run_aws athena start-query-execution \
    --region $REGION \
    --query-execution-context Database="$DB_NAME" \
    --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
    --profile $PROFILE \
    --query-string "MSCK REPAIR TABLE $DB_NAME.header" )
qid=$(echo "$output" | jq -r '.QueryExecutionId')
wait_for_query "$qid"

output=$(run_aws athena start-query-execution \
    --region $REGION \
    --query-execution-context Database="$DB_NAME" \
    --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
    --profile $PROFILE \
    --query-string "MSCK REPAIR TABLE $DB_NAME.rng_info" )
qid=$(echo "$output" | jq -r '.QueryExecutionId')
wait_for_query "$qid"

log "Running test queries: first 10 records from each table"
for table in header radial_metrics rng_info; do
  log "Table: $DB_NAME.$table"
  output=$(run_aws athena start-query-execution \
    --region $REGION \
    --query-execution-context Database="$DB_NAME" \
    --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
    --profile $PROFILE \
    --query-string "SELECT * FROM $DB_NAME.$table LIMIT 10" )
  qid=$(echo "$output" | jq -r '.QueryExecutionId')
  wait_for_query "$qid"
  log "Fetching CSV results for test query $qid"
  output=$(aws athena get-query-results \
    --region $REGION \
    --query-execution-id "$qid" \
    --profile $PROFILE \
    --output json)
  echo "$output" | jq -r '.ResultSet.Rows[] | [.Data[].VarCharValue] | @csv' | tee -a "$LOG_FILE"
done

log "Database ingestion completed."