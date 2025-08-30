#!/bin/bash
# -----------------------------------------------------------------------------
# ingest_hf.sh
# -----------------------------------------------------------------------------
# Description:
#   Ingest high-frequency radial metrics in LLUV format into AWS Athena and AWS Glue.
#   Processes LLUV files from S3, applies optional filters, manages AWS Glue
#   service roles, and triggers AWS Glue jobs to convert data to Parquet format.
#
# Usage:
#   ./ingest_hf.sh \
#     --input-prefix INPUT_PREFIX \
#     --max-range MAX_RANGE \
#     --bear-values BEAR_VALUES \
#     [--columns COLUMNS] \
#     --bucket-name BUCKET_NAME \
#     [--profile PROFILE] \
#     [--parquet-prefix PARQUET_PREFIX] \
#     [--enable-cloudwatch-logs BOOL] \
#     [--overwrite BOOL] \
#     [--refresh-role BOOL] \
#     [--help]
#
# Options:
#   --input-prefix INPUT_PREFIX       S3 prefix for input LLUV files.
#   --max-range MAX_RANGE             Filter records with RNGE <= MAX_RANGE.
#   --bear-values BEAR_VALUES         Semicolon-separated BEAR ranges (min-max) filter.
#   --bucket-name BUCKET_NAME         S3 bucket name (required).
#   --profile PROFILE                 AWS CLI profile (default: default).
#   --parquet-prefix PARQUET_PREFIX   S3 prefix under bucket for Parquet outputs (default: parquet); radial metrics
#                                     are written under a radial_metrics/ subfolder.
#   --columns COLUMNS                 Optional comma-separated list of radial_metrics columns to import. LOND and LATD used for geometry and dropped if not included; pos_bragg is always included for partitioning.
#   --collection COLLECTION_ID        STAC collection ID for items; if not provided, defaults to station code plus start and end timestamps.
#   --stac-item-properties-json JSON_FILE           Path to JSON file with additional STAC item properties; fields that duplicate generated ones will be ignored.
#   --stac-collection-properties-json JSON_FILE     Path to JSON file with additional STAC collection properties; fields that duplicate generated ones will be ignored.
#   --enable-cloudwatch-logs BOOL     Enable CloudWatch logging (true/false, default: false).
#   --overwrite BOOL                  Overwrite existing outputs (true/false, default: true). When false, only
#                                     new or incomplete files are processed.
#   --refresh-role BOOL               Refresh Glue service role (true/false, default: false).
#   --site-longitude LONGITUDE        Longitude of the station for header geometry (required).
#   --site-latitude LATITUDE          Latitude of the station for header geometry (required).
#   --help                            Display this help and exit.
#
# Requirements:
#   - bash shell
#   - AWS CLI
#   - jq
#
#
# Example:
#   ./ingest_hf.sh --max-range 1000 --bear-values 30-60
# -----------------------------------------------------------------------------

# ----- Function definitions -----------------------------------------------------------------------------

usage() {
    cat <<EOF
    Usage: $0 --input-prefix INPUT_PREFIX --max-range MAX_RANGE --bear-values BEAR_VALUES [--columns COLUMNS] [--profile PROFILE] --bucket-name BUCKET_NAME [--parquet-prefix PARQUET_PREFIX] [--collection COLLECTION_ID] [--stac-item-properties-json JSON_FILE] [--enable-cloudwatch-logs BOOL] [--overwrite BOOL] [--refresh-role BOOL] [--log-dir LOG_DIR] [--help]
Options:
  --input-prefix INPUT_PREFIX       S3 prefix for input LLUV files.
  --max-range MAX_RANGE             Filter records with RNGE <= MAX_RANGE.
  --bear-values BEAR_VALUES         Semicolon-separated BEAR ranges (min-max) filter.
  --profile PROFILE                 AWS CLI profile (default: default).
  --bucket-name BUCKET_NAME         S3 bucket name (required).
  --parquet-prefix PARQUET_PREFIX   S3 prefix under bucket for Parquet outputs (default: parquet); radial metrics are
                                    stored under a radial_metrics/ subfolder.
  --columns COLUMNS                 Optional comma-separated list of radial_metrics columns to import. LOND and LATD used for geometry and dropped if not included; pos_bragg is always included for partitioning.
  --collection COLLECTION_ID        STAC collection ID for items; if not provided, defaults to station code plus start and end timestamps.
  --stac-item-properties-json JSON_FILE      Path to JSON file with additional STAC item properties; fields that duplicate generated ones will be ignored.
  --stac-collection-properties-json JSON_FILE  Path to JSON file with additional STAC collection properties; fields that duplicate generated ones will be ignored.
  --enable-cloudwatch-logs BOOL     Enable CloudWatch logging (true/false, default: false).
  --overwrite BOOL                  Overwrite existing outputs (true/false, default: true). When false, only new or incomplete files are processed.
  --refresh-role BOOL               Refresh Glue service role (true/false, default: false).
  --site-longitude LONGITUDE        Longitude of the station for header geometry (required).
  --site-latitude LATITUDE          Latitude of the station for header geometry (required).
  --log-dir LOG_DIR                 Directory for logs and temporary files (default: current working directory).
  --help                            Display this help and exit.
EOF
}


# ----- Function to log AWS commands and their output -------------------------------------------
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

## ----- Function to wait for Athena query completion ---------------------------------------------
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

# Record original working directory and resolve script directory for supporting relative paths
ORIG_PWD="$(pwd)"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Default configuration values
# Default configuration values
PROFILE="default"
BUCKET_NAME=""
PARQUET_PREFIX=""
COLLECTION=""
STAC_ITEM_PROPERTIES_JSON=""
STAC_COLLECTION_PROPERTIES_JSON=""
INPUT_PREFIX="s3://$BUCKET_NAME/hf_processing/*/*/results/Radial_Metrics/*"
# Station coordinates for header geometry
SITE_LONGITUDE=""
SITE_LATITUDE=""
# Optional filtering parameters: maximum range and BEAR values
MAX_RANGE=""
BEAR_VALUES=""
# Behavior flags
ENABLE_CLOUDWATCH_LOGS="false"
REFRESH_ROLE="false"
OVERWRITE="true"

# Parse command-line options
SHORTOPTS=
LONGOPTS=input-prefix:,max-range:,bear-values:,columns:,collection:,stac-item-properties-json:,stac-collection-properties-json:,profile:,bucket-name:,parquet-prefix:,enable-cloudwatch-logs:,overwrite:,refresh-role:,site-longitude:,site-latitude:,log-dir:,help

PARSED_OPTS=$(getopt --options="$SHORTOPTS" --longoptions="$LONGOPTS" --name "$0" -- "$@")
if [ $? -ne 0 ]; then
    usage
    exit 2
fi
eval set -- "$PARSED_OPTS"
while true; do
    case "$1" in
        --input-prefix)
            INPUT_PREFIX="$2"; shift 2;;
        --max-range)
            MAX_RANGE="$2"; shift 2;;
        --bear-values)
            BEAR_VALUES="$2"; shift 2;;
        --columns)
            COLUMNS="$2"; shift 2;;
        --collection)
            COLLECTION="$2"; shift 2;;
        --stac-item-properties-json)
            STAC_ITEM_PROPERTIES_JSON="$2"; shift 2;;
        --stac-collection-properties-json)
            STAC_COLLECTION_PROPERTIES_JSON="$2"; shift 2;;
        --profile)
            PROFILE="$2"; shift 2;;
        --bucket-name)
            BUCKET_NAME="$2"; shift 2;;
        --parquet-prefix)
            PARQUET_PREFIX="$2"; shift 2;;
        --enable-cloudwatch-logs)
            ENABLE_CLOUDWATCH_LOGS="$2"; shift 2;;
        --overwrite)
            OVERWRITE="$2"; shift 2;;
        --refresh-role)
            REFRESH_ROLE="$2"; shift 2;;
        --site-longitude)
            SITE_LONGITUDE="$2"; shift 2;;
        --site-latitude)
            SITE_LATITUDE="$2"; shift 2;;
        --log-dir)
            LOG_DIR="$2"; shift 2;;
        --help)
            usage; exit 0;;
        --)
            shift; break;;
        *)
            echo "Unexpected option: $1"; usage; exit 3;;
    esac
# Ensure required parameters are provided
# Ensure required parameters are provided
done
# Setup Logging (after parsing --log-dir)
if [ -z "$LOG_DIR" ]; then
    LOG_DIR="$ORIG_PWD"
elif [[ "$LOG_DIR" != /* ]]; then
    LOG_DIR="$ORIG_PWD/$LOG_DIR"
fi
mkdir -p "$LOG_DIR"

SCRIPT_NAME=$(basename "$0")
LOG_FILE="${LOG_DIR}/${SCRIPT_NAME}.log"
rm -f "$LOG_FILE"
log() { echo "$(date '+%Y-%m-%d %H:%M:%S') - $@" | tee -a "$LOG_FILE"; }

if [ -z "$BUCKET_NAME" ]; then
    echo "Error: --bucket-name is required" >&2
    usage; exit 1
fi
# Ensure station coordinates are provided
if [ -z "$SITE_LONGITUDE" ] || [ -z "$SITE_LATITUDE" ]; then
    echo "Error: --site-longitude and --site-latitude are required" >&2
    usage; exit 1
fi
# Default prefix for Parquet outputs if not provided
if [ -z "$PARQUET_PREFIX" ]; then
    PARQUET_PREFIX="parquet"
fi
# Normalize INPUT_PREFIX: if no wildcard (*) in prefix, append '/*' to target files
if [[ "$INPUT_PREFIX" != *\** ]]; then
  INPUT_PREFIX="${INPUT_PREFIX%/}/*"
fi

REGION="eu-west-3"
# Log configuration values
log "Using S3 input prefix: $INPUT_PREFIX"
log "Filter RNGE <= $MAX_RANGE"
log "Filter BEAR values: $BEAR_VALUES"
log "ENABLE_CLOUDWATCH_LOGS = $ENABLE_CLOUDWATCH_LOGS"
log "REFRESH_ROLE = $REFRESH_ROLE"

GLUE_ROLE_NAME="AWSGlueServiceRole-HFINGEST"
GLUE_JOB_NAME="HFINGEST-LLUV-to-Parquet"

## Refresh service role if REFRESH_ROLE is true
if [ "$REFRESH_ROLE" = "true" ]; then
    log "Refreshing Glue service role ${GLUE_ROLE_NAME}..."
	role_check=$(run_aws iam get-role --role-name "$GLUE_ROLE_NAME" --profile $PROFILE 2>&1)
	if ! echo "$role_check" | grep -q 'NoSuchEntity'; then
		policies=$(run_aws iam list-role-policies --role-name "$GLUE_ROLE_NAME" --profile $PROFILE | jq -r '.PolicyNames[]')
		for policy in $policies; do
			log "Deleting policy $policy from role ${GLUE_ROLE_NAME}..."
			run_aws iam delete-role-policy --role-name "$GLUE_ROLE_NAME" --policy-name "$policy" --profile $PROFILE
		done
		log "Deleting role ${GLUE_ROLE_NAME}..."
		run_aws iam delete-role --role-name "$GLUE_ROLE_NAME" --profile $PROFILE
	else
		log "No existing Glue service role ${GLUE_ROLE_NAME} to refresh."
	fi
fi

# ----- Create Glue Service Role for ETL -----------------------------------------------------------
log "Checking for Glue service role ${GLUE_ROLE_NAME}..."
role_check=$(run_aws iam get-role --role-name "$GLUE_ROLE_NAME" --profile $PROFILE 2>&1)
if echo "$role_check" | grep -q 'NoSuchEntity'; then
    log "Glue role not found. Creating Glue trust policy..."
    cat > glue-trust.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Service": "glue.amazonaws.com"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}
EOF

    log "Creating Glue service role ${GLUE_ROLE_NAME}..."
    run_aws iam create-role \
      --role-name "$GLUE_ROLE_NAME" \
      --assume-role-policy-document file://glue-trust.json \
      --profile $PROFILE

    log "Creating inline S3 policy for Glue role..."
    cat > glue-s3-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:ListBucket"
      ],
      "Resource": [
        "arn:aws:s3:::jlhc-hf-eolus",
        "arn:aws:s3:::jlhc-hf-eolus/*"
      ]
    }
  ]
}
EOF

    run_aws iam put-role-policy \
      --role-name "$GLUE_ROLE_NAME" \
      --policy-name "GlueS3Access" \
      --policy-document file://glue-s3-policy.json \
      --profile $PROFILE

    rm glue-trust.json glue-s3-policy.json
else
    log "Glue service role ${GLUE_ROLE_NAME} already exists."
fi

# Add permissions to write logs to CloudWatch
if [ "$ENABLE_CLOUDWATCH_LOGS" = "true" ]; then
    log "Attaching CloudWatch Logs policy to Glue role ${GLUE_ROLE_NAME}..."
    cat > glue-cloudwatch-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "*"
    }
  ]
}
EOF

    run_aws iam put-role-policy \
      --role-name "$GLUE_ROLE_NAME" \
      --policy-name "GlueCloudWatchLogsAccess" \
      --policy-document file://glue-cloudwatch-policy.json \
      --profile $PROFILE

    rm glue-cloudwatch-policy.json
fi

# Copy Python modules required by the Glue job to S3
log "Copying ingestion Python modules to S3 bucket..."
for py in parse_lluv_to_parquet_radial_metrics.py lluv_parser.py parquet_stac_utils.py; do
    if ! run_aws s3 cp "$SCRIPT_DIR/$py" s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/$py --profile $PROFILE; then
        log "Error: failed to copy $py to s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/"
        exit 1
    fi
done
# Upload local STAC item properties JSON to S3 so Glue can fetch extra properties
if [ -n "$STAC_ITEM_PROPERTIES_JSON" ]; then
    STAC_JSON_BASENAME=$(basename "$STAC_ITEM_PROPERTIES_JSON")
    log "Uploading STAC item properties JSON to S3: $STAC_ITEM_PROPERTIES_JSON"
    run_aws s3 cp "$STAC_ITEM_PROPERTIES_JSON" s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/"$STAC_JSON_BASENAME" --profile $PROFILE
    STAC_ITEM_PROPERTIES_JSON="s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/$STAC_JSON_BASENAME"
fi

# Upload local STAC collection properties JSON to S3 so Glue can fetch extra properties
if [ -n "$STAC_COLLECTION_PROPERTIES_JSON" ]; then
    COLL_JSON_BASENAME=$(basename "$STAC_COLLECTION_PROPERTIES_JSON")
    log "Uploading STAC collection properties JSON to S3: $STAC_COLLECTION_PROPERTIES_JSON"
    run_aws s3 cp "$STAC_COLLECTION_PROPERTIES_JSON" s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/"$COLL_JSON_BASENAME" --profile $PROFILE
    STAC_COLLECTION_PROPERTIES_JSON="s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/$COLL_JSON_BASENAME"
fi

# Si el Glue job ya existe, eliminarlo primero
if aws glue get-job --job-name "$GLUE_JOB_NAME" --region "$REGION" --profile "$PROFILE" >/dev/null 2>&1; then
    log "Deleting existing Glue job $GLUE_JOB_NAME..."
    run_aws glue delete-job --job-name "$GLUE_JOB_NAME" --region "$REGION" --profile "$PROFILE"
else
    log "Glue job $GLUE_JOB_NAME does not exist; creating a new one."
fi
# Create Glue job with updated script location and default arguments
# Build the default-arguments JSON, including --COLLECTION only if provided
DEFAULT_ARGS="{\"--JOB_NAME\":\"$GLUE_JOB_NAME\",\"--INPUT_PREFIX\":\"$INPUT_PREFIX\",\"--BUCKET_NAME\":\"$BUCKET_NAME\",\"--PARQUET_PREFIX\":\"$PARQUET_PREFIX\",\"--MAX_RANGE\":\"$MAX_RANGE\",\"--BEAR_VALUES\":\"$BEAR_VALUES\",\"--COLUMNS\":\"$COLUMNS\",\"--SITE_LONGITUDE\":\"$SITE_LONGITUDE\",\"--SITE_LATITUDE\":\"$SITE_LATITUDE\",\"--OVERWRITE\":\"$OVERWRITE\",\"--extra-py-files\":\"s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/lluv_parser.py,s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/parquet_stac_utils.py\""
if [ -n "$COLLECTION" ]; then
    DEFAULT_ARGS+=",\"--COLLECTION\":\"$COLLECTION\""
fi
# Include optional STAC item properties JSON if provided
if [ -n "$STAC_ITEM_PROPERTIES_JSON" ]; then
    DEFAULT_ARGS+=",\"--STAC_ITEM_PROPERTIES_JSON\":\"$STAC_ITEM_PROPERTIES_JSON\""
fi
# Include optional STAC collection properties JSON if provided
if [ -n "$STAC_COLLECTION_PROPERTIES_JSON" ]; then
    DEFAULT_ARGS+=",\"--STAC_COLLECTION_PROPERTIES_JSON\":\"$STAC_COLLECTION_PROPERTIES_JSON\""
fi
DEFAULT_ARGS+=",\"--additional-python-modules\":\"shapely,pystac[validation]\"}"

run_aws glue create-job \
  --region $REGION \
  --name $GLUE_JOB_NAME \
  --role $GLUE_ROLE_NAME \
  --command "Name=glueetl,ScriptLocation=s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/parse_lluv_to_parquet_radial_metrics.py,PythonVersion=3" \
  --default-arguments "$DEFAULT_ARGS" \
  --number-of-workers 6 \
  --worker-type G.2X \
  --profile $PROFILE

# Captura el output y extrae el job_run_id
job_run_output=$(run_aws glue start-job-run \
  --region $REGION \
  --job-name $GLUE_JOB_NAME \
  --profile $PROFILE)
job_run_id=$(echo "$job_run_output" | jq -r '.JobRunId')

# Ensure we actually retrieved a valid job run ID
if [ -z "$job_run_id" ] || [ "$job_run_id" = "null" ]; then
    log "ERROR: Unable to determine Glue job run ID from output: $job_run_output"
    exit 1
fi
log "Waiting for Glue job to complete (Run ID: $job_run_id)..."
while true; do
    job_run_status=$(run_aws glue get-job-run --job-name "$GLUE_JOB_NAME" --run-id "$job_run_id" --profile "$PROFILE" | jq -r '.JobRun.JobRunState')
    if [ "$job_run_status" == "SUCCEEDED" ]; then
        log "Glue job completed successfully."
        break
    elif [ "$job_run_status" == "FAILED" ]; then
        log "Glue job failed."
        exit 1
    else
        log "Glue job status: $job_run_status. Waiting..."
        sleep 30
    fi
done

log "Parquet generation completed."

# Suggest command to ingest generated radial metrics into Athena
CMD="${SCRIPT_DIR}/ingest_hf_db.sh --bucket-name ${BUCKET_NAME} --assets-prefix ${PARQUET_PREFIX}"
if [ -n "$COLUMNS" ]; then
    CMD+=" --columns \"$COLUMNS\""
fi
if [ "$PROFILE" != "default" ]; then
    CMD+=" --profile $PROFILE"
fi
if [ "$LOG_DIR" != "$ORIG_PWD" ]; then
    CMD+=" --log-dir $LOG_DIR"
fi
CMD+=" --db-name YOUR_ATHENA_DB"
echo "To load the generated radial metrics into an Athena database, run:"
echo "  $CMD"
