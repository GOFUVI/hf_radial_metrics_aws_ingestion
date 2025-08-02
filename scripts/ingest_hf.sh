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
#     --db-name DB_NAME \
#     --input-prefix INPUT_PREFIX \
#     --max-range MAX_RANGE \
#     --bear-values BEAR_VALUES \
#     --bucket-name BUCKET_NAME \
#     [--profile PROFILE] \
#     [--parquet-prefix PARQUET_PREFIX] \
#     [--refresh-database BOOL] \
#     [--parquet-conversion BOOL] \
#     [--enable-cloudwatch-logs BOOL] \
#     [--refresh-role BOOL] \
#     [--help]
#
# Options:
#   --db-name DB_NAME                 Athena database name (default: HF_RADIAL_METRICS).
#   --input-prefix INPUT_PREFIX       S3 prefix for input LLUV files.
#   --max-range MAX_RANGE             Filter records with RNGE <= MAX_RANGE.
#   --bear-values BEAR_VALUES         Semicolon-separated BEAR ranges (min-max) filter.
#   --bucket-name BUCKET_NAME         S3 bucket name (required).
#   --profile PROFILE                 AWS CLI profile (default: default).
#   --parquet-prefix PARQUET_PREFIX   S3 prefix under bucket for Parquet outputs (default: <DB_NAME>_parquet).
#   --refresh-database BOOL           Enable database refresh (true/false, default: true).
#   --parquet-conversion BOOL         Enable Parquet conversion (true/false, default: true).
#   --enable-cloudwatch-logs BOOL     Enable CloudWatch logging (true/false, default: false).
#   --refresh-role BOOL               Refresh Glue service role (true/false, default: false).
#   --help                            Display this help and exit.
#
# Requirements:
#   - bash shell
#   - AWS CLI
#   - jq
#
#
# Example:
#   ./ingest_hf.sh --db-name HF_RADIAL_METRICS --max-range 1000 --bear-values 30-60
# -----------------------------------------------------------------------------

# ----- Function definitions -----------------------------------------------------------------------------

usage() {
    cat <<EOF
Usage: $0 --db-name DB_NAME --input-prefix INPUT_PREFIX --max-range MAX_RANGE --bear-values BEAR_VALUES [--profile PROFILE] --bucket-name BUCKET_NAME [--parquet-prefix PARQUET_PREFIX] [--append-mode BOOL] [--refresh-database BOOL] [--parquet-conversion BOOL] [--enable-cloudwatch-logs BOOL] [--refresh-role BOOL] [--log-dir LOG_DIR] [--help]
Options:
  --db-name DB_NAME                 Athena database name (default: HF_RADIAL_METRICS).
  --input-prefix INPUT_PREFIX       S3 prefix for input LLUV files.
  --max-range MAX_RANGE             Filter records with RNGE <= MAX_RANGE.
  --bear-values BEAR_VALUES         Semicolon-separated BEAR ranges (min-max) filter.
  --profile PROFILE                 AWS CLI profile (default: default).
  --bucket-name BUCKET_NAME         S3 bucket name (required).
  --parquet-prefix PARQUET_PREFIX   S3 prefix under bucket for Parquet outputs (default: <DB_NAME>_parquet).
  --append-mode BOOL                Append mode: true to append, false to overwrite (default: false).
  --refresh-database BOOL           Enable database refresh (true/false, default: true).
  --parquet-conversion BOOL         Enable Parquet conversion (true/false, default: true).
  --enable-cloudwatch-logs BOOL     Enable CloudWatch logging (true/false, default: false).
  --refresh-role BOOL               Refresh Glue service role (true/false, default: false).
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
PROFILE="default"
BUCKET_NAME=""
PARQUET_PREFIX=""
DB_NAME="HF_RADIAL_METRICS"
INPUT_PREFIX="s3://$BUCKET_NAME/hf_processing/*/*/results/Radial_Metrics/*"
# Optional filtering parameters: maximum range and BEAR values
MAX_RANGE=""
BEAR_VALUES=""
APPEND_MODE="false"
# Behavior flags
REFRESH_DATABASE="true"
PARQUET_CONVERSION="true"
ENABLE_CLOUDWATCH_LOGS="false"
REFRESH_ROLE="false"

# Parse command-line options
SHORTOPTS=
LONGOPTS=db-name:,input-prefix:,max-range:,bear-values:,profile:,bucket-name:,parquet-prefix:,append-mode:,refresh-database:,parquet-conversion:,enable-cloudwatch-logs:,refresh-role:,log-dir:,help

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
        --input-prefix)
            INPUT_PREFIX="$2"; shift 2;;
        --max-range)
            MAX_RANGE="$2"; shift 2;;
        --bear-values)
            BEAR_VALUES="$2"; shift 2;;
        --profile)
            PROFILE="$2"; shift 2;;
        --bucket-name)
            BUCKET_NAME="$2"; shift 2;;
        --parquet-prefix)
            PARQUET_PREFIX="$2"; shift 2;;
        --append-mode)
            APPEND_MODE="$2"; shift 2;;
        --refresh-database)
            REFRESH_DATABASE="$2"; shift 2;;
        --parquet-conversion)
            PARQUET_CONVERSION="$2"; shift 2;;
        --enable-cloudwatch-logs)
            ENABLE_CLOUDWATCH_LOGS="$2"; shift 2;;
        --refresh-role)
            REFRESH_ROLE="$2"; shift 2;;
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
if [ -z "$PARQUET_PREFIX" ]; then
    PARQUET_PREFIX="${DB_NAME}_parquet"
fi
# Normalize INPUT_PREFIX: if no wildcard (*) in prefix, append '/*' to target files
if [[ "$INPUT_PREFIX" != *\** ]]; then
  INPUT_PREFIX="${INPUT_PREFIX%/}/*"
fi

REGION="eu-west-3"
# Log configuration values
log "Using database: $DB_NAME"
log "Using S3 input prefix: $INPUT_PREFIX"
log "Filter RNGE <= $MAX_RANGE"
log "Filter BEAR values: $BEAR_VALUES"
log "Append mode: $APPEND_MODE"
log "REFRESH_DATABASE = $REFRESH_DATABASE"
log "PARQUET_CONVERSION = $PARQUET_CONVERSION"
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

if [ "$PARQUET_CONVERSION" = "true" ]; then
    # Copiar el script parse_lluv_to_parquet_radial_metrics.py a S3
    log "Copying script parse_lluv_to_parquet_radial_metrics.py to S3 bucket..."
    if ! run_aws s3 cp "$SCRIPT_DIR/parse_lluv_to_parquet_radial_metrics.py" s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/parse_lluv_to_parquet_radial_metrics.py --profile $PROFILE; then
        log "Error: failed to copy parse_lluv_to_parquet_radial_metrics.py to s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/"
        exit 1
    fi

    # Si el Glue job ya existe, eliminarlo primero
    if aws glue get-job --job-name "$GLUE_JOB_NAME" --region "$REGION" --profile "$PROFILE" >/dev/null 2>&1; then
        log "Deleting existing Glue job $GLUE_JOB_NAME..."
        run_aws glue delete-job --job-name "$GLUE_JOB_NAME" --region "$REGION" --profile "$PROFILE"
    else
        log "Glue job $GLUE_JOB_NAME does not exist; creating a new one."
    fi
    # Crear job de Glue con la nueva ubicación del script
    run_aws glue create-job \
      --region $REGION \
      --name $GLUE_JOB_NAME \
      --role $GLUE_ROLE_NAME \
      --command "Name=glueetl,ScriptLocation=s3://$BUCKET_NAME/$PARQUET_PREFIX/scripts/parse_lluv_to_parquet_radial_metrics.py,PythonVersion=3" \
      --default-arguments "{\"--JOB_NAME\":\"$GLUE_JOB_NAME\",\"--INPUT_PREFIX\":\"$INPUT_PREFIX\",\"--DB_NAME\":\"$DB_NAME\",\"--BUCKET_NAME\":\"$BUCKET_NAME\",\"--PARQUET_PREFIX\":\"$PARQUET_PREFIX\",\"--MAX_RANGE\":\"$MAX_RANGE\",\"--BEAR_VALUES\":\"$BEAR_VALUES\",\"--APPEND_MODE\":\"$APPEND_MODE\",\"--additional-python-modules\":\"shapely\"}" \
      --max-capacity 20 \
      --profile $PROFILE

    # Captura el output y extrae el job_run_id
    job_run_output=$(run_aws glue start-job-run \
      --region $REGION \
      --job-name $GLUE_JOB_NAME \
      --profile $PROFILE)
    job_run_id=$(echo "$job_run_output" | jq -r '.JobRunId')

    log "Waiting for Glue job to complete..."
    while true; do
        job_run_status=$(run_aws glue get-job-run --job-name $GLUE_JOB_NAME --run-id $job_run_id --profile $PROFILE | jq -r '.JobRun.JobRunState')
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
    
fi

if [ "$REFRESH_DATABASE" = "true" ]; then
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
    --query-string "CREATE EXTERNAL TABLE IF NOT EXISTS $DB_NAME.header (rowid BIGINT, timestamp TIMESTAMP, metakey STRING, metavalue STRING) STORED AS PARQUET LOCATION 's3://$BUCKET_NAME/${PARQUET_PREFIX}/header/'" )
    qid=$(echo "$output" | jq -r '.QueryExecutionId')
    wait_for_query "$qid"

    
    output=$(run_aws athena start-query-execution \
    --region $REGION \
    --profile $PROFILE \
    --query-execution-context Database="$DB_NAME" \
    --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
    --query-string "CREATE EXTERNAL TABLE IF NOT EXISTS $DB_NAME.radial_metrics (\
        rowid BIGINT,\
        LOND DOUBLE,\
        LATD DOUBLE,\
        SPRC INT,\
        SPDC INT,\
        RNGE DOUBLE,\
        BEAR DOUBLE,\
        Pwr DOUBLE,\
        geometry BINARY\
    )\
    PARTITIONED BY (\
        Pos_Bragg INT,\
        timestamp TIMESTAMP\
    )\
    STORED AS PARQUET\
    LOCATION 's3://$BUCKET_NAME/${PARQUET_PREFIX}/radial_metrics/'" )
    qid=$(echo "$output" | jq -r '.QueryExecutionId')
    wait_for_query "$qid"


    output=$(run_aws athena start-query-execution \
        --region $REGION \
        --profile $PROFILE \
        --query-execution-context Database="$DB_NAME" \
        --result-configuration "OutputLocation=s3://$BUCKET_NAME/athena/query-results/" \
        --query-string "CREATE EXTERNAL TABLE IF NOT EXISTS $DB_NAME.rng_info (
            rowid BIGINT,
            timestamp TIMESTAMP,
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
            NVAC INT
            
        )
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
        --query-string "MSCK REPAIR TABLE $DB_NAME.rng_info" )
        qid=$(echo "$output" | jq -r '.QueryExecutionId')
        wait_for_query "$qid"

      
    

    # Test queries: show first 10 records from each table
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
      # Obtener resultados en JSON
      output=$(aws athena get-query-results \
        --region $REGION \
        --query-execution-id "$qid" \
        --profile $PROFILE \
        --output json)
      # Convertir a CSV, mostrar en consola y registrar en el log
      echo "$output" | jq -r '.ResultSet.Rows[] | [.Data[].VarCharValue] | @csv' | tee -a "$LOG_FILE"
    done


fi
