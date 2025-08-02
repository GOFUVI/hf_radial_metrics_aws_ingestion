#!/usr/bin/env python3
# -----------------------------------------------------------------------------
# parse_lluv_to_parquet_radial_metrics.py
# -----------------------------------------------------------------------------
# Description:
#   AWS Glue ETL job script to parse LLUV formatted radial metrics and RNG info
#   files from S3, transform them into Spark DataFrames, and write results in
#   Parquet format partitioned for Athena queries.
#
# Usage (AWS Glue job parameters):
#   JOB_NAME: Glue job name.
#   INPUT_PREFIX: S3 prefix to LLUV files (e.g., s3://bucket/hf_processing/.../Radial_Metrics/*).
#   DB_NAME: Athena database name for output tables.
#   BUCKET_NAME: S3 bucket name for output Parquet files.
#   MAX_RANGE: Optional maximum RNGE filter (float).
#   BEAR_VALUES: Optional semicolon-separated BEAR range filters (e.g., "min-max;min2-max2;..."). Default: "0-360".
#   APPEND_MODE: "true" to append to existing tables; "false" to overwrite.
#   PARQUET_PREFIX: S3 prefix under BUCKET_NAME for Parquet outputs (default: <DB_NAME>_parquet).
#
# Dependencies:
#   awsglue (AWS Glue Python library), pyspark.
#
# Environment:
#   Configure AWS Glue job with the required IAM roles and permissions to read/write S3.
# -----------------------------------------------------------------------------
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from pyspark.context import SparkContext
import pyspark.sql.functions as F
from pyspark.sql.types import BinaryType
from shapely.geometry import Point
import shapely.wkb as wkb
from awsglue.job import Job

# Retrieve Glue job arguments (e.g., job name, S3 prefix, database, and bucket)
# Retrieve Glue job arguments (JOB_NAME, INPUT_PREFIX, DB_NAME, BUCKET_NAME, MAX_RANGE, BEAR_VALUES)
# Retrieve Glue job arguments including PARQUET_PREFIX
args = getResolvedOptions(sys.argv, ["JOB_NAME", "INPUT_PREFIX", "DB_NAME", "BUCKET_NAME", "MAX_RANGE", "BEAR_VALUES", "APPEND_MODE", "PARQUET_PREFIX"])
# Assign arguments to variables
INPUT_PREFIX = args["INPUT_PREFIX"]
DB_NAME = args["DB_NAME"]
BUCKET_NAME = args["BUCKET_NAME"]
MAX_RANGE = float(args.get("MAX_RANGE")) if args.get("MAX_RANGE") else None
# Default BEAR range if not specified
BEAR_VALUES = args.get("BEAR_VALUES")
if not BEAR_VALUES:
    BEAR_VALUES = "0-360"
PARQUET_PREFIX = args.get("PARQUET_PREFIX")
if not PARQUET_PREFIX:
    PARQUET_PREFIX = f"{DB_NAME}_parquet"
APPEND_MODE = args.get("APPEND_MODE", "false").lower() == "true"
WRITE_MODE = "append" if APPEND_MODE else "overwrite"
# Initialize SparkContext and GlueContext
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Define a list of column codes to be treated as integers
# (e.g., quality flags or other discrete indices)
int_codes = {"VFLG", "SFLG", "GRNG", "TRND", "STCK", "GRAD", "SPRC", "RCLN", "NVRG", "NRCR"} 
# Note: Includes known quality flag codes (e.g., VFLG, SFLG)
# and potential range table codes (e.g., "RCLN" for range cell index, etc.).
# This list can be adjusted based on codes present in actual files.

# Function to parse a complete LLUV file into three parts:
# - header_fields: dictionary of header fields (e.g., Site, TimeStamp, etc.)
# - radial_rows: list of dicts for rows of the main table (radial_metrics LLUV RDM1)
# - rng_rows: list of dicts for rows of the secondary table (rng_info RNGI)
def parse_lluv_file(content):
    lines = content.splitlines()
    header_fields = {}
    radial_columns = []
    rng_columns = []
    radial_rows = []
    rng_rows = []

    # Control variable for parsing state
    mode = "header"  # possible values: "header", "radial_def", "radial_data", "rng_def", "rng_data"
    for line in lines:
        if not line:
            continue  # skip empty lines

        # Si estamos en modo rng_data y la línea inicia con "%" puede ser una fila de datos
        if mode == "rng_data" and line.lstrip().startswith("%"):
            potential_data = line.lstrip("%").strip()
            if potential_data:
                first_token = potential_data.split()[0]
                try:
                    float(first_token)
                    # This is a data line: use the cleaned line without '%' prefix
                    line = potential_data
                except ValueError:
                    pass  # Non-numeric, process as directive

        if line.startswith("%"):
            line_stripped = line.strip()
            # Handle structural directives and metadata:
            if line_stripped.startswith("%TableType"):
                # Identify start of table definition
                if "LLUV" in line_stripped and "RDM" in line_stripped:
                    mode = "radial_def"
                elif "RNGI" in line_stripped:
                    mode = "rng_def"
                else:
                    mode = "header"
            elif line_stripped.startswith("%TableColumns"):
                # Indicates number of table columns (ignored; explicit column definitions are used)
                continue
            elif line_stripped.startswith("%TableColumnTypes"):
                # Define column names/codes based on current table
                cols_str = line_stripped.split(":", 1)[1].strip()
                cols = cols_str.split()
                if mode == "radial_def":
                    radial_columns = cols
                elif mode == "rng_def":
                    rng_columns = cols
                # Do not add these directives to header_fields
            elif line_stripped.startswith("%TableStart"):
                # Start of table rows section
                if mode == "radial_def":
                    mode = "radial_data"
                elif mode == "rng_def":
                    mode = "rng_data"
                continue
            elif line_stripped.startswith("%TableEnd"):
                # End of table rows section
                if mode == "radial_data":
                    mode = "after_radial"
                elif mode == "rng_data":
                    mode = "after_rng"
                continue
            else:
                # Header line (non-structural metadata)
                key_value = line_stripped[1:].split(":", 1)
                if len(key_value) == 2:
                    key = key_value[0].strip()
                    value = key_value[1].strip()
                    # Remove surrounding quotes from value if present
                    if (len(value) >= 2) and ((value[0] == '"' and value[-1] == '"') or (value[0] == "'" and value[-1] == "'")):
                        value = value[1:-1]
                    header_fields[key] = value
                else:
                    key = key_value[0].strip()
                    if key and key not in ["End", "TableRows"]:
                        header_fields[key] = ""
            continue  # siguiente línea después de procesar una directiva

        # Si la línea no comienza con '%' (o hemos quitado '%' si era fila de datos de RNG):
        if mode == "radial_data":
            # Parse a row of radial_metrics table
            values = line.split()
            row_data = {}
            for col, val in zip(radial_columns, values):
                if col in int_codes:
                    if val.upper() in ["NAN", "NA", ""]:
                        parsed_val = None
                    else:
                        try:
                            parsed_val = int(float(val))
                        except:
                            try:
                                parsed_val = int(round(float(val)))
                            except:
                                parsed_val = None
                    row_data[col] = parsed_val
                else:
                    if val.upper() in ["NAN", "NA", ""]:
                        parsed_val = None
                    else:
                        try:
                            parsed_val = float(val)
                        except:
                            parsed_val = None
                    row_data[col] = parsed_val
            # Add site and timestamp identifiers to row
            site_code = None
            timestamp_iso = None
            if "Site" in header_fields:
                site_val = header_fields["Site"]
                if site_val:
                    quote_idx = site_val.find('"')
                    site_code = site_val[:quote_idx].strip() if quote_idx != -1 else site_val.strip()
            if "TimeStamp" in header_fields:
                ts_val = header_fields["TimeStamp"].strip()
                ts_parts = ts_val.split()
                if len(ts_parts) >= 6:
                    try:
                        year = ts_parts[0].zfill(4)
                        month = ts_parts[1].zfill(2)
                        day = ts_parts[2].zfill(2)
                        hour = ts_parts[3].zfill(2)
                        minute = ts_parts[4].zfill(2)
                        second = ts_parts[5].zfill(2)
                        timestamp_iso = f"{year}-{month}-{day} {hour}:{minute}:{second}"
                    except:
                        timestamp_iso = ts_val
                else:
                    timestamp_iso = ts_val
            row_data["site"] = site_code
            row_data["timestamp"] = timestamp_iso
            radial_rows.append(row_data)
        elif mode == "rng_data":
            # Parsear fila de la tabla rng_info
            values = line.split()
            row_data = {}
            for col, val in zip(rng_columns, values):
                if col in int_codes:
                    if val.upper() in ["NAN", "NA", ""]:
                        parsed_val = None
                    else:
                        try:
                            parsed_val = int(float(val))
                        except:
                            try:
                                parsed_val = int(round(float(val)))
                            except:
                                parsed_val = None
                    row_data[col] = parsed_val
                else:
                    if val.upper() in ["NAN", "NA", ""]:
                        parsed_val = None
                    else:
                        try:
                            parsed_val = float(val)
                        except:
                            parsed_val = None
                    row_data[col] = parsed_val
            # Agregar sitio y timestamp
            site_code = None
            timestamp_iso = None
            if "Site" in header_fields:
                site_val = header_fields["Site"]
                if site_val:
                    quote_idx = site_val.find('"')
                    site_code = site_val[:quote_idx].strip() if quote_idx != -1 else site_val.strip()
            if "TimeStamp" in header_fields:
                ts_val = header_fields["TimeStamp"].strip()
                ts_parts = ts_val.split()
                if len(ts_parts) >= 6:
                    try:
                        year = ts_parts[0].zfill(4)
                        month = ts_parts[1].zfill(2)
                        day = ts_parts[2].zfill(2)
                        hour = ts_parts[3].zfill(2)
                        minute = ts_parts[4].zfill(2)
                        second = ts_parts[5].zfill(2)
                        timestamp_iso = f"{year}-{month}-{day} {hour}:{minute}:{second}"
                    except:
                        timestamp_iso = ts_val
                else:
                    timestamp_iso = ts_val
            row_data["site"] = site_code
            row_data["timestamp"] = timestamp_iso
            rng_rows.append(row_data)
        else:
            continue
    # Convertir los metadatos de header_fields en filas para la tabla header
    # Extraer site y timestamp para cada metadato
    site_code = None
    timestamp_iso = None
    if "Site" in header_fields:
        site_val = header_fields["Site"]
        if site_val:
            quote_idx = site_val.find('"')
            site_code = site_val[:quote_idx].strip() if quote_idx != -1 else site_val.strip()
    if "TimeStamp" in header_fields:
        ts_val = header_fields["TimeStamp"].strip()
        ts_parts = ts_val.split()
        if len(ts_parts) >= 6:
            try:
                year = ts_parts[0].zfill(4)
                month = ts_parts[1].zfill(2)
                day = ts_parts[2].zfill(2)
                hour = ts_parts[3].zfill(2)
                minute = ts_parts[4].zfill(2)
                second = ts_parts[5].zfill(2)
                timestamp_iso = f"{year}-{month}-{day} {hour}:{minute}:{second}"
            except:
                timestamp_iso = ts_val
        else:
            timestamp_iso = ts_val
    # Construct header rows: one record per metadata entry
    header_rows = []
    for key, value in header_fields.items():
        if key in ["Site", "TimeStamp"]:
            continue
        header_rows.append({
            "site": site_code,
            "timestamp": timestamp_iso,
            "metakey": key,
            "metavalue": value
        })
    return header_rows, radial_rows, rng_rows

# Determine input path using provided prefix and read files from S3
input_path = args["INPUT_PREFIX"]
files_rdd = sc.wholeTextFiles(input_path)

# Parse each file using the defined function
parsed_rdd = files_rdd.map(lambda file_content: parse_lluv_file(file_content[1]))

# Split results into three separate RDDs
# header_rows: one record per metadata entry per file
header_rdd = parsed_rdd.flatMap(lambda triple: triple[0])
radial_rdd = parsed_rdd.flatMap(lambda triple: triple[1])
rng_rdd = parsed_rdd.flatMap(lambda triple: triple[2])

# Create Spark DataFrames from the RDDs
header_df = spark.createDataFrame(header_rdd)
# Cast timestamp column from string to timestamp type for Athena compatibility
header_df = header_df.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
radial_df = spark.createDataFrame(radial_rdd)
rng_df = spark.createDataFrame(rng_rdd)

# Convert timestamp column from string to timestamp type in DataFrames
radial_df = radial_df.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
# Drop site column from rng_info and convert timestamp
rng_df = rng_df.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
rng_df = rng_df.drop("site")

# -- Ensure numeric columns have correct types for Athena compatibility --
# Lists of columns according to Athena schema for radial_metrics
double_cols_radial = ["LOND", "LATD", "RNGE", "BEAR", "VELO", "HEAD",
                      "MSP1", "MDP1", "MDP2", "MSW1", "MDW1", "MDW2",
                      "MSR1", "MDR1", "MDR2", "MA1S", "MA2S", "MA3S"]
int_cols_radial = ["VFLG", "SPRC", "SPDC", "MSEL", "MDRJ", "PPFG", "PWFG"]

for col in double_cols_radial:
    radial_df = radial_df.withColumn(col, F.col(col).cast("double"))
for col in int_cols_radial:
    radial_df = radial_df.withColumn(col, F.col(col).cast("int"))

# Lists of columns for rng_info
# RNGC should be integer, so remove it from double columns and add to int list
double_cols_rng = ["RNGC", "NF01", "NF02", "NF03",
                   "ALM1", "ALM2", "ALM3", "ALM4"]
int_cols_rng = ["SPRC", "NVSC", "NVDC", "NVAC"]

for col in double_cols_rng:
    rng_df = rng_df.withColumn(col, F.col(col).cast("double"))
for col in int_cols_rng:
    rng_df = rng_df.withColumn(col, F.col(col).cast("int"))

# Add unique identifier column to each DataFrame
header_df = header_df.withColumn("rowid", F.monotonically_increasing_id())
radial_df = radial_df.withColumn("rowid", F.monotonically_increasing_id())
rng_df = rng_df.withColumn("rowid", F.monotonically_increasing_id())

# Join radial_df with DopplerCells from header_df to compute Pos_Bragg
doppler_df = header_df.filter(F.col("metakey") == "DopplerCells") \
    .select("site", "timestamp", F.col("metavalue").alias("DopplerCells")) \
    .withColumn("DopplerCells", F.col("DopplerCells").cast("int"))
radial_df = radial_df.join(doppler_df, on=["site", "timestamp"], how="left")

# Derive Pwr column based on MSEL
radial_df = radial_df.withColumn("Pwr",
    F.when(F.col("MSEL") == 1, F.col("MSP1"))
     .when(F.col("MSEL") == 2, F.col("MDP1"))
     .when(F.col("MSEL") == 3, F.col("MDP2"))
     .otherwise(None)
)
# Compute Pos_Bragg based on SPDC and DopplerCells
radial_df = radial_df.withColumn("Pos_Bragg",
    F.when(F.col("DopplerCells").isNull(), F.lit(3))
     .when(F.col("SPDC") == F.col("DopplerCells")/2, F.lit(2))
     .when(F.col("SPDC") < F.col("DopplerCells")/2, F.lit(0))
     .when(F.col("SPDC") > F.col("DopplerCells")/2, F.lit(1))
     .otherwise(F.lit(None))
)
# Rename Pos_Bragg to pos_bragg to match lowercase partition name
radial_df = radial_df.withColumnRenamed("Pos_Bragg", "pos_bragg")
# Select required columns for radial_metrics (excluding site)
# Select required columns for radial_metrics (including LOND and LATD)
radial_df = radial_df.select(
    "rowid", "timestamp", "LOND", "LATD", "SPRC", "SPDC", "Pwr", "pos_bragg", "RNGE", "BEAR"
)
# Add geometry column as WKB representation of LOND and LATD
geometry_udf = F.udf(lambda lon, lat: wkb.dumps(Point(lon, lat)), BinaryType())
radial_df = radial_df.withColumn("geometry", geometry_udf(F.col("LOND"), F.col("LATD")))
# Filter RNGE below MAX_RANGE if specified
if MAX_RANGE is not None:
    radial_df = radial_df.filter(F.col("RNGE") <= MAX_RANGE)
# Filter explicit BEAR values if specified
# Filter BEAR values by specified ranges (format "min1-max1;min2-max2;...")
if BEAR_VALUES:
    # Convertir cada intervalo de texto a tupla de floats
    ranges = []
    for part in BEAR_VALUES.split(";"):
        try:
            low, high = part.split("-")
            ranges.append((float(low), float(high)))
        except ValueError:
            continue
    # Construct OR condition for all ranges
    cond = None
    for low, high in ranges:
        c = F.col("BEAR").between(low, high)
        cond = c if cond is None else (cond | c)
    if cond is not None:
        radial_df = radial_df.filter(cond)
# Write radial DataFrame to Parquet partitioned by pos_bragg and timestamp
# Write radial DataFrame to Parquet partitioned by pos_bragg and timestamp
radial_df.write.mode(WRITE_MODE).partitionBy(
    "pos_bragg", "timestamp"
).parquet(
    f"s3://{BUCKET_NAME}/{PARQUET_PREFIX}/radial_metrics/"
)
# Write rng_info DataFrame to Parquet partitioned by site
# Write rng_info DataFrame to Parquet without partitioning
# Write rng_info DataFrame to Parquet without partitioning
# Write rng_info DataFrame to Parquet
rng_df.write.mode(WRITE_MODE).parquet(f"s3://{BUCKET_NAME}/{PARQUET_PREFIX}/rng_info/")
# Write header DataFrame to Parquet
# Write header DataFrame with final columns excluding site
# Write header DataFrame with final columns excluding site
# Write header DataFrame to Parquet
header_df.select("rowid", "timestamp", "metakey", "metavalue") \
    .write.mode(WRITE_MODE).parquet(f"s3://{BUCKET_NAME}/{PARQUET_PREFIX}/header/")

# Finalize the Glue job
job.commit()
