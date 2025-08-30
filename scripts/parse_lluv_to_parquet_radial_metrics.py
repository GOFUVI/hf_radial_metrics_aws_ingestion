#!/usr/bin/env python3
"""AWS Glue job: parse LLUV radial metrics into GeoParquet + STAC.

Overview
--------
This script ingests LLUV-formatted radial metrics text files from an S3 prefix,
parses them into three Spark DataFrames (header metadata, radial metrics, and
range info), applies optional filters, and writes the results to S3 as
partitioned Parquet/GeoParquet datasets that are queryable by Amazon Athena.
In parallel, it generates a STAC collection and timestamped STAC items for the
three datasets, including Table and Geo metadata and cross-navigation links.

Pipeline stages (high-level)
----------------------------
1) Read: Load raw LLUV files from S3 as whole texts.
2) Parse: Convert text to header/radial/rng_info rows using ``lluv_parser``.
3) Spark DF: Cast types, add row IDs and geometries, enrich with header values.
4) Filter: Apply optional ``MAX_RANGE`` and bearing ranges to radial metrics.
5) Geometry: Build point geometry for radial metrics and multiline geometry for
   range info (per timestamp and range cell) encoded as WKB.
6) Stats: Compute bounding boxes and per-timestamp row counts for STAC.
7) STAC: Build a collection and timestamped items with Table + Geo metadata and
   cross-links between radial_metrics, header, and rng_info items.
8) Write: Persist GeoParquet for header and rng_info; Parquet for radial
   metrics (two partitions by ``pos_bragg``) and save STAC JSON structure.

Usage (AWS Glue job parameters)
-------------------------------
- ``JOB_NAME``: Glue job name.
- ``INPUT_PREFIX``: S3 prefix to LLUV files (e.g., ``s3://bucket/.../Radial_Metrics/*``).
- ``BUCKET_NAME``: S3 bucket for output Parquet/GeoParquet and STAC.
- ``MAX_RANGE``: Optional maximum ``RNGE`` filter (float).
- ``BEAR_VALUES``: Optional comma-separated bearing intervals (e.g., ``"min-max,min2-max2"``). Default: ``"0-360"``.
- ``PARQUET_PREFIX``: Prefix under the bucket for outputs. Default: ``parquet``.
- ``COLUMNS``: Optional comma-separated list of radial metrics columns to retain.
  Defaults to ``LOND,LATD,SPRC,SPDC,Pwr,pos_bragg,RNGE,BEAR``. ``LOND`` and
  ``LATD`` are always used to compute geometry; ``pos_bragg`` is always kept for
  partitioning.
- ``SITE_LONGITUDE`` / ``SITE_LATITUDE``: Station coordinates to embed in header
  geometry and item properties (``hf_site:location``).
- ``COLLECTION``: Optional explicit STAC collection ID. If omitted, it is
  derived from station code and temporal range.
- ``--STAC_ITEM_PROPERTIES_JSON``: Optional local/S3 JSON with extra item
  properties (non-conflicting keys only).
- ``--STAC_COLLECTION_PROPERTIES_JSON``: Optional local/S3 JSON with extra
  collection properties (non-conflicting keys only).

Notes
-----
- Timestamps written to partition directories percent-encode ``:`` as ``%3A``
  to keep paths POSIX/S3-friendly and deterministic.
- Geometries are stored as WKB (binary) to comply with GeoParquet 1.1.0.
- We remove and re-apply self links on STAC nodes to ensure a portable,
  self-contained, relative-URL layout compatible with static hosting.
"""
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from pyspark.context import SparkContext
import pyspark.sql.functions as F
from pyspark.sql.types import BinaryType
from shapely.geometry import Point, box, mapping, LineString, MultiLineString
import shapely.wkb as wkb
import json
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.fs as pafs
from awsglue.job import Job
from datetime import datetime
import pystac
import traceback
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
# Use STACValidationError from pystac.errors; older versions may not expose it under validation
try:
    from pystac.errors import STACValidationError
except ImportError:
    from pystac import STACValidationError
from pystac.extensions.table import TableExtension, Column, Table
from lluv_parser import parse_lluv_file
from parquet_stac_utils import PyarrowS3IO, write_dataset_with_retry

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _pa_exists(fs, path):
    """Return True if the given S3 key (bucket/key) exists using PyArrow FS.

    PyArrow's S3FileSystem does not implement an ``exists`` method. The
    supported way is ``get_file_info`` and checking the returned FileType.
    ``path`` must be of the form ``bucket/key`` (no ``s3://``).
    """
    try:
        info = fs.get_file_info(path)
        # ``get_file_info`` may return a single FileInfo or a list
        if isinstance(info, list):
            return any(i.type != pafs.FileType.NotFound for i in info)
        return info.type != pafs.FileType.NotFound
    except Exception:
        return False

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "INPUT_PREFIX",
        "BUCKET_NAME",
        "MAX_RANGE",
        "BEAR_VALUES",
        "PARQUET_PREFIX",
        "COLUMNS",
        "SITE_LONGITUDE",
        "SITE_LATITUDE",
        "OVERWRITE",
    ],
)
# ``getResolvedOptions`` is provided by AWS Glue and reads job parameters passed
# to the script.  The list above defines which parameters we expect.  The
# function returns a dictionary mapping each parameter name to its string value.

# Assign arguments to individual variables for easier access below.  Optional
# parameters are handled carefully so that missing values translate to ``None``
# rather than causing KeyError exceptions.
INPUT_PREFIX = args["INPUT_PREFIX"]
BUCKET_NAME = args["BUCKET_NAME"]
MAX_RANGE = float(args.get("MAX_RANGE")) if args.get("MAX_RANGE") else None
OVERWRITE = args.get("OVERWRITE", "true").lower() == "true"

# ``BEAR_VALUES`` defines angular filters for the BEAR column.  If the caller
# does not specify a value we default to the full circle (0–360 degrees).
BEAR_VALUES = args.get("BEAR_VALUES")
if not BEAR_VALUES:
    BEAR_VALUES = "0-360"

# Precompute ingestion filters for reuse in items and collection.  The following
# list comprehension parses strings like "10-20,30-40" into numeric pairs
# [[10.0, 20.0], [30.0, 40.0]].  Any malformed segment is silently skipped.
bearing_ranges = [
    [float(low_str), float(high_str)]
    for part in (BEAR_VALUES or "").split(",")
    if "-" in part
    for low, high in [part.split("-", 1)]
    for low_str, high_str in [
        (low.replace(",", "").strip(), high.replace(",", "").strip())
    ]
]
RADIAL_FILTERS = {"max_range": MAX_RANGE, "bearing_ranges": bearing_ranges}

# Determine the prefix under which Parquet files will be stored.  This allows
# callers to organize different runs in separate directories within the same
# bucket.
PARQUET_PREFIX = args.get("PARQUET_PREFIX")
if not PARQUET_PREFIX:
    PARQUET_PREFIX = "parquet"

# Station coordinates for header geometry.  Each radial measurement is linked
# back to this fixed station location; we store it as a convenience list of
# ``[longitude, latitude]`` later used in STAC properties.
SITE_LONGITUDE = float(args["SITE_LONGITUDE"])
SITE_LATITUDE = float(args["SITE_LATITUDE"])
HF_SITE_LOCATION = [SITE_LONGITUDE, SITE_LATITUDE]

# ---------------------------------------------------------------------------
# Optional column selection and STAC property injection
# ---------------------------------------------------------------------------
# ``COLUMNS_PARAM`` lets the caller specify a comma-separated list of radial
# metric columns to retain.  If omitted we keep a sensible default set.  The
# ``desired_columns`` list is used later when selecting DataFrame fields.
COLUMNS_PARAM = args.get("COLUMNS")
COLLECTION_PARAM = args.get("COLLECTION")
if COLUMNS_PARAM:
    desired_columns = [col.strip() for col in COLUMNS_PARAM.split(",") if col.strip()]
else:
    desired_columns = None

# The job may also include a path to a JSON file containing additional STAC
# item properties.  This allows users to inject custom metadata into each item
# without modifying the script.  The path can point to a local file or an S3
# object.
STAC_ITEM_PROPERTIES_JSON = None
if "--STAC_ITEM_PROPERTIES_JSON" in sys.argv:
    try:
        idx = sys.argv.index("--STAC_ITEM_PROPERTIES_JSON")
        STAC_ITEM_PROPERTIES_JSON = sys.argv[idx + 1]
    except IndexError:
        raise ValueError("Expected value after --STAC_ITEM_PROPERTIES_JSON")

# Load extra STAC item properties from JSON file if provided (local or S3 path)
if STAC_ITEM_PROPERTIES_JSON:
    if STAC_ITEM_PROPERTIES_JSON.startswith("s3://"):
        # PyArrow expects an S3FileSystem path without the ``s3://`` prefix
        s3_fs = pafs.S3FileSystem()
        s3_path = STAC_ITEM_PROPERTIES_JSON[len("s3://") :]
        with s3_fs.open_input_file(s3_path) as _f:
            extra_properties = json.load(_f)
    else:
        with open(STAC_ITEM_PROPERTIES_JSON, "r") as _f:
            extra_properties = json.load(_f)
else:
    extra_properties = {}

# Mapping of column codes to descriptions for STAC Table Extension (item-level table:columns)
TABLE_COLUMNS_DESCRIPTIONS = {
    "Pwr": "Signal power of the selected solution (dB)",
    "LOND": "Longitude and latitude (decimal degrees)",
    "LATD": "Longitude and latitude (decimal degrees)",
    "VELU": "East and north components of velocity (cm/s)",
    "VELV": "East and north components of velocity (cm/s)",
    "VFLG": "Vector validity",
    "RNGE": "Distance from the antenna (km)",
    "BEAR": "Bearing of the vector (counter-clockwise from true north)",
    "VELO": "Radial velocity (cm/s)",
    "HEAD": "Velocity direction (counter-clockwise from true north)",
    "SPRC": "Range cell",
    "SPDC": "Doppler bin",
    "MSEL": "Selected solution (1 = single, 2 = dual 1, 3 = dual 2)",
    "MSA1": "Bearing of the single solution (1440 if invalid)",
    "MDA1": "Bearing of the first dual solution (1440 if invalid)",
    "MDA2": "Bearing of the second dual solution (1440 if invalid)",
    "MEGR": "Ratio of the first and second eigenvalue",
    "MPKR": "Signal power ratio",
    "MOFR": "Off-diagonal ratio",
    "MP13": "Phase between antennas 1 and 3",
    "MP23": "Phase between antennas 2 and 3",
    "MSP1": "Signal power of the single solution (dB)",
    "MDP1": "Signal power of the first dual solution (dB)",
    "MDP2": "Signal power of the second dual solution (dB)",
    "MSW1": "3-dB width of the DOA function below the peak for the single solution",
    "MDW1": "3-dB width of the DOA function below the peak for the first dual solution",
    "MDW2": "3-dB width of the DOA function below the peak for the second dual solution",
    "MSR1": "Value of DOA function at the peak of the single solution",
    "MDR1": "Value of DOA function at the peak of the first dual solution",
    "MDR2": "Value of DOA function at the peak of the second dual solution",
    "MA1S": "SNR of the self-spectrum of antenna 1 for this Doppler bin",
    "MA2S": "SNR of the self-spectrum of antenna 2 for this Doppler bin",
    "MA3S": "SNR of the self-spectrum of antenna 3 for this Doppler bin",
    "MEI1": "First eigenvalue of the covariance matrix",
    "MEI2": "Second eigenvalue of the covariance matrix",
    "MEI3": "Third eigenvalue of the covariance matrix",
    "MDRJ": "Reason for dual-solution rejection",
    "PPFG": "Flags for QARTOD test 103 (1 = pass, 4 = fail)",
    "PWFG": "Flags for QARTOD test 104 (1 = pass, 4 = fail)"
    ,"rowid": "Unique row identifier"
    ,"timestamp": "Date and time of observation (UTC)"
    ,"geometry": "Geometry of the measurement in WGS84 coordinate reference system encoded as WKB"
    ,"pos_bragg": "Indicator of Bragg peak partition (0 = negative, 1 = positive)"
}

# Column descriptions for header metadata table
HEADER_COLUMNS_DESCRIPTIONS = {
    "rowid": "Unique row identifier",
    "timestamp": "Date and time of metadata entry (UTC)",
    "metakey": "Metadata key",
    "metavalue": "Metadata value",
    "geometry": "Station location geometry encoded as WKB",
}

# Column descriptions for range info table
RNG_INFO_COLUMNS_DESCRIPTIONS = {
    "rowid": "Unique row identifier",
    "timestamp": "Date and time of observation (UTC)",
    "SPRC": "Range cell index (integer)",
    "RNGC": "Range cell range (km)",
    "NF01": "Noise floor for loop 1 (db)",
    "NF02": "Noise floor for loop 2 (db)",
    "NF03": "Noise floor for monopole (db)",
    "ALM1": "Doppler cell index for left first-order limit, negative Bragg peak (integer)",
    "ALM2": "Doppler cell index for right first-order limit, negative Bragg peak (integer)",
    "ALM3": "Doppler cell index for left first-order limit, positive Bragg peak (integer)",
    "ALM4": "Doppler cell index for right first-order limit, positive Bragg peak (integer)",
    "NVSC": "Number of MUSIC single solutions in the cell range (integer)",
    "NVDC": "Number of MUSIC dual solutions in the cell range (integer)",
    "NVAC": "Total number of radial vectors in the cell range (integer)",
    "geometry": "Aggregated radial geometry encoded as WKB",
}

# Initialize Spark and Glue contexts.  ``SparkContext`` represents the
# connection to the underlying cluster, while ``GlueContext`` adds AWS Glue
# specific helpers on top of it.  ``spark`` is the standard entry point for
# DataFrame operations.  A Glue ``Job`` wraps the entire script allowing Glue to
# track its state.
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Tweak a couple of Spark settings to balance shuffle pressure
spark.conf.set("spark.sql.shuffle.partitions", "400")

# Read the raw LLUV text files from S3.  ``wholeTextFiles`` loads each file's
# entire contents as a string, giving us an RDD of ``(path, content)`` pairs.
input_path = args["INPUT_PREFIX"]
files_rdd = sc.wholeTextFiles(input_path)

# Parse each file using the helper from ``lluv_parser``.  The parser returns a
# tuple ``(header_rows, radial_rows, rng_rows)`` where each element is a list of
# dictionaries representing rows for the corresponding table.  ``map`` applies
# the parser to each file's content in the RDD.
parsed_rdd = files_rdd.map(lambda file_content: parse_lluv_file(file_content[1]))

# Split the parsed output into separate RDDs for headers, radial metrics, and
# range information.  ``flatMap`` is used because the parser returns a list of
# rows per file and we need a flat sequence of rows for DataFrame creation.
header_rdd = parsed_rdd.flatMap(lambda triple: triple[0])
radial_rdd = parsed_rdd.flatMap(lambda triple: triple[1])
rng_rdd = parsed_rdd.flatMap(lambda triple: triple[2])

# Convert the RDDs into Spark DataFrames which offer a higher-level API and
# convenient integration with Parquet output.  The header DataFrame's timestamp
# column is cast to Spark's native timestamp type for proper handling by Athena.
header_df = spark.createDataFrame(header_rdd)
header_df = header_df.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))

# Header values may contain blank strings which provide little value and can
# clutter downstream tables.  The filter below drops any header rows whose
# value is null or consists solely of whitespace.
header_df = header_df.filter(
    F.col("metavalue").isNotNull() & (F.length(F.trim(F.col("metavalue"))) > 0)
)

# Determine site code early for collection naming and completeness checks.
site_code = header_df.select("site").first()["site"]

# Determine the STAC collection identifier.  If the caller did not provide one,
# build it from the earliest and latest timestamps combined with the station
# code.  This ensures uniqueness across ingestion batches.
if COLLECTION_PARAM:
    collection_id = COLLECTION_PARAM
else:
    range_row = header_df.select("timestamp").distinct().agg(
        F.min("timestamp").alias("start"),
        F.max("timestamp").alias("end"),
    ).collect()[0]
    start_iso = range_row["start"].strftime("%Y-%m-%dT%H:%M:%S")
    end_iso = range_row["end"].strftime("%Y-%m-%dT%H:%M:%S")
    collection_id = f"{site_code}_{start_iso}_{end_iso}".replace(" ", "T")

"""
Optionally compute timestamps to skip when overwrite is disabled. We only filter
``header_df`` here because ``radial_df``/``rng_df`` are created later; they will
be filtered after creation using the same ``skip_ts`` list.
"""
skip_ts = []
if not OVERWRITE:
    s3_fs = pafs.S3FileSystem()
    ts_rows = header_df.select(
        F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss").alias("ts_iso")
    ).distinct().collect()
    base_prefix = f"{BUCKET_NAME}/{PARQUET_PREFIX}"
    for row in ts_rows:
        ts_iso = row["ts_iso"]
        ts_enc = ts_iso.replace(":", "%3A")
        item_id = f"{site_code}_{ts_iso}".replace(" ", "T")
        required = [
            f"{base_prefix}/radial_metrics/pos_bragg=0/timestamp={ts_enc}/{item_id}_0.parquet",
            f"{base_prefix}/radial_metrics/pos_bragg=1/timestamp={ts_enc}/{item_id}_0.parquet",
            f"{base_prefix}/header/timestamp={ts_enc}/{item_id}_0.parquet",
            f"{base_prefix}/rng_info/timestamp={ts_enc}/{item_id}_0.parquet",
            f"{base_prefix}/{collection_id}/items/radial_metrics/radial_metrics_{item_id}.json",
            f"{base_prefix}/{collection_id}/items/header/header_{item_id}.json",
            f"{base_prefix}/{collection_id}/items/rng_info/rng_info_{item_id}.json",
        ]
        if all(_pa_exists(s3_fs, p) for p in required):
            skip_ts.append(ts_iso)
    if skip_ts:
        header_df = header_df.filter(
            ~F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss").isin(skip_ts)
        )

# Compute how many header rows correspond to each timestamp.  This information
# is later embedded in STAC metadata via the Table Extension.
header_row_count_map = {
    row["timestamp"]: row["count"]
    for row in header_df.groupBy("timestamp").count().collect()
}

# Load optional STAC collection properties JSON file if provided.  This mirrors
# the logic used for item properties earlier, supporting both local paths and S3
# URLs.
STAC_COLLECTION_PROPERTIES_JSON = None
if "--STAC_COLLECTION_PROPERTIES_JSON" in sys.argv:
    try:
        idx = sys.argv.index("--STAC_COLLECTION_PROPERTIES_JSON")
        STAC_COLLECTION_PROPERTIES_JSON = sys.argv[idx + 1]
    except IndexError:
        raise ValueError("Expected value after --STAC_COLLECTION_PROPERTIES_JSON")
if STAC_COLLECTION_PROPERTIES_JSON:
    if STAC_COLLECTION_PROPERTIES_JSON.startswith("s3://"):
        s3_fs = pafs.S3FileSystem()
        coll_path = STAC_COLLECTION_PROPERTIES_JSON[len("s3://") :]
        with s3_fs.open_input_file(coll_path) as _f:
            collection_props = json.load(_f)
    else:
        with open(STAC_COLLECTION_PROPERTIES_JSON, "r") as _f:
            collection_props = json.load(_f)
else:
    collection_props = {}

# Create DataFrames for the radial metrics and range info tables.
radial_df = spark.createDataFrame(radial_rdd)
rng_df = spark.createDataFrame(rng_rdd)

# Apply skip filters to radial and rng after creation
if not OVERWRITE and skip_ts:
    radial_df = radial_df.filter(
        ~F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss").isin(skip_ts)
    )
    rng_df = rng_df.filter(
        ~F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss").isin(skip_ts)
    )

# Convert timestamp columns from strings to Spark timestamps.  For the range
# information DataFrame we also drop the redundant ``site`` column since the
# station is constant for all records.
radial_df = radial_df.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
rng_df = rng_df.withColumn("timestamp", F.to_timestamp("timestamp", "yyyy-MM-dd HH:mm:ss"))
rng_df = rng_df.drop("site")

# ---------------------------------------------------------------------------
# Ensure numeric columns have correct types for Athena compatibility
# ---------------------------------------------------------------------------
# Athena (and by extension AWS Glue) expects specific numeric types.  Some of
# the parsed columns arrive as strings because the LLUV files do not provide
# explicit typing.  The following casts enforce the expected schema.
double_cols_radial = [
    "LOND", "LATD", "RNGE", "BEAR", "VELO", "HEAD",
    "MSP1", "MDP1", "MDP2", "MSW1", "MDW1", "MDW2",
    "MSR1", "MDR1", "MDR2", "MA1S", "MA2S", "MA3S",
]
int_cols_radial = ["VFLG", "SPRC", "SPDC", "MSEL", "MDRJ", "PPFG", "PWFG"]

for col in double_cols_radial:
    radial_df = radial_df.withColumn(col, F.col(col).cast("double"))
for col in int_cols_radial:
    radial_df = radial_df.withColumn(col, F.col(col).cast("int"))

# Lists of columns for rng_info
# RNGC should be integer, so remove it from double columns and add to int list
double_cols_rng = ["RNGC", "NF01", "NF02", "NF03", "ALM1", "ALM2", "ALM3", "ALM4"]
int_cols_rng = ["SPRC", "NVSC", "NVDC", "NVAC"]

for col in double_cols_rng:
    rng_df = rng_df.withColumn(col, F.col(col).cast("double"))
for col in int_cols_rng:
    rng_df = rng_df.withColumn(col, F.col(col).cast("int"))

# Add unique identifier column to each DataFrame
header_df = header_df.withColumn("rowid", F.monotonically_increasing_id())
radial_df = radial_df.withColumn("rowid", F.monotonically_increasing_id())
rng_df = rng_df.withColumn("rowid", F.monotonically_increasing_id())

# Insert constant station geometry into header records
station_wkb = wkb.dumps(Point(SITE_LONGITUDE, SITE_LATITUDE))
header_df = header_df.withColumn(
    "geometry", F.lit(station_wkb).cast(BinaryType())
)

# Join radial_df with DopplerCells from header_df to compute Pos_Bragg
doppler_df = header_df.filter(F.col("metakey") == "DopplerCells") \
    .select("site", "timestamp", F.col("metavalue").alias("DopplerCells")) \
    .withColumn("DopplerCells", F.col("DopplerCells").cast("int"))
radial_df = radial_df.join(doppler_df, on=["site", "timestamp"], how="left")

# Compute Pwr column only if default or explicitly requested
if desired_columns is None or "Pwr" in desired_columns:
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
# Select required columns for radial_metrics (optionally filtered by user)
if desired_columns is not None:
    # ensure LOND, LATD, SPRC, pos_bragg, RNGE, and BEAR present for geometry computation, filtering, and partitioning
    pre_geom_cols = list(dict.fromkeys(desired_columns + ["LOND", "LATD", "SPRC", "pos_bragg", "RNGE", "BEAR"]))
    radial_df = radial_df.select("rowid", "timestamp", *pre_geom_cols)
else:
    radial_df = radial_df.select("rowid", "timestamp", "LOND", "LATD", "SPRC", "SPDC", "Pwr", "pos_bragg", "RNGE", "BEAR")
# Add geometry column as WKB representation of LOND and LATD
geometry_udf = F.udf(lambda lon, lat: wkb.dumps(Point(lon, lat)), BinaryType())
radial_df = radial_df.withColumn("geometry", geometry_udf(F.col("LOND"), F.col("LATD")))

# Filter RNGE below MAX_RANGE if specified
if MAX_RANGE is not None:
    radial_df = radial_df.filter(F.col("RNGE") <= MAX_RANGE)
# Filter explicit BEAR values if specified
if BEAR_VALUES:
    ranges = []
    for part in BEAR_VALUES.split(","):
        try:
            low, high = part.split("-", 1)
            low = low.replace(",", "").strip()
            high = high.replace(",", "").strip()
            ranges.append((float(low), float(high)))
        except ValueError:
            continue
    cond = None
    for low, high in ranges:
        c = F.col("BEAR").between(low, high)
        cond = c if cond is None else (cond | c)
    if cond is not None:
        radial_df = radial_df.filter(cond)

# Simplified rng_info geometry: we'll assign the global bbox polygon to all rows

# Compute global bounding box for geometry metadata after all filters
stats = radial_df.agg(
    F.min("LOND").alias("xmin"),
    F.min("LATD").alias("ymin"),
    F.max("LOND").alias("xmax"),
    F.max("LATD").alias("ymax"),
).collect()[0]
bbox = [stats["xmin"], stats["ymin"], stats["xmax"], stats["ymax"]]

# Assign bbox geometry (Polygon) to all rng_info rows to simplify computation
rng_bbox_wkb = wkb.dumps(box(bbox[0], bbox[1], bbox[2], bbox[3]))
rng_df = rng_df.withColumn("geometry", F.lit(rng_bbox_wkb).cast(BinaryType()))

# Compute bounding box per timestamp for STAC sidecar items after filtering
bbox_map = {
    row["timestamp"]: [row["xmin"], row["ymin"], row["xmax"], row["ymax"]]
    for row in radial_df.groupBy("timestamp").agg(
        F.min("LOND").alias("xmin"),
        F.min("LATD").alias("ymin"),
        F.max("LOND").alias("xmax"),
        F.max("LATD").alias("ymax"),
    ).collect()
}

# Compute row count per timestamp for STAC Table Extension row_count
row_count_map = {
    row["timestamp"]: row["count"]
    for row in radial_df.groupBy("timestamp").count().collect()
}

# Row count per timestamp for the range info table, again used for STAC Table
# Extension metadata.
rng_row_count_map = {
    row["timestamp"]: row["count"]
    for row in rng_df.groupBy("timestamp").count().collect()
}

# Precompute static Table:columns for header and rng_info
header_columns_template = []
for col, desc in HEADER_COLUMNS_DESCRIPTIONS.items():
    if col == "geometry":
        col_type = "binary"
    elif col == "rowid":
        col_type = "integer"
    elif col == "timestamp":
        col_type = "datetime"
    else:
        col_type = "string"
    header_columns_template.append(Column({"name": col, "description": desc, "type": col_type}))

rng_columns_template = []
for col, desc in RNG_INFO_COLUMNS_DESCRIPTIONS.items():
    if col == "geometry":
        col_type = "binary"
    elif col == "timestamp":
        col_type = "datetime"
    elif col in {"rowid", "SPRC", "ALM1", "ALM2", "ALM3", "ALM4", "NVSC", "NVDC", "NVAC"}:
        col_type = "integer"
    else:
        col_type = "number"
    rng_columns_template.append(Column({"name": col, "description": desc, "type": col_type}))

# Drop LOND, LATD, RNGE, and BEAR columns if not explicitly requested by user
# (do after filters and bounding box so LOND/LATD are available)
if desired_columns is not None:
    for drop_col in ["LOND", "LATD", "RNGE", "BEAR"]:
        if drop_col not in desired_columns:
            radial_df = radial_df.drop(drop_col)
    if "SPRC" not in desired_columns:
        radial_df = radial_df.drop("SPRC")

# Build GeoParquet metadata dictionary.  The GeoParquet 1.1.0 specification
# requires that we embed coordinate reference system (CRS) and geometry details
# in the Parquet file's schema metadata under a ``geo`` key.  ``CRS84`` is the
# formal JSON representation of the WGS84 geographic coordinate system.  Note
# that WKB stores only coordinates; CRS and geometry types are conveyed via
# this sidecar metadata, not inside the binary payload itself.
CRS84 = {
    "$schema": "https://proj.org/schemas/v0.5/projjson.schema.json",
    "type": "GeographicCRS",
    "name": "WGS 84 longitude-latitude",
    "datum": {
        "type": "GeodeticReferenceFrame",
        "name": "World Geodetic System 1984",
        "ellipsoid": {
            "name": "WGS 84",
            "semi_major_axis": 6378137,
            "inverse_flattening": 298.257223563,
        },
    },
    "coordinate_system": {
        "subtype": "ellipsoidal",
        "axis": [
            {"name": "Geodetic longitude", "abbreviation": "Lon", "direction": "east", "unit": "degree"},
            {"name": "Geodetic latitude", "abbreviation": "Lat", "direction": "north", "unit": "degree"},
        ],
    },
    "id": {"authority": "OGC", "code": "CRS84"},
}
geometry_column_metadata = {
    "encoding": "WKB",
    "geometry_types": ["Point"],
    "crs": CRS84,
    "bbox": bbox,
    "orientation": "counterclockwise",
    "edges": "spherical",
}
geo_metadata = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {"geometry": geometry_column_metadata},
}

# Write radial DataFrame to Parquet via PyArrow with geo metadata and partitioning
## Truncate timestamp to second precision for cleaner partition names
# Truncate timestamp to second precision and URL-encode colons for Hive-compatible partition names
# (removed) timestamp encoding is handled in writer
    # removed
    # removed
        # removed
        # removed
        # removed
    # removed
# removed
# Attach GeoParquet metadata to the table schema and write partitioned dataset
# The conversion to a PyArrow table is necessary because we are using
# ``pyarrow``'s dataset writer rather than Spark's built-in writer.  This allows
# us to inject the ``geo`` metadata before writing.
# (removed) driver toPandas conversion
# Embed geo metadata under the 'geo' key in the schema metadata for GeoParquet compliance
pass  # removed driver-side schema metadata injection
pass  # removed
pass  # removed

fs = pafs.S3FileSystem()
# Prepare S3 output path placing radial metrics under a dedicated subfolder.  The
# ``BUCKET_NAME`` does not include the ``s3://`` scheme; ``write_dataset_with_retry``
# expects this style of path for ``pyarrow``.
root_path = f"{BUCKET_NAME}/{PARQUET_PREFIX}/radial_metrics/"
# Replace driver-side write with executor-side, per-partition writer
# 1) Build ISO and encoded timestamps for naming/partitioning
radial_write_df = radial_df.withColumn(
    "ts_iso", F.date_format(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss")
).withColumn(
    "ts_enc", F.regexp_replace(F.col("ts_iso"), ":", "%3A")
)
# 2) Broadcast small constants
site_code_global = header_df.select("site").first()["site"]
bc_site = sc.broadcast(site_code_global)
bc_geo = sc.broadcast(geo_metadata)
# 3) Ensure grouping keys are co-located
radial_write_df = radial_write_df.repartition("pos_bragg", "ts_enc")

def _write_radial_partition(rows_iter):
    import json as _json
    import copy as _copy
    from collections import defaultdict
    import shapely.wkb as _wkb
    fs_local = pafs.S3FileSystem()
    grouped = defaultdict(list)
    for r in rows_iter:
        d = r.asDict(recursive=False)
        grouped[(d.get("pos_bragg"), d.get("ts_enc"), d.get("ts_iso"))].append(d)
    for (pos, ts_enc, ts_iso), items in grouped.items():
        if not items:
            continue
        pdf = pd.DataFrame(items)
        # Drop helpers and set encoded partition timestamp as the column value
        if "ts_iso" in pdf.columns:
            pdf.drop(columns=["ts_iso"], inplace=True)
        if "ts_enc" in pdf.columns:
            pdf["timestamp"] = ts_enc
            pdf.drop(columns=["ts_enc"], inplace=True)
        tbl = pa.Table.from_pandas(pdf, preserve_index=False)
        # Compute bbox for this file from WKB point geometries
        minx = float("inf"); miny = float("inf"); maxx = float("-inf"); maxy = float("-inf")
        for gbytes in pdf.get("geometry", []):
            if gbytes is None:
                continue
            try:
                bxmin, bymin, bxmax, bymax = _wkb.loads(gbytes).bounds
                if bxmin < minx: minx = bxmin
                if bymin < miny: miny = bymin
                if bxmax > maxx: maxx = bxmax
                if bymax > maxy: maxy = bymax
            except Exception:
                continue
        geo_local = _copy.deepcopy(bc_geo.value)
        if minx != float("inf"):
            geo_local["columns"]["geometry"]["bbox"] = [minx, miny, maxx, maxy]
        meta = dict(tbl.schema.metadata or {})
        meta[b"geo"] = _json.dumps(geo_local).encode("utf-8")
        tbl = tbl.replace_schema_metadata(meta)
        item_id = f"{bc_site.value}_{ts_iso}".replace(" ", "T")
        key = f"{BUCKET_NAME}/{PARQUET_PREFIX}/radial_metrics/pos_bragg={pos}/timestamp={ts_enc}/{item_id}_0.parquet"
        with fs_local.open_output_stream(key) as out:
            pq.write_table(tbl, out)

radial_write_df.rdd.foreachPartition(_write_radial_partition)

# Compose STAC sidecar feature using PySTAC
# Use first record to seed base item (will be cloned per-timestamp below)
site_rec = header_df.select("site", "timestamp").first()
site_code = site_rec["site"]
timestamp_iso = site_rec["timestamp"].strftime("%Y-%m-%dT%H:%M:%S")
minx, miny, maxx, maxy = bbox
geom = box(minx, miny, maxx, maxy)
item_id = f"{site_code}_{timestamp_iso}".replace(" ", "T")
dt = datetime.strptime(timestamp_iso, "%Y-%m-%dT%H:%M:%S")
item = pystac.Item(
    id=item_id,
    geometry=mapping(geom),
    bbox=[minx, miny, maxx, maxy],
    datetime=dt,
    properties={
        "hf_site:code": site_code,
        "hf_site:location": HF_SITE_LOCATION,
        "radial_metrics:filters": RADIAL_FILTERS,
    },
    collection=collection_id,
)
TableExtension.add_to(item)
item_ext = TableExtension.ext(item)
item_ext.primary_geometry = "geometry"
columns = []
# Derive column list from the current radial_df (after prior select/drop)
radial_cols_for_stac = list(radial_df.columns)
if "LOND" in radial_cols_for_stac:
    radial_cols_for_stac = [c for c in radial_cols_for_stac if c not in ("LOND", "LATD")]
for col in radial_cols_for_stac:
    desc = TABLE_COLUMNS_DESCRIPTIONS.get(col, "")
    if col == "geometry":
        col_type = "binary"
    elif col == "rowid" or col in int_cols_radial:
        col_type = "integer"
    elif col in double_cols_radial or col == "Pwr":
        col_type = "number"
    elif col == "timestamp":
        col_type = "datetime"
    else:
        col_type = "string"
    columns.append(Column({"name": col, "description": desc, "type": col_type}))
item_ext.columns = columns
for key, val in extra_properties.items():
    if key not in item.properties:
        item.properties[key] = val
item.add_asset(
    "neg_bragg_peak",
    pystac.Asset(
        href=f"../../../radial_metrics/pos_bragg=0/timestamp={timestamp_iso.replace(':','%3A')}/{item_id}_0.parquet",
        media_type=pystac.MediaType.PARQUET,
        roles=["data"],
        title="Radial Metrics - Negative Bragg Peak",
    ),
)
item.add_asset(
    "pos_bragg_peak",
    pystac.Asset(
        href=f"../../../radial_metrics/pos_bragg=1/timestamp={timestamp_iso.replace(':','%3A')}/{item_id}_0.parquet",
        media_type=pystac.MediaType.PARQUET,
        roles=["data"],
        title="Radial Metrics - Positive Bragg Peak",
    ),
)
item.add_link(
    pystac.Link(
        rel="collection",
        target="../../collection.json",
        media_type="application/json",
        title=collection_id,
    )
)
# Validate base item structure before cloning, with detailed error output
try:
    item.validate()
except Exception as e:
    # Aggregate base-item validation errors into one message to ensure CloudWatch captures all lines
    # Emit entire error block as a single line to avoid CloudWatch truncation
    parts = [f"ERROR: Base item validation failed for item ID {item.id}: {e}"]
    if hasattr(e, 'errors'):
        parts += [str(err) for err in e.errors]
    parts += traceback.format_exc().splitlines()
    print(" | ".join(parts), file=sys.stdout)
    raise
# Prepare a lookup for PatternUUID values keyed by (site, timestamp)
pattern_map = {
    (row["site"], row["timestamp"]): row["metavalue"]
    for row in header_df.filter(F.col("metakey") == "PatternUUID")
                         .select("site", "timestamp", "metavalue")
                         .collect()
}

# Write STAC sidecar JSON into S3 alongside the parquet partitions.  Each
# distinct ``(site, timestamp)`` pair becomes its own STAC Item.  Items are stored
# directly under the provided prefix to simplify catalog layout.
stac_dir = f"s3://{BUCKET_NAME}/{PARQUET_PREFIX}/{collection_id}/items"
# Use a PySTAC I/O backend backed by pyarrow for S3 reads/writes so that STAC
# JSON can be written directly to S3 paths (PySTAC defaults to local FS I/O).
s3_io = PyarrowS3IO()
# Pre-create subcatalogs; we will add item links during streaming loop
radial_catalog = pystac.Catalog(
    id="radial_metrics",
    description=f"Radial metrics items for collection {collection_id}",
    title="Radial Metrics Items",
)
header_catalog = pystac.Catalog(
    id="header",
    description=f"Header items for collection {collection_id}",
    title="Header Items",
)
rng_catalog = pystac.Catalog(
    id="rng_info",
    description=f"Range info items for collection {collection_id}",
    title="Range Info Items",
)

# Configure limited parallelism for STAC item writes
STAC_MAX_WORKERS = int(os.environ.get("STAC_MAX_WORKERS", "8"))

def _save_stac_with_retry(obj, href, stac_io, *, validate=False, retries=5, backoff=2):
    last_exc = None
    for attempt in range(1, retries + 1):
        try:
            obj.save_object(include_self_link=False, dest_href=href, stac_io=stac_io)
            if validate:
                obj.validate()
            return
        except Exception as e:
            last_exc = e
            msg = str(e)
            if attempt < retries and any(t in msg for t in ("SLOW_DOWN", "SlowDown", "Throttling", "RequestTimeout", "Timeout")):
                time.sleep(backoff * (2 ** (attempt - 1)))
                continue
            break
    raise last_exc

# Collect the list of unique site/timestamp combinations to iterate over.  We
# sort by timestamp so navigation links (prev/next) can be established easily.
# Iterate only over timestamps that actually have radial data after filters
radial_ts_df = radial_df.select("timestamp").distinct()
records_iter = (
    header_df.select("site", "timestamp").distinct()
    .join(radial_ts_df, ["timestamp"], "inner")
    .sort("timestamp")
    .toLocalIterator()
)
_pool = ThreadPoolExecutor(max_workers=STAC_MAX_WORKERS)
_futures = []
for rec in records_iter:
    site_code = rec["site"]
    timestamp_iso = rec["timestamp"].strftime("%Y-%m-%dT%H:%M:%S")
    item_id = f"{site_code}_{timestamp_iso}".replace(" ", "T")

    # -------- RADIAL_METRICS ITEM --------
    # Start with a template item that already contains asset and table metadata,
    # then clone it for the current timestamp.  This avoids repeating lengthy
    # setup code for each item.
    item_copy = item.clone()
    item_copy.id = item_id
    item_copy.datetime = datetime.strptime(timestamp_iso, "%Y-%m-%dT%H:%M:%S")
    item_copy.properties["hf_site:code"] = site_code
    item_copy.properties["hf_site:location"] = HF_SITE_LOCATION
    pattern_val = pattern_map.get((site_code, rec["timestamp"]))
    if pattern_val is not None:
        item_copy.properties["pattern_uui"] = pattern_val
    ts_bbox = bbox_map.get(rec["timestamp"], bbox)
    minx, miny, maxx, maxy = ts_bbox
    item_copy.bbox = [minx, miny, maxx, maxy]
    item_copy.geometry = mapping(box(minx, miny, maxx, maxy))
    item_copy_ext = TableExtension.ext(item_copy)
    item_copy_ext.columns = columns
    item_copy_ext.row_count = row_count_map.get(rec["timestamp"], 0)
    for pos in (0, 1):
        key = "pos_bragg_peak" if pos == 1 else "neg_bragg_peak"
        href = f"../../../radial_metrics/pos_bragg={pos}/timestamp={timestamp_iso.replace(':','%3A')}/{item_id}_0.parquet"
        item_copy.assets[key].href = href

    # Cross-links to header and range info items and navigation links
    item_copy.add_link(
        pystac.Link(
            rel="describedby",
            target=f"../header/header_{item_id}.json",
            media_type="application/geo+json",
            title=f"header_{item_id}",
        )
    )
    item_copy.add_link(
        pystac.Link(
            rel="related",
            target=f"../rng_info/rng_info_{item_id}.json",
            media_type="application/geo+json",
            title=f"rng_info_{item_id}",
        )
    )
    # No prev/next links to reduce per-item work
    # Schedule save (with optional validation) in thread pool
    _futures.append(
        _pool.submit(
            _save_stac_with_retry,
            item_copy,
            f"{stac_dir}/radial_metrics/radial_metrics_{item_id}.json",
            s3_io,
            validate=False,
        )
    )
    # Add catalog links as we go (streaming)
    radial_catalog.add_link(
        pystac.Link(
            rel="item",
            target=f"radial_metrics_{item_id}.json",
            media_type="application/geo+json",
            title=f"radial_metrics_{item_id}",
        )
    )

    # ----------------------- HEADER ITEM -----------------------
    header_item = pystac.Item(
        id=f"header_{item_id}",
        geometry=mapping(Point(SITE_LONGITUDE, SITE_LATITUDE)),
        bbox=[SITE_LONGITUDE, SITE_LATITUDE, SITE_LONGITUDE, SITE_LATITUDE],
        datetime=datetime.strptime(timestamp_iso, "%Y-%m-%dT%H:%M:%S"),
        properties={
            "hf_site:code": site_code,
            "hf_site:location": HF_SITE_LOCATION,
        },
        collection=collection_id,
    )
    TableExtension.add_to(header_item)
    header_ext = TableExtension.ext(header_item)
    header_ext.primary_geometry = "geometry"
    header_ext.columns = header_columns_template.copy()
    header_ext.row_count = header_row_count_map.get(rec["timestamp"], 0)
    for key, val in extra_properties.items():
        if key not in header_item.properties:
            header_item.properties[key] = val
    header_item.add_asset(
        "header",
        pystac.Asset(
        href=f"../../../header/timestamp={timestamp_iso.replace(':','%3A')}/{item_id}_0.parquet",
            media_type=pystac.MediaType.PARQUET,
            roles=["data"],
            title="LLUV Header",
            description="LLUV file header",
        ),
    )
    header_item.add_link(
        pystac.Link(
            rel="collection",
            target="../../collection.json",
            media_type="application/json",
            title=collection_id,
        )
    )
    header_item.add_link(
        pystac.Link(
            rel="describes",
            target=f"../radial_metrics/radial_metrics_{item_id}.json",
            media_type="application/geo+json",
            title=f"radial_metrics_{item_id}",
        )
    )
    header_href = f"{stac_dir}/header/header_{item_id}.json"
    _futures.append(_pool.submit(_save_stac_with_retry, header_item, header_href, s3_io, validate=False))
    header_catalog.add_link(
        pystac.Link(
            rel="item",
            target=f"header_{item_id}.json",
            media_type="application/geo+json",
            title=f"header_{item_id}",
        )
    )

    # ----------------------- RNG_INFO ITEM -----------------------
    ts_bbox = bbox_map.get(rec["timestamp"], bbox)
    minx, miny, maxx, maxy = ts_bbox
    rng_item = pystac.Item(
        id=f"rng_info_{item_id}",
        geometry=mapping(box(minx, miny, maxx, maxy)),
        bbox=[minx, miny, maxx, maxy],
        datetime=datetime.strptime(timestamp_iso, "%Y-%m-%dT%H:%M:%S"),
        properties={
            "hf_site:code": site_code,
            "hf_site:location": HF_SITE_LOCATION,
        },
        collection=collection_id,
    )
    TableExtension.add_to(rng_item)
    rng_ext = TableExtension.ext(rng_item)
    rng_ext.primary_geometry = "geometry"
    rng_ext.columns = rng_columns_template.copy()
    rng_ext.row_count = rng_row_count_map.get(rec["timestamp"], 0)
    for key, val in extra_properties.items():
        if key not in rng_item.properties:
            rng_item.properties[key] = val
    rng_item.add_asset(
        "rng_info",
        pystac.Asset(
        href=f"../../../rng_info/timestamp={timestamp_iso.replace(':','%3A')}/{item_id}_0.parquet",
            media_type=pystac.MediaType.PARQUET,
            roles=["data"],
            title="Range Info",
            description="Radial metrics stats summary by range cell",
        ),
    )
    rng_item.add_link(
        pystac.Link(
            rel="collection",
            target="../../collection.json",
            media_type="application/json",
            title=collection_id,
        )
    )
    rng_item.add_link(
        pystac.Link(
            rel="related",
            target=f"../radial_metrics/radial_metrics_{item_id}.json",
            media_type="application/geo+json",
            title=f"radial_metrics_{item_id}",
        )
    )
    rng_href = f"{stac_dir}/rng_info/rng_info_{item_id}.json"
    _futures.append(_pool.submit(_save_stac_with_retry, rng_item, rng_href, s3_io, validate=False))
    rng_catalog.add_link(
        pystac.Link(
            rel="item",
            target=f"rng_info_{item_id}.json",
            media_type="application/geo+json",
            title=f"rng_info_{item_id}",
        )
    )

# Ensure all item writes completed before writing catalogs/collection
for _f in as_completed(_futures):
    _f.result()
_pool.shutdown(wait=True)

# Create subcatalogs grouping items by type for easier navigation
radial_catalog.save_object(include_self_link=False, dest_href=f"{stac_dir}/radial_metrics/catalog.json", stac_io=s3_io)
header_catalog.save_object(include_self_link=False, dest_href=f"{stac_dir}/header/catalog.json", stac_io=s3_io)
rng_catalog.save_object(include_self_link=False, dest_href=f"{stac_dir}/rng_info/catalog.json", stac_io=s3_io)

radial_catalog.validate()
header_catalog.validate()
rng_catalog.validate()

# Generate STAC collection metadata JSON at collection root using PySTAC
spatial_extent = pystac.SpatialExtent([
    [
        min(b[0] for b in bbox_map.values()),
        min(b[1] for b in bbox_map.values()),
        max(b[2] for b in bbox_map.values()),
        max(b[3] for b in bbox_map.values()),
    ]
])
temporal_extent = pystac.TemporalExtent([
    [
        datetime.strptime(start_iso, "%Y-%m-%dT%H:%M:%S"),
        datetime.strptime(end_iso, "%Y-%m-%dT%H:%M:%S"),
    ]
])
collection = pystac.Collection(
    id=collection_props.get("id", collection_id),
    title=collection_props.get("title", f"{collection_props.get('id', collection_id)} - Radial Metrics"),
    description=collection_props.get(
        "description",
        f"Radial Metrics for station {site_code} from {start_iso}Z to {end_iso}Z within bounding box {bbox}.",
    ),
    license=collection_props.get("license", "GPL-3.0"),
    keywords=collection_props.get(
        "keywords", ["HF-Radar", "Radial Metrics", collection_id.split("_")[0]]
    ),
    extent=pystac.Extent(spatial_extent, temporal_extent),
)
TableExtension.add_to(collection)
coll_ext = TableExtension.ext(collection)
coll_ext.tables = [
    Table({"name": "radial_metrics", "description": f"Radial metrics for station {site_code}"}).to_dict(),
    Table({"name": "header", "description": f"Header metadata for station {site_code}"}).to_dict(),
    Table({"name": "rng_info", "description": f"Range info for station {site_code}"}).to_dict(),
]
pattern_values = sorted({v for v in pattern_map.values() if v is not None})
collection.extra_fields["pattern_uui"] = collection_props.get("pattern_uui", pattern_values)
collection.extra_fields["hf_site:location"] = HF_SITE_LOCATION
collection.extra_fields["radial_metrics:filters"] = RADIAL_FILTERS
for key, val in collection_props.items():
    if key not in collection.extra_fields and key not in {"id", "title", "description", "license", "keywords"}:
        collection.extra_fields[key] = val
# Link subcatalogs instead of individual items
collection.add_link(
    pystac.Link(
        rel="child",
        target="items/radial_metrics/catalog.json",
        media_type="application/json",
        title="Radial Metrics Items",
    )
)
collection.add_link(
    pystac.Link(
        rel="child",
        target="items/header/catalog.json",
        media_type="application/json",
        title="Header Items",
    )
)
collection.add_link(
    pystac.Link(
        rel="child",
        target="items/rng_info/catalog.json",
        media_type="application/json",
        title="Range Info Items",
    )
)
# Location of the STAC collection metadata within the provided prefix
coll_href = f"s3://{BUCKET_NAME}/{PARQUET_PREFIX}/{collection_id}/collection.json"
try:
    collection.save_object(
        include_self_link=False,
        dest_href=coll_href,
        stac_io=s3_io,
    )
except Exception as e:
    raise e.__class__(
        f"Failed to save STAC collection '{collection.id}': {e}"
    ) from e
# Ensure the collection metadata is valid after persisting, with detailed error output
try:
    collection.validate()
except Exception as e:
    # Emit entire collection error as a single line
    parts = [f"ERROR: Collection validation failed for collection ID {collection.id}: {e}"]
    if hasattr(e, 'errors'):
        parts += [str(err) for err in e.errors]
    parts += traceback.format_exc().splitlines()
    print(" | ".join(parts), file=sys.stdout)
    raise e.__class__(
        f"Validation failed for STAC collection '{collection.id}': {e}"
    ) from e
# Prepare deterministic basename template using first record information
site_rec = header_df.select("site", "timestamp").first()
site_code = site_rec["site"]
timestamp_iso = site_rec["timestamp"].strftime("%Y-%m-%dT%H:%M:%S")
item_id = f"{site_code}_{timestamp_iso}".replace(" ", "T")

# ----------------------- RNG INFO PARQUET WRITE -----------------------
# Prepare encoded/ISO timestamps and write per-partition with GeoParquet metadata
rng_write_df = rng_df.withColumn(
    "ts_iso", F.date_format(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss")
).withColumn(
    "ts_enc", F.regexp_replace(F.col("ts_iso"), ":", "%3A")
).select(
    "rowid", "SPRC", "RNGC", "NF01", "NF02", "NF03",
    "ALM1", "ALM2", "ALM3", "ALM4", "NVSC", "NVDC", "NVAC",
    "geometry", "timestamp", "ts_iso", "ts_enc"
)
rng_write_df = rng_write_df.repartition("ts_enc")
rng_geo = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {
        "geometry": {
            "encoding": "WKB",
            "geometry_types": ["Polygon"],
            "crs": CRS84,
            "bbox": bbox,
            "orientation": "counterclockwise",
            "edges": "spherical",
        }
    },
}
bc_rng_geo = sc.broadcast(rng_geo)

def _write_rng_partition(rows_iter):
    import json as _json
    import copy as _copy
    from collections import defaultdict
    import shapely.wkb as _wkb
    fs_local = pafs.S3FileSystem()
    grouped = defaultdict(list)
    for r in rows_iter:
        d = r.asDict(recursive=False)
        grouped[(d.get("ts_enc"), d.get("ts_iso"))].append(d)
    for (ts_enc, ts_iso), items in grouped.items():
        if not items:
            continue
        pdf = pd.DataFrame(items)
        # set encoded timestamp into column and drop helpers
        if "ts_iso" in pdf.columns:
            pdf.drop(columns=["ts_iso"], inplace=True)
        if "ts_enc" in pdf.columns:
            pdf["timestamp"] = ts_enc
            pdf.drop(columns=["ts_enc"], inplace=True)
        tbl = pa.Table.from_pandas(pdf, preserve_index=False)
        # Compute bbox for this file from MultiLineString WKB geometries
        minx = float("inf"); miny = float("inf"); maxx = float("-inf"); maxy = float("-inf")
        for gbytes in pdf.get("geometry", []):
            if gbytes is None:
                continue
            try:
                bxmin, bymin, bxmax, bymax = _wkb.loads(gbytes).bounds
                if bxmin < minx: minx = bxmin
                if bymin < miny: miny = bymin
                if bxmax > maxx: maxx = bxmax
                if bymax > maxy: maxy = bymax
            except Exception:
                continue
        geo_local = _copy.deepcopy(bc_rng_geo.value)
        if minx != float("inf"):
            geo_local["columns"]["geometry"]["bbox"] = [minx, miny, maxx, maxy]
        meta = dict(tbl.schema.metadata or {})
        meta[b"geo"] = _json.dumps(geo_local).encode("utf-8")
        tbl = tbl.replace_schema_metadata(meta)
        item_id = f"{bc_site.value}_{ts_iso}".replace(" ", "T")
        key = f"{BUCKET_NAME}/{PARQUET_PREFIX}/rng_info/timestamp={ts_enc}/{item_id}_0.parquet"
        with fs_local.open_output_stream(key) as out:
            pq.write_table(tbl, out)

rng_write_df.rdd.foreachPartition(_write_rng_partition)

# ----------------------- HEADER PARQUET WRITE -----------------------
# Select final columns and format timestamp for partitioning. We apply the same
# percent-encoding of ":" to ensure consistent partition directory names.
header_out_df = header_df.select(
    "rowid", "timestamp", "metakey", "metavalue", "geometry"
).withColumn(
    "timestamp",
    F.regexp_replace(
        F.date_format(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss"),
        ":",
        "%3A",
    ),
)

# Convert to GeoParquet per-partition for header
header_bbox = [SITE_LONGITUDE, SITE_LATITUDE, SITE_LONGITUDE, SITE_LATITUDE]
header_geo = {
    "version": "1.1.0",
    "primary_column": "geometry",
    "columns": {
        "geometry": {
            "encoding": "WKB",
            "geometry_types": ["Point"],
            "crs": CRS84,
            "bbox": header_bbox,
            "orientation": "counterclockwise",
            "edges": "spherical",
        }
    },
}
bc_header_geo = sc.broadcast(header_geo)

header_write_df = header_df.select(
    "rowid", "metakey", "metavalue", "geometry", "timestamp"
).withColumn(
    "ts_iso", F.date_format(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss")
).withColumn(
    "ts_enc", F.regexp_replace(F.col("ts_iso"), ":", "%3A")
).repartition("ts_enc")

def _write_header_partition(rows_iter):
    import json as _json
    from collections import defaultdict
    fs_local = pafs.S3FileSystem()
    grouped = defaultdict(list)
    for r in rows_iter:
        d = r.asDict(recursive=False)
        grouped[(d.get("ts_enc"), d.get("ts_iso"))].append(d)
    for (ts_enc, ts_iso), items in grouped.items():
        if not items:
            continue
        pdf = pd.DataFrame(items)
        # Drop helpers; 'timestamp' already encoded in header_out_df
        for c in ("ts_iso", "ts_enc"):
            if c in pdf.columns:
                pdf.drop(columns=[c], inplace=True)
        tbl = pa.Table.from_pandas(pdf, preserve_index=False)
        meta = dict(tbl.schema.metadata or {})
        meta[b"geo"] = _json.dumps(bc_header_geo.value).encode("utf-8")
        tbl = tbl.replace_schema_metadata(meta)
        item_id = f"{bc_site.value}_{ts_iso}".replace(" ", "T")
        key = f"{BUCKET_NAME}/{PARQUET_PREFIX}/header/timestamp={ts_enc}/{item_id}_0.parquet"
        with fs_local.open_output_stream(key) as out:
            pq.write_table(tbl, out)

header_write_df.rdd.foreachPartition(_write_header_partition)

# Finalize the Glue job
job.commit()
