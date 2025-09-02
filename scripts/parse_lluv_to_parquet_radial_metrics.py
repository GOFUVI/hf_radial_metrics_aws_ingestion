#!/usr/bin/env python3
"""AWS Glue job: parse LLUV radial metrics into GeoParquet.

Overview
--------
This script ingests LLUV-formatted radial metrics text files from an S3 prefix,
parses them into three Spark DataFrames (header metadata, radial metrics, and
range info), applies optional filters, and writes the results to S3 as
partitioned Parquet/GeoParquet datasets that are queryable by Amazon Athena.
STAC catalog generation has been externalized to a separate script.

Pipeline stages (high-level)
----------------------------
1) Read: Load raw LLUV files from S3 as whole texts.
2) Parse: Convert text to header/radial/rng_info rows using ``lluv_parser``.
3) Spark DF: Cast types, add row IDs and geometries, enrich with header values.
4) Filter: Apply optional ``MAX_RANGE`` and bearing ranges to radial metrics.
5) Geometry: Build point geometry for radial metrics and multiline geometry for
   range info (per timestamp and range cell) encoded as WKB.
6) Write: Persist GeoParquet for header and rng_info; Parquet for radial
   metrics (two partitions by ``pos_bragg``).

Usage (AWS Glue job parameters)
-------------------------------
- ``JOB_NAME``: Glue job name.
- ``INPUT_PREFIX``: S3 prefix to LLUV files (e.g., ``s3://bucket/.../Radial_Metrics/*``).
- ``BUCKET_NAME``: S3 bucket for output Parquet/GeoParquet.
- ``MAX_RANGE``: Optional maximum ``RNGE`` filter (float).
- ``BEAR_VALUES``: Optional comma-separated bearing intervals (e.g., ``"min-max,min2-max2"``). Default: ``"0-360"``.
- ``PARQUET_PREFIX``: Prefix under the bucket for outputs. Default: ``parquet``.
- ``COLUMNS``: Optional comma-separated list of radial metrics columns to retain.
  Defaults to ``LOND,LATD,SPRC,SPDC,Pwr,pos_bragg,RNGE,BEAR``. ``LOND`` and
  ``LATD`` are always used to compute geometry; ``pos_bragg`` is always kept for
  partitioning.
- ``SITE_LONGITUDE`` / ``SITE_LATITUDE``: Station coordinates to embed in header
  geometry.

Notes
-----
- Timestamps written to partition directories percent-encode ``:`` as ``%3A``
  to keep paths POSIX/S3-friendly and deterministic.
- Geometries are stored as WKB (binary) to comply with GeoParquet 1.1.0.
"""
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from pyspark.context import SparkContext
import pyspark.sql.functions as F
from pyspark.sql.types import BinaryType
from shapely.geometry import Point, box
import shapely.wkb as wkb
import json
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.fs as pafs
from awsglue.job import Job
import pandas as pd
from lluv_parser import parse_lluv_file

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

# Determine the prefix under which Parquet files will be stored.  This allows
# callers to organize different runs in separate directories within the same
# bucket.
PARQUET_PREFIX = args.get("PARQUET_PREFIX")
if not PARQUET_PREFIX:
    PARQUET_PREFIX = "parquet"

# Station coordinates for header geometry.
SITE_LONGITUDE = float(args["SITE_LONGITUDE"])
SITE_LATITUDE = float(args["SITE_LATITUDE"])

# ---------------------------------------------------------------------------
# Optional column selection
# ---------------------------------------------------------------------------
COLUMNS_PARAM = args.get("COLUMNS")
if COLUMNS_PARAM:
    desired_columns = [col.strip() for col in COLUMNS_PARAM.split(",") if col.strip()]
else:
    desired_columns = None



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
        ]
        if all(_pa_exists(s3_fs, p) for p in required):
            skip_ts.append(ts_iso)
    if skip_ts:
        header_df = header_df.filter(
            ~F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss").isin(skip_ts)
        )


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

# Add deterministic unique identifier column to each DataFrame
# Use xxhash64 over key fields so the identifiers remain stable across
# multiple ingestions.  ``abs`` ensures non-negative BIGINT values.
header_df = header_df.withColumn(
    "rowid", F.abs(F.xxhash64("timestamp", "metakey"))
)
rng_df = rng_df.withColumn(
    "rowid", F.abs(F.xxhash64("timestamp", "RNGC"))
)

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
# Add geometry column as WKB representation of LOND and LATD
geometry_udf = F.udf(lambda lon, lat: wkb.dumps(Point(lon, lat)), BinaryType())
radial_df = radial_df.withColumn("geometry", geometry_udf(F.col("LOND"), F.col("LATD")))
# Generate stable rowid from timestamp, geometry, pos_bragg, and SPDC when present
hash_cols = ["timestamp", "geometry", "pos_bragg"]
if "SPDC" in radial_df.columns:
    hash_cols.append("SPDC")
radial_df = radial_df.withColumn("rowid", F.abs(F.xxhash64(*hash_cols)))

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


# Select required columns for radial_metrics (optionally filtered by user)
if desired_columns is not None:
    # ensure LOND, LATD, SPRC, pos_bragg, RNGE, and BEAR present for geometry computation, filtering, and partitioning
    pre_geom_cols = list(dict.fromkeys(desired_columns + ["LOND", "LATD", "SPRC", "pos_bragg", "RNGE", "BEAR"]))
    radial_df = radial_df.select("rowid", "timestamp", *pre_geom_cols, "geometry")
else:
    radial_df = radial_df.select(
        "rowid",
        "timestamp",
        "LOND",
        "LATD",
        "SPRC",
        "SPDC",
        "Pwr",
        "pos_bragg",
        "RNGE",
        "BEAR",
        "geometry",
    )

# STAC table column templates were removed. Column descriptions are handled
# exclusively by the external STAC generator and are not required for
# GeoParquet output.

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
