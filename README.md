# hf_radial_metrics_aws_ingestion
Ingestion of HF-Radar Radial Metrics in AWS

# HF-Radar LLUV ingestion

## Table of Contents
- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [Usage summary](#usage-summary)
- [Examples](#examples)
- [Troubleshooting](#troubleshooting)
- [Implementation Details: HF-Radar LLUV ingestion](#implementation-details-hf-radar-lluv-ingestion)
- [Athena table schemas](#athena-table-schemas)
- [Detailed options for ingest_hf.sh](#detailed-options-for-ingest_hfsh)

**Overview**

This section describes the ingestion of HF‑Radar LLUV radial metrics into AWS data stores via two client scripts that orchestrate AWS services:
- `scripts/ingestion/ingest_hf.sh` launches an AWS Glue PySpark job to read raw LLUV files from S3, convert them to Parquet with WKB geometry, and register the `header`, `radial_metrics`, and `rng_info` tables in AWS Athena.
- `scripts/ingestion/create_site_stats_table.sh` runs AWS Athena CTAS queries to create or replace the `site_stats` table on S3, defining longitude, latitude, and WKB geometry based on provided site coordinates.

**Note:** No heavy data processing runs locally; both scripts invoke AWS Glue and Athena in the cloud.

## Prerequisites

- AWS CLI v2 configured with appropriate permissions for S3 and Athena/Glue.
- `jq` installed on your PATH.
- Python 3.7+ with required packages: `pyarrow`, `shapely`.

## Usage summary

| Script                                      | Description                                               |
|---------------------------------------------|-----------------------------------------------------------|
| `ingest_hf.sh`                              | Invoke AWS Glue PySpark job to convert raw LLUV on S3 to Parquet (with WKB geometry) and register Athena tables `header`, `radial_metrics`, and `rng_info`. |
| `create_site_stats_table.sh`                | Execute AWS Athena CTAS to create or replace the `site_stats` table on S3, defining longitude, latitude, and WKB geometry.  |

## Examples
```bash
# Basic HF-Radar LLUV ingestion to Parquet and Athena
scripts/ingestion/ingest_hf.sh \
  --input-dir /data/lluv/raw \
  --output-prefix s3://mybucket/lluv/parquet \
  --database hf_wind_db \
  --table radial_metrics \
  --region us-west-2

# Create site statistics table with geometry
scripts/ingestion/create_site_stats_table.sh \
  --profile default \
  --database hf_wind_db \
  --site-latitude 37.77 \
  --site-longitude -122.41 \
  --output-location s3://mybucket/lluv/site_stats \
  --table-location s3://mybucket/lluv/site_stats_table
```

## Troubleshooting

If you encounter failures during ingestion or table creation, examine the log files generated in the working directory (e.g., `ingest_hf.sh.log` or `create_site_stats_table.sh.log`) and verify that:

- AWS credentials and permissions are correctly configured.
- Input paths and S3 prefixes are valid.
- Required Python modules (`shapely`, `pyarrow`) are installed and importable.

## Implementation Details: HF-Radar LLUV ingestion

The ingestion workflow proceeds through three main steps, all orchestrated in AWS:

1. **Auto-provisioning AWS resources (IAM & Glue job definition)**

`ingest_hf.sh` creates or refreshes the required AWS infrastructure before ETL execution:
- **AWS Glue service role** (`AWSGlueServiceRole-HFINGEST`)
  - On `--refresh-role=true`, deletes and re-creates the role and its inline policies.
  - Configures a trust policy for `glue.amazonaws.com`.
  - Attaches inline S3 access policy (`GlueS3Access`) for GetObject/PutObject/DeleteObject/ListBucket on the target bucket/prefix.
  - Attaches inline CloudWatch Logs policy (`GlueCloudWatchLogsAccess`) when `--enable-cloudwatch-logs=true`, to enable log group/stream creation and publishing.

2. **Raw LLUV Parquet conversion (AWS Glue)** (`ingest_hf.sh`):
   - Uploads `parse_lluv_to_parquet_radial_metrics.py` to S3, creates or updates an AWS Glue ETL job, and runs it to process LLUV files.
   - The Glue job reads raw LLUV files from the specified S3 prefix, converts LOND/LATD columns into a WKB `geometry` column via a Shapely UDF, and writes partitioned Parquet output for header, radial_metrics, and rng_info data.
   - After the job completes, the script issues Athena DDL to create or update external tables `header`, `radial_metrics`, and `rng_info` over the respective Parquet locations and runs `MSCK REPAIR TABLE` to sync partitions.
   - Finally, it executes sample SELECT queries on each table to verify data availability.

3. **Site statistics table (AWS Athena CTAS)** (`create_site_stats_table.sh`):
   - Creates or replaces the Athena table `site_stats` in the specified database.
   - Defines columns `longitude` and `latitude` from the provided `--site-longitude` and `--site-latitude` parameters, and computes a `geometry` POINT WKB via ST_Point/ST_AsBinary.
   - Executes a CTAS query to write Parquet files to the specified S3 table location.

Refer to each script’s `--help` output for detailed arguments and options.

### Athena table schemas

The `ingest_hf.sh` script creates or updates the following Athena tables in the target database (`$DB_NAME`):

#### `header`
- Records each metadata entry from the LLUV file header (lines beginning with `%`), excluding the Site and TimeStamp fields.
- For each LLUV file, the `%Site` and `%TimeStamp` header values are parsed to extract the timestamp context for all metadata rows.
- Columns:
  - `rowid` BIGINT: unique identifier for each metadata row (Spark `monotonically_increasing_id()`).
  - `timestamp` TIMESTAMP: ISO timestamp parsed from the `%TimeStamp` header field.
  - `metakey` STRING: metadata key name (header field name).
  - `metavalue` STRING: metadata value (header field value).
- Stored as Parquet at `s3://$BUCKET_NAME/$PARQUET_PREFIX/header/`

#### `radial_metrics`
- Columns:
  - `rowid` BIGINT
  - `LOND` DOUBLE
  - `LATD` DOUBLE
  - `SPRC` INT
  - `SPDC` INT
  - `RNGE` DOUBLE
  - `BEAR` DOUBLE
  - `Pwr` DOUBLE
  - `geometry` BINARY
- Partitioned by: `Pos_Bragg` INT, `timestamp` TIMESTAMP  
- Stored as Parquet at `s3://$BUCKET_NAME/$PARQUET_PREFIX/radial_metrics/`

#### `rng_info`
- Columns:
  - `rowid` BIGINT
  - `timestamp` TIMESTAMP
  - `SPRC` INT
  - `RNGC` DOUBLE
  - `NF01` DOUBLE
  - `NF02` DOUBLE
  - `NF03` DOUBLE
  - `ALM1` DOUBLE
  - `ALM2` DOUBLE
  - `ALM3` DOUBLE
  - `ALM4` DOUBLE
  - `NVSC` INT
  - `NVDC` INT
  - `NVAC` INT
- Stored as Parquet at `s3://$BUCKET_NAME/$PARQUET_PREFIX/rng_info/`

### Detailed options for ingest_hf.sh

- **Filtering parameters**  
- `--max-range <n>`: include only records with RNGE ≤ n.  
- `--bear-values <r1-r2;...>`: filter records whose BEAR value falls within any of the specified semicolon‑separated angular ranges (e.g. `30-60;120-150`).

- **Append vs overwrite mode**  
- The `--append-mode` flag controls whether new Parquet files are appended to existing data (`true`) or the destination prefix is cleared before writing (`false`).

- **Execution flags**  
- `--refresh-database`: recreate the Athena database before table creation.  
- `--parquet-conversion`: enable or disable the Parquet conversion phase.  
- `--enable-cloudwatch-logs`: enable CloudWatch logging for the AWS Glue job.  
- `--refresh-role`: refresh the AWS Glue service role.

- **Input prefix normalization**  
- If `--input-prefix` does not contain a wildcard (`*`), the script appends `/*` to target all LLUV files under the given S3 prefix.

- **Dependencies**  
- GNU `getopt` for long‑option parsing.  
- Bash 4+ (for `${BASH_SOURCE[0]}` usage).  
- `jq` for JSON parsing of Athena query status.

- **Glue/PySpark job invocation**  
- The script launches an AWS Glue PySpark job that executes `parse_lluv_to_parquet_radial_metrics.py`.  
- This job applies a Shapely UDF to convert LOND/LATD into a WKB `geometry` column and writes partitioned Parquet output to the specified S3 prefix.


---

## Acknowledgements

This work has been funded by the HF-EOLUS project (TED2021-129551B-I00), financed by MICIU/AEI /10.13039/501100011033 and by the European Union NextGenerationEU/PRTR - BDNS 598843 - Component 17 - Investment I3. Members of the Marine Research Centre (CIM) of the University of Vigo have participated in the development of this repository.



## Disclaimer

This software is provided "as is", without warranty of any kind, express or implied, including but not limited to the warranties of merchantability, fitness for a particular purpose, and noninfringement. In no event shall the authors or copyright holders be liable for any claim, damages, or other liability, whether in an action of contract, tort, or otherwise, arising from, out of, or in connection with the software or the use or other dealings in the software.

---
<p align="center">
  <a href="https://next-generation-eu.europa.eu/">
    <img src="logos/EN_Funded_by_the_European_Union_RGB_POS.png" alt="Funded by the European Union" height="80"/>
  </a>
  <a href="https://planderecuperacion.gob.es/">
    <img src="logos/LOGO%20COLOR.png" alt="Logo Color" height="80"/>
  </a>
  <a href="https://www.aei.gob.es/">
    <img src="logos/logo_aei.png" alt="AEI Logo" height="80"/>
  </a>
  <a href="https://www.ciencia.gob.es/">
    <img src="logos/MCIU_header.svg" alt="MCIU Header" height="80"/>
  </a>
  <a href="https://cim.uvigo.gal">
    <img src="logos/Logotipo_CIM_original.png" alt="CIM logo" height="80"/>
  </a>
  <a href="https://www.iim.csic.es/">
    <img src="logos/IIM.svg" alt="IIM logo" height="80"/>
  </a>

  
</p>