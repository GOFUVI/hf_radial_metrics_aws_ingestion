# HF-Radar Radial Metrics GeoParquet Ingestion (with STAC Catalog)

## Overview

High-frequency (HF) coastal radars measure ocean surface currents by analyzing Doppler spectra of radio echoes. **Radial Metrics** are an intermediate HF-Radar data product containing every individual echo detection (each echo's timestamp, bearing angle relative to the radar, range distance, signal strength, etc.)[\[1\]]. Traditionally, these Radial Metrics are exported in CODAR's ASCII **LLUV** format -- a human-readable text file with a header (global metadata), a table of per-echo measurements, and a range-wise summary section[\[2\]]. While LLUV files are easy to inspect, they become impractical for large-scale analysis: a single radar can produce **millions of echoes per week**, making plain text storage and processing inefficient[\[3\]].

This repository provides tools to **ingest HF-Radar radial metrics into an analysis-ready format (GeoParquet)** and organize them with a **SpatioTemporal Asset Catalog (STAC)**. The ingestion pipeline is designed for an AWS cloud environment, leveraging **AWS S3** for storage, **AWS Glue** for distributed parsing, and **AWS Athena** for serverless querying[\[4\]]. Raw LLUV files are converted into partitioned Parquet files (following the GeoParquet standard) and an accompanying STAC metadata catalog is generated to enable data discovery. In summary:

-   **GeoParquet Output:** Each ingest run produces three Parquet datasets on S3 -- one for the echo **radial metrics**, one for the **header** metadata, and one for the **range summary** -- encoded in the **GeoParquet v1.1** format (with geometries in Well-Known Binary)[\[5\]][][\[6\]]. This columnar format greatly improves storage and query efficiency for large HF-Radar datasets (compared to raw text)[\[7\]].

-   **Athena Integration:** The ingestion process registers the Parquet files as external tables in AWS Athena (one table each for radial metrics, header, and range info), so users can query the data with SQL immediately after ingestion[\[8\]][][\[9\]]. Optionally, a **site statistics** table (with the radar site's coordinates and geometry) can be created via Athena for convenience in spatial queries[\[10\]].

-   **STAC Catalog:** For each radar station's data, the pipeline creates STAC Collection and Item JSONs that describe the ingested data according to the HF-EOLUS STAC specification[\[11\]]. Each STAC Item corresponds to one time-stamped measurement interval (e.g. one 30-minute file) and links to the Parquet assets: two assets for radial metrics (separate files for the positive and negative Bragg frequency peaks) and one asset each for the header and range summary[\[12\]][][\[13\]]. The Items are grouped by station into STAC Collections (and further into station catalogs), enabling standard tools to discover and access the data by station, time, and metadata filters[\[14\]][][\[15\]].

By using open standards (**GeoParquet** for data and **STAC** for metadata), this toolkit ensures that HF-Radar metrics can be efficiently stored, queried, and integrated with other geospatial datasets. Researchers can leverage the Parquet files directly in cloud analytics platforms or via Athena, and use STAC-compatible libraries or viewers to search and retrieve radar data of interest[\[16\]][][\[17\]]. All heavy data transformation runs in the cloud; the only local requirements are some command-line tools and AWS credentials. (Note: Running AWS Glue/Athena jobs may incur cloud costs -- please monitor your usage.)

## Data Format and STAC Catalog Specifications

**GeoParquet (v1.1.0):** The Parquet files produced adhere to the OGC GeoParquet v1.1 specification[\[6\]]. Each dataset has a **geometry** column storing WKB-encoded points (with coordinates in WGS84 lon/lat)[\[18\]]. For radial echoes, each point represents the echo's geographic location (derived from the LLUV's LOND/LATD fields). We use GeoParquet metadata fields such as `geo.version = "1.1.0"`, `geo.primary_column = "geometry"`, and declare the geometry type as `Point`[\[6\]][][\[18\]]. The geometry bytes are stored in a top-level Parquet `BYTE_ARRAY` column named `geometry`, one point per row. This ensures interoperability with geospatial tools: e.g., loading the Parquet in Python (with GeoPandas) or R will automatically recognize the geometry column. Non-geometry columns include all the original measurement fields (bearing, range, signal power, etc.) and metadata keys from the header. The three output tables are:

-   `radial_metrics` -- individual echo records with fields like longitude, latitude, range (`RNGE`), bearing (`BEAR`), signal power (`Pwr`), radial velocity components (`SPRC`, `SPDC`, etc.), plus the geometry. It is partitioned by **Bragg peak** (positive/negative) and timestamp for efficient querying[\[19\]][][\[20\]].

-   `header` -- metadata rows from the LLUV header (each key--value pair becomes a row, along with the file timestamp and station ID). This allows preservation of all processing parameters and system settings per file[\[21\]].

-   `rng_info` -- range-wise summary metrics (aggregate echo counts and noise floors per range bin) for each timestamp[\[22\]].

Each Parquet dataset is stored under a separate prefix on S3 (e.g. `.../radial_metrics/`, `.../header/`, `.../rng_info/`). The Parquet schema and file organization are further detailed in the [HF-EOLUS GeoParquet specification document][][\[23\]].

**STAC Catalog:** The ingestion follows the [HF-EOLUS STAC specification] to create a static STAC catalog for the ingested data. In brief, each radar **station** is represented as a STAC **Catalog** (a folder in the catalog hierarchy)[\[24\]]. Within each station catalog, one or more STAC **Collections** group Items by data batches or date ranges (e.g., a collection for a specific operational period of the radar)[\[14\]]. Each ingest run typically produces a new Collection (if data is ingested in temporal chunks) identified by station and date range or dataset version.

For each time step (LLUV file timestamp), **three STAC Items** are created under the Collection[\[13\]][]:

-   A **Radial Metrics Item** (primary item) -- representing the main echo data for that timestamp. This Item's metadata (`properties`) includes the timestamp (`datetime`), the station ID, and other relevant attributes (e.g., applied filters). It has two Parquet file assets: one for the positive Bragg peak echoes and one for the negative peak echoes[\[25\]]. The item's `geometry` and `bbox` generally cover the radar coverage area for that time (e.g., a circle sector).

-   A **Header Item** -- representing the file's header metadata. It has one Parquet asset (the header table for that timestamp) and is linked to the Radial Metrics Item (using STAC link relations like `describedby`/`describes`)[\[26\]].

-   A **Range Info Item** -- representing the range summary data for that timestamp, with one Parquet asset (the range info table). It links to the Radial Metrics Item (e.g., via a `related` link)[\[26\]].

All three Items share the same timestamp and are cross-referenced, so a user finding a Radial Metrics Item can easily discover the corresponding header and range info data[\[27\]]. Each Collection and Item also includes the **STAC Table Extension**, which documents the schema of the Parquet data (columns, descriptions, units) in the metadata[\[14\]]. This allows users to see, for example, that `BEAR` is an angle in degrees or `Pwr` is a power in dB, without opening the files.

Once data ingestion for a station is complete (or after multiple collections have been generated), you can aggregate them into a top-level **station catalog**. The provided script `create_station_catalog.sh` will scan a station's S3 directory for all Collection JSONs and produce a `catalog.json` that indexes those collections, ensuring all links are relative for easy static hosting[\[28\]][][\[29\]]. At the very top, a root catalog can link all station catalogs if needed (not produced automatically by this repo, but following the same structure). The result is a fully browseable STAC catalog that can be opened with any STAC viewer or library -- scientists can programmatically search by time/area or manually navigate through station -\> collection -\> items to find data of interest[\[15\]][][\[30\]].

**Note:** For complete details on the data schema and STAC design (including field definitions, coordinate reference info, and catalog organization), please refer to the **HF-EOLUS GeoParquet & STAC specification repository**[\[23\]][][\[11\]]. The summary above provides the essentials needed to use the ingestion tools.

## Requirements

This toolkit is intended for use on **Linux** environments (tested on Linux shells). The core requirements are:

-   **Operating System:** Linux (e.g., Ubuntu). The shell scripts use Bash syntax not tested on Windows. macOS should work if required dependencies are installed, but usage is documented for Linux.

-   **AWS Account:** with access to AWS Glue, S3, and Athena. You should have an AWS account and **AWS credentials configured** (via `aws configure` or environment variables/profile) that permit the creation of Glue jobs, Athena queries, S3 read/write, and AWS IAM role creation. An AWS CLI profile with these permissions is recommended.

-   **AWS CLI v2:** Installed and configured with your credentials and default region[\[31\]]. The CLI is used internally by the scripts to launch Glue jobs and Athena queries.

-   **Bash & Unix tools:** The ingestion scripts are Bash shell scripts. Ensure you have **Bash (version 4+)** available. They also rely on GNU `getopt` for parsing long options and on `jq` (a JSON parsing tool) to handle AWS CLI outputs[\[32\]]. Install `jq` via your package manager (e.g., `sudo apt-get install jq` on Debian/Ubuntu).

-   **Python 3.7+ and Libraries:** Some components (e.g., the AWS Glue ETL script and STAC assembly) use Python. You should have Python 3.7 or higher. For local usage (like assembling catalogs), you may need to install **pyarrow** and **shapely** (used for geometry processing)[\[33\]], as well as **pystac** (for STAC manipulation) if you plan to run the STAC assembly code outside of Docker. However, the AWS Glue job will handle its Python dependencies automatically (it uses `--additional-python-modules` to install shapely, pystac, etc., on the Glue worker)[\[34\]].

-   **Docker (optional):** Required **only** if you plan to run the `create_station_catalog.sh` script to build a combined station catalog. This script uses Docker to run the PySTAC-based assembly in an isolated environment[\[35\]][][\[36\]]. Ensure Docker is installed and running if using this feature.

In summary, to use these tools you need a Linux shell with AWS CLI and jq, plus an AWS account with appropriate privileges. Python and Docker are needed for specific parts (data parsing and catalog assembly, respectively), but you do **not** need to set up a Spark cluster or any database server -- AWS Glue and Athena services perform the heavy lifting in the cloud.

## Installation

There is no complex installation process for this repository -- you can use the scripts directly after obtaining the code and satisfying the requirements:

1.  **Obtain the code:** Clone this repository or download it from the release archive (e.g., from Zenodo or GitHub). For example:

<!-- -->

    git clone https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion.git
    cd hf_radial_metrics_aws_ingestion

All relevant scripts are located in the `scripts/` directory.

1.  **Install Python libraries:** If you will be running the Python components locally (e.g., using `lluv_parser.py` or building catalogs), install the required packages. For example, using pip:

<!-- -->

    pip install pyarrow shapely pystac

*(Option:* You may wish to do this in a virtual environment.) These packages are mainly needed if you run parts of the code locally. The AWS Glue job will install its needed packages in the cloud environment automatically[\[34\]].

1.  **Configure AWS CLI:** Make sure your AWS CLI is configured with a default profile or provide a profile name to the scripts. Test that `aws sts get-caller-identity` works and that you have permission to create Glue jobs, run Athena, and access the S3 buckets you intend to use.

2.  **Set execution permissions:** Ensure the shell scripts are executable. If not, you can run `chmod +x scripts/*.sh` to grant execute permission.

There is no separate build or compile step. Once the above steps are done, you are ready to run the ingestion and cataloging scripts.

## Usage Summary

The repository provides several command-line interface (CLI) scripts (located in `scripts/`) to perform the end-to-end ingestion and cataloging tasks. Below is a summary of the main scripts and their purpose[\[37\]][][\[38\]][]:

  Script                                                               Description
  -------------------------------------------------------------------- ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
  `ingest_hf.sh`                                                       Primary script to ingest HF-Radar LLUV files into GeoParquet on S3 and register AWS Athena tables. Launches an AWS Glue Spark job that parses raw LLUV data from an S3 input path, writes out Parquet files (with WKB geometry), and creates/updates Athena tables: `header`, `radial_metrics`, `rng_info`[\[5\]]. Supports filtering options (range and bearing) and can be run incrementally.
  `ingest_hf_db.sh`                                                    Alternative script to (re)register Parquet datasets into an Athena database without re-running the Glue conversion. Use this if Parquet files are already on S3 and you just need to create or refresh the Athena tables (e.g., after a Glue job was run separately or to change database names)[\[39\]][][\[40\]]. It creates an Athena database (if not exist) and defines the same three tables pointing to existing Parquet data.
  `create_site_stats_table.sh` \<sup\>*(Note: if available)*\</sup\>   Convenience script to create a `site_stats` table in Athena for a radar site. This uses an Athena **CTAS** (Create Table As Select) query to generate a small Parquet table (in S3) with one row containing the station's longitude, latitude, and a POINT geometry of the site[\[41\]][][\[42\]]. The site coordinates are provided by the user (via CLI or an `.env` file). This table can be joined in queries (e.g., to get station location for each echo).
  `create_station_catalog.sh`                                          STAC station catalog builder. Scans a station's S3 folder for all STAC Collections (JSON files) and assembles them into a single STAC Catalog (with a `catalog.json`) for that station[\[43\]]. It uses a Dockerized process to ensure PySTAC and validation are handled. After running, the station's `catalog.json` will be uploaded to the S3 prefix, completing the static catalog structure (station catalog linking all collections)[\[36\]][][\[44\]].
  **Auxiliary Python scripts**                                         The `scripts/` folder also contains helper Python modules: `lluv_parser.py` (parsing logic for LLUV files, used by Glue), and `parse_lluv_to_parquet_radial_metrics.py` (the AWS Glue ETL script that orchestrates reading LLUV, filtering, geometry creation, writing Parquet, and generating STAC Items). These are invoked internally by the above shell scripts and generally not run directly by the user.

For detailed options of each script, run them with the `--help` flag (e.g. `scripts/ingest_hf.sh --help`). Below, we illustrate common usage patterns with examples.

## Example Workflow

**Scenario:** *Ingest a set of HF-Radar radial metric files from a station into AWS, then create a station catalog.*

Suppose you have a collection of LLUV files for station **XYZ** stored in an S3 bucket `mybucket` under `raw/XYZ/` (organized by date). You want to convert these to Parquet, partitioned by Bragg peak and time, in a target S3 prefix, and enable Athena queries on them. After ingestion, you will build a STAC catalog for station XYZ.

1.  **Run the ingestion script** to parse raw files and generate Parquet + Athena tables. For example:

<!-- -->

    scripts/ingest_hf.sh \
      --input-prefix s3://mybucket/raw/XYZ/Radial_Metrics/* \ 
      --bucket-name mybucket \
      --parquet-prefix processed/XYZ \ 
      --database hf_radar_db \
      --region us-west-2 \
      --site-longitude -122.41 \
      --site-latitude 37.77 \
      --bear-values 0-360 \
      --max-range 200.0

In this command: - `--input-prefix` points to the **S3 location of the LLUV files** for station XYZ (the `*` is used to ingest all files under that path)[\[45\]][][\[46\]]. - `--bucket-name` and `--parquet-prefix` define where the output Parquet files and STAC metadata will be stored. In this example, outputs will go under `s3://mybucket/processed/XYZ/` (with subfolders `radial_metrics/`, `header/`, etc.). - `--database` is the name of the AWS Athena/Glue database to use (or create). Here we use `hf_radar_db` (you can choose any name; if it doesn't exist, the script will create it). - `--region` specifies the AWS region (ensure it matches the region of your bucket and where you want Glue/Athena jobs run). - `--site-longitude` and `--site-latitude` supply the radar site's coordinates, used to embed the station location in the data (e.g., the header records get a POINT geometry at the site) and in STAC metadata[\[47\]]. - `--bear-values` and `--max-range` set optional data filters. In this case, we ingest all bearings (0-360°) and limit echoes to within 200 km range[\[48\]]. You could specify smaller angular sectors or ranges to filter out irrelevant data (e.g., focus on a particular beam or cut off very distant, low-power echoes). - Other flags default to safe values: e.g., `--profile default` is assumed for AWS CLI profile (use `--profile` if you have a named profile), and logging will go to the current directory. You can also control whether to refresh the IAM role or enable CloudWatch logs via flags (see `--refresh-role` and `--enable-cloudwatch-logs` in `--help`).

**What happens next:** The script will package and upload the parsing code to AWS Glue, set up an AWS Glue job (and an IAM role if needed), and trigger the Glue job[\[49\]][][\[50\]]. Glue will read the LLUV files from the `--input-prefix`, parse them into three Spark dataframes (header, radial, rng), apply the filters (`max-range`, `bear-values`)[\[51\]][][\[52\]], compute the WKB geometries, and write out the Parquet files to the specified S3 `--parquet-prefix` (organized in subfolders). Once the Glue job succeeds, the script will use Athena to **create/replace the tables** in the given database corresponding to each dataset, and run `MSCK REPAIR` to load partitions[\[8\]][][\[53\]]. It also runs a quick test query on each table (fetching a few rows) to verify that data is accessible[\[54\]][][\[55\]]. If any step fails, the script will log errors to a log file (`ingest_hf.sh.log`) for debugging.

**Performance:** AWS Glue can handle large data volumes; processing thousands of LLUV files (gigabytes of data) is parallelized. The output Parquet files will be much smaller than the raw text and optimized for Athena. After ingestion, you can query the data in Athena, for example:

    SELECT BEAR, RNGE, Pwr 
    FROM hf_radar_db.radial_metrics 
    WHERE datetime = TIMESTAMP '2025-07-01 12:00:00' AND pos_bragg = 0 
    LIMIT 10;

(assuming `datetime` is a timestamp partition derived from each file's TimeStamp, and `pos_bragg` distinguishes the Bragg peaks).

1.  **(Optional) Append new data:** If more LLUV files arrive (e.g., new data each day), you can run `ingest_hf.sh` again on the new files. By default, the script will **append** new Parquet files to the existing S3 location without deleting old data (so you can ingest incrementally). If you ever need to re-run and overwrite/replace the dataset, you can do so by clearing the output prefix or using the `--append-mode false` flag (if supported) to force a fresh write[\[56\]]. Typically, you would schedule the ingestion script (via cron or AWS workflows) to run periodically for new data, using appropriate filters or prefixes to target just the new LLUV files.

2.  **Create site statistics table:** To facilitate certain analyses, you might want a table containing the station's location as a geometry (for instance, to join with radial data or use in spatial queries). You can run the `create_site_stats_table.sh` script to create this. For example:

-   scripts/create_site_stats_table.sh \
          --profile default \
          --database hf_radar_db \
          --output-location s3://mybucket/athena/query-results/ \
          --table-location s3://mybucket/processed/XYZ/site_stats/ \
          --site-longitude -122.41 --site-latitude 37.77

    This will drop any existing `site_stats` table and create a new table in `hf_radar_db` with the given lon/lat (and a derived WKB point)[\[42\]][][\[57\]]. The table's data (a single-row Parquet) is written to the specified S3 `--table-location`. In practice, `site_stats` might contain one row per station (if you choose to combine multiple stations, though here we used one station). This step is optional but useful if you plan to run spatial joins (e.g., find all echoes within X km of the site, by joining `radial_metrics` with `site_stats` on a spatial condition).

3.  **Build the STAC catalog:** After one or more ingestion runs, you will have, in the S3 output prefix, a set of STAC JSON files (a Collection JSON for each run, and multiple Item JSONs in subfolders). To create a consolidated STAC catalog for station XYZ, run:

-   scripts/create_station_catalog.sh \
          --station-prefix s3://mybucket/processed/XYZ/ \
          --station-id "Station XYZ" \
          --profile default

    This will find all `collection.json` files under that prefix[\[58\]], download the JSONs (using AWS CLI), and use the `create_station_catalog.py` internally (via Docker) to generate a `catalog.json` that links all those collections[\[36\]][][\[44\]]. The resulting `catalog.json` is uploaded to `s3://mybucket/processed/XYZ/catalog.json`[\[59\]]. Now the station's STAC catalog is complete. You can verify it by using a STAC browser (e.g., STAC Browser or PySTAC): point it to the catalog URL and navigate the data. The catalog will have the structure described earlier (station catalog -\> collections -\> items). If you have multiple stations, repeat for each. You could then integrate these station catalogs into a root catalog if desired.

**Tip:** After running these steps, your data lake for HF-Radar is in place. You can query the Parquet datasets via Athena or other engines (Spark, Presto, etc.), and use the STAC metadata to integrate with geographic search tools or data portals. For example, a scientist might use PySTAC to find all radial metrics items in July 2025 covering a certain area, then retrieve those Parquet files for analysis in a Jupyter notebook. The combination of Parquet + STAC enables efficient subsetting and retrieval without dealing with thousands of individual text files.

## Typical Use Cases

The tools in this repository can be applied in several scenarios common to HF radar data management:

-   **Historical Data Backfill:** Ingest months or years of past radial metric files to create a centralized, queryable archive. For example, process all of 2023's data for a station into a Parquet data lake. After one bulk ingestion, analysts can quickly run statistics (e.g., average signal power vs. range) over the entire year using Athena, something previously infeasible with raw text files. The STAC catalog generated allows publishing this archive for others to discover (e.g., via a data portal or by sharing the STAC catalog on a website).

-   **Real-time/Incremental Ingestion:** Set up a routine (daily or hourly) to ingest new LLUV files as they are produced. New data is appended to the existing Parquet datasets without reprocessing all data. Researchers can then query recent data alongside historical data seamlessly. The STAC catalog can be updated with new Items so that the latest data is discoverable. This scenario might involve automation with AWS Lambda or AWS Step Functions triggering `ingest_hf.sh` when new files arrive in S3.

-   **Data Subsetting and Filtering:** Use the filtering options to ingest only specific subsets of data needed for a project. For instance, if a study focuses on a particular azimuth sector of the radar, you can run `ingest_hf.sh --bear-values 90-180` to only include echoes in that sector[\[48\]]. This produces much smaller Parquet outputs and STAC Items, limited to the relevant bearings, which can be more convenient for targeted analysis.

-   **Combining Radar with Other Data:** Once in Parquet/GeoParquet form, the radar data can be joined with other datasets (e.g., meteorological model outputs, drifter trajectories, satellite data) on common keys like time and location. The STAC metadata (with extensions) documents the schema and meaning of each field, aiding interdisciplinary teams in understanding the radar data. By adopting standard formats, the HF radar data can be easily pulled into analysis pipelines or GIS software.

-   **Data Sharing and Publication:** For projects aiming to publish HF radar datasets (e.g., as supplementary data with a journal article or on a public repository), this toolset ensures the data are in a widely usable form. The **Zenodo release** of this repository, for example, could be accompanied by a STAC catalog and Parquet files of a sample dataset. Scientists can download the Parquet files (or query them in-place if hosted on cloud) and immediately use them with common libraries. The STAC catalog provides rich metadata (including dataset citation, license, and sensor info) which is important for reusability.

In all cases, using these tools abstracts away the low-level parsing and data formatting, letting researchers focus on analysis. The typical workflow is: **ingest once, use often** -- after running the ingestion, the heavy data wrangling is done, and exploring the data becomes much more efficient.

## Troubleshooting & Tips

-   **Logs and Debugging:** If an ingestion fails or behaves unexpectedly, check the log file generated by the script (e.g., `ingest_hf.sh.log` in the working directory). It contains the AWS CLI commands executed and any error messages returned[\[60\]]. Common issues include incorrect IAM permissions or mis-typed S3 paths. Ensure your AWS IAM user/role has permission to read the input bucket and write to the output bucket, and to create Glue jobs and Athena tables.

-   **AWS Glue Job Limitations:** The Glue job by default installs Python dependencies (shapely, pystac) at runtime. This requires an internet connection in the Glue workers. If your Glue environment is in a VPC without internet, you may need to provide these libraries as .whl files or have a Glue connection to the internet. Also, Glue has a default job timeout (usually 2 hours) -- large ingestions might need an increased timeout or more workers; you can adjust the Glue job parameters in the script if needed.

-   **Schema updates:** The ingestion tries to be schema-flexible (it will include all recognized LLUV columns). If CODAR updates the LLUV format with new fields, you might need to update the parser or at least the Athena table definitions. The `col_type()` function in `ingest_hf_db.sh` maps known column codes to types[\[61\]]; unrecognized columns default to STRING. Adjust this mapping if needed to correctly type new fields.

-   **Local testing:** You can test the parsing logic on a small sample file locally by running the Python parser in a Spark environment (for advanced users). For example, use `pyspark` with `lluv_parser.parse_lluv_file` to ensure the logic covers your data. Most users won't need this, as the provided scripts have been tested on typical SeaSonde LLUV files.

-   **Cost awareness:** The AWS services used (Glue, Athena, S3 storage) cost money. Parquet's compression helps minimize S3 costs, and Athena charges per data scanned (which is greatly reduced with Parquet vs raw text). Still, monitor Glue runtime and data volumes. Glue in particular is the most expensive per use; consider using lower-cost AWS options for small jobs (e.g., AWS Athena CTAS could convert small CSVs to Parquet without Glue). For large-scale processing, Glue is appropriate and the cost is justified by the time saved.

By following the above guidelines and using the example as a template, you should be able to ingest HF radar radial metrics data into a modern, efficient data store and make use of it in your scientific workflow.


## Acknowledgements

This work has been funded by the HF-EOLUS project (TED2021-129551B-I00), financed by MICIU/AEI /10.13039/501100011033 and by the European Union NextGenerationEU/PRTR - BDNS 598843 - Component 17 - Investment I3. Members of the Marine Research Centre (CIM) of the University of Vigo have participated in the development of this repository.



## Disclaimer

This software is provided "as is", without warranty of any kind, express or implied, including but not limited to the warranties of merchantability, fitness for a particular purpose, and noninfringement. In no event shall the authors or copyright holders be liable for any claim, damages, or other liability, whether in an action of contract, tort, or otherwise, arising from, out of, or in connection with the software or the use or other dealings in the software.

## References


[\[3\]][] [\[11\]][] [\[16\]][] [\[23\]] overview.md

<https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/overview.md>

[\[12\]][] [\[13\]][] [\[14\]][] [\[15\]][] [\[17\]][] [\[24\]][] [\[25\]][] [\[26\]][] [\[27\]][] [\[30\]] stac\_specs.md

<https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md>

[\[19\]][] [\[20\]][] [\[39\]][] [\[40\]][] [\[53\]][] [\[54\]][] [\[55\]][] [\[61\]] ingest\_hf\_db.sh

<https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh>

[\[28\]][] [\[29\]][] [\[35\]][] [\[36\]][] [\[43\]][] [\[44\]][] [\[58\]][] [\[59\]] create\_station\_catalog.sh

<https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh>

[\[34\]][] [\[45\]][] [\[46\]][] [\[47\]][] [\[48\]] ingest\_hf.sh

<https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf.sh>

[\[41\]][] [\[42\]][] [\[57\]] create\_site\_stats\_table.sh

<https://github.com/GOFUVI/HF-EOLUS_wind_inversion/blob/HEAD/upload_HF_Athena/create_site_stats_table.sh>

[\[51\]][] [\[52\]] parse\_lluv\_to\_parquet\_radial\_metrics.py

<https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/parse_lluv_to_parquet_radial_metrics.py>

  [\[3\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/overview.md#L15-L23
  [\[11\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/overview.md#L2-L5
  [\[12\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L127-L135
  [\[13\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L129-L132
  [\[14\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L135-L143
  [\[15\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L137-L141
  [\[16\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/overview.md#L8-L11
  [\[17\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L9-L17
  [\[19\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh#L211-L220
  [\[20\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh#L228-L237
  [HF-EOLUS GeoParquet specification document]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/main/geoparquet_specs.md
  [\[23\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/overview.md#L32-L40
  [HF-EOLUS STAC specification]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/main/stac_specs.md
  [\[24\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L137-L140
  [\[25\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L125-L133
  [\[26\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L130-L133
  [\[27\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L130-L138
  [\[28\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh#L5-L13
  [\[29\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh#L98-L106
  [\[30\]]: https://github.com/GOFUVI/hf_eouls_geoparquet_stac_specs/blob/HEAD/stac_specs.md#L149-L157
  [\[34\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf.sh#L2-L5
  [\[35\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh#L16-L24
  [\[36\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh#L114-L122
  [\[39\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh#L6-L14
  [\[40\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh#L20-L29
  [\[41\]]: https://github.com/GOFUVI/HF-EOLUS_wind_inversion/blob/HEAD/upload_HF_Athena/create_site_stats_table.sh#L6-L14
  [\[42\]]: https://github.com/GOFUVI/HF-EOLUS_wind_inversion/blob/HEAD/upload_HF_Athena/create_site_stats_table.sh#L134-L143
  [\[43\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh#L6-L14
  [\[44\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh#L119-L128
  [\[45\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf.sh#L23-L31
  [\[46\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf.sh#L124-L132
  [\[47\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf.sh#L34-L39
  [\[48\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf.sh#L24-L32
  [\[51\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/parse_lluv_to_parquet_radial_metrics.py#L16-L25
  [\[52\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/parse_lluv_to_parquet_radial_metrics.py#L18-L25
  [\[53\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh#L254-L262
  [\[54\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh#L282-L291
  [\[55\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh#L294-L302
  [\[57\]]: https://github.com/GOFUVI/HF-EOLUS_wind_inversion/blob/HEAD/upload_HF_Athena/create_site_stats_table.sh#L145-L153
  [\[58\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh#L91-L100
  [\[59\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/create_station_catalog.sh#L120-L128
  [\[61\]]: https://github.com/GOFUVI/hf_radial_metrics_aws_ingestion/blob/HEAD/scripts/ingest_hf_db.sh#L193-L201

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
