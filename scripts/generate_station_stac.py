#!/usr/bin/env python3
"""Generate a STAC catalog from existing HF radar Parquet assets.

This helper mirrors the STAC structure produced during the ingestion
pipeline.  It expects a local directory containing ``radial_metrics``,
``header`` and ``rng_info`` Parquet datasets organised exactly as they are
written by the ingestion job.  For a given station and time range the script
builds timestamped STAC Items, assembles subcatalogs for each dataset and
finally emits a STAC Collection that links those subcatalogs.  The resulting
``stac/`` directory can be uploaded to S3 and will match the layout generated
previously by :mod:`parse_lluv_to_parquet_radial_metrics.py`.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta
import os
import json as _json
from pathlib import Path
from typing import Dict, List, Tuple, Optional

import pandas as pd
import pyarrow.parquet as pq
import shapely.wkb as wkb
from shapely.geometry import Point, box, mapping
import pystac
from pystac.extensions.table import Column, Table, TableExtension

# ---------------------------------------------------------------------------
# Column description dictionaries copied from the ingestion script
# ---------------------------------------------------------------------------
TABLE_COLUMNS_DESCRIPTIONS: Dict[str, str] = {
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
    "Patt": "Pattern file name",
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
    "PWFG": "Flags for QARTOD test 104 (1 = pass, 4 = fail)",
    "rowid": "Unique row identifier",
    "timestamp": "Date and time of observation (UTC)",
    "geometry": "Geometry of the measurement in WGS84 coordinate reference system encoded as WKB",
    "pos_bragg": "Indicator of Bragg peak partition (0 = negative, 1 = positive)",
}

HEADER_COLUMNS_DESCRIPTIONS: Dict[str, str] = {
    "rowid": "Unique row identifier",
    "timestamp": "Date and time of metadata entry (UTC)",
    "metakey": "Metadata key",
    "metavalue": "Metadata value",
    "geometry": "Station location geometry encoded as WKB",
}

RNG_INFO_COLUMNS_DESCRIPTIONS: Dict[str, str] = {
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

# ---------------------------------------------------------------------------

def load_extra(path: Path | None) -> Dict:
    """Load a JSON document if ``path`` is provided."""
    if path is None:
        return {}
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)

def columns_template_from_df(df: pd.DataFrame, descriptions: Dict[str, str]) -> List[Column]:
    """Build a list of :class:`pystac.extensions.table.Column` entries."""
    cols: List[Column] = []
    for col in df.columns:
        desc = descriptions.get(col, "")
        series = df[col]
        if col == "geometry":
            col_type = "binary"
        elif pd.api.types.is_integer_dtype(series):
            col_type = "integer"
        elif pd.api.types.is_float_dtype(series):
            col_type = "number"
        elif pd.api.types.is_datetime64_any_dtype(series):
            col_type = "datetime"
        else:
            col_type = "string"
        cols.append(Column({"name": col, "description": desc, "type": col_type}))
    return cols

def read_parquet_df(path: Path, columns: Optional[List[str]] = None) -> pd.DataFrame:
    """Read a single Parquet file into a DataFrame without dataset unification.

    Uses ParquetFile.read to avoid schema merging across multiple files, which
    can fail when some files encode certain fields (e.g., pos_bragg) as
    dictionary while others use plain integers.
    """
    pf = pq.ParquetFile(str(path))
    table = pf.read(columns=columns)
    return table.to_pandas()


def parse_bearing_ranges(val: str) -> List[List[float]]:
    ranges: List[List[float]] = []
    for part in (val or "").split(","):
        if "-" in part:
            low, high = part.split("-", 1)
            try:
                ranges.append([float(low), float(high)])
            except ValueError:
                continue
    return ranges


def add_navigation_links(dir_path: Path, prefix: str) -> None:
    """Add prev/next links between STAC items in ``dir_path``.

    Items are expected to be named ``{prefix}_TIMESTAMP.json`` and links will
    use filenames relative to ``dir_path``.
    """
    items = sorted(dir_path.glob(f"{prefix}_*.json"))
    if not items:
        return
    for idx, path in enumerate(items):
        try:
            item = pystac.Item.from_file(str(path))
        except Exception:
            continue
        # Remove any existing navigation links to avoid duplicates
        item.links = [l for l in item.links if l.rel not in {"prev", "next"}]
        if idx > 0:
            prev_name = items[idx - 1].name
            item.add_link(
                pystac.Link(
                    rel="prev",
                    target=f"./{prev_name}",
                    media_type="application/geo+json",
                    title=prev_name.replace(".json", ""),
                )
            )
        if idx < len(items) - 1:
            next_name = items[idx + 1].name
            item.add_link(
                pystac.Link(
                    rel="next",
                    target=f"./{next_name}",
                    media_type="application/geo+json",
                    title=next_name.replace(".json", ""),
                )
            )
        item.save_object(include_self_link=False, dest_href=str(path))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--bucket-name", required=True)
    parser.add_argument("--parquet-prefix", required=True)
    parser.add_argument("--station", required=True)
    parser.add_argument("--start", required=True, help="Start timestamp (YYYY-mm-ddTHH:MM:SS[Z])")
    parser.add_argument("--end", required=True, help="End timestamp (YYYY-mm-ddTHH:MM:SS[Z])")
    parser.add_argument("--site-longitude", required=True)
    parser.add_argument("--site-latitude", required=True)
    parser.add_argument("--max-range", required=True, type=float)
    parser.add_argument("--bear-values", required=True)
    parser.add_argument("--collection")
    parser.add_argument("--stac-item-properties-json")
    parser.add_argument("--stac-collection-properties-json")
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    item_props = load_extra(Path(args.stac_item_properties_json) if args.stac_item_properties_json else None)
    coll_props = load_extra(Path(args.stac_collection_properties_json) if args.stac_collection_properties_json else None)

    def _parse_iso_no_tz(s: str) -> datetime:
        """Parse ISO8601 with optional trailing Z as UTC naive."""
        s2 = s[:-1] if s.endswith("Z") else s
        return datetime.strptime(s2, "%Y-%m-%dT%H:%M:%S")

    start_ts = _parse_iso_no_tz(args.start)
    end_ts = _parse_iso_no_tz(args.end)
    collection_id = args.collection or f"{args.station}_{args.start}_{args.end}".replace(":", "")

    HF_SITE_LOCATION = [float(args.site_longitude), float(args.site_latitude)]
    RADIAL_FILTERS = {
        "max_range": float(args.max_range),
        "bearing_ranges": parse_bearing_ranges(args.bear_values),
    }

    # Write STAC directly under the data dir using the collection id
    stac_root = data_dir / collection_id
    (stac_root / "items" / "radial_metrics").mkdir(parents=True, exist_ok=True)
    (stac_root / "items" / "header").mkdir(parents=True, exist_ok=True)
    (stac_root / "items" / "rng_info").mkdir(parents=True, exist_ok=True)

    bbox_map: Dict[str, Tuple[float, float, float, float]] = {}
    pattern_map: Dict[Tuple[str, str], str | None] = {}
    header_row_count_map: Dict[str, int] = {}
    rng_row_count_map: Dict[str, int] = {}
    header_columns_template: List[Column] | None = None
    rng_columns_template: List[Column] | None = None
    radial_columns_template: List[Column] | None = None

    overwrite_env = os.environ.get("OVERWRITE", "false").lower() in ("1", "true", "yes")

    # Paths where items live
    stac_items_radial = stac_root / "items" / "radial_metrics"
    stac_items_header = stac_root / "items" / "header"
    stac_items_rng = stac_root / "items" / "rng_info"

    # Build the list of timestamps present on disk and filter by [start, end]
    def _decode_dir_ts(name: str) -> Optional[str]:
        # name like "timestamp=YYYY-mm-dd HH%3AMM%3ASS"
        if not name.startswith("timestamp="):
            return None
        raw = name.split("=", 1)[1]
        iso = raw.replace(" ", "T").replace("%3A", ":")
        try:
            datetime.strptime(iso, "%Y-%m-%dT%H:%M:%S")
        except Exception:
            return None
        return iso

    ts_set: set[str] = set()
    for rel in [
        "radial_metrics/pos_bragg=0",
        "radial_metrics/pos_bragg=1",
        "header",
        "rng_info",
    ]:
        base = data_dir / rel
        if not base.exists():
            continue
        for p in base.glob("timestamp=*"):
            if p.is_dir():
                iso = _decode_dir_ts(p.name)
                if iso is not None:
                    ts_set.add(iso)

    ts_list = sorted(
        [t for t in ts_set if start_ts <= datetime.strptime(t, "%Y-%m-%dT%H:%M:%S") <= end_ts]
    )

    for ts_iso in ts_list:
        # Directory names use a space instead of 'T' and encode ':' as '%3A'
        ts_dir_enc = ts_iso.replace('T', ' ').replace(":", "%3A")
        # File names use 'T' with ':' present
        item_base = f"{args.station}_{ts_iso}_0.parquet"
        item_id = f"{args.station}_{ts_iso}"

        # ----------------------- RADIAL METRICS -----------------------
        radial_item_path = stac_items_radial / f"radial_metrics_{item_id}.json"
        if not overwrite_env and radial_item_path.exists():
            # Populate bbox map from existing item for downstream links
            try:
                with open(radial_item_path, "r", encoding="utf-8") as fh:
                    data = _json.load(fh)
                    if (
                        "bbox" in data
                        and isinstance(data["bbox"], list)
                        and len(data["bbox"]) == 4
                    ):
                        bbox_map[ts_iso] = tuple(float(x) for x in data["bbox"])
            except Exception:
                pass
        else:
            # Prefer pos_bragg=0 for geometry; fall back to pos_bragg=1
            radial_path0 = data_dir / f"radial_metrics/pos_bragg=0/timestamp={ts_dir_enc}/{item_base}"
            radial_path1 = data_dir / f"radial_metrics/pos_bragg=1/timestamp={ts_dir_enc}/{item_base}"
            df = pd.DataFrame()
            src_for_geom: Optional[Path] = None
            if radial_path0.exists():
                src_for_geom = radial_path0
            elif radial_path1.exists():
                src_for_geom = radial_path1
            if src_for_geom is not None:
                try:
                    df = read_parquet_df(src_for_geom)
                except Exception:
                    df = pd.DataFrame()
            if "geometry" in df.columns and not df.empty:
                geoms = df["geometry"].apply(wkb.loads)
                xs = geoms.apply(lambda g: g.x)
                ys = geoms.apply(lambda g: g.y)
                bbox_map[ts_iso] = (xs.min(), ys.min(), xs.max(), ys.max())
            if radial_columns_template is None and not df.empty:
                cols_df = df.drop(columns=[c for c in ("LOND", "LATD") if c in df.columns])
                radial_columns_template = columns_template_from_df(cols_df, TABLE_COLUMNS_DESCRIPTIONS)
            # Build and save radial item only if any parquet exists
            if radial_path0.exists() or radial_path1.exists():
                dt = datetime.strptime(ts_iso, "%Y-%m-%dT%H:%M:%S")
                ts_bbox = bbox_map.get(ts_iso)
                if ts_bbox:
                    geom = box(*ts_bbox)
                    bbox_vals = list(ts_bbox)
                else:
                    # Fallback to station point bbox
                    geom = Point(*HF_SITE_LOCATION)
                    bbox_vals = [
                        HF_SITE_LOCATION[0],
                        HF_SITE_LOCATION[1],
                        HF_SITE_LOCATION[0],
                        HF_SITE_LOCATION[1],
                    ]
                radial_item = pystac.Item(
                    id=item_id,
                    geometry=mapping(geom),
                    bbox=bbox_vals,
                    datetime=dt,
                    properties={
                        "hf_site:code": args.station,
                        "hf_site:location": HF_SITE_LOCATION,
                        "radial_metrics:filters": RADIAL_FILTERS,
                    },
                    collection=collection_id,
                )
                TableExtension.add_to(radial_item)
                radial_ext = TableExtension.ext(radial_item)
                radial_ext.primary_geometry = "geometry"
                if radial_columns_template:
                    radial_ext.columns = radial_columns_template
                for k, v in item_props.items():
                    radial_item.properties.setdefault(k, v)
                if radial_path0.exists():
                    radial_item.add_asset(
                        "neg_bragg_peak",
                        pystac.Asset(
                            href=f"../../../radial_metrics/pos_bragg=0/timestamp={ts_dir_enc}/{item_id}_0.parquet",
                            media_type=pystac.MediaType.PARQUET,
                            roles=["data"],
                            title="Radial Metrics - Negative Bragg Peak",
                        ),
                    )
                if radial_path1.exists():
                    radial_item.add_asset(
                        "pos_bragg_peak",
                        pystac.Asset(
                            href=f"../../../radial_metrics/pos_bragg=1/timestamp={ts_dir_enc}/{item_id}_0.parquet",
                            media_type=pystac.MediaType.PARQUET,
                            roles=["data"],
                            title="Radial Metrics - Positive Bragg Peak",
                        ),
                    )
                radial_item.add_link(
                    pystac.Link(
                        rel="collection",
                        target="../../collection.json",
                        media_type="application/json",
                        title=collection_id,
                    )
                )
                radial_item.add_link(
                    pystac.Link(
                        rel="describedby",
                        target=f"../header/header_{item_id}.json",
                        media_type="application/geo+json",
                        title=f"header_{item_id}",
                    )
                )
                radial_item.add_link(
                    pystac.Link(
                        rel="related",
                        target=f"../rng_info/rng_info_{item_id}.json",
                        media_type="application/geo+json",
                        title=f"rng_info_{item_id}",
                    )
                )
                radial_item.save_object(include_self_link=False, dest_href=str(radial_item_path))

        # ----------------------- HEADER -----------------------
        header_item_path = stac_items_header / f"header_{item_id}.json"
        if not overwrite_env and header_item_path.exists():
            pass
        else:
            header_path = data_dir / f"header/timestamp={ts_dir_enc}/{item_base}"
            if header_path.exists():
                try:
                    h_df = read_parquet_df(header_path)
                except Exception:
                    h_df = pd.DataFrame()
                header_row_count_map[ts_iso] = len(h_df)
                if header_columns_template is None and not h_df.empty:
                    header_columns_template = columns_template_from_df(h_df, HEADER_COLUMNS_DESCRIPTIONS)
                pat = h_df.loc[h_df["metakey"] == "PatternUUID", "metavalue"] if not h_df.empty else pd.Series([])
                pattern_map[(args.station, ts_iso)] = pat.iloc[0] if not pat.empty else None
                if not h_df.empty:
                    dt = datetime.strptime(ts_iso, "%Y-%m-%dT%H:%M:%S")
                    header_item = pystac.Item(
                        id=f"header_{item_id}",
                        geometry=mapping(Point(*HF_SITE_LOCATION)),
                        bbox=[HF_SITE_LOCATION[0], HF_SITE_LOCATION[1], HF_SITE_LOCATION[0], HF_SITE_LOCATION[1]],
                        datetime=dt,
                        properties={
                            "hf_site:code": args.station,
                            "hf_site:location": HF_SITE_LOCATION,
                        },
                        collection=collection_id,
                    )
                    TableExtension.add_to(header_item)
                    header_ext = TableExtension.ext(header_item)
                    header_ext.primary_geometry = "geometry"
                    if header_columns_template:
                        header_ext.columns = header_columns_template
                    header_ext.row_count = header_row_count_map.get(ts_iso, 0)
                    for k, v in item_props.items():
                        header_item.properties.setdefault(k, v)
                    header_item.add_asset(
                        "header",
                        pystac.Asset(
                            href=f"../../../header/timestamp={ts_dir_enc}/{item_id}_0.parquet",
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
                    header_item.save_object(include_self_link=False, dest_href=str(header_item_path))

        # ----------------------- RNG_INFO -----------------------
        rng_item_path = stac_items_rng / f"rng_info_{item_id}.json"
        if not overwrite_env and rng_item_path.exists():
            pass
        else:
            rng_path = data_dir / f"rng_info/timestamp={ts_dir_enc}/{item_base}"
            if rng_path.exists():
                try:
                    r_df = read_parquet_df(rng_path)
                except Exception:
                    r_df = pd.DataFrame()
                rng_row_count_map[ts_iso] = len(r_df)
                if rng_columns_template is None and not r_df.empty:
                    rng_columns_template = columns_template_from_df(r_df, RNG_INFO_COLUMNS_DESCRIPTIONS)
                if ts_iso not in bbox_map and "geometry" in r_df.columns and not r_df.empty:
                    try:
                        geoms = r_df["geometry"].apply(wkb.loads)
                        xs = geoms.apply(lambda g: g.x)
                        ys = geoms.apply(lambda g: g.y)
                        bbox_map[ts_iso] = (xs.min(), ys.min(), xs.max(), ys.max())
                    except Exception:
                        pass
                if not r_df.empty:
                    dt = datetime.strptime(ts_iso, "%Y-%m-%dT%H:%M:%S")
                    ts_bbox = bbox_map.get(ts_iso)
                    if ts_bbox:
                        geom = box(*ts_bbox)
                        bbox_vals = list(ts_bbox)
                    else:
                        geom = Point(*HF_SITE_LOCATION)
                        bbox_vals = [
                            HF_SITE_LOCATION[0],
                            HF_SITE_LOCATION[1],
                            HF_SITE_LOCATION[0],
                            HF_SITE_LOCATION[1],
                        ]
                    rng_item = pystac.Item(
                        id=f"rng_info_{item_id}",
                        geometry=mapping(geom),
                        bbox=bbox_vals,
                        datetime=dt,
                        properties={
                            "hf_site:code": args.station,
                            "hf_site:location": HF_SITE_LOCATION,
                        },
                        collection=collection_id,
                    )
                    TableExtension.add_to(rng_item)
                    rng_ext = TableExtension.ext(rng_item)
                    rng_ext.primary_geometry = "geometry"
                    if rng_columns_template:
                        rng_ext.columns = rng_columns_template
                    rng_ext.row_count = rng_row_count_map.get(ts_iso, 0)
                    for k, v in item_props.items():
                        rng_item.properties.setdefault(k, v)
                    rng_item.add_asset(
                        "rng_info",
                        pystac.Asset(
                            href=f"../../../rng_info/timestamp={ts_dir_enc}/{item_id}_0.parquet",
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
                    rng_item.save_object(include_self_link=False, dest_href=str(rng_item_path))

    # End per-timestamp loop

    # Add navigation links between neighbouring items
    add_navigation_links(stac_items_radial, "radial_metrics")
    add_navigation_links(stac_items_header, "header")
    add_navigation_links(stac_items_rng, "rng_info")

    # Build subcatalogs by scanning existing item JSONs so catalogs always include
    # both pre-existing and newly created items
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

    # Scan item directories
    def _add_links_for(dir_path: Path, prefix: str, catalog: pystac.Catalog) -> None:
        if not dir_path.exists():
            return
        seen = set()
        for p in sorted(dir_path.glob(f"{prefix}_*.json")):
            name = p.name
            if name in seen:
                continue
            seen.add(name)
            catalog.add_link(
                pystac.Link(
                    rel="item",
                    target=f"./{name}",
                    media_type="application/geo+json",
                    title=name.replace(".json", ""),
                )
            )

    _add_links_for(stac_items_radial, "radial_metrics", radial_catalog)
    _add_links_for(stac_items_header, "header", header_catalog)
    _add_links_for(stac_items_rng, "rng_info", rng_catalog)

    # Ensure subcatalogs have parent/root links pointing to the collection
    rel_collection_href = "../../collection.json"
    def _ensure_parent_root_links(cat: pystac.Catalog) -> None:
        # Drop existing parent/root to avoid duplicates
        cat.links = [l for l in cat.links if l.rel not in {"parent", "root"}]
        cat.add_link(
            pystac.Link(
                rel="parent",
                target=rel_collection_href,
                media_type="application/json",
                title=collection_id,
            )
        )
        cat.add_link(
            pystac.Link(
                rel="root",
                target=rel_collection_href,
                media_type="application/json",
                title=collection_id,
            )
        )

    _ensure_parent_root_links(radial_catalog)
    _ensure_parent_root_links(header_catalog)
    _ensure_parent_root_links(rng_catalog)


    # ----------------------- COLLECTION -----------------------
    # Spatial extent: compute from all existing radial items to include previous runs
    all_bboxes: List[Tuple[float, float, float, float]] = []
    for p in sorted(stac_items_radial.glob("radial_metrics_*.json")):
        try:
            with open(p, "r", encoding="utf-8") as fh:
                data = _json.load(fh)
                if "bbox" in data and isinstance(data["bbox"], list) and len(data["bbox"]) == 4:
                    b = tuple(float(x) for x in data["bbox"])
                    all_bboxes.append(b)  # type: ignore
        except Exception:
            continue
    # Also include bboxes from this run (if any)
    all_bboxes.extend(list(bbox_map.values()))
    if not all_bboxes:
        raise SystemExit("No STAC items found to build catalog/collection")
    spatial_extent = pystac.SpatialExtent([
        [
            min(b[0] for b in all_bboxes),
            min(b[1] for b in all_bboxes),
            max(b[2] for b in all_bboxes),
            max(b[3] for b in all_bboxes),
        ]
    ])
    temporal_extent = pystac.TemporalExtent([[start_ts, end_ts]])
    collection = pystac.Collection(
        id=coll_props.get("id", collection_id),
        title=coll_props.get("title", f"{coll_props.get('id', collection_id)} - Radial Metrics"),
        description=coll_props.get(
            "description",
            f"Radial Metrics for station {args.station} from {args.start}Z to {args.end}Z within bounding box {list(spatial_extent.bboxes[0])}.",
        ),
        license=coll_props.get("license", "GPL-3.0"),
        keywords=coll_props.get("keywords", ["HF-Radar", "Radial Metrics", args.station]),
        extent=pystac.Extent(spatial_extent, temporal_extent),
    )
    TableExtension.add_to(collection)
    coll_ext = TableExtension.ext(collection)
    coll_ext.tables = [
        Table({"name": "radial_metrics", "description": f"Radial metrics for station {args.station}"}).to_dict(),
        Table({"name": "header", "description": f"Header metadata for station {args.station}"}).to_dict(),
        Table({"name": "rng_info", "description": f"Range info for station {args.station}"}).to_dict(),
    ]
    pattern_values = sorted({v for v in pattern_map.values() if v})
    collection.extra_fields["pattern_uui"] = coll_props.get("pattern_uui", pattern_values)
    collection.extra_fields["hf_site:location"] = HF_SITE_LOCATION
    collection.extra_fields["radial_metrics:filters"] = RADIAL_FILTERS
    for key, val in coll_props.items():
        if key not in collection.extra_fields and key not in {"id", "title", "description", "license", "keywords"}:
            collection.extra_fields[key] = val
    collection.add_link(
        pystac.Link(
            rel="child",
            target="./items/radial_metrics/catalog.json",
            media_type="application/json",
            title="Radial Metrics Items",
        )
    )
    collection.add_link(
        pystac.Link(
            rel="child",
            target="./items/header/catalog.json",
            media_type="application/json",
            title="Header Items",
        )
    )
    collection.add_link(
        pystac.Link(
            rel="child",
            target="./items/rng_info/catalog.json",
            media_type="application/json",
            title="Range Info Items",
        )
    )
    # Persist collection without normalizing relative links; we already wrote
    # subcatalogs to fixed locations and link them relatively like the ingestion job.
    (stac_root).mkdir(parents=True, exist_ok=True)
    collection.save_object(include_self_link=False, dest_href=str(stac_root / "collection.json"))

    # ----------------------- SAVE SUBCATALOGS -----------------------
    # Set self HREFs before saving to satisfy PySTAC when relative links exist
    radial_href = str(stac_root / "items" / "radial_metrics" / "catalog.json")
    header_href = str(stac_root / "items" / "header" / "catalog.json")
    rng_href = str(stac_root / "items" / "rng_info" / "catalog.json")
    radial_catalog.set_self_href(radial_href)
    header_catalog.set_self_href(header_href)
    rng_catalog.set_self_href(rng_href)

    # Save catalogs and validate
    radial_catalog.save_object(include_self_link=False, dest_href=radial_href)
    header_catalog.save_object(include_self_link=False, dest_href=header_href)
    rng_catalog.save_object(include_self_link=False, dest_href=rng_href)

    radial_catalog.validate()
    header_catalog.validate()
    rng_catalog.validate()


if __name__ == "__main__":
    main()
