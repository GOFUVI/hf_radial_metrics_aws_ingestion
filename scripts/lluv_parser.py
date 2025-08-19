"""Utilities for parsing LLUV radial metrics files.

This module exposes the :func:`parse_lluv_file` helper used by the Glue job
to transform raw LLUV text files into dictionaries suitable for creating
Spark DataFrames.  The parsing logic is isolated here to simplify unit testing
and to keep the main Glue script focused on orchestration.
"""

from __future__ import annotations

from typing import Dict, List, Tuple

# ---------------------------------------------------------------------------
# NOTE ABOUT INT_CODES
# ---------------------------------------------------------------------------
# The LLUV file format contains a large number of column codes.  The majority
# of them represent floating point measurements such as latitude or power
# values, however a subset are clearly integer quantities such as flag fields
# or range indices.  Spark needs to know whether a value is an integer or a
# float when creating DataFrames, otherwise everything ends up as strings.  The
# ``INT_CODES`` set enumerates those column codes that should be treated as
# integers during parsing.  Any column not listed here will be parsed as a
# floating point number when possible.  The list below is derived from the
# format specification and can be extended if new integer fields are
# encountered in the wild.
INT_CODES = {
    "VFLG",  # vector validity flag
    "SFLG",  # spectral flag
    "GRNG",  # grid range
    "TRND",  # trend indicator
    "STCK",  # stack index
    "GRAD",  # gradient flag
    "SPRC",  # range cell index
    "RCLN",  # range cell line number
    "NVRG",  # number of valid range cells
    "NRCR",  # number of range cell records
}


def parse_lluv_file(content: str) -> Tuple[List[Dict[str, object]], List[Dict[str, object]], List[Dict[str, object]]]:
    """Parse a complete LLUV file into header, radial and RNG records.

    Parameters
    ----------
    content:
        Raw text content of a LLUV file.

    Returns
    -------
    tuple
        ``(header_rows, radial_rows, rng_rows)`` where each element is a list
        of dictionaries representing rows for the corresponding table.
    """

    lines = content.splitlines()
    # ``header_fields`` accumulates key/value pairs that appear before any table
    # definitions.  These become the rows of the header metadata table.
    header_fields: Dict[str, str] = {}
    # ``radial_columns`` and ``rng_columns`` capture the column names for the
    # radial metrics and range-info tables respectively once their definitions
    # are encountered.
    radial_columns: List[str] = []
    rng_columns: List[str] = []
    # ``radial_rows`` and ``rng_rows`` will hold the parsed data records for
    # their respective tables.
    radial_rows: List[Dict[str, object]] = []
    rng_rows: List[Dict[str, object]] = []

    # ``mode`` tracks which part of the file is currently being parsed.  The
    # LLUV format uses "directives" (lines starting with ``%``) to switch between
    # header metadata, table definitions and table data.  By remembering the
    # current mode we know how to interpret the next line.
    mode = "header"  # possible values: "header", "radial_def", "radial_data", "rng_def", "rng_data"
    for line in lines:
        # The parser ignores completely empty lines to avoid creating bogus
        # records.  Most LLUV files contain occasional blank lines for
        # readability.
        if not line:
            continue  # skip empty lines

        # If we are parsing RNG data and the line starts with "%" it might still
        # be a data row.  In that case we strip the prefix before further
        # processing.
        if mode == "rng_data" and line.lstrip().startswith("%"):
            # The RNG section is peculiar: data rows sometimes begin with a ``%``
            # even though they are not directives.  Here we look ahead at the
            # first token after stripping the percent sign.  If it can be parsed
            # as a number we treat the line as data; otherwise it remains a
            # directive.
            potential_data = line.lstrip("%").strip()
            if potential_data:
                first_token = potential_data.split()[0]
                try:
                    float(first_token)
                    # Interpreted as data: replace ``line`` with the cleaned
                    # version so the normal data parsing logic can handle it
                    line = potential_data
                except ValueError:
                    # Not numeric, so fall through to the directive handler below
                    pass  # Non-numeric, process as directive

        if line.startswith("%"):
            line_stripped = line.strip()
            # -----------------------------------------------------------------
            # Directive handling
            # -----------------------------------------------------------------
            # Directives are control lines that change the parser state or
            # provide metadata.  They always begin with ``%``.  The following
            # checks evaluate the directive type and perform the appropriate
            # state transitions.
            if line_stripped.startswith("%TableType"):
                # A ``%TableType`` directive announces the beginning of a new
                # table definition.  By inspecting the contents we decide which
                # table is being defined and update ``mode`` accordingly.
                if "LLUV" in line_stripped and "RDM" in line_stripped:
                    mode = "radial_def"  # radial metrics table definition
                elif "RNGI" in line_stripped:
                    mode = "rng_def"  # range info table definition
                else:
                    mode = "header"  # unrecognized table type
            elif line_stripped.startswith("%TableColumns"):
                # Some LLUV files declare the number of columns with this
                # directive, but because the exact column names are provided by
                # ``%TableColumnTypes`` we can safely ignore it.
                continue
            elif line_stripped.startswith("%TableColumnTypes"):
                # Here the file explicitly lists the column codes for the table
                # currently being defined.  We capture the list for later use
                # when parsing the actual data rows.
                cols_str = line_stripped.split(":", 1)[1].strip()
                cols = cols_str.split()
                if mode == "radial_def":
                    radial_columns = cols
                elif mode == "rng_def":
                    rng_columns = cols
                # This directive purely defines schema, so nothing is added to
                # ``header_fields``.
            elif line_stripped.startswith("%TableStart"):
                # Marks the transition from a table definition to actual data
                # rows.  Subsequent non-directive lines will be interpreted as
                # table data until a ``%TableEnd`` is encountered.
                if mode == "radial_def":
                    mode = "radial_data"
                elif mode == "rng_def":
                    mode = "rng_data"
                continue
            elif line_stripped.startswith("%TableEnd"):
                # Indicates the end of the current table's data section.  The
                # parser switches to a temporary mode so that any additional
                # directives are treated as belonging to the header.
                if mode == "radial_data":
                    mode = "after_radial"
                elif mode == "rng_data":
                    mode = "after_rng"
                continue
            else:
                # Any other directive is treated as a header key/value pair.  We
                # strip the leading ``%`` and split at the first ``:`` to separate
                # the key from the value.  Values may be quoted; if so, the quotes
                # are removed.
                key_value = line_stripped[1:].split(":", 1)
                if len(key_value) == 2:
                    key = key_value[0].strip()
                    value = key_value[1].strip()
                    # Remove surrounding quotes from value if present
                    if (
                        len(value) >= 2
                        and (
                            (value[0] == '"' and value[-1] == '"')
                            or (value[0] == "'" and value[-1] == "'")
                        )
                    ):
                        value = value[1:-1]
                    header_fields[key] = value
                else:
                    # Lines of the form ``%Key`` without a value become an empty
                    # string entry in ``header_fields``.  Some files use such
                    # markers.
                    key = key_value[0].strip()
                    if key and key not in ["End", "TableRows"]:
                        header_fields[key] = ""
            continue  # Next line after processing a directive

        # Non-directive line: treat as table data depending on current mode
        if mode == "radial_data":
            # ----------------------- RADIAL ROW -----------------------
            # Each non-directive line in ``radial_data`` mode represents a single
            # row for the radial metrics table.  The values are whitespace
            # separated and correspond positionally to ``radial_columns`` defined
            # earlier.  The following loop converts each value to either an int or
            # a float and stores it in a dictionary keyed by column name.
            values = line.split()
            row_data: Dict[str, object] = {}
            for col, val in zip(radial_columns, values):
                if col in INT_CODES:
                    # Integer column: attempt to parse.  Non-numeric placeholders
                    # like "NAN" or empty strings become ``None`` to indicate
                    # missing data.
                    if val.upper() in ["NAN", "NA", ""]:
                        parsed_val = None
                    else:
                        try:
                            parsed_val = int(float(val))
                        except Exception:
                            # Some files store integers as floats with decimal
                            # parts; ``round`` handles those gracefully.
                            try:
                                parsed_val = int(round(float(val)))
                            except Exception:
                                parsed_val = None
                    row_data[col] = parsed_val
                else:
                    # Floating point column: parse into ``float`` if possible.
                    if val.upper() in ["NAN", "NA", ""]:
                        parsed_val = None
                    else:
                        try:
                            parsed_val = float(val)
                        except Exception:
                            parsed_val = None
                    row_data[col] = parsed_val

            # After parsing the numeric columns we augment the row with the site
            # code and timestamp extracted from the header.  These identifiers
            # allow downstream processes to relate the row back to a specific
            # station and observation time.
            site_code = None
            timestamp_iso = None
            if "Site" in header_fields:
                site_val = header_fields["Site"]
                if site_val:
                    # The site value often includes a quoted string after the
                    # station code; we only keep the code preceding the quote.
                    quote_idx = site_val.find('"')
                    site_code = (
                        site_val[:quote_idx].strip() if quote_idx != -1 else site_val.strip()
                    )
            if "TimeStamp" in header_fields:
                ts_val = header_fields["TimeStamp"].strip()
                ts_parts = ts_val.split()
                if len(ts_parts) >= 6:
                    # Reconstruct an ISO-like timestamp (YYYY-MM-DD HH:MM:SS)
                    try:
                        year = ts_parts[0].zfill(4)
                        month = ts_parts[1].zfill(2)
                        day = ts_parts[2].zfill(2)
                        hour = ts_parts[3].zfill(2)
                        minute = ts_parts[4].zfill(2)
                        second = ts_parts[5].zfill(2)
                        timestamp_iso = f"{year}-{month}-{day} {hour}:{minute}:{second}"
                    except Exception:
                        timestamp_iso = ts_val
                else:
                    timestamp_iso = ts_val
            row_data["site"] = site_code
            row_data["timestamp"] = timestamp_iso
            radial_rows.append(row_data)
        elif mode == "rng_data":
            # ----------------------- RNG ROW -----------------------
            # Processing of the range-info table mirrors the radial metrics logic
            # above.  The schema is defined by ``rng_columns`` and we parse each
            # value accordingly.
            values = line.split()
            row_data: Dict[str, object] = {}
            for col, val in zip(rng_columns, values):
                if col in INT_CODES:
                    if val.upper() in ["NAN", "NA", ""]:
                        parsed_val = None
                    else:
                        try:
                            parsed_val = int(float(val))
                        except Exception:
                            try:
                                parsed_val = int(round(float(val)))
                            except Exception:
                                parsed_val = None
                    row_data[col] = parsed_val
                else:
                    if val.upper() in ["NAN", "NA", ""]:
                        parsed_val = None
                    else:
                        try:
                            parsed_val = float(val)
                        except Exception:
                            parsed_val = None
                    row_data[col] = parsed_val

            # Enrich RNG rows with the same site and timestamp identifiers used
            # for radial metrics so that both tables can be joined later.
            site_code = None
            timestamp_iso = None
            if "Site" in header_fields:
                site_val = header_fields["Site"]
                if site_val:
                    quote_idx = site_val.find('"')
                    site_code = (
                        site_val[:quote_idx].strip() if quote_idx != -1 else site_val.strip()
                    )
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
                    except Exception:
                        timestamp_iso = ts_val
                else:
                    timestamp_iso = ts_val
            row_data["site"] = site_code
            row_data["timestamp"] = timestamp_iso
            rng_rows.append(row_data)
        else:
            # Any line encountered outside a known data section is ignored.  This
            # includes lines after ``%TableEnd`` directives or unexpected content
            # in the header.
            continue

    # Convert ``header_fields`` (a dict of metadata entries) into a list of row
    # dictionaries that mirrors the structure used for radial and rng records.
    # Each key/value pair becomes one row in the header table, annotated with
    # the site code and timestamp for context.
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
            except Exception:
                timestamp_iso = ts_val
        else:
            timestamp_iso = ts_val

    header_rows: List[Dict[str, object]] = []
    for key, value in header_fields.items():
        if key in ["Site", "TimeStamp"]:
            continue
        header_rows.append(
            {
                "site": site_code,
                "timestamp": timestamp_iso,
                "metakey": key,
                "metavalue": value,
            }
        )

    # Finally return the three lists of dictionaries representing the parsed
    # data for the header, radial metrics and range info tables respectively.
    return header_rows, radial_rows, rng_rows


__all__ = ["INT_CODES", "parse_lluv_file"]

