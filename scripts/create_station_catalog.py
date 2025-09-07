#!/usr/bin/env python3
"""Create a minimal STAC catalog from existing collection JSON files.

This script is typically invoked after individual STAC *collections* have been
generated for a given HF radar station.  A STAC catalog is essentially a simple
directory-like index that points to those collections.  The goal of the script
is to take one or more collection JSON files stored on disk, assemble them into
an aggregated catalog and ensure all hyperlinks are consistent for static
hosting (no absolute URLs).
"""

import sys
from pathlib import Path
from typing import List

from pystac import Catalog, CatalogType, read_file


def build_catalog(
    station_dir: Path,
    catalog_id: str,
    collection_paths: List[Path],
    *,
    validate: bool = False,
) -> None:
    """Create a STAC catalog under ``station_dir``.

    Parameters
    ----------
    station_dir:
        Directory where the resulting ``catalog.json`` and referenced assets
        will be written. The directory is created beforehand by the caller.
    catalog_id:
        Identifier assigned to the root catalog. This is usually the HF station
        code but can be any string.
    collection_paths:
        Paths to one or more STAC collection JSON files that should become the
        direct children of the catalog.
    validate:
        If ``True``, validate the generated catalog with PySTAC after it is
        written. Validation adds a small overhead but guarantees the catalog
        complies with the STAC specification. When ``False`` (the default), the
        catalog is written without validation.
    """

    # Instantiate the root catalog with a minimal description.  The STAC spec
    # requires an ``id`` and a ``description`` field at minimum.
    catalog = Catalog(id=catalog_id, description=f"Catalog for station {catalog_id}")

    # Add each existing collection JSON as a child of the catalog.  ``read_file``
    # parses the JSON and returns the appropriate PySTAC object.
    for path in collection_paths:
        catalog.add_child(read_file(str(path)))

    # Normalize all relative hrefs so that subsequent writes produce a fully
    # self-contained directory tree rooted at ``station_dir``.
    catalog.normalize_hrefs(root_href=str(station_dir))

    # The ``walk`` method recursively traverses the catalog structure.  We use it
    # to remove automatically generated self links which would otherwise point to
    # absolute paths.  Static catalogs are easier to host and move around when
    # they contain only relative links.
    for node, _, items in catalog.walk():
        href = node.get_self_href()
        node.remove_links("self")
        if href:
            node.set_self_href(href)
        for item in items:
            item_href = item.get_self_href()
            item.remove_links("self")
            if item_href:
                item.set_self_href(item_href)

    # Persist the catalog to disk.  ``CatalogType.SELF_CONTAINED`` ensures that
    # all links are relative to ``station_dir`` with no cross-directory
    # references.
    catalog.save(
        dest_href=str(station_dir),
        catalog_type=CatalogType.SELF_CONTAINED,
    )

    if validate:
        # Validate only the root catalog. The child collections were assumed to
        # be validated during their own creation. If validation fails an
        # exception is raised which causes the script to exit with a non-zero
        # status code.
        Catalog.from_file(str(station_dir / "catalog.json")).validate()


def main(args: List[str]) -> None:
    """Parse command-line arguments and invoke :func:`build_catalog`.

    Parameters
    ----------
    args:
        List of command-line arguments *excluding* the script name. The first
        argument is the output directory, the second is the catalog identifier,
        and the remaining arguments are paths to collection JSON files. Passing
        ``--validate`` as the final argument enables STAC validation of the
        resulting catalog.
    """
    validate = False
    if args and args[-1] == "--validate":
        validate = True
        args = args[:-1]

    if len(args) < 3:
        print(
            "Usage: create_station_catalog.py <station_dir> <catalog_id> <collection_path> [collection_path...] [--validate]",
            file=sys.stderr,
        )
        sys.exit(1)

    station_dir = Path(args[0])
    catalog_id = args[1]
    collection_paths = [Path(p) for p in args[2:]]
    build_catalog(station_dir, catalog_id, collection_paths, validate=validate)


if __name__ == "__main__":
    main(sys.argv[1:])
