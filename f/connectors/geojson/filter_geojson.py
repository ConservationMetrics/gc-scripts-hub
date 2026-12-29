# requirements:
# psycopg[binary]
# shapely

import hashlib
import json
import logging
from pathlib import Path

from shapely import make_valid, union_all
from shapely.errors import GEOSException
from shapely.geometry import shape
from shapely.prepared import prep

from f.common_logic.db_operations import StructuredDBWriter, conninfo, postgresql
from f.connectors.geojson.geojson_to_postgres import transform_geojson_features

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main(
    input_geojson: str,
    filter_geojson: str,
    db: postgresql,
    db_table_name: str,
    attachment_root: str = "/persistent-storage/datalake/",
):
    """Write the features of ``input_geojson`` that fall within ``filter_geojson``.

    Both paths are relative to ``attachment_root``. A feature is within the
    boundary when its geometry intersects it, including touching its edge.
    Returns counts for the run; ``new_features`` counts only features that were
    not already in ``db_table_name``.
    """
    features = load_geojson(Path(attachment_root) / input_geojson).get("features")
    if features is None:
        raise ValueError(f"{input_geojson} is not a GeoJSON FeatureCollection.")
    boundary = boundary_geometry(load_geojson(Path(attachment_root) / filter_geojson))

    within, without_geometry = features_within(features, boundary)
    within = deduplicate_by_id(within)
    logger.info(
        f"{len(within)} of {len(features)} features are within the boundary "
        f"({without_geometry} without geometry)."
    )

    new_features = 0
    if within:
        writer = StructuredDBWriter(
            conninfo(db), db_table_name, use_mapping_table=False
        )
        writer.handle_output(transform_geojson_features(within))
        new_features = len(writer.inserted_ids)
        logger.info(f"{new_features} features are new to {db_table_name}.")

    return {
        "db_table_name": db_table_name,
        "features_total": len(features),
        "features_within_boundary": len(within),
        "features_without_geometry": without_geometry,
        "new_features": new_features,
        "boundary_bbox": boundary_bbox(boundary),
    }


def load_geojson(path: Path) -> dict:
    with open(path) as f:
        return json.load(f)


def boundary_geometry(geojson: dict):
    """Return the union of every geometry in a FeatureCollection, Feature, or geometry."""
    if geojson.get("type") == "FeatureCollection":
        geometries = [f.get("geometry") for f in geojson.get("features", [])]
    elif geojson.get("type") == "Feature":
        geometries = [geojson.get("geometry")]
    else:
        geometries = [geojson]
    shapes = [make_valid(shape(g)) for g in geometries if g]
    boundary = union_all(shapes) if shapes else None
    if boundary is None or boundary.is_empty or boundary.area == 0:
        raise ValueError("The boundary GeoJSON has no polygon to filter by.")
    return boundary


def features_within(features: list[dict], boundary) -> tuple[list[dict], int]:
    """Return the features that intersect ``boundary``, and how many had no geometry.

    Each returned feature has an ``id``: its own, or else a hash of its
    geometry and properties, so the same feature keeps its row across runs.
    """
    prepared = prep(boundary)
    within = []
    without_geometry = 0
    for feature in features:
        geometry = feature.get("geometry")
        if not geometry:
            without_geometry += 1
            continue
        geom = shape(geometry)
        try:
            hit = prepared.intersects(geom)
        except GEOSException:
            hit = prepared.intersects(make_valid(geom))
        if hit:
            within.append({**feature, "id": feature_id(feature)})
    return within, without_geometry


def feature_id(feature: dict) -> str:
    if feature.get("id") is not None:
        return str(feature["id"])
    content = json.dumps(
        {"geometry": feature.get("geometry"), "properties": feature.get("properties")},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(content.encode()).hexdigest()


def deduplicate_by_id(features: list[dict]) -> list[dict]:
    """Keep the last feature for each id, so one run writes each row once."""
    by_id = {feature["id"]: feature for feature in features}
    if len(by_id) < len(features):
        logger.warning(
            f"{len(features) - len(by_id)} features share an id with another "
            "feature; only the last of each is written."
        )
    return list(by_id.values())


def boundary_bbox(boundary) -> list[list[float]]:
    """Return ``[[west, south], [east, north]]``, rounded for the message."""
    west, south, east, north = boundary.bounds
    return [[round(west, 4), round(south, 4)], [round(east, 4), round(north, 4)]]
