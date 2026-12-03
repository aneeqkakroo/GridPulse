"""Build grafana/maps/gb_regions.geojson from NESO's official DNO licence-area boundaries.

Source: NESO Data Portal, "GIS Boundaries for GB DNO Licence Areas" (2024-05-03 GeoJSON),
        https://www.neso.energy/data-portal/gis-boundaries-gb-dno-license-areas
        Licensed under the NESO Open Data Licence.

What this does:
  1. Reprojects British National Grid (EPSG:27700, metres) -> WGS84 lat/lon (EPSG:4326) for web maps.
  2. Simplifies the shapes (~60k points -> a few thousand): plenty for a dashboard, fast in a browser.
  3. Gives each shape an `id` equal to the Carbon Intensity API's regionid (1-14), so Grafana can
     join query results to shapes.

Usage (needs: pip install -r scripts/requirements-geo.txt):
    python scripts/build_region_map.py <path/to/neso-dno-licence-areas.geojson>
"""
import json
import sys
from pathlib import Path

import shapely
from pyproj import Transformer
from shapely.geometry import mapping, shape

OUTPUT = Path(__file__).resolve().parent.parent / "grafana" / "maps" / "gb_regions.geojson"
SIMPLIFY_METRES = 300      # in BNG metres, before reprojecting: removes detail smaller than ~300 m
DECIMALS = 4               # ~11 m precision in lat/lon: invisible on a dashboard, much smaller file

# NESO licence-area letter code -> Carbon Intensity API regionid and name
NESO_TO_CARBON = {
    "_P": (1, "North Scotland"),
    "_N": (2, "South Scotland"),
    "_G": (3, "North West England"),
    "_F": (4, "North East England"),
    "_M": (5, "Yorkshire"),
    "_D": (6, "North Wales & Merseyside"),
    "_K": (7, "South Wales"),
    "_E": (8, "West Midlands"),
    "_B": (9, "East Midlands"),
    "_A": (10, "East England"),
    "_L": (11, "South West England"),
    "_H": (12, "South England"),
    "_C": (13, "London"),
    "_J": (14, "South East England"),
}


def round_coords(coords):
    if isinstance(coords[0], (int, float)):
        return [round(c, DECIMALS) for c in coords]
    return [round_coords(c) for c in coords]


def main(source: Path) -> None:
    neso = json.loads(source.read_text())
    to_wgs84 = Transformer.from_crs("EPSG:27700", "EPSG:4326", always_xy=True).transform

    features = []
    for f in neso["features"]:
        region_id, name = NESO_TO_CARBON[f["properties"]["Name"]]
        geom = shape(f["geometry"]).simplify(SIMPLIFY_METRES, preserve_topology=True)
        # interleaved=False: pass x and y as separate arrays, the shape pyproj's transform() expects
        geom = mapping(shapely.transform(geom, to_wgs84, interleaved=False))
        geom["coordinates"] = round_coords(geom["coordinates"])
        features.append({
            "type": "Feature",
            "id": region_id,                      # Grafana's Dynamic GeoJSON layer joins on this
            "properties": {"region_id": region_id, "region_name": name,
                           "dno": f["properties"]["DNO_Full"]},
            "geometry": geom,
        })

    features.sort(key=lambda feat: feat["id"])
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(json.dumps({
        "type": "FeatureCollection",
        "attribution": "Boundaries: NESO, GIS Boundaries for GB DNO Licence Areas (2024-05-03), "
                       "NESO Open Data Licence",
        "features": features,
    }, separators=(",", ":")))
    print(f"wrote {OUTPUT} ({OUTPUT.stat().st_size / 1024:.0f} KB, {len(features)} regions)")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
