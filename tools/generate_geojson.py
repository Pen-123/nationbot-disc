#!/usr/bin/env python3
"""Regenerate NationBot's committed geo data. DEV-ONLY / LOCAL ONLY.

This is the heavy job (geopandas/shapely + a Natural Earth download). It must
never run on the bot host or at bot startup. Run it on a dev machine, then
commit the outputs it writes:

    python3 -m venv .venv-heavy
    .venv-heavy/bin/pip install -r requirements-heavy.txt
    .venv-heavy/bin/python tools/generate_geojson.py

Outputs (committed to the repo):
    province_areas.json    {country_name: area_km2}
    data/map_polygons.json [{name, subregion, polygons: [[[lon, lat], ...]]}]
                           simplified polygons the bot renders with Pillow only
    regions.geojson        full GeoJSON, for local inspection (gitignored)
"""
import io
import json
import logging
import shutil
import tempfile
import zipfile
from pathlib import Path

import geopandas as gpd
import pandas as pd
import requests
from shapely.geometry import MultiPolygon, Polygon, box

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parent.parent
NATURAL_EARTH_URL = (
    "https://naturalearth.s3.amazonaws.com/110m_cultural/"
    "ne_110m_admin_0_countries.zip"
)

# Natural Earth NAME -> the province name the game uses.
NAME_ALIASES = {
    "United States of America": "United States",
    "Bosnia and Herz.": "Bosnia and Herzegovina",
    "Dominican Rep.": "Dominican Republic",
    "Dem. Rep. Congo": "DR Congo",
    "Congo": "Republic of the Congo",
    "eSwatini": "Eswatini",
    "Czech Republic": "Czechia",
    "Macedonia": "North Macedonia",
    "W. Sahara": "Western Sahara",
    "Central African Rep.": "Central African Republic",
    "S. Sudan": "South Sudan",
    "Eq. Guinea": "Equatorial Guinea",
    "Solomon Is.": "Solomon Islands",
    "Falkland Is.": "Falkland Islands",
    "Côte d'Ivoire": "Ivory Coast",
    "Cabo Verde": "Cape Verde",
}

region_country_mapping = {
    "Western Europe": [
        "France", "Germany", "United Kingdom", "Ireland", "Netherlands", "Belgium", 
        "Luxembourg", "Switzerland", "Austria", "Monaco", "Andorra", "Liechtenstein"
    ],
    "Eastern Europe": [
        "Poland", "Czech Republic", "Czechia", "Slovakia", "Hungary", "Romania", 
        "Bulgaria", "Ukraine", "Belarus", "Moldova", "Russia"
    ],
    "Southern Europe": [
        "Portugal", "Spain", "Italy", "Greece", "Croatia", "Slovenia", 
        "Bosnia and Herzegovina", "Bosnia and Herz.", "Serbia", "Montenegro", 
        "Albania", "North Macedonia", "Macedonia", "Kosovo", "Malta", "Cyprus", 
        "N. Cyprus", "San Marino", "Vatican"
    ],
    "Northern Europe": [
        "Norway", "Sweden", "Finland", "Denmark", "Iceland", "Estonia", 
        "Latvia", "Lithuania", "Greenland", "Faroe Is."
    ],
    "Central Asia": [
        "Kazakhstan", "Uzbekistan", "Turkmenistan", "Kyrgyzstan", "Tajikistan", "Afghanistan"
    ],
    "East Asia": [
        "China", "Japan", "South Korea", "North Korea", "Dem. Rep. Korea", "Korea", 
        "Mongolia", "Taiwan"
    ],
    "South Asia": [
        "India", "Pakistan", "Bangladesh", "Sri Lanka", "Nepal", "Bhutan"
    ],
    "Southeast Asia": [
        "Thailand", "Vietnam", "Indonesia", "Philippines", "Malaysia", "Singapore", 
        "Cambodia", "Laos", "Timor-Leste", "Brunei", "Myanmar"
    ],
    "Middle East": [
        "Turkey", "Iran", "Iraq", "Syria", "Lebanon", "Israel", "Palestine", 
        "Jordan", "Saudi Arabia", "Yemen", "Oman", "United Arab Emirates", "UAE", 
        "Qatar", "Kuwait", "Bahrain", "Georgia", "Armenia", "Azerbaijan"
    ],
    "North Africa": [
        "Morocco", "Algeria", "Tunisia", "Libya", "Egypt", "Western Sahara", "W. Sahara"
    ],
    "West Africa": [
        "Mauritania", "Senegal", "Gambia", "Mali", "Burkina Faso", "Benin", "Togo", 
        "Ghana", "Ivory Coast", "Côte d'Ivoire", "Liberia", "Sierra Leone", "Guinea", 
        "Guinea-Bissau", "Cape Verde", "Nigeria", "Niger"
    ],
    "Central Africa": [
        "Chad", "Cameroon", "Central African Republic", "Central African Rep.", "C.A.R.", 
        "DR Congo", "Democratic Republic of the Congo", "Dem. Rep. Congo", 
        "Congo (Kinshasa)", "Republic of Congo", "Congo (Brazzaville)", "Congo", 
        "Gabon", "Equatorial Guinea", "Eq. Guinea", "Sao Tome and Principe"
    ],
    "East Africa": [
        "Sudan", "South Sudan", "S. Sudan", "Eritrea", "Ethiopia", "Djibouti", 
        "Somalia", "Somaliland", "Kenya", "Uganda", "Rwanda", "Burundi", 
        "Tanzania", "United Republic of Tanzania", "Mozambique", "Madagascar", 
        "Comoros", "Seychelles", "Mauritius"
    ],
    "Southern Africa": [
        "Angola", "Zambia", "Malawi", "Zimbabwe", "Botswana", "Namibia", 
        "South Africa", "Eswatini", "eSwatini", "Swaziland", "Lesotho"
    ],
    "Western North America": [
        "Canada", "United States", "United States of America", "USA"
    ],
    "Central North America": [
        "Mexico"
    ],
    "Eastern North America": [
        "United States", "United States of America", "USA"
    ],
    "Central America": [
        "Guatemala", "Belize", "Honduras", "El Salvador", "Nicaragua", "Costa Rica", "Panama"
    ],
    "Caribbean": [
        "Cuba", "Haiti", "Dominican Rep.", "Dominican Republic", "Jamaica", 
        "Bahamas", "Trinidad and Tobago", "Barbados", "St. Lucia", "St. Vincent", 
        "Grenada", "Antigua and Barbuda", "Dominica", "St. Kitts and Nevis"
    ],
    "Northern South America": [
        "Venezuela", "Colombia", "Guyana", "Suriname", "French Guiana"
    ],
    "Western South America": [
        "Ecuador", "Peru", "Bolivia", "Chile"
    ],
    "Eastern South America": [
        "Brazil"
    ],
    "Southern Cone": [
        "Argentina", "Uruguay", "Paraguay", "Falkland Is."
    ],
    "Australia": [
        "Australia"
    ],
    "New Zealand": [
        "New Zealand"
    ],
    "Pacific Islands": [
        "Fiji", "Solomon Islands", "Solomon Is.", "Vanuatu", "Papua New Guinea", 
        "Samoa", "Tonga", "Micronesia", "Marshall Islands", "Marshall Is.", 
        "Palau", "Nauru", "Kiribati", "Tuvalu"
    ],
    "Antarctic Peninsula": [],
    "East Antarctica": [],
    "West Antarctica": [],
}


def map_country_to_region(row):
    names_to_check = set()
    for col in ["NAME", "ADMIN", "NAME_LONG", "SOVEREIGNT", "GEOUNIT"]:
        if col in row and pd.notna(row[col]):
            names_to_check.add(str(row[col]).strip().lower())
    for region, countries in region_country_mapping.items():
        for country in countries:
            if country.lower() in names_to_check:
                return region
    return None


def download_world():
    print("Downloading world map data...")
    response = requests.get(
        NATURAL_EARTH_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=120
    )
    response.raise_for_status()
    tmp = Path(tempfile.mkdtemp(prefix="nationbot-geo-"))
    try:
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
            archive.extractall(tmp)
        return gpd.read_file(tmp / "ne_110m_admin_0_countries.shp")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def exterior_rings(geometry):
    """Yield exterior rings of a Polygon/MultiPolygon (holes are drawn over
    by the smaller country inside them because entries are area-sorted)."""
    if isinstance(geometry, Polygon):
        yield geometry.exterior
    elif isinstance(geometry, MultiPolygon):
        for part in geometry.geoms:
            yield part.exterior
    elif hasattr(geometry, "geoms"):
        for part in geometry.geoms:
            yield from exterior_rings(part)


def build_map_polygons(world):
    """Compact simplified polygons for the Pillow renderer.

    Clipped to lon [-180, 180] so Russia/Fiji (which cross the antimeridian
    in Natural Earth) don't streak a polygon across the whole map.
    """
    clip = box(-180, -90, 180, 90)
    entries = []
    for _, row in world.iterrows():
        geometry = row.geometry
        if geometry is None or geometry.is_empty:
            continue
        if not geometry.is_valid:
            geometry = geometry.buffer(0)
        geometry = geometry.intersection(clip)
        geometry = geometry.simplify(0.05, preserve_topology=True)
        if geometry.is_empty:
            continue

        polygons = []
        for ring in exterior_rings(geometry):
            coords = []
            for lon, lat in ring.coords:
                point = [round(float(lon), 2), round(float(lat), 2)]
                if not coords or coords[-1] != point:
                    coords.append(point)
            if len(coords) >= 4:
                polygons.append(coords)
        if not polygons:
            continue

        name = NAME_ALIASES.get(row["NAME"], row["NAME"])
        entries.append(
            {
                "name": name,
                "subregion": row["subregion"],
                "polygons": polygons,
                "_area": float(geometry.area),
            }
        )

    # Largest first so small countries (Lesotho, enclaves, islands) are
    # drawn on top of the big neighbours that surround them.
    entries.sort(key=lambda entry: entry["_area"], reverse=True)
    for entry in entries:
        del entry["_area"]
    return entries


def main():
    world = download_world()
    world["subregion"] = world.apply(map_country_to_region, axis=1)

    unmapped = world[world["subregion"].isna()]
    for name in sorted(unmapped["NAME"].unique()):
        logger.warning("Unmapped country (dropped): %s", name)
    world = world.dropna(subset=["subregion"]).copy()
    world["NAME"] = world["NAME"].replace(NAME_ALIASES)

    # --- province_areas.json (same method/format as the original script) ---
    world_proj = world.to_crs("EPSG:3857")
    world_proj["area_km2"] = world_proj.geometry.area / 1_000_000
    province_areas = {
        row["NAME"]: round(float(row["area_km2"]), 0)
        for _, row in world_proj.iterrows()
    }
    with open(ROOT / "province_areas.json", "w") as f:
        json.dump(province_areas, f, indent=2, sort_keys=True)
    print(f"province_areas.json created ({len(province_areas)} countries).")

    # --- data/map_polygons.json (what the bot actually renders) ---
    entries = build_map_polygons(world)
    (ROOT / "data").mkdir(exist_ok=True)
    with open(ROOT / "data" / "map_polygons.json", "w") as f:
        json.dump(entries, f, separators=(",", ":"))
    size_kb = (ROOT / "data" / "map_polygons.json").stat().st_size // 1024
    print(f"data/map_polygons.json created ({len(entries)} countries, {size_kb} KiB).")

    # --- regions.geojson (local inspection only, gitignored) ---
    world.to_file(ROOT / "regions.geojson", driver="GeoJSON")
    print("regions.geojson created (gitignored, do not commit).")


if __name__ == "__main__":
    main()
