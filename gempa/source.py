"""Audit snapshot sumber TSV tanpa mengubah berkas asli."""

import argparse
import csv
import hashlib
import json
from collections import Counter
from pathlib import Path


FILENAME = "katalog_gempa_v2.tsv"
MIN_ROWS = 500_000
MIN_BYTES = 500_000_000
SOURCE_URL = "https://www.kaggle.com/datasets/kekavigi/earthquakes-in-indonesia"
UPSTREAM_URL = "https://repogempa.bmkg.go.id/eventcatalog"
REGION = {"latitude_min": -12, "latitude_max": 8, "longitude_min": 93, "longitude_max": 142}
FIELDS = (
    "eventID", "datetime", "latitude", "longitude", "magnitude", "mag_type",
    "depth", "phasecount", "azimuth_gap", "location", "agency", "datetimeFM",
    "latFM", "lonFM", "magFM", "magTypeFM", "depthFM", "phasecountFM",
    "AzGapFM", "scalarMoment", "Mrr", "Mtt", "Mpp", "Mrt", "Mrp", "Mtp",
    "varianceReduction", "doubleCouple", "clvd", "strikeNP1", "dipNP1", "rakeNP1",
    "strikeNP2", "dipNP2", "rakeNP2", "azgapFM", "misfit",
)


def sha256(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def write_json(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def audit_source(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, delimiter="\t")
        fields = next(reader, [])
        if tuple(fields) != FIELDS:
            raise ValueError("Header TSV tidak sesuai dengan skema katalog gempa v2.")
        blanks = Counter(dict.fromkeys(fields, 0))
        years = Counter()
        id_prefix = Counter()
        mag_types = Counter()
        malformed = 0
        rows = 0
        outside = 0
        for cells in reader:
            rows += 1
            malformed += len(cells) != len(fields)
            values = dict(zip(fields, cells))
            blanks.update(field for field in fields if not values.get(field, "").strip())
            years[values.get("datetime", "").strip()[:4]] += 1
            id_prefix[values.get("eventID", "").strip()[:3]] += 1
            mag_types[values.get("mag_type", "").strip()] += 1
            try:
                latitude, longitude = float(values.get("latitude", "")), float(values.get("longitude", ""))
            except ValueError:
                continue
            if -90 <= latitude <= 90 and -180 <= longitude <= 180:
                inside = (
                    REGION["latitude_min"] <= latitude <= REGION["latitude_max"]
                    and REGION["longitude_min"] <= longitude <= REGION["longitude_max"]
                )
                outside += not inside
    size = path.stat().st_size
    return {
        "file": path.name, "bytes": size, "sha256": sha256(path), "rows": rows,
        "column_count": len(fields), "columns": fields,
        "minimum_rows": MIN_ROWS, "minimum_bytes": MIN_BYTES,
        "meets_minimum_volume": rows >= MIN_ROWS or size >= MIN_BYTES,
        "malformed_rows": malformed, "blank_cells_by_column": dict(blanks),
        "rows_by_year_raw": dict(sorted(years.items())),
        "event_id_prefixes": dict(id_prefix), "magnitude_types_raw": dict(mag_types),
        "regional_screening": {"outside": outside, "retained_for_validation": rows - outside, "region": REGION},
        "publisher_url": SOURCE_URL, "upstream_url": UPSTREAM_URL,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--output", type=Path, default=Path("hasil/profil_sumber.json"))
    args = parser.parse_args()
    write_json(args.output, audit_source(args.source))
