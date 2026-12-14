"""
Lakes CLAY has already processed.

CLAY writes one folder per lake inside ``LAKE_OUTPUT_FOLDER`` (set in
GLHE/CLAY/globals.py, "LakeOutputDirectory" by default), each holding a
config.json. A lake only counts as complete if every product CLAY ran for it
succeeded (see ``run_complete``).
"""

import json
from pathlib import Path

import GLHE.CLAY.globals as clay_globals


def run_complete(folder: Path, config: dict) -> bool:
    """True if every ``run_on_start`` product in the folder's
    ``*_data_products.json`` (CLAY's per-product record) has ``loaded`` set, i.e.
    succeeded. A missing or unreadable record counts as incomplete."""
    value = config.get("DATA_PRODUCTS_CONFIG")
    if not value:
        return False
    for path in (Path(value), folder / value, folder / Path(value).name):
        if path.is_file():
            try:
                products = json.loads(path.read_text())
            except (OSError, ValueError):
                return False
            return all(
                p.get("loaded") for p in products.values() if p.get("run_on_start")
            )
    return False


def list_processed_lakes(root=None) -> list[dict]:
    """``[{"name", "hylak_id", "output_dir", "complete"}, ...]`` for every lake
    folder in ``root`` (default: CLAY's output folder), sorted by name."""
    root = Path(root or clay_globals.config["DIRECTORIES"]["LAKE_OUTPUT_FOLDER"])
    lakes = []
    for config_path in root.glob("*/config.json"):
        try:
            config = json.loads(config_path.read_text())
        except (OSError, ValueError):
            continue  # a half-written or broken folder
        lakes.append(
            {
                "name": config.get("LAKE_NAME", config_path.parent.name),
                "hylak_id": config.get("HYLAK_ID"),
                "output_dir": str(config_path.parent.resolve()),
                "complete": run_complete(config_path.parent, config),
            }
        )
    return sorted(lakes, key=lambda lake: lake["name"].lower())
