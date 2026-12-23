import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = Path(os.environ.get("W5_DATA_DIR", ROOT / "data"))
RESULTS = ROOT / "results"
RUNS = int(os.environ.get("W5_RUNS", "3"))
SALT = int(os.environ.get("W5_SALT", "16"))


def get_sid():
    return int(sys.argv[1])


def trips_path(sid):
    return str(DATA / f"trips_{sid}")


def zones_path(sid):
    return str(DATA / f"zones_{sid}.csv")


def lake_path(sid, name):
    return str(DATA / "lake" / f"{name}_{sid}")


def save_json(name, obj):
    RESULTS.mkdir(exist_ok=True)
    with open(RESULTS / name, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2, default=str)


def save_text(name, text):
    RESULTS.mkdir(exist_ok=True)
    with open(RESULTS / name, "w", encoding="utf-8") as f:
        f.write(text)


def load_json(name):
    with open(RESULTS / name, encoding="utf-8") as f:
        return json.load(f)
