import csv
import json
import logging
import shutil
from pathlib import Path

LOG = logging.getLogger(__name__)


def is_archive(path: Path) -> bool:
    name = path.name.lower()
    return name.endswith((".zip", ".tar", ".tar.gz", ".tgz", ".tar.bz2", ".tar.xz"))


def checksum(path: Path) -> str:
    import hashlib

    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def validate_data_files(
    files: list[Path],
    file_format: str,
    quarantine_dir: Path,
    allow_empty: bool = False,
) -> list[Path]:
    valid_files = []
    quarantine_dir.mkdir(parents=True, exist_ok=True)

    def quarantine(path: Path, reason: str) -> None:
        destination = quarantine_dir / path.name
        if destination.exists():
            raise FileExistsError(f"Cannot quarantine {path}: {destination} already exists.")
        shutil.move(str(path), str(destination))
        LOG.warning("Quarantined %s: %s", path.name, reason)

    def _check_csv(path: Path) -> None:
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            next(csv.reader(f), None)

    def _check_json(path: Path) -> None:
        with path.open("r", encoding="utf-8") as f:
            json.load(f)

    def _check_parquet(path: Path) -> None:
        import pyarrow.parquet as pq

        pq.read_metadata(path)

    validators = {
        "csv": _check_csv,
        "json": _check_json,
        "parquet": _check_parquet,
    }

    fmt = file_format.lower()
    validator = validators.get(fmt)

    if validator is None:
        raise ValueError(f"Unsupported file format: {file_format}")

    for path in files:
        if not path.is_file():
            continue

        if path.suffix.lower() != f".{fmt}":
            quarantine(path, f"Unexpected file extension: {path.suffix}")
            continue

        if path.stat().st_size == 0:
            quarantine(path, "Empty file")
            continue

        try:
            validator(path)
        except (UnicodeDecodeError, json.JSONDecodeError, OSError, csv.Error) as exc:
            quarantine(path, f"Invalid file: {exc}")
        else:
            valid_files.append(path)

    if not valid_files and not allow_empty:
        raise ValueError("No valid data files remain after validation.")

    return valid_files
