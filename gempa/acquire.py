"""Simpan snapshot TSV utuh dan tulis log akuisisi yang dapat diaudit."""

import argparse
import shutil
from datetime import datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

from gempa.source import FILENAME, audit_source, sha256, write_json


def acquire(source, raw_dir, output_dir):
    raw_dir.mkdir(parents=True, exist_ok=True)
    destination = raw_dir / FILENAME
    if source.resolve() != destination.resolve():
        with NamedTemporaryFile(dir=raw_dir, suffix=".tsv.tmp", delete=False) as handle:
            temporary = Path(handle.name)
        try:
            shutil.copyfile(source, temporary)
            if sha256(source) != sha256(temporary):
                raise OSError("Checksum salinan berbeda dari sumber.")
            try:
                destination.hardlink_to(temporary)  # creation is exclusive if another run wins
            except FileExistsError:
                if sha256(destination) != sha256(temporary):
                    raise FileExistsError("Folder raw telah berisi snapshot lain. Gunakan --data-dir baru.")
        finally:
            temporary.unlink(missing_ok=True)
    profile = audit_source(destination)
    write_json(output_dir / "profil_sumber.json", profile)
    write_json(output_dir / "akuisisi.json", {
        "local_time": datetime.now(ZoneInfo("Asia/Jakarta")).isoformat(timespec="seconds"),
        "method": "Salinan byte-for-byte dari snapshot TSV yang diberikan secara lokal",
        "raw_file": destination.as_posix() if not destination.is_absolute() else f"raw/{FILENAME}",
        "files": 1,
        "bytes": profile["bytes"],
        "rows": profile["rows"],
        "sha256": profile["sha256"],
        "screening": profile["regional_screening"],
        "scope": "Penyaringan awal dihitung dari koordinat; salinan mentah tetap utuh dan filter diterapkan pada staging.",
    })
    return destination


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, default=Path("hasil"))
    args = parser.parse_args()
    acquire(args.source, args.data_dir / "raw", args.output_dir)
