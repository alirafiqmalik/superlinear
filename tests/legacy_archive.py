"""The tar archives of campaigns before ADR 0013. The controller only reads them."""

import hashlib
import io
import tarfile
from pathlib import Path


def snapshot(bundle, manifest, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(destination, "w:gz") as archive:
        for entry in manifest["files"]:
            path = Path(bundle["path"]) / entry["path"]
            data = path.read_bytes()
            if path.is_symlink() or hashlib.sha256(data).hexdigest() != entry["sha256"]:
                raise ValueError("source changed during snapshot")
            info = tarfile.TarInfo(entry["path"])
            info.size, info.mode = len(data), entry["mode"]
            archive.addfile(info, io.BytesIO(data))
