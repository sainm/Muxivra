"""Validate and extract the actual distribution archive used by integration tests."""

import hashlib
import os
from pathlib import Path
import stat
import sys
from zipfile import ZipFile

REQUIRED_DOCS = {
    "README.md",
    "configs/gateway.example.yaml",
    "docs/API.md",
    "docs/ARCHITECTURE.md",
    "docs/openapi.yaml",
    "docs/ACCEPTANCE.md",
    "docs/USER_GUIDE.ja.md",
    "docs/OPERATIONS_RUNBOOK.ja.md",
    "docs/DETAILED_ARCHITECTURE.ja.md",
}


def verify(archive: Path, dest: Path, binary: str) -> None:
    checksum = archive.with_name(archive.name + ".sha256")
    digest = hashlib.sha256()
    with archive.open("rb") as package:
        for block in iter(lambda: package.read(1024 * 1024), b""):
            digest.update(block)
    assert checksum.read_text(encoding="ascii").split() == [digest.hexdigest(), archive.name], checksum

    with ZipFile(archive) as z:
        entries = z.infolist()
        assert len(entries) == len(REQUIRED_DOCS) + 1, "unexpected package inventory"
        assert set(z.namelist()) == REQUIRED_DOCS | {binary}, "unexpected package paths"
        for info in entries:
            assert info.file_size > 0 and not info.is_dir(), info.filename
            assert not stat.S_ISLNK(info.external_attr >> 16), info.filename
        assert z.testzip() is None, "bad ZIP CRC"
        dest.mkdir(parents=True, exist_ok=True)
        z.extractall(dest)
        if os.name != "nt":
            # zipfile does not restore Unix mode bits. Check the archived mode
            # rather than silently granting executable permission to a bad package.
            mode = stat.S_IMODE(z.getinfo(binary).external_attr >> 16)
            assert mode & stat.S_IXUSR, "packaged binary lacks owner execute permission"
            (dest / binary).chmod(mode)


if __name__ == "__main__":
    verify(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
