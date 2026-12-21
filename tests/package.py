"""Create reproducible-content portable distribution and SHA-256 checksum."""
import hashlib
from pathlib import Path
import os
import sys
import zipfile

binary = Path(sys.argv[1])
name = sys.argv[2]
root = Path(__file__).resolve().parent.parent
out = root / "dist"
out.mkdir(exist_ok=True)
archive = out / f"muxivra-{name}.zip"
with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
    z.write(binary, binary.name)
    for path in [
        "README.md", "configs/gateway.example.yaml", "docs/API.md",
        "docs/ARCHITECTURE.md", "docs/openapi.yaml", "docs/ACCEPTANCE.md",
        "docs/USER_GUIDE.ja.md", "docs/OPERATIONS_RUNBOOK.ja.md",
        "docs/DETAILED_ARCHITECTURE.ja.md",
    ]:
        z.write(root/path, path)
(out / (archive.name + ".sha256")).write_text(hashlib.sha256(archive.read_bytes()).hexdigest()+"  "+archive.name+"\n",encoding="ascii")
print(archive)
