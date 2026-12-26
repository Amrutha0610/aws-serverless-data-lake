"""Write the synthetic raw files to a folder: python scripts/write_sample_files.py data"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from parcel_lake.generator import build_files  # noqa: E402

target = Path(sys.argv[1] if len(sys.argv) > 1 else "data")
files = build_files()
for key, content in files.items():
    path = target / key
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
print(f"Wrote {len(files)} files to {target}")
