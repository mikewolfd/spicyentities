"""Verify PEP 639 license metadata, LICENSE, and NOTICE bytes in the built wheel."""

from __future__ import annotations

import shutil
import subprocess
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_built_wheel_declares_apache_and_includes_license_and_notice(tmp_path: Path) -> None:
    uv = shutil.which("uv")
    assert uv is not None, "uv binary required to verify wheel license metadata"
    out_dir = tmp_path / "dist"
    subprocess.run(
        [uv, "build", "--wheel", "--no-sources", "--out-dir", str(out_dir), str(ROOT)],
        check=True,
        capture_output=True,
        text=True,
    )
    wheels = list(out_dir.glob("spicyentities-*.whl"))
    assert len(wheels) == 1
    with zipfile.ZipFile(wheels[0]) as zf:
        metadata_names = [n for n in zf.namelist() if n.endswith(".dist-info/METADATA")]
        assert len(metadata_names) == 1
        metadata = zf.read(metadata_names[0]).decode("utf-8")
        assert "License-Expression: Apache-2.0\n" in metadata
        assert "License-File: LICENSE\n" in metadata
        assert "License-File: NOTICE\n" in metadata
        for fname in ("LICENSE", "NOTICE"):
            entries = [n for n in zf.namelist() if n.endswith(f".dist-info/licenses/{fname}")]
            assert len(entries) == 1, f"Missing {fname} in wheel"
            assert zf.read(entries[0]) == (ROOT / fname).read_bytes()
        notice_text = (ROOT / "NOTICE").read_text(encoding="utf-8")
        assert "Michael F. Deeb and TealWolf Consulting LLC" in notice_text
