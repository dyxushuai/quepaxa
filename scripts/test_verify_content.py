#!/usr/bin/env python3
"""Regression fixtures for scripts/verify_content.py."""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from verify_content import check_landing_html, check_readme_prose, check_version_sync  # noqa: E402


def main() -> int:
    # Negative fixtures (must fail)
    errs = check_landing_html(
        '<main><p>EXIT=0, nproc=16, load avg 11.62.</p></main>'
        '<script>var BENCH = { h: { note: "commit 0bac929, median of 5 interleaved runs" } };</script>',
        "fixture.html",
    )
    assert any("PLACE-01" in e for e in errs), errs
    assert any("PLACE-02" in e for e in errs), errs
    assert any("META-01" in e for e in errs), errs

    errs = check_readme_prose(
        "Measured on AMD Ryzen 7 (16 threads, powersave governor, median of 9 runs).",
        "fixture.md",
    )
    assert any("PLACE-02" in e for e in errs), errs

    errs = check_readme_prose(
        "Verified with 4 TLA+ specs, 5 mutants, and 386 production files.",
        "fixture.md",
    )
    assert any("INV-01" in e for e in errs), errs

    with tempfile.TemporaryDirectory(prefix="qpx-ver-test-") as tmp:
        root = Path(tmp)
        (root / "site").mkdir()
        (root / "Cargo.toml").write_text('[workspace.package]\nversion = "1.0.0-rc.3"\n', encoding="utf-8")
        (root / "CITATION.cff").write_text("version: 0.9.0\n", encoding="utf-8")
        (root / "codemeta.json").write_text(json.dumps({"version": "0.9.0"}), encoding="utf-8")
        (root / "site" / "index.html").write_text(
            '<script type="application/ld+json">{"@graph":[{"@type":"SoftwareApplication","softwareVersion":"0.9.0"}]}</script>',
            encoding="utf-8",
        )
        ver_errs = check_version_sync(root)
        assert len(ver_errs) == 3, ver_errs

    # Positive fixtures (must pass)
    assert not check_landing_html(
        '<main><pre><code>cargo build --release</code></pre></main>'
        '<script>var BENCH = { h: { note: "Comparative measurements on Linux ext4." } };</script>',
        "fixture.html",
    )

    assert not check_readme_prose(
        "Single-host 16-vCPU VM results with fsynced ext4 disks. See docs/comparison.md.\n",
        "fixture.md",
    )

    exempt = (
        "<!-- content-allow PLACE-02: methodology note -->\n"
        "Measured on AMD Ryzen 7 (16 threads, powersave governor, median of 9 runs).\n"
    )
    assert not check_readme_prose(exempt, "fixture.md")

    with tempfile.TemporaryDirectory(prefix="qpx-ver-ok-") as tmp:
        root = Path(tmp)
        (root / "site").mkdir()
        (root / "Cargo.toml").write_text('[workspace.package]\nversion = "1.0.0-rc.3"\n', encoding="utf-8")
        (root / "CITATION.cff").write_text("version: 1.0.0-rc.3\n", encoding="utf-8")
        (root / "codemeta.json").write_text(json.dumps({"version": "1.0.0-rc.3"}), encoding="utf-8")
        (root / "site" / "index.html").write_text(
            '<script type="application/ld+json">{"@graph":[{"@type":"SoftwareApplication","softwareVersion":"1.0.0-rc.3"}]}</script>',
            encoding="utf-8",
        )
        assert not check_version_sync(root)

    print("OK: quepaxa verify_content fixtures passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
