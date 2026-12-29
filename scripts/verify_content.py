#!/usr/bin/env python3
"""Tiered content and version-sync contract gates for quepaxa."""

from __future__ import annotations

import json
import re
from pathlib import Path

CONDITION_CATEGORIES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("governor", re.compile(r"\b(governor|powersave)\b", re.I)),
    ("sampling", re.compile(r"\bmedian of \d+|\b\d+ interleaved\b", re.I)),
    ("warmup", re.compile(r"\b\d+ warmups?\b", re.I)),
    ("cpu", re.compile(r"\b(Ryzen|Xeon|EPYC|Core i[3579]|Apple M\d)\b", re.I)),
    ("threads", re.compile(r"\b\d+ threads\b", re.I)),
    ("build", re.compile(r"--release\b|--lto\b|\bbuild profile\b", re.I)),
)

INVENTORY_CATEGORIES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("file_count", re.compile(r"\b\d[\d,]*\s+(?:non-test|production|test)?\s*(?:`?\.\w+`?\s+)?files\b", re.I)),
    ("line_count", re.compile(r"\b\d[\d,]*\s+(?:non-test|production|test)\s+lines\b", re.I)),
    ("mutant_count", re.compile(r"\b\d[\d,]*\s+(?:negative-control\s+)?mutants?\b", re.I)),
    ("env_skip", re.compile(r"\b\d[\d,]*\s+env(?:ironment)?\s+skips?\b", re.I)),
    ("ci_gate", re.compile(r"\b\d+\s*/\s*\d+\s+CI\s+gates?\b", re.I)),
)

COMMIT_HASH_RE = re.compile(r"\bcommit\s+`?[0-9a-f]{7,}`?\b", re.I)

LANDING_FORBIDDEN: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("nproc", re.compile(r"\bnproc=", re.I)),
    ("load_avg", re.compile(r"\bload avg\b", re.I)),
    ("exit_code", re.compile(r"\bEXIT=\d+\b")),
    ("wave_tag", re.compile(r"\bwave\s+\d+\b", re.I)),
    ("mutant", re.compile(r"\bmutants?\b", re.I)),
    ("non_test", re.compile(r"\bnon-test\b", re.I)),
)

BANNED_COPY_TERMS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bseamless(?:ly)?\b", re.I),
    re.compile(r"\belevate\b", re.I),
    re.compile(r"\breimagined\b", re.I),
    re.compile(r"\bdelve\b", re.I),
    re.compile(r"\bshowcase\b", re.I),
    re.compile(r"\blandscape\b", re.I),
    re.compile(r"\bvibrant\b", re.I),
    re.compile(r"\bboasts\b", re.I),
    re.compile(r"\bserves as\b", re.I),
    re.compile(r"\bstands as\b", re.I),
    re.compile(r"\bnot just\b", re.I),
    re.compile(r"\bcrucial\b", re.I),
    re.compile(r"\badditionally\b", re.I),
    re.compile(r"\bfoster\b", re.I),
    re.compile(r"\bpivotal\b", re.I),
    re.compile(r"\bunderscore\b", re.I),
    re.compile(r"\btestament\b", re.I),
    re.compile(r"\butilize\b", re.I),
    re.compile(r"\bleverage\b", re.I),
)

ALLOW_RE = re.compile(r"<!--\s*content-allow\s+([A-Z0-9-]+)\s*:\s*[^-]+-->")
URL_RE = re.compile(r"https?://[^\s)>\]]+")
CODE_SPAN_RE = re.compile(r"`[^`\n]+`")


def _has_allow(prev_line: str, rule_id: str) -> bool:
    m = ALLOW_RE.search(prev_line)
    return bool(m and m.group(1) == rule_id)


def check_landing_html(raw_html: str, rel_path: str) -> list[str]:
    errors: list[str] = []
    no_style = re.sub(r"<style\b[^>]*>.*?</style>", "", raw_html, flags=re.S | re.I)
    body_only = re.sub(r"<script\b[^>]*>.*?</script>", "", no_style, flags=re.S | re.I)
    prose_only = re.sub(r"<pre\b[^>]*>.*?</pre>", " ", body_only, flags=re.S | re.I)
    prose_only = re.sub(r"<code\b[^>]*>.*?</code>", " ", prose_only, flags=re.S | re.I)
    prose_only = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", prose_only))
    visible_text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", body_only))
    script_notes = " ".join(
        m.group(1) for m in re.finditer(r'note\s*:\s*"([^"]*)"', no_style)
    )
    scan_prose = f"{prose_only} {script_notes}".strip()
    scan_all = f"{visible_text} {script_notes}".strip()

    cm = COMMIT_HASH_RE.search(scan_prose)
    if cm:
        errors.append(f"[PLACE-01] {rel_path}: landing page contains commit hash ('{cm.group(0)}')")

    for label, pat in CONDITION_CATEGORIES:
        m = pat.search(scan_prose)
        if m:
            errors.append(
                f"[PLACE-02] {rel_path}: landing page contains benchmark condition ({label}: '{m.group(0)}')"
            )

    for label, pat in LANDING_FORBIDDEN:
        m = pat.search(scan_all)
        if m:
            errors.append(
                f"[META-01] {rel_path}: landing page contains internal/audit phrase ({label}: '{m.group(0)}')"
            )

    for pat in BANNED_COPY_TERMS:
        m = pat.search(scan_prose)
        if m:
            errors.append(f"[SLOP-01] {rel_path}: contains banned copy term ('{m.group(0)}')")

    return errors


def check_readme_prose(markdown: str, rel_path: str) -> list[str]:
    errors: list[str] = []
    in_fence = False
    in_methodology = False
    prev_line = ""
    for raw in markdown.splitlines():
        if raw.lstrip().startswith("```"):
            in_fence = not in_fence
            prev_line = raw
            continue
        if in_fence:
            prev_line = raw
            continue
        if re.match(r"^#{1,3}\s+", raw):
            in_methodology = bool(re.match(r"^#{2,3}\s+methodology\b", raw, re.I))
            prev_line = raw
            continue
        trimmed = raw.strip()
        if not trimmed or trimmed.startswith("<!--") or in_methodology:
            prev_line = raw
            continue

        prose_no_urls = URL_RE.sub(" ", trimmed)
        prose = CODE_SPAN_RE.sub(" ", prose_no_urls)

        cm = COMMIT_HASH_RE.search(prose_no_urls)
        if cm and not _has_allow(prev_line, "PLACE-01"):
            errors.append(f"[PLACE-01] {rel_path}: contains commit hash ('{cm.group(0)}') outside ## Methodology")

        cond_hits = [k for k, pat in CONDITION_CATEGORIES if pat.search(prose)]
        if len(cond_hits) >= 3 and not _has_allow(prev_line, "PLACE-02"):
            errors.append(f"[PLACE-02] {rel_path}: mixes {len(cond_hits)} test conditions ({', '.join(cond_hits)})")

        inv_hits = [k for k, pat in INVENTORY_CATEGORIES if pat.search(trimmed)]
        if len(inv_hits) >= 2 and not _has_allow(prev_line, "INV-01"):
            errors.append(f"[INV-01] {rel_path}: mixes {len(inv_hits)} inventory counts ({', '.join(inv_hits)})")

        for pat in BANNED_COPY_TERMS:
            m = pat.search(prose)
            if m and not _has_allow(prev_line, "SLOP-01"):
                errors.append(f"[SLOP-01] {rel_path}: contains banned copy term ('{m.group(0)}')")

        prev_line = raw
    return errors


def _parse_workspace_version(cargo_toml: str) -> str | None:
    in_pkg = False
    for raw in cargo_toml.splitlines():
        line = raw.strip()
        if line.startswith("["):
            in_pkg = line == "[workspace.package]"
            continue
        if in_pkg:
            m = re.match(r'^version\s*=\s*"([^"]+)"', line)
            if m:
                return m.group(1)
    return None


def check_version_sync(root: Path) -> list[str]:
    errors: list[str] = []
    cargo = root / "Cargo.toml"
    if not cargo.is_file():
        return ["[VER-01] missing Cargo.toml"]
    expected = _parse_workspace_version(cargo.read_text(encoding="utf-8"))
    if not expected:
        return ["[VER-01] Cargo.toml missing [workspace.package].version"]

    cff = root / "CITATION.cff"
    if cff.is_file():
        m = re.search(r"^version:\s*([^\s]+)\s*$", cff.read_text(encoding="utf-8"), flags=re.M)
        if not m or m.group(1) != expected:
            found = m.group(1) if m else "<missing>"
            errors.append(f"[VER-01] CITATION.cff version '{found}' != Cargo.toml '{expected}'")

    cm = root / "codemeta.json"
    if cm.is_file():
        try:
            ver = json.loads(cm.read_text(encoding="utf-8")).get("version")
            if ver != expected:
                errors.append(f"[VER-01] codemeta.json version '{ver}' != Cargo.toml '{expected}'")
        except json.JSONDecodeError as exc:
            errors.append(f"[VER-01] codemeta.json invalid JSON: {exc}")

    idx = root / "site" / "index.html"
    if idx.is_file():
        raw_html = idx.read_text(encoding="utf-8")
        m = re.search(
            r'<script\s+type="application/ld\+json"\s*>(.*?)</script>',
            raw_html,
            flags=re.S | re.I,
        )
        if m:
            try:
                obj = json.loads(m.group(1))
                for node in obj.get("@graph", [obj]):
                    t = node.get("@type")
                    types = [t] if isinstance(t, str) else list(t or [])
                    if "SoftwareApplication" in types:
                        ver = node.get("softwareVersion")
                        if ver != expected:
                            errors.append(
                                f"[VER-01] site/index.html JSON-LD softwareVersion '{ver}' != Cargo.toml '{expected}'"
                            )
            except json.JSONDecodeError as exc:
                errors.append(f"[VER-01] site/index.html invalid JSON-LD: {exc}")
        body_no_script = re.sub(r"<(script|style)\b[^>]*>.*?</\1>", "", raw_html, flags=re.S | re.I)
        visible_text = re.sub(r"<[^>]+>", " ", body_no_script)
        if f"v{expected}" not in visible_text:
            errors.append(f"[VER-01] site/index.html visible body missing version 'v{expected}'")

    return errors


def check_faq_parity(root: Path) -> list[str]:
    errors: list[str] = []
    faq_md = root / "docs" / "faq.md"
    idx = root / "site" / "index.html"
    if not faq_md.is_file() or not idx.is_file():
        return errors

    md_qs = [
        line[3:].strip()
        for line in faq_md.read_text(encoding="utf-8").splitlines()
        if line.startswith("## ")
    ]
    raw_html = idx.read_text(encoding="utf-8")
    m = re.search(
        r'<script\s+type="application/ld\+json"\s*>(.*?)</script>',
        raw_html,
        flags=re.S | re.I,
    )
    if not m:
        return errors
    try:
        obj = json.loads(m.group(1))
    except json.JSONDecodeError:
        return errors

    ld_qs: list[str] = []
    for node in obj.get("@graph", [obj]):
        if node.get("@type") == "FAQPage":
            for ent in node.get("mainEntity", []):
                q = str(ent.get("name", "")).strip()
                if q:
                    ld_qs.append(q)

    if md_qs != ld_qs:
        errors.append(
            f"[FAQ-01] docs/faq.md questions ({len(md_qs)}) != site/index.html FAQPage ({len(ld_qs)})"
        )
    return errors


def verify_content_contracts(root: Path) -> list[str]:
    errors: list[str] = []
    idx = root / "site" / "index.html"
    if idx.is_file():
        errors.extend(check_landing_html(idx.read_text(encoding="utf-8"), "site/index.html"))

    readme = root / "README.md"
    if readme.is_file():
        errors.extend(check_readme_prose(readme.read_text(encoding="utf-8"), "README.md"))

    errors.extend(check_version_sync(root))
    errors.extend(check_faq_parity(root))
    return errors
