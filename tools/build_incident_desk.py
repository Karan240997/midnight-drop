#!/usr/bin/env python3
"""Stage only the allowlisted static Incident Desk assets for hosting."""
from __future__ import annotations

import argparse
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
TICKET = ROOT / "projects" / "ticket_drop"
CONSOLE = TICKET / "console"
ASSETS = ("style.css", "model.js", "desk.js", "native-capture.js", "native-proof.js")
RELATIVE_DOC = re.compile(r'href="\.\./([^"#]+\.md)"')
SHA = re.compile(r"[0-9a-f]{40}")


def build(output: Path, revision: str) -> None:
    if not SHA.fullmatch(revision):
        raise ValueError("use the full public GitHub commit SHA for evidence links")
    if output.exists() and any(output.iterdir()):
        raise ValueError("use an empty staging directory")
    html = (CONSOLE / "index.html").read_text(encoding="utf-8")

    def document_link(match: re.Match[str]) -> str:
        relative = match.group(1)
        path = (TICKET / relative).resolve()
        if not path.is_relative_to(TICKET) or not path.is_file():
            raise ValueError(f"unknown evidence document: {relative}")
        return ('href="https://github.com/Karan240997/midnight-drop/blob/'
                f'{revision}/projects/ticket_drop/{relative}"')

    html, count = RELATIVE_DOC.subn(document_link, html)
    if not count or 'href="../' in html:
        raise ValueError("unexpected evidence link")
    output.mkdir(parents=True, exist_ok=True)
    for asset in ASSETS:
        (output / asset).write_bytes((CONSOLE / asset).read_bytes())
    (output / "index.html").write_text(html, encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("revision", help="public commit pinned in evidence links")
    args = parser.parse_args()
    build(args.directory, args.revision)
