#!/usr/bin/env python3
"""Verify anonymous hosted bytes against an exact Midnight Drop git revision."""
from __future__ import annotations

import argparse
import hashlib
import re
import subprocess
from typing import Callable
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from build_incident_desk import ASSETS, CONSOLE, RELATIVE_DOC, ROOT, SHA, TICKET

DEFAULT_URL = "https://midnight-drop-incident-desk.saikondapalli24.chatgpt.site/"
MAX_BYTES = 256 * 1024
BLOB_URL = "https://github.com/Karan240997/midnight-drop/blob"


def git_blob(revision: str, path: str) -> bytes:
    proc = subprocess.run(
        ("git", "show", f"{revision}:{path}"), cwd=ROOT, capture_output=True, check=False
    )
    if proc.returncode:
        raise ValueError(f"{path} absent from {revision}; fetch the exact release commit")
    return proc.stdout


def expected_release(revision: str, read: Callable[[str, str], bytes] = git_blob) -> dict[str, bytes]:
    if not SHA.fullmatch(revision):
        raise ValueError("provide a full, lowercase, 40-character Git commit SHA")
    console = CONSOLE.relative_to(ROOT).as_posix()
    ticket = TICKET.relative_to(ROOT).as_posix()
    html = read(revision, f"{console}/index.html").decode("utf-8")

    def pin(match: re.Match[str]) -> str:
        relative = match.group(1)
        segments = relative.split("/")
        if any(segment in ("", ".", "..") for segment in segments):
            raise ValueError("invalid evidence path in pinned source")
        read(revision, f"{ticket}/{relative}")  # require target in the same snapshot
        return f'href="{BLOB_URL}/{revision}/{ticket}/{relative}"'

    html, count = RELATIVE_DOC.subn(pin, html)
    if not count or 'href="../' in html:
        raise ValueError("unexpected evidence link in pinned source")
    return {"index.html": html.encode("utf-8"),
            **{asset: read(revision, f"{console}/{asset}") for asset in ASSETS}}


def fetch(url: str) -> bytes:
    request = Request(url, headers={"User-Agent": "Midnight-Drop-Release-Check/1.0"})
    with urlopen(request, timeout=20) as response:
        if response.status != 200 or response.geturl() != url:
            raise ValueError(f"unexpected response or redirect for {url}")
        body = response.read(MAX_BYTES + 1)
        if len(body) > MAX_BYTES:
            raise ValueError(f"asset larger than verification limit: {url}")
        return body


def verify(base: str, expected: dict[str, bytes], get: Callable[[str], bytes] = fetch) -> dict[str, str]:
    url = urlsplit(base)
    if (url.scheme != "https" or not url.hostname or url.username is not None
            or url.password is not None or url.query or url.fragment):
        raise ValueError("provide an HTTPS deployment base URL without credentials, query or fragment")
    base = base.rstrip("/") + "/"
    failures = []
    hashes = {}
    for name, want in expected.items():
        got = get(base if name == "index.html" else base + name)
        actual = hashlib.sha256(got).hexdigest()
        if got != want:
            failures.append(f"{name}: expected {hashlib.sha256(want).hexdigest()}, got {actual}")
        hashes[name] = actual
    if failures:
        raise ValueError("release mismatch:\n" + "\n".join(failures))
    return hashes


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revision", help="full SHA pinned in the deployed evidence URLs")
    parser.add_argument("--url", default=DEFAULT_URL)
    args = parser.parse_args()
    try:
        for name, digest in verify(args.url, expected_release(args.revision)).items():
            print(f"PASS {name} {digest}")
    except (ValueError, OSError) as exc:
        parser.exit(1, f"{exc}\n")
