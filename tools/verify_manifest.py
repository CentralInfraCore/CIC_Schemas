#!/usr/bin/env python3
"""Verify MANIFEST.sha256 against the exact committed Git tree inventory.

This detects missing, unexpected, duplicate and modified manifest entries.
Verification treats HEAD as the source inventory authority, then checks both
the manifest and working-tree bytes against its blobs. --write uses the staged
index so a manifest can be prepared for the next commit.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import stat
import subprocess  # nosec B404 -- fixed Git argv only; no shell or manifest-controlled command text.
import sys
from pathlib import Path

MANIFEST = "MANIFEST.sha256"
LINE = re.compile(r"^([0-9a-f]{64})  (.*)$")


class ManifestError(ValueError):
    pass


def index_files(root: Path) -> dict[str, tuple[str, str]]:
    raw = subprocess.run(  # nosec B603 -- constant Git argv, shell disabled; parsed paths are data only.
        ["git", "ls-files", "--stage", "-z"], cwd=root,
        check=True, capture_output=True,
    ).stdout  # nosec B607 -- executable lookup is constrained by the runner's trusted PATH.
    result: dict[str, tuple[str, str]] = {}
    for record in raw.split(b"\0"):
        if not record:
            continue
        try:
            header, raw_path = record.split(b"\t", 1)
            mode, _oid, stage = header.decode("ascii").split(" ")
            path = raw_path.decode("utf-8")
        except (ValueError, UnicodeDecodeError) as exc:
            raise ManifestError("cannot parse Git index inventory") from exc
        if stage != "0":
            raise ManifestError(f"unmerged index entry: {path}")
        if path == MANIFEST:
            continue
        if mode not in ("100644", "100755"):
            raise ManifestError(f"manifest scope contains non-regular Git entry: {path} ({mode})")
        if "\n" in path or "\\" in path:
            raise ManifestError(f"path cannot be represented safely in sha256sum format: {path!r}")
        if path in result:
            raise ManifestError(f"duplicate Git index path: {path}")
        result[path] = (mode, _oid)
    return result


def tree_files(root: Path) -> dict[str, tuple[str, str]]:
    raw = subprocess.run(  # nosec B603 -- constant Git argv, shell disabled; parsed paths are data only.
        ["git", "ls-tree", "-r", "-z", "HEAD"], cwd=root,
        check=True, capture_output=True,
    ).stdout  # nosec B607 -- executable lookup is constrained by the runner's trusted PATH.
    result: dict[str, tuple[str, str]] = {}
    for record in raw.split(b"\0"):
        if not record:
            continue
        try:
            header, raw_path = record.split(b"\t", 1)
            mode, kind, oid = header.decode("ascii").split(" ")
            path = raw_path.decode("utf-8")
        except (ValueError, UnicodeDecodeError) as exc:
            raise ManifestError("cannot parse committed Git tree inventory") from exc
        if path == MANIFEST:
            continue
        if kind != "blob" or mode not in ("100644", "100755"):
            raise ManifestError(f"manifest scope contains non-regular Git entry: {path} ({mode})")
        if "\n" in path or "\\" in path:
            raise ManifestError(f"path cannot be represented safely in sha256sum format: {path!r}")
        result[path] = (mode, oid)
    return result


def digest_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def committed_digest(root: Path, oid: str) -> str:
    data = subprocess.run(  # nosec B603 -- constant Git subcommand and tree-derived object ID; no shell.
        ["git", "cat-file", "blob", oid], cwd=root,
        check=True, capture_output=True,
    ).stdout  # nosec B607 -- executable lookup is constrained by the runner's trusted PATH.
    return digest_bytes(data)


def digest_file(root: Path, relpath: str) -> str:
    path = root / relpath
    mode = os.lstat(path).st_mode
    if not stat.S_ISREG(mode):
        raise ManifestError(f"manifest path is missing or not a regular file: {relpath}")
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def parse_manifest(path: Path) -> dict[str, str]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        raise ManifestError(f"cannot read {path}: {exc}") from exc
    entries: dict[str, str] = {}
    for number, line in enumerate(lines, 1):
        match = LINE.fullmatch(line)
        if not match or not match.group(2):
            raise ManifestError(f"malformed manifest line {number}")
        digest, relpath = match.groups()
        if relpath == MANIFEST:
            raise ManifestError("manifest must not list itself")
        if relpath in entries:
            raise ManifestError(f"duplicate manifest path: {relpath}")
        entries[relpath] = digest
    return entries


def verify(root: Path) -> None:
    expected = tree_files(root)
    actual = parse_manifest(root / MANIFEST)
    missing = sorted(expected - actual.keys())
    unexpected = sorted(actual.keys() - expected)
    if missing or unexpected:
        raise ManifestError(f"inventory mismatch; missing={missing}, unexpected={unexpected}")
    mismatched = [path for path, (_mode, oid) in sorted(expected.items())
                  if digest_file(root, path) != actual[path]
                  or committed_digest(root, oid) != actual[path]]
    if mismatched:
        raise ManifestError(f"content digest mismatch: {mismatched}")


def write(root: Path) -> None:
    staged = index_files(root)
    paths = sorted(staged, key=lambda path: path.encode("utf-8"))
    rows = [f"{digest_file(root, path)}  {path}" for path in paths]
    (root / MANIFEST).write_text("\n".join(rows) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true", help="regenerate from Git index")
    parser.add_argument("--root", type=Path, default=Path.cwd())
    args = parser.parse_args()
    root = args.root.resolve()
    try:
        write(root) if args.write else verify(root)
    except (OSError, ManifestError, subprocess.CalledProcessError) as exc:
        print(f"manifest verification failed: {exc}", file=sys.stderr)
        return 1
    print("manifest updated" if args.write else "manifest verified")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
