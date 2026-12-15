import subprocess

import pytest

from tools import verify_manifest


def git(root, *args):
    return subprocess.run(["git", *args], cwd=root, check=True,
                          capture_output=True, text=True).stdout.strip()


def committed_repo(root):
    git(root, "init", "-q")
    git(root, "config", "user.name", "Manifest test")
    git(root, "config", "user.email", "manifest@example.invalid")
    (root / "a.txt").write_text("alpha\n")
    (root / "b.txt").write_text("beta\n")
    git(root, "add", "a.txt", "b.txt")
    verify_manifest.write(root)
    git(root, "add", verify_manifest.MANIFEST)
    git(root, "commit", "-qm", "fixture")


def test_manifest_matches_exact_committed_inventory(tmp_path):
    committed_repo(tmp_path)
    verify_manifest.verify(tmp_path)


def test_manifest_rejects_changed_bytes_even_when_path_and_head_are_unchanged(tmp_path):
    committed_repo(tmp_path)
    (tmp_path / "a.txt").write_text("changed\n")
    with pytest.raises(verify_manifest.ManifestError, match="content digest mismatch"):
        verify_manifest.verify(tmp_path)


def test_manifest_rejects_missing_or_unexpected_record(tmp_path):
    committed_repo(tmp_path)
    (tmp_path / verify_manifest.MANIFEST).write_text(
        f"{verify_manifest.digest_file(tmp_path, 'a.txt')}  a.txt\n"
    )
    with pytest.raises(verify_manifest.ManifestError, match="inventory mismatch"):
        verify_manifest.verify(tmp_path)


def test_manifest_rejects_unexpected_path(tmp_path):
    committed_repo(tmp_path)
    manifest = (tmp_path / verify_manifest.MANIFEST).read_text()
    (tmp_path / verify_manifest.MANIFEST).write_text(
        manifest + f"{'0' * 64}  untracked-from-manifest.txt\n"
    )
    with pytest.raises(verify_manifest.ManifestError, match="inventory mismatch.*unexpected"):
        verify_manifest.verify(tmp_path)


def test_recomputed_consistently_incomplete_manifest_still_fails_against_head(tmp_path):
    committed_repo(tmp_path)
    git(tmp_path, "rm", "--cached", "b.txt")
    verify_manifest.write(tmp_path)
    with pytest.raises(verify_manifest.ManifestError, match="inventory mismatch"):
        verify_manifest.verify(tmp_path)


def test_manifest_rejects_duplicate_paths(tmp_path):
    committed_repo(tmp_path)
    manifest = (tmp_path / verify_manifest.MANIFEST).read_text()
    (tmp_path / verify_manifest.MANIFEST).write_text(manifest + manifest.splitlines()[0] + "\n")
    with pytest.raises(verify_manifest.ManifestError, match="duplicate manifest path"):
        verify_manifest.verify(tmp_path)
