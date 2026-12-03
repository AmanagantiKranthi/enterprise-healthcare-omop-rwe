"""scripts/fetch_tools.py without network: the download is replaced by a local copy. Covers the first-download pin
(nothing installed), a jar install, a checksum mismatch (file deleted) and idempotent reruns."""

from __future__ import annotations

import hashlib
import importlib.util
import shutil

import pytest
import yaml

from omop_lakehouse.common.paths import repo_root


@pytest.fixture
def fetch(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("fetch_tools", repo_root() / "scripts" / "fetch_tools.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    payload = tmp_path / "published" / "Tool_v1.jar"
    payload.parent.mkdir()
    payload.write_bytes(b"PK fake jar content")
    calls = []

    def fake_download(url, target, attempts=3):
        calls.append(url)
        shutil.copyfile(payload, target)

    def configure(sha256):
        config = tmp_path / "tools.yaml"
        config.write_text(yaml.safe_dump({"tools": {"tool": {
            "title": "Tool", "version": "v1", "url": "https://example.org/Tool_v1.jar",
            "bytes": payload.stat().st_size, "sha256": sha256, "extract_to": "tools/Tool_v1"}}}))
        monkeypatch.setattr(module, "CONFIG", config)

    monkeypatch.setattr(module, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(module, "DOWNLOADS", tmp_path / "tools" / "_downloads")
    monkeypatch.setattr(module, "download", fake_download)
    return module, configure, hashlib.sha256(payload.read_bytes()).hexdigest(), calls, tmp_path


def test_first_download_prints_the_pin_and_installs_nothing(fetch, capsys):
    module, configure, sha, _, root = fetch
    configure(None)
    assert module.main(["--tool", "tool"]) == 3
    assert f"sha256 {sha}" in capsys.readouterr().out
    assert not (root / "tools" / "Tool_v1").exists()


def test_pinned_jar_is_installed_once(fetch):
    module, configure, sha, calls, root = fetch
    configure(sha)
    assert module.main(["--tool", "tool"]) == 0
    assert (root / "tools" / "Tool_v1" / "Tool_v1.jar").read_bytes() == b"PK fake jar content"
    assert (root / "tools" / "Tool_v1" / ".verified-sha256").read_text().strip() == sha
    assert module.main(["--tool", "tool"]) == 0          # rerun: verified download kept, nothing fetched again
    assert len(calls) == 1


def test_checksum_mismatch_deletes_the_download(fetch):
    module, configure, _, _, root = fetch
    configure("0" * 64)
    assert module.main(["--tool", "tool"]) == 1
    assert not (root / "tools" / "_downloads" / "Tool_v1.jar").exists()
    assert not (root / "tools" / "Tool_v1").exists()
