"""A folder mapping from a relative or ``~`` path keeps working after a chdir."""

import pytest

from pyckup import grab


@pytest.mark.parametrize("key", ["sub", "~/sub"])
def test_folder_mapping_survives_a_chdir(tmp_path, monkeypatch, key):
    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "a.bin").write_bytes(b"x")
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    files = grab(key)
    monkeypatch.chdir(tmp_path.anchor)
    assert files["a.bin"] == b"x"
