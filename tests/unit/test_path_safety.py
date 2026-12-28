from __future__ import annotations

import os
from pathlib import Path

import pytest

from neot.data import path_safety
from neot.data.path_safety import contained_path, portable_relative_key


@pytest.mark.parametrize(
    "key",
    [
        *("CON", "con.txt", "CON .txt", "a/aux .tar.gz", "nul.txt.gz", "CLOCK$"),
        *("CONIN$", "conout$.log", "COM1", "COM\u00b9", "lpt\u00b3.txt"),
    ],
)
def test_windows_device_names_are_rejected(key: str) -> None:
    with pytest.raises(ValueError, match="device name"):
        portable_relative_key(key)


def test_text_must_be_valid_and_nfc_normalized(tmp_path: Path) -> None:
    composed = "caf\u00e9/\u0411\u0422\u0426.csv"
    assert portable_relative_key(composed) == composed
    assert contained_path(tmp_path, composed).name == "\u0411\u0422\u0426.csv"
    with pytest.raises(ValueError, match="NFC"):
        portable_relative_key("cafe\u0301")
    for lone in ("a\ud800", "\udfff/b"):
        with pytest.raises(ValueError, match="surrogate"):
            portable_relative_key(lone)


@pytest.mark.parametrize(
    "key", ["CONSOLE.txt", "COM10", "COM\u2074", "auxiliary/nullable.csv", "a b/c d.txt"]
)
def test_names_that_only_resemble_devices_are_accepted(key: str) -> None:
    assert portable_relative_key(key) == key


@pytest.mark.parametrize(
    ("resolved", "expected"),
    [
        ("\\\\?\\C:\\store\\a", "C:\\store\\a"),
        ("\\\\?\\UNC\\host\\share\\a", "\\\\host\\share\\a"),
        ("C:\\store\\a", "C:\\store\\a"),
        ("\\\\host\\share\\a", "\\\\host\\share\\a"),
        ("\\\\?\\Volume{0}\\a", "\\\\?\\Volume{0}\\a"),
        ("/srv/store/a", "/srv/store/a"),
    ],
)
def test_extended_length_spelling_names_the_same_location(resolved: str, expected: str) -> None:
    assert path_safety._without_extended_prefix(resolved) == expected


@pytest.mark.skipif(os.name != "nt", reason="only ntpath resolves in two lookups")
def test_a_parent_created_during_the_lookup_is_not_an_escape(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import ntpath

    real = ntpath._getfinalpathname
    created: list[Path] = []

    def lookup(path: str) -> str:
        try:
            return real(path)
        except OSError:
            # Another thread creates the parent between the two lookups of one resolve().
            if not created and str(path).endswith("file.zip"):
                created.append(tmp_path / "a" / "b")
                created[0].mkdir(parents=True)
            raise

    monkeypatch.setattr(ntpath, "_getfinalpathname", lookup)
    assert contained_path(tmp_path, "a/b/file.zip") == tmp_path / "a" / "b" / "file.zip"
    assert created
