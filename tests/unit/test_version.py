from __future__ import annotations

import tomllib
from pathlib import Path

import neot


def test_package_and_distribution_state_the_same_version() -> None:
    project = tomllib.loads(
        (Path(__file__).parents[2] / "pyproject.toml").read_text(encoding="utf-8")
    )
    assert neot.__version__ == project["project"]["version"]
