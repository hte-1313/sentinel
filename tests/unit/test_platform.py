import subprocess
import sys
from importlib.metadata import version

import pytest

from sentinel import __version__
from sentinel.__main__ import main


def test_version_matches_distribution_metadata() -> None:
    assert __version__ == version("sentinel-platform")


def test_main(capsys: pytest.CaptureFixture[str]) -> None:
    assert main() is None

    captured = capsys.readouterr()
    assert captured.out == (
        f"Sentinel v{__version__}\n"
        "Distributed Predictive Infrastructure Analytics\n"
    )
    assert captured.err == ""


def test_module_execution() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "sentinel"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )

    assert result.stdout == (
        f"Sentinel v{__version__}\n"
        "Distributed Predictive Infrastructure Analytics\n"
    )
    assert result.stderr == ""


def test_import_has_no_output() -> None:
    result = subprocess.run(
        [sys.executable, "-c", "import sentinel.__main__"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )

    assert result.stdout == ""
    assert result.stderr == ""
