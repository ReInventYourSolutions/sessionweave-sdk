"""Suite-wide isolation: no test reads the developer's real ``~/.sessionweave``."""
from __future__ import annotations

from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty HOME for every test, without the developer's SW_* settings."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.delenv("SW_URL", raising=False)
    monkeypatch.delenv("SW_ACCOUNT_TOKEN", raising=False)
    return tmp_path
