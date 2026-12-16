import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from btc import dht, download, tracker


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    """Tests never reach the internet: no public trackers, no DHT bootstrap routers."""
    monkeypatch.setattr(tracker, "DEFAULT_TRACKERS", [])
    monkeypatch.setattr(dht, "BOOTSTRAP", [])
    monkeypatch.setattr(download, "RETRY_DELAY", 0)
