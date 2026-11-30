"""The scene filter decides the same for an acquisition at every provider. Run
with ``pytest -m network``.

Providers' catalogs can differ (in 2026-11, Planetary Computer lacked two
2025-05-08 Landsat 9 scenes that Element 84 lists), so this compares the
filter's decision on the acquisitions both hold, not the two scene lists.
"""

from typing import Any, Dict

import pytest

from src.stac.stac_endpoint_handler import PROVIDER_KEYS, StacEndpointHandler
from src.v2.identity.request import SceneFilter

pytestmark = pytest.mark.network

# Eureka, 2025: a small box over one Sentinel-2 tile and two Landsat rows.
BOX = (-116.03, 34.05, -116.02, 34.06)
WINDOWS = [["2025-05-01", "2025-05-29"], ["2025-05-30", "2025-06-30"]]


def decisions(search: Any, keep: SceneFilter) -> Dict[str, bool]:
    """Kept or not, per acquisition: the Sentinel-2 product URI, which both
    providers share (their datetimes differ by minutes), else the item id,
    which they share for Landsat."""
    return {
        item.properties.get("s2:product_uri") or item.id: keep.keeps_item(item)
        for window in search.windows
        for item in window
    }


@pytest.mark.parametrize(
    "sensor, keep",
    [
        ("sentinel-2", SceneFilter(platforms=["sentinel-2a"])),
        ("sentinel-2", SceneFilter(max_cloud_cover=5)),
        ("landsat", SceneFilter(platforms=["landsat-9"], max_cloud_cover=20)),
    ],
)
def test_the_filter_decides_the_same_at_every_provider(
    sensor: str, keep: SceneFilter
) -> None:
    handler = StacEndpointHandler()
    found = {
        key: decisions(handler.search_windows(BOX, WINDOWS, sensor, only=p), keep)
        for key, p in PROVIDER_KEYS.items()
    }
    e84, mpc = found["element-84"], found["planetary-computer"]
    shared = set(e84) & set(mpc)
    assert len(shared) >= 5
    assert {k: e84[k] for k in shared} == {k: mpc[k] for k in shared}
    assert any(e84[k] for k in shared) and not all(e84[k] for k in shared)
