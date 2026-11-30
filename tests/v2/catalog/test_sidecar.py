"""The sidecar: item properties, H3 cells and band statistics."""

from pathlib import Path
from typing import Dict

import h3
import pytest

from src.models.provenance import Provenance
from src.v2.identity.grid import Grid
from src.v2.identity.job_id import CanonicalRequest
from src.v2.catalog.sidecar import (
    METHOD_PROPERTIES,
    PROCESSING_EXTENSION,
    SCIENTIFIC_EXTENSION,
    band_metadata,
    build_sidecar,
    h3_cover,
    missing_method_properties,
)


@pytest.mark.parametrize(
    "bounds, resolution",
    [
        ((-116.115, 33.870, -116.005, 33.944), 7),  # ~10 km
        ((-121.2, 39.4, -120.05, 40.3), 4),  # ~100 km
    ],
)
def test_h3_cover_scales_with_the_area(bounds: tuple, resolution: int) -> None:
    res, cells = h3_cover(bounds)
    assert res == resolution
    # Levels step 7x in area, so the count varies with where a size falls.
    assert 5 <= len(cells) <= 60
    assert cells == sorted(cells)
    assert all(h3.get_resolution(cell) == res for cell in cells)
    centre = ((bounds[1] + bounds[3]) / 2, (bounds[0] + bounds[2]) / 2)
    assert h3.latlng_to_cell(*centre, res) in cells


def test_band_metadata(index_cogs: Dict[str, Path]) -> None:
    band = band_metadata(index_cogs["rbr"])
    assert band["data_type"] == "float32"
    assert band["nodata"] == -9999.0
    assert set(band["statistics"]) == {
        "minimum",
        "maximum",
        "mean",
        "stddev",
        "valid_percent",
    }
    assert band["statistics"]["mean"] == pytest.approx(0.08, abs=0.01)


def test_build_sidecar(
    canonical: CanonicalRequest,
    grid: Grid,
    provenance: Provenance,
    index_cogs: Dict[str, Path],
) -> None:
    job_id = canonical.job_id()
    sidecar = build_sidecar(canonical, job_id, grid, provenance, index_cogs)
    props = sidecar["properties"]
    assert props["start_datetime"] == "2023-06-01T00:00:00Z"
    assert props["end_datetime"] == "2023-06-22T23:59:59Z"
    assert props["fire:job_id"] == job_id
    assert props["fire:event_name"] == "Geology_Fire"
    assert props["fire:pipeline_version"] == canonical.pipeline_version
    assert props["fire:prefire_window"] == ["2023-06-01", "2023-06-09"]
    assert props["fire:grid"]["epsg"] == grid.epsg
    assert props["fire:grid"]["tiles"] == canonical.tiles.model_dump()
    assert props["fire:mask"]["band"] == "scl"
    assert props["fire:mask"]["values"] == [0, 1, 3, 8, 9, 10, 11]
    assert props["fire:h3"]["cells"]
    assert [s["id"] for s in props["fire:prefire_scenes"]] == [
        "S2A_11SNT_20230602_0_L2A",
        "S2A_11SNT_20230607_0_L2A",
    ]
    assert props["fire:source"]["provider"] == "Element 84"
    assert set(sidecar["bands"]) == {"dnbr", "rdnbr", "rbr"}
    # Nothing in the sidecar depends on the submitted perimeter.
    assert "fire:buffer_m" not in props


def test_the_method_record_is_complete(
    canonical: CanonicalRequest,
    grid: Grid,
    provenance: Provenance,
    index_cogs: Dict[str, Path],
) -> None:
    sidecar = build_sidecar(
        canonical, canonical.job_id(), grid, provenance, index_cogs, git_sha="abc1234"
    )
    props = sidecar["properties"]
    assert missing_method_properties(props) == []
    assert sidecar["stac_extensions"] == [PROCESSING_EXTENSION, SCIENTIFIC_EXTENSION]
    assert props["processing:software"]["fire-recovery-backend"] == "abc1234"
    assert {"odc-stac", "GDAL", "portolan-cli", "rashid"} <= set(
        props["processing:software"]
    )
    assert props["processing:version"] == str(canonical.pipeline_version)
    assert [p["doi"] for p in props["sci:publications"]] == [
        "10.2737/RMRS-GTR-164",
        "10.1016/j.rse.2006.12.006",
        "10.3390/rs6031827",
    ]
    lineage = props["processing:lineage"]
    for fact in (
        "median",
        "nearest",
        "newest processing baseline",
        "DN x scale + offset",
    ):
        assert fact in lineage
    assert canonical.prefire_window[0] in lineage


def test_an_incomplete_method_record_is_caught() -> None:
    props = {key: "x" for key in METHOD_PROPERTIES}
    del props["fire:scaling"]
    props["fire:resampling"] = ""
    assert missing_method_properties(props) == ["fire:scaling", "fire:resampling"]


def test_default_processing_is_recorded_as_such(
    canonical: CanonicalRequest,
    grid: Grid,
    provenance: Provenance,
    index_cogs: Dict[str, Path],
) -> None:
    props = build_sidecar(canonical, "j", grid, provenance, index_cogs)["properties"]
    assert "fire:scene_filter" not in props
    assert props["fire:source"]["pinned"] is False
    assert "(fire:scene_filter)" not in props["fire:scene_selection"]
    assert "named in the request" not in props["processing:lineage"]


def test_processing_options_are_recorded(
    canonical: CanonicalRequest,
    grid: Grid,
    provenance: Provenance,
    index_cogs: Dict[str, Path],
) -> None:
    from src.v2.identity.request import SceneFilter

    chosen = canonical.model_copy(
        update={
            "mask": (8, 9),
            "scene_filter": SceneFilter(max_cloud_cover=20, platforms=["sentinel-2a"]),
        }
    )
    pinned = provenance.model_copy(
        update={"source": provenance.source.model_copy(update={"pinned": True})}
    )
    props = build_sidecar(chosen, "j", grid, pinned, index_cogs)["properties"]
    assert props["fire:mask"] == {
        "band": "scl",
        "kind": "classes",
        "values": [8, 9],
        "description": "SCL: medium-probability cloud, high-probability cloud",
    }
    assert props["fire:scene_filter"] == {
        "max_cloud_cover": 20.0,
        "platforms": ["sentinel-2a"],
    }
    assert props["fire:scene_selection"].endswith(
        "; then only scenes with scene cloud cover at most 20% and platform "
        "sentinel-2a (fire:scene_filter)"
    )
    assert props["fire:source"]["pinned"] is True
    lineage = props["processing:lineage"]
    assert "named in the request" in lineage
    assert "kept only scenes with scene cloud cover at most 20%" in lineage
    assert "(SCL: medium-probability cloud, high-probability cloud)" in lineage


def test_no_mask_is_said_plainly(
    canonical: CanonicalRequest,
    grid: Grid,
    provenance: Provenance,
    index_cogs: Dict[str, Path],
) -> None:
    unmasked = canonical.model_copy(update={"mask": ()})
    props = build_sidecar(unmasked, "j", grid, provenance, index_cogs)["properties"]
    assert props["fire:mask"]["values"] == []
    assert missing_method_properties(props) == []
    lineage = props["processing:lineage"]
    assert "no scl quality mask, so cloudy observations are included" in lineage
    assert "flagged in the" not in lineage
