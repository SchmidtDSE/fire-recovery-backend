"""Processing options (severity-options-2026-11): validation, canonical form, job id."""

import json
from pathlib import Path
from typing import Any, Dict

import numpy as np
import pytest
from pydantic import ValidationError

from src.v2.identity.job_id import CanonicalRequest, canonical_request
from src.v2.identity.request import SceneFilter, SeverityRequest
from src.v2.raster.mask import clear
from src.v2.sensors import MASK_CODES, SENSOR_MASKS, SENSORS, mask_spec

VECTORS = Path(__file__).parents[2] / "fixtures" / "v2_job_id_vectors.json"
BODY: Dict[str, Any] = json.loads(VECTORS.read_text())["vectors"][0]["request_body"]


def canonical(options: Any = None, **changes: Any) -> CanonicalRequest:
    body = {**BODY, **changes}
    if options is not None:
        body["options"] = options
    return canonical_request(SeverityRequest.model_validate(body))


BASE_ID = canonical().job_id()


# --- validation ---


@pytest.mark.parametrize(
    "options, sensor",
    [
        ({"mask": [8, 9]}, "sentinel-2"),
        ({"mask": []}, "sentinel-2"),
        ({"mask": [3, 4, 7]}, "landsat"),
        ({"scene_filter": {"max_cloud_cover": 0}}, "sentinel-2"),
        ({"scene_filter": {"platforms": ["sentinel-2c"]}}, "sentinel-2"),
        ({"scene_filter": {"platforms": ["landsat-9"]}}, "landsat"),
        ({"provider": "planetary-computer"}, "landsat"),
        ({"provider": "element-84"}, "sentinel-2"),
    ],
)
def test_valid_options(options: Dict[str, Any], sensor: str) -> None:
    SeverityRequest.model_validate({**BODY, "sensor": sensor, "options": options})


@pytest.mark.parametrize(
    "options, sensor, message",
    [
        ({"mask": [12]}, "sentinel-2", "SCL has no requestable code"),
        ({"mask": [6]}, "landsat", "QA_PIXEL has no requestable code"),
        ({"mask": [16]}, "sentinel-2", "less than or equal to 15"),
        ({"mask": [-1]}, "sentinel-2", "greater than or equal to 0"),
        ({"scene_filter": {"platforms": ["landsat-8"]}}, "sentinel-2", "platforms"),
        ({"scene_filter": {"platforms": ["sentinel-2a"]}}, "landsat", "platforms"),
        ({"scene_filter": {"platforms": ["landsat-7"]}}, "landsat", "platforms"),
        ({"scene_filter": {"platforms": []}}, "sentinel-2", "at least 1"),
        ({"scene_filter": {"max_cloud_cover": 101}}, "sentinel-2", "100"),
        ({"scene_filter": {"eo:cloud_cover": 5}}, "sentinel-2", "Extra inputs"),
        ({"provider": "usgs"}, "sentinel-2", "provider"),
        ({"composite": "mean"}, "sentinel-2", "Extra inputs"),
    ],
)
def test_invalid_options(options: Dict[str, Any], sensor: str, message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        SeverityRequest.model_validate({**BODY, "sensor": sensor, "options": options})


# --- the scene filter ---


def test_scene_filter_normalizes_platform_case() -> None:
    keep = SceneFilter(platforms=["sentinel-2a"])
    assert keep.keeps({"platform": "Sentinel-2A"})  # Planetary Computer
    assert keep.keeps({"platform": "sentinel-2a"})  # Element 84
    assert not keep.keeps({"platform": "sentinel-2b"})
    assert not keep.keeps({})


def test_scene_filter_cloud_cover() -> None:
    keep = SceneFilter(max_cloud_cover=30)
    assert keep.keeps({"eo:cloud_cover": 30})
    assert keep.keeps({"eo:cloud_cover": 0.04})
    assert not keep.keeps({"eo:cloud_cover": 30.01})
    assert not keep.keeps({}), "a scene that doesn't report cloud cover is dropped"
    assert not keep.keeps({"eo:cloud_cover": None})


def test_scene_filter_needs_every_field_to_pass() -> None:
    keep = SceneFilter(max_cloud_cover=10, platforms=["sentinel-2b"])
    assert keep.keeps({"eo:cloud_cover": 5, "platform": "sentinel-2b"})
    assert not keep.keeps({"eo:cloud_cover": 50, "platform": "sentinel-2b"})
    assert not keep.keeps({"eo:cloud_cover": 5, "platform": "sentinel-2a"})


def test_scene_filter_canonical_form_and_words() -> None:
    messy = SceneFilter(platforms=["sentinel-2b", "sentinel-2a", "sentinel-2b"])
    assert messy.canonical() == SceneFilter(platforms=["sentinel-2a", "sentinel-2b"])
    assert SceneFilter().canonical() is None
    both = SceneFilter(max_cloud_cover=30, platforms=["sentinel-2a"])
    assert both.describe() == ("scene cloud cover at most 30% and platform sentinel-2a")


# --- the mask ---


def test_mask_spec_default_custom_and_none() -> None:
    assert mask_spec("sentinel-2") is SENSOR_MASKS["sentinel-2"]
    custom = mask_spec("sentinel-2", [9, 8, 9])
    assert custom.values == (8, 9)
    assert custom.description == "SCL: medium-probability cloud, high-probability cloud"
    none = mask_spec("landsat", [])
    assert none.values == () and none.kind == "bits"
    assert "no QA_PIXEL code" in none.description
    with pytest.raises(ValueError, match="requestable"):
        mask_spec("sentinel-2", [12])


@pytest.mark.parametrize("sensor", SENSORS)
def test_every_default_code_is_requestable(sensor: str) -> None:
    assert set(SENSOR_MASKS[sensor].values) <= set(MASK_CODES[sensor].labels)


@pytest.mark.parametrize("sensor", SENSORS)
def test_an_empty_mask_still_drops_nodata(sensor: str) -> None:
    nir = np.array([0, 500, 500], dtype=np.uint16)
    swir = np.array([400, 0, 400], dtype=np.uint16)
    flags = np.array([9, 9, 9], dtype=np.uint16)  # cloud (S2) or bits 0 and 3 (Landsat)
    assert clear(nir, swir, flags, mask_spec(sensor, [])).tolist() == [
        False,
        False,
        True,
    ]
    assert not clear(nir, swir, flags, mask_spec(sensor)).any()


# --- canonical form and job id ---


def test_no_options_keep_the_id() -> None:
    assert canonical({}).job_id() == BASE_ID
    assert canonical({"scene_filter": {}}).job_id() == BASE_ID


def test_the_default_mask_counts_as_omitted() -> None:
    default = list(SENSOR_MASKS["sentinel-2"].values)
    assert canonical({"mask": default[::-1] + default}).job_id() == BASE_ID
    assert "mask" not in json.loads(canonical({"mask": default}).to_json())


def test_an_empty_mask_is_part_of_the_id() -> None:
    form = canonical({"mask": []})
    assert form.job_id() != BASE_ID
    assert json.loads(form.to_json())["mask"] == []


def test_mask_codes_are_a_set() -> None:
    assert (
        canonical({"mask": [9, 8]}).job_id() == canonical({"mask": [8, 9, 9]}).job_id()
    )
    assert canonical({"mask": [8, 9]}).mask == (8, 9)


def test_scene_filter_is_part_of_the_id_in_canonical_form() -> None:
    a = canonical({"scene_filter": {"platforms": ["sentinel-2b", "sentinel-2a"]}})
    b = canonical({"scene_filter": {"platforms": ["sentinel-2a", "sentinel-2b"]}})
    assert a.job_id() == b.job_id() != BASE_ID
    assert json.loads(a.to_json())["scene_filter"] == {
        "platforms": ["sentinel-2a", "sentinel-2b"]
    }
    cloud = canonical({"scene_filter": {"max_cloud_cover": 30}})
    assert json.loads(cloud.to_json())["scene_filter"] == {"max_cloud_cover": 30.0}


def test_provider_pin_is_part_of_the_id() -> None:
    pinned = canonical({"provider": "element-84"})
    assert pinned.job_id() != BASE_ID
    assert json.loads(pinned.to_json())["provider"] == "element-84"


def test_the_stored_form_round_trips() -> None:
    form = canonical(
        {
            "mask": [8, 9],
            "scene_filter": {"max_cloud_cover": 20, "platforms": ["sentinel-2a"]},
            "provider": "planetary-computer",
        }
    )
    again = CanonicalRequest.model_validate_json(form.to_json())
    assert again == form and again.job_id() == form.job_id()


@pytest.mark.parametrize(
    "change, message",
    [
        ({"mask": [9, 8]}, "sorted and unique"),
        ({"mask": [0, 1, 3, 8, 9, 10, 11]}, "default"),
        ({"scene_filter": {"platforms": ["sentinel-2b", "sentinel-2a"]}}, "canonical"),
        ({"scene_filter": {}}, "canonical"),
    ],
)
def test_a_non_canonical_stored_form_is_refused(
    change: Dict[str, Any], message: str
) -> None:
    form = json.loads(canonical().to_json())
    with pytest.raises(ValidationError, match=message):
        CanonicalRequest.model_validate({**form, **change})
