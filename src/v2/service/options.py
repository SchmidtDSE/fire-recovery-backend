"""GET /v2/sensors: what each sensor's processing options can be (severity-options §7).

A client builds its advanced-options form from this response and shows each
option's ``description`` as the tooltip, so the form and the backend can't
disagree. All of it is derived from the code and config the job uses:
``sensors.py``, ``config/stac_providers.json`` and the request model's own field
descriptions.
"""

from functools import lru_cache
from typing import Any, Dict, List, Literal

from pydantic import BaseModel, Field

from src.stac.stac_endpoint_handler import PROVIDER_KEYS
from src.v2.identity.request import SceneFilter, SeverityOptions, provider_chain
from src.v2.sensors import (
    MASK_CODES,
    SENSOR_DEFAULT,
    SENSOR_GRIDS,
    SENSOR_MASKS,
    SENSOR_PLATFORMS,
    SENSORS,
)

PROVIDER_KEY_OF = {provider: key for key, provider in PROVIDER_KEYS.items()}


class MaskCodeInfo(BaseModel):
    code: int = Field(..., description="The value to put in options.mask")
    label: str
    default: bool = Field(..., description="Whether the default mask drops it")


class ProviderInfo(BaseModel):
    key: str = Field(..., description="The value to put in options.provider")
    name: str


class SensorInfo(BaseModel):
    sensor: str
    default: bool = Field(..., description="Whether a request without sensor uses it")
    resolution: int = Field(..., description="Output pixel size in metres")
    mask_band: str = Field(..., description="The product's quality band")
    mask_kind: Literal["classes", "bits"] = Field(
        ..., description="Whether codes are classification values or bit positions"
    )
    mask_codes: List[MaskCodeInfo]
    platforms: List[str] = Field(
        ..., description="Values for options.scene_filter.platforms"
    )
    providers: List[ProviderInfo] = Field(
        ..., description="Values for options.provider, in default fallback order"
    )


class SensorsInfo(BaseModel):
    sensors: List[SensorInfo]
    option_descriptions: Dict[str, str] = Field(
        ...,
        description=(
            "Each request option's description, keyed by its path under options "
            "(e.g. 'scene_filter.max_cloud_cover'): the text for its tooltip"
        ),
    )


def field_descriptions(model: Any, prefix: str = "") -> Dict[str, str]:
    """``{path: description}`` for a model's fields, recursing into SceneFilter."""
    found = {}
    for name, field in model.model_fields.items():
        if field.description:
            found[f"{prefix}{name}"] = field.description
        if name == "scene_filter":
            found.update(field_descriptions(SceneFilter, f"{prefix}{name}."))
    return found


def sensor_info(sensor: str) -> SensorInfo:
    codes = MASK_CODES[sensor]
    default = set(SENSOR_MASKS[sensor].values)
    return SensorInfo(
        sensor=sensor,
        default=sensor == SENSOR_DEFAULT,
        resolution=SENSOR_GRIDS[sensor].resolution,
        mask_band=codes.band,
        mask_kind=codes.kind,
        mask_codes=[
            MaskCodeInfo(code=code, label=label, default=code in default)
            for code, label in sorted(codes.labels.items())
        ],
        platforms=list(SENSOR_PLATFORMS[sensor]),
        providers=[
            ProviderInfo(key=PROVIDER_KEY_OF[p.id], name=p.id.value)
            for p in provider_chain(sensor)
        ],
    )


@lru_cache(maxsize=1)
def sensors_info() -> SensorsInfo:
    return SensorsInfo(
        sensors=[sensor_info(s) for s in SENSORS],
        option_descriptions=field_descriptions(SeverityOptions),
    )
