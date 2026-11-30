"""The POST /v2/severity request: validation and geometry normalization.

The server validates and never transforms what reaches the job id (D8, D20).
The geometry is the exception, by design, and so are the option sets whose
order and repeats mean nothing (H3 resolutions, mask codes, platforms): they
enter the key sorted and unique, and a mask equal to the sensor's default
enters it as no mask option at all. An area of interest enters the key
only through its bounds (design §6); a perimeter to publish enters it whole.
Both go through the same normalization, the deterministic-job-id D10 steps
that matter for either: unwrapping a Feature, dropping Z, and quantizing to
integer micro-degrees. Rings are kept as sent, in their order and orientation:
two files describing one boundary differently are two perimeters.
"""

import math
from datetime import timedelta
from functools import lru_cache
from typing import Annotated, Any, Literal, Optional, Union

import numpy as np
from geojson_pydantic import Feature, MultiPolygon, Polygon
from pydantic import BaseModel, ConfigDict, Field, model_validator
from shapely.geometry import MultiPoint, box, mapping

from src.stac.stac_endpoint_handler import (
    PROVIDER_KEYS,
    StacMapping,
    StacProviderConfig,
)
from src.util.date_windows import window_bounds
from src.util.geo_ops import Bounds
from src.v2.constants import (
    FIRE_EVENT_NAME_MAX_LENGTH,
    H3_MAX_RESOLUTION,
    H3_MIN_RESOLUTION,
    MAX_PERIMETER_POSITIONS,
    MAX_WINDOW_DAYS,
)
from src.v2.identity.grid import check_extent
from src.v2.sensors import (
    SENSOR_DEFAULT,
    SENSOR_PLATFORMS,
    Sensor,
    default_mask_values,
    mask_spec,
)

FIRE_EVENT_NAME_PATTERN = r"^[A-Za-z0-9_-]+$"
EMAIL_PATTERN = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
EMAIL_MAX_LENGTH = 254
MICRODEGREES_PER_DEGREE = 1_000_000

FireEventName = Annotated[
    str,
    Field(
        pattern=FIRE_EVENT_NAME_PATTERN,
        min_length=1,
        max_length=FIRE_EVENT_NAME_MAX_LENGTH,
        description=(
            "Name of the fire event: letters, digits, '_' and '-' only. Validated, "
            "never transformed; it is part of the job id."
        ),
    ),
]

DateWindow = Annotated[
    list[str],
    Field(
        min_length=2,
        max_length=2,
        description=(
            "[start, end] as ISO dates or datetimes (naive values are UTC). The end "
            "date includes its whole day. Hashed verbatim, so '2023-06-01' and "
            "'2023-06-01T00:00:00' are different requests."
        ),
    ),
]

Position = tuple[float, ...]
Ring = list[Position]
GeometryKind = Literal["perimeter", "aoi"]
# A normalized polygonal geometry: polygons of rings of (lon, lat) in integer
# micro-degrees, a Polygon as one polygon.
QuantizedParts = list[list[list[tuple[int, int]]]]


def quantize(value: float) -> int:
    """Degrees to integer micro-degrees, rounding half up.

    Written as floor(x + 0.5) on purpose (D10): round() is banker's rounding
    and string formatting differs at ties.
    """
    return math.floor(value * MICRODEGREES_PER_DEGREE + 0.5)


def polygon_parts(
    geometry: Union[Polygon, MultiPolygon, Feature],
) -> list[list[Ring]]:
    """Each polygon's rings, exterior first, unwrapping a Feature.

    Raises:
        ValueError: if a Feature has no geometry or a non-polygonal one.
    """
    if isinstance(geometry, Feature):
        inner = geometry.geometry
        if inner is None:
            raise ValueError("The Feature has no geometry")
        if not isinstance(inner, (Polygon, MultiPolygon)):
            raise ValueError(
                f"The Feature's geometry must be a Polygon or MultiPolygon, "
                f"not {inner.type}"
            )
        geometry = inner
    polygons = (
        [geometry.coordinates]
        if isinstance(geometry, Polygon)
        else geometry.coordinates
    )
    return [[[tuple(p) for p in ring] for ring in poly] for poly in polygons]


def polygon_rings(
    geometry: Union[Polygon, MultiPolygon, Feature],
) -> list[Ring]:
    """Every ring of a polygonal geometry, unwrapping a Feature."""
    return [ring for poly in polygon_parts(geometry) for ring in poly]


def quantized_parts(geometry: Union[Polygon, MultiPolygon, Feature]) -> QuantizedParts:
    """The geometry normalized: Z dropped, lon and lat quantized, rings as sent."""
    return [
        [[(quantize(p[0]), quantize(p[1])) for p in ring] for ring in poly]
        for poly in polygon_parts(geometry)
    ]


H3Resolution = Annotated[int, Field(ge=H3_MIN_RESOLUTION, le=H3_MAX_RESOLUTION)]


Platform = Literal[
    "sentinel-2a", "sentinel-2b", "sentinel-2c", "landsat-8", "landsat-9"
]
ProviderKey = Literal["element-84", "planetary-computer"]
MaskCode = Annotated[int, Field(ge=0, le=15)]
CLOUD_COVER_PROPERTY = "eo:cloud_cover"
PLATFORM_PROPERTY = "platform"


class SceneFilter(BaseModel):
    """Which scenes to use: an allowlist of scene properties (severity-options §3).

    Applied by the job to what the provider returned, never sent to it as a
    query, with each value normalized first, so a filter behaves the same at
    every provider.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    max_cloud_cover: Optional[float] = Field(
        default=None,
        ge=0,
        le=100,
        description=(
            "Drop whole scenes whose reported cloud cover (eo:cloud_cover) is above "
            "this percentage. It is the cloud cover of the entire ~100 km tile, not "
            "of your fire, and scenes that don't report it are dropped. The pixel "
            "mask already removes cloudy pixels, so most analyses don't need this."
        ),
    )
    platforms: Optional[list[Platform]] = Field(
        default=None,
        min_length=1,
        description=(
            "Use only scenes from these satellites (the scene's platform, compared "
            "ignoring case). They must belong to the request's sensor. Omit for all."
        ),
    )

    def canonical(self) -> Optional["SceneFilter"]:
        """Platforms sorted and unique; None when nothing is filtered."""
        platforms = sorted(set(self.platforms)) if self.platforms else None
        if self.max_cloud_cover is None and platforms is None:
            return None
        return SceneFilter(max_cloud_cover=self.max_cloud_cover, platforms=platforms)

    def keeps(self, properties: dict[str, Any]) -> bool:
        """Whether a scene with these STAC item properties passes."""
        if self.max_cloud_cover is not None:
            cover = properties.get(CLOUD_COVER_PROPERTY)
            if not isinstance(cover, (int, float)) or cover > self.max_cloud_cover:
                return False
        if self.platforms is not None:
            platform = properties.get(PLATFORM_PROPERTY)
            if not isinstance(platform, str):
                return False
            if platform.strip().lower() not in self.platforms:
                return False
        return True

    def keeps_item(self, item: Any) -> bool:
        """Whether a STAC item (anything with ``properties``) passes."""
        return self.keeps(item.properties)

    def describe(self) -> str:
        """The filter in words, e.g. 'cloud cover at most 30% and platform sentinel-2b'."""
        parts = []
        if self.max_cloud_cover is not None:
            parts.append(f"scene cloud cover at most {self.max_cloud_cover:g}%")
        if self.platforms:
            parts.append(f"platform {' or '.join(self.platforms)}")
        return " and ".join(parts) or "no filter"


class SeverityOptions(BaseModel):
    """Optional outputs and processing choices. Each one set is part of the job id."""

    model_config = ConfigDict(extra="forbid")

    h3_resolutions: Optional[list[H3Resolution]] = Field(
        default=None,
        min_length=1,
        description=(
            f"Publish an H3 table of the indices at each of these resolutions "
            f"({H3_MIN_RESOLUTION} to {H3_MAX_RESOLUTION}): each cell holds the "
            f"pixel under its centre. A set: order and repeats don't matter. "
            f"Omit for none."
        ),
    )

    mask: Optional[list[MaskCode]] = Field(
        default=None,
        description=(
            "Quality codes that mark an observation unusable before each window's "
            "median is taken: Sentinel-2 SCL classes, or Landsat QA_PIXEL bits. "
            "Replaces the default, which drops clouds, cloud shadow, cirrus, snow "
            "and defective pixels; [] masks nothing. Nodata is always dropped. "
            "Fewer codes keep more observations but let clouds into the composite. "
            "GET /v2/sensors lists each sensor's codes and its default. A set: "
            "order and repeats don't matter, and the default itself counts as "
            "omitted."
        ),
    )
    scene_filter: Optional[SceneFilter] = Field(
        default=None,
        description=(
            "Use only scenes whose properties pass this allowlist. Omit to use "
            "every scene in each window."
        ),
    )
    provider: Optional[ProviderKey] = Field(
        default=None,
        description=(
            "Search only this STAC provider, with no fallback. By default the "
            "providers are tried in the order GET /v2/sensors lists them, and the "
            "first with scenes in both windows is used. Every provider's scenes are "
            "converted to the same surface reflectance."
        ),
    )

    def resolutions(self) -> Optional[tuple[int, ...]]:
        """The requested resolutions as a set: sorted, without repeats."""
        if not self.h3_resolutions:
            return None
        return tuple(sorted(set(self.h3_resolutions)))

    def mask_values(self, sensor: str) -> Optional[tuple[int, ...]]:
        """The mask codes as a set, or None for the sensor's default."""
        if self.mask is None:
            return None
        values = tuple(sorted(set(self.mask)))
        return None if values == default_mask_values(sensor) else values

    def canonical_scene_filter(self) -> Optional[SceneFilter]:
        return self.scene_filter.canonical() if self.scene_filter else None


def check_options(options: SeverityOptions, sensor: str) -> None:
    """The checks on options that depend on the sensor.

    Raises:
        ValueError: for a mask code or platform the sensor doesn't have, or a
            provider that doesn't serve it.
    """
    if options.mask is not None:
        mask_spec(sensor, options.mask)
    platforms = options.scene_filter.platforms if options.scene_filter else None
    foreign = sorted(set[str](platforms or ()) - set(SENSOR_PLATFORMS[sensor]))
    if foreign:
        raise ValueError(
            f"scene_filter.platforms {foreign} aren't {sensor} platforms; expected "
            f"some of {list(SENSOR_PLATFORMS[sensor])}"
        )
    if options.provider is not None:
        served = {p.id for p in provider_chain(sensor)}
        if PROVIDER_KEYS[options.provider] not in served:
            raise ValueError(f"Provider {options.provider!r} doesn't serve {sensor}")


@lru_cache(maxsize=None)
def provider_chain(sensor: str) -> tuple[StacMapping, ...]:
    """The configured providers for a sensor, in fallback order."""
    return tuple(StacProviderConfig.load_from_file().get_providers(sensor))


def window_days(window: list[str]) -> float:
    """Length of a date window in days, with the end date's whole day included."""
    start, end = window_bounds(window[0], window[1])
    return (end - start) / timedelta(days=1)


class SeverityRequest(BaseModel):
    """Request for a fire severity analysis."""

    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "fire_event_name": "Geology_Fire",
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [
                        [
                            [-116.098276, 33.929925],
                            [-116.098276, 33.880794],
                            [-116.019318, 33.880794],
                            [-116.019318, 33.929925],
                            [-116.098276, 33.929925],
                        ]
                    ],
                },
                "prefire_window": ["2023-06-01", "2023-06-09"],
                "postfire_window": ["2023-06-17", "2023-06-22"],
                "sensor": "sentinel-2",
            }
        }
    )

    fire_event_name: FireEventName
    geometry: Union[Polygon, MultiPolygon, Feature] = Field(
        ...,
        description=(
            "Fire perimeter or area of interest: a Polygon, a MultiPolygon, or a "
            "Feature holding one. Only its bounds place the analysis. It is stored "
            "and published only when geometry_kind is 'perimeter'."
        ),
    )
    geometry_kind: GeometryKind = Field(
        default="aoi",
        description=(
            "'perimeter' if the geometry is a fire perimeter the requester wants "
            "published: it becomes part of the job id and is published in the "
            "analysis's catalog. 'aoi' (default) for an area drawn only to place "
            "the analysis: only its bounds are used, and it is never stored."
        ),
    )
    prefire_window: DateWindow
    postfire_window: DateWindow
    sensor: Sensor = Field(
        default=SENSOR_DEFAULT,
        description="Satellite source: 'sentinel-2' (default) or 'landsat'",
    )
    options: Optional[SeverityOptions] = Field(
        default=None, description="Optional outputs beyond the index COGs"
    )
    email: Optional[str] = Field(
        default=None,
        pattern=EMAIL_PATTERN,
        max_length=EMAIL_MAX_LENGTH,
        description=(
            "Optional address to email when the analysis finishes. Never stored; "
            "the status URL works without it."
        ),
    )

    @model_validator(mode="after")
    def _check(self) -> "SeverityRequest":
        check_extent(self.bounds())
        if self.geometry_kind == "perimeter":
            positions = sum(len(ring) for ring in polygon_rings(self.geometry))
            if positions > MAX_PERIMETER_POSITIONS:
                raise ValueError(
                    f"The perimeter has {positions} vertices; the limit for "
                    f"publishing one is {MAX_PERIMETER_POSITIONS}"
                )
        for label, window in (
            ("prefire_window", self.prefire_window),
            ("postfire_window", self.postfire_window),
        ):
            days = window_days(window)
            if days > MAX_WINDOW_DAYS:
                raise ValueError(
                    f"{label} spans {days:g} days; the limit is {MAX_WINDOW_DAYS}"
                )
        _, prefire_end = window_bounds(*self.prefire_window)
        postfire_start, _ = window_bounds(*self.postfire_window)
        if prefire_end > postfire_start:
            raise ValueError("prefire_window must end before postfire_window starts")
        if self.options is not None:
            check_options(self.options, self.sensor)
        return self

    def quantized(self) -> QuantizedParts:
        """The normalized geometry: what the bounds and a perimeter come from."""
        return quantized_parts(self.geometry)

    def bounds(self) -> Bounds:
        """Bounds of the normalized geometry, in degrees."""
        positions = [p for poly in self.quantized() for ring in poly for p in ring]
        degrees = np.asarray(positions, dtype=np.float64) / MICRODEGREES_PER_DEGREE
        west, south, east, north = MultiPoint(degrees).bounds
        return west, south, east, north

    def bounds_geometry(self) -> dict[str, Any]:
        """The normalized bounds as a GeoJSON Polygon."""
        return dict(mapping(box(*self.bounds())))
