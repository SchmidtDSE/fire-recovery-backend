"""Deterministic job identity (design §6).

A job id is the uuid5 of a canonical JSON form of the request. The form holds
only what the product depends on: the operation, the pipeline version, the
name, the sensor, the two windows verbatim, the WebMercatorQuad tile range the
buffered geometry snaps to, for a perimeter to publish, the perimeter, the
H3 resolutions of any hex tables requested, and any processing option that
differs from the default (mask codes, scene filter, provider pin).
Areas of interest that snap to the same tiles share an id, and so share one
published analysis; a perimeter's analysis is its own, so its catalog can hold
it. The Job receives this form and nothing else, so everything it publishes is
a function of the key.

Name handling (D8, D20), "only success is a cache hit" (D6) and committed
vectors follow deterministic-job-id-2026-09.
"""

import json
import re
import uuid
from typing import Final, Literal, Optional

import shapely
from pydantic import BaseModel, ConfigDict, model_validator
from shapely.geometry import MultiPolygon, Polygon

from src.util.geo_ops import Bounds, buffered_bounds
from src.v2.constants import PIPELINE_VERSION
from src.v2.identity.grid import TileRange, snap_tiles
from src.v2.identity.request import (
    MICRODEGREES_PER_DEGREE,
    ProviderKey,
    QuantizedParts,
    SceneFilter,
    SeverityRequest,
)
from src.v2.sensors import Sensor, default_mask_values

# Hardcoded, identical everywhere, never changed: every v2 id is derived under it.
NAMESPACE = uuid.UUID("231ee4f8-4e8e-4430-a29a-a947b57488bb")
OPERATION: Final = "fire_severity_v2"
FIRE_ID_JOB_PREFIX = 8


class CanonicalRequest(BaseModel):
    """The canonical request: the job id's preimage and the Job's only input."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    operation: Literal["fire_severity_v2"]
    pipeline_version: int
    fire_event_name: str
    sensor: Sensor
    prefire_window: tuple[str, str]
    postfire_window: tuple[str, str]
    tiles: TileRange
    # The normalized perimeter, only when the request publishes one. Left out
    # of the JSON when absent, so an area of interest's id is unchanged.
    perimeter: Optional[QuantizedParts] = None
    # The H3 tables to publish (options.h3_resolutions), sorted and unique. Left out
    # of the JSON when absent, like the perimeter.
    h3_resolutions: Optional[tuple[int, ...]] = None
    # Processing options (severity-options-2026-11), each left out when unset:
    # the mask codes, sorted and unique, only when they differ from the
    # sensor's default; the scene filter in its canonical form; the provider pin.
    mask: Optional[tuple[int, ...]] = None
    scene_filter: Optional[SceneFilter] = None
    provider: Optional[ProviderKey] = None

    @model_validator(mode="after")
    def _sets_are_canonical(self) -> "CanonicalRequest":
        for name, values in (
            ("h3_resolutions", self.h3_resolutions),
            ("mask", self.mask),
        ):
            if values is not None and list(values) != sorted(set(values)):
                raise ValueError(f"{name} must be sorted and unique")
        if self.mask is not None and self.mask == default_mask_values(self.sensor):
            raise ValueError("A mask equal to the sensor's default is left out")
        if (
            self.scene_filter is not None
            and self.scene_filter.canonical() != self.scene_filter
        ):
            raise ValueError("scene_filter must be canonical")
        return self

    def to_json(self) -> str:
        """Sorted keys and no whitespace: the exact string the id hashes."""
        return json.dumps(
            self.model_dump(mode="json", exclude_none=True),
            sort_keys=True,
            separators=(",", ":"),
        )

    def job_id(self) -> str:
        return str(uuid.uuid5(NAMESPACE, self.to_json()))

    def summary(self) -> str:
        """The form for an operator: to_json(), the perimeter as a vertex count."""
        value = self.model_dump(mode="json", exclude_none=True)
        if self.perimeter is not None:
            value["perimeter"] = f"{perimeter_positions(self.perimeter)} vertices"
        return json.dumps(value, sort_keys=True, separators=(",", ":"))

    def perimeter_geometry(self) -> Optional[MultiPolygon]:
        """The perimeter as a MultiPolygon in degrees, if there is one.

        Its rings are the quantized rings as sent, in their order and
        orientation; only the unit changes.
        """
        if self.perimeter is None:
            return None
        polygons = [Polygon(rings[0], rings[1:]) for rings in self.perimeter]
        return shapely.transform(
            MultiPolygon(polygons), lambda xy: xy / MICRODEGREES_PER_DEGREE
        )


def perimeter_positions(perimeter: QuantizedParts) -> int:
    return sum(len(ring) for poly in perimeter for ring in poly)


def buffered_box(request: SeverityRequest) -> Bounds:
    """The request's normalized bounds with v1's metric buffer (geo_ops)."""
    padded, _ = buffered_bounds(request.bounds_geometry())
    return padded


def canonical_request(
    request: SeverityRequest,
    pipeline_version: int = PIPELINE_VERSION,
    padded: Optional[Bounds] = None,
) -> CanonicalRequest:
    """Canonicalize a validated request: buffer its bounds and snap them to tiles.

    Raises:
        ValueError: if the buffered box falls outside the tile grid.
    """
    padded = padded if padded is not None else buffered_box(request)
    options = request.options
    return CanonicalRequest(
        operation=OPERATION,
        pipeline_version=pipeline_version,
        fire_event_name=request.fire_event_name,
        sensor=request.sensor,
        prefire_window=(request.prefire_window[0], request.prefire_window[1]),
        postfire_window=(request.postfire_window[0], request.postfire_window[1]),
        tiles=snap_tiles(padded),
        perimeter=(
            request.quantized() if request.geometry_kind == "perimeter" else None
        ),
        h3_resolutions=options.resolutions() if options else None,
        mask=options.mask_values(request.sensor) if options else None,
        scene_filter=options.canonical_scene_filter() if options else None,
        provider=options.provider if options else None,
    )


def fire_id(fire_event_name: str, job_id: str) -> str:
    """The analysis's catalog and collection id: ``{slug(name)}-{job_id[:8]}``.

    Deterministic and unique per job id. The slug is lowercase with '-' only,
    a safe id for STAC and object paths.
    """
    slug = re.sub(r"-+", "-", fire_event_name.lower().replace("_", "-")).strip("-")
    return f"{slug or 'fire'}-{job_id[:FIRE_ID_JOB_PREFIX]}"
