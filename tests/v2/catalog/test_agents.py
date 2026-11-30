"""The AGENTS.md templates fill in, and name only placeholders the build sets."""

import json
from pathlib import Path
from typing import Any

import pytest

from src.v2.catalog import agents
from src.v2.identity.job_id import CanonicalRequest, canonical_request
from src.v2.identity.request import SeverityRequest

VECTORS = Path(__file__).parents[2] / "fixtures" / "v2_job_id_vectors.json"
BODY = json.loads(VECTORS.read_text())["vectors"][0]["request_body"]

NAMES = {
    "fire_id": "eureka-badc3220",
    "fire_event_name": "Eureka",
    "catalog_url": "https://example.org/eureka-badc3220",
    "processing_notes": agents.DEFAULT_PROCESSING,
}


@pytest.mark.parametrize(
    "template, extra",
    [
        (agents.CATALOG, {}),
        (agents.INDICES, {}),
        (agents.PERIMETER, {}),
        (agents.HEX, {"levels": "r12, r13", "finest": 13}),
    ],
)
def test_templates_fill_in(template: str, extra: dict) -> None:
    text = agents.render_agents(template, **NAMES, **extra)
    assert "$" not in text
    assert text.startswith("# AGENTS.md — Eureka ")


def test_a_missing_value_fails() -> None:
    with pytest.raises(KeyError):
        agents.render_agents(agents.HEX, **NAMES)


def form(**options: Any) -> CanonicalRequest:
    body = {**BODY, "options": options} if options else BODY
    return canonical_request(SeverityRequest.model_validate(body))


def test_default_processing_notes() -> None:
    assert agents.processing_notes(form()) == agents.DEFAULT_PROCESSING
    default_mask = [0, 1, 3, 8, 9, 10, 11]
    assert agents.processing_notes(form(mask=default_mask)) == agents.DEFAULT_PROCESSING


def test_every_non_default_choice_gets_a_line() -> None:
    notes = agents.processing_notes(
        form(
            mask=[8, 9],
            scene_filter={"max_cloud_cover": 30},
            provider="planetary-computer",
        )
    )
    assert notes.startswith("This analysis was requested with non-default processing")
    assert (
        "- **Custom quality mask.** Only these SCL codes were excluded: "
        "medium-probability cloud, high-probability cloud (`fire:mask`). Observations "
        "flagged no data, saturated or defective, cloud shadow, thin cirrus, snow or "
        "ice were kept."
    ) in notes
    assert "- **Scene filter.** Only scenes with scene cloud cover at most 30%" in notes
    assert "- **Provider pinned.** Only Microsoft Planetary Computer" in notes


def test_no_mask_is_flagged() -> None:
    notes = agents.processing_notes(form(mask=[]))
    assert "- **No quality mask.** No SCL code was excluded" in notes
    assert "Scene filter" not in notes and "Provider pinned" not in notes


@pytest.mark.parametrize("template", [agents.CATALOG, agents.INDICES])
def test_the_notes_reach_the_catalog_and_indices(template: str) -> None:
    notes = agents.processing_notes(form(mask=[]))
    text = agents.render_agents(template, **{**NAMES, "processing_notes": notes})
    assert "## Processing choices" in text and "**No quality mask.**" in text
