"""Our AGENTS.md for the catalog and each collection, from config/agents/.

portolan scaffolds an AGENTS.md of empty prompts wherever one is missing and
never overwrites one that is there (``portolan_cli.agents_md``), so a publisher
fills it in by writing the file before ``portolan init`` and ``add``. The
templates are Markdown with ``$name`` placeholders (``string.Template``); an
unknown placeholder fails the build.
"""

from pathlib import Path

from string import Template

from src.stac.stac_endpoint_handler import PROVIDER_KEYS
from src.v2.identity.job_id import CanonicalRequest
from src.v2.sensors import MASK_CODES, SENSOR_MASKS

AGENTS_FILE = "AGENTS.md"
TEMPLATES = Path(__file__).resolve().parents[3] / "config" / "agents"
CATALOG = "catalog"
INDICES = "indices"
PERIMETER = "perimeter"
HEX = "hex"


def render_agents(template: str, **values: object) -> str:
    """A template from config/agents/ with its placeholders filled."""
    text = (TEMPLATES / f"{template}.md").read_text()
    return Template(text).substitute({k: str(v) for k, v in values.items()})


def write_agents(folder: Path, template: str, **values: object) -> Path:
    """Write ``folder/AGENTS.md`` from a template; return its path."""
    path = folder / AGENTS_FILE
    path.write_text(render_agents(template, **values))
    return path


DEFAULT_PROCESSING = (
    "Default processing: the sensor's standard quality mask (`fire:mask`), every "
    "scene in each window (`fire:scene_selection`), and the first provider in the "
    "fallback chain with scenes in both windows (`fire:source`). Comparable with "
    "other default analyses of the same sensor."
)


def processing_notes(canonical: CanonicalRequest) -> str:
    """The ``$processing_notes`` paragraph: default, or each non-default choice.

    An agent comparing analyses needs to know when one was made differently,
    so every processing option a request set gets a line here.
    """
    lines = []
    codes = MASK_CODES[canonical.sensor]
    if canonical.mask is not None:
        default = SENSOR_MASKS[canonical.sensor].values
        kept = [codes.labels[v] for v in sorted(default) if v not in canonical.mask]
        if not canonical.mask:
            lines.append(
                f"- **No quality mask.** No {codes.band} code was excluded, so "
                f"cloudy, shadowed and snowy observations are in each median "
                f"(`fire:mask`). Expect cloud artefacts, above all where a window "
                f"has few scenes."
            )
        else:
            chosen = ", ".join(codes.labels[v] for v in canonical.mask)
            line = (
                f"- **Custom quality mask.** Only these {codes.band} codes were "
                f"excluded: {chosen} (`fire:mask`)."
            )
            if kept:
                line += f" Observations flagged {', '.join(kept)} were kept."
            lines.append(line)
    if canonical.scene_filter is not None:
        lines.append(
            f"- **Scene filter.** Only scenes with "
            f"{canonical.scene_filter.describe()} were used (`fire:scene_filter`)."
        )
    if canonical.provider is not None:
        lines.append(
            f"- **Provider pinned.** Only {PROVIDER_KEYS[canonical.provider].value} "
            f"was searched, with no fallback (`fire:source`). Every provider's scenes "
            f"are converted to the same surface reflectance."
        )
    if not lines:
        return DEFAULT_PROCESSING
    return (
        "This analysis was requested with non-default processing. Compare it only "
        "with analyses made the same way:\n\n" + "\n".join(lines)
    )
