"""Build one analysis's self-contained Portolan catalog and validate it.

Layout (design §4)::

    {fire_id}/                   catalog.json, README.md, AGENTS.md
      {fire_id}/                 collection.json, README.md, AGENTS.md, items.parquet,
                                 thumbnail.jpg (a copy of RBR's)
        dnbr/                    dnbr.json, dnbr.tif, dnbr.thumb.jpg
        rdnbr/                   rdnbr.json, rdnbr.tif, rdnbr.thumb.jpg
        rbr/                     rbr.json, rbr.tif, rbr.thumb.jpg
      {fire_id}-perimeter/       only with a perimeter to publish (perimeter.py)
      {fire_id}-hex/             only with H3 resolutions requested (hex.py)

One item per index: Portolan makes each distinct data file its own item, and
each index gets its own title, thumbnail and band table.

portolan-cli builds it (``init``, ``add``, ``check --fix``, ``readme``) with the
enrich plugin copying the sidecar into the STAC, and rashid validates it. Any
rashid error fails the build (design §2, step 8).
"""

import json
import logging
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence

import yaml

from src.v2.catalog import agents
from src.v2.catalog.hex import HexTables, write_hex_collection
from src.v2.catalog.perimeter import Perimeter, write_perimeter_collection
from src.v2.catalog.portolan_plugin import (
    COLLECTION_THUMBNAIL_FILE,
    COLLECTION_THUMBNAIL_INDEX,
    INDEX_BY_NAME,
    RENDER_COLORMAP,
    thumbnail_file,
)
from src.v2.catalog.sidecar import SIDECAR_ENV, write_sidecar
from src.v2.catalog.thumbnail import render_thumbnail

logger = logging.getLogger(__name__)

LICENSE = "CC-BY-4.0"
METADATA_TEMPLATE = (
    Path(__file__).resolve().parents[3] / "config" / "portolan_metadata.yaml"
)
# How much of a failing tool's output to keep in the error.
OUTPUT_TAIL_CHARS = 4000


class CatalogError(RuntimeError):
    """A portolan step failed, or rashid found errors in the catalog."""


@dataclass(frozen=True)
class CatalogResult:
    """The built catalog and what rashid reported."""

    root: Path
    warnings: int
    findings: List[Dict[str, Any]] = field(default_factory=list)


def executable(name: str) -> str:
    """A console script from this interpreter's environment, else from PATH."""
    beside = Path(sys.executable).parent / name
    return str(beside) if beside.exists() else (shutil.which(name) or name)


def run_tool(args: Sequence[str], cwd: Path, env: Mapping[str, str]) -> str:
    """Run a CLI step; raise CatalogError with the tail of its output on failure."""
    logger.info(f"Running {' '.join(args[:2])} in {cwd}")
    result = subprocess.run(
        list(args), cwd=cwd, env=dict(env), capture_output=True, text=True
    )
    if result.returncode != 0:
        output = (result.stderr or "") + (result.stdout or "")
        raise CatalogError(
            f"{Path(args[0]).name} {args[1]} exited {result.returncode}: "
            f"{output[-OUTPUT_TAIL_CHARS:]}"
        )
    return result.stdout


def write_metadata(
    root: Path, source_url: Optional[str], processing_notes: Optional[str] = None
) -> None:
    """.portolan/metadata.yaml: contact, license, providers, source and notes.

    ``processing_notes`` is the item's processing:lineage, so the README states
    the same method as the STAC.
    """
    metadata = yaml.safe_load(METADATA_TEMPLATE.read_text())
    metadata["source_url"] = source_url or ""
    if processing_notes:
        metadata["processing_notes"] = processing_notes
    (root / ".portolan" / "metadata.yaml").write_text(
        yaml.safe_dump(metadata, sort_keys=False)
    )


def write_collection_metadata(collection: Path, title: str, description: str) -> None:
    """The collection's own .portolan/metadata.yaml: its title and description.

    portolan takes a collection's title and description only from the
    collection's own file, never from the catalog's (portolan #755).
    """
    (collection / ".portolan").mkdir(parents=True, exist_ok=True)
    (collection / ".portolan" / "metadata.yaml").write_text(
        yaml.safe_dump({"title": title, "description": description}, sort_keys=False)
    )


def validate(root: Path) -> CatalogResult:
    """Run rashid over the whole catalog, bytes included.

    Raises:
        CatalogError: if rashid reports any error or its report can't be read.
    """
    args = [executable("rashid"), "check", str(root), "--schema", "--json", "--all"]
    result = subprocess.run(args, capture_output=True, text=True)
    try:
        report = json.loads(result.stdout)
    except json.JSONDecodeError:
        raise CatalogError(
            f"rashid produced no report (exit {result.returncode}): "
            f"{(result.stderr or result.stdout)[-OUTPUT_TAIL_CHARS:]}"
        )
    findings: List[Dict[str, Any]] = report.get("findings", [])
    if report.get("error_count", 0):
        errors = [f for f in findings if f.get("severity") == "error"]
        raise CatalogError(
            f"rashid found {report['error_count']} error(s): "
            f"{json.dumps(errors[:5])[:OUTPUT_TAIL_CHARS]}"
        )
    return CatalogResult(
        root=root, warnings=int(report.get("warning_count", 0)), findings=findings
    )


def item_directory(workdir: Path, fire_id: str, index: str) -> Path:
    """Where an index's item, its COG and its thumbnail, sits in the built catalog."""
    return workdir / "catalog" / fire_id / fire_id / index


def build_catalog(
    workdir: Path,
    fire_id: str,
    cogs: Dict[str, Path],
    sidecar: Dict[str, Any],
    title: str,
    description: str,
    item_datetime: str,
    source_url: Optional[str],
    fire_event_name: str,
    catalog_url: str,
    perimeter: Optional[Perimeter] = None,
    hex_tables: Optional[HexTables] = None,
    processing_notes: str = agents.DEFAULT_PROCESSING,
) -> CatalogResult:
    """Lay out the COGs, build the catalog with portolan, validate it with rashid.

    The COGs are moved into the catalog. The sidecar is written outside it, so
    push never uploads it. A perimeter becomes its own collection, and so do
    the H3 tables. ``catalog_url`` is the public URL the catalog's folder will
    be published at, without a trailing slash: each AGENTS.md links to it.
    ``processing_notes`` (``agents.processing_notes``) tells the catalog's and
    the indices' AGENTS.md how the request's processing differs from the
    default.
    """
    root = workdir / "catalog" / fire_id
    for name, cog in cogs.items():
        item_dir = item_directory(workdir, fire_id, name)
        item_dir.mkdir(parents=True)
        shutil.move(str(cog), item_dir / f"{name}.tif")
        render_thumbnail(
            item_dir / f"{name}.tif",
            item_dir / thumbnail_file(name),
            INDEX_BY_NAME[name].display_range,
        )
    shutil.copyfile(
        item_directory(workdir, fire_id, COLLECTION_THUMBNAIL_INDEX)
        / thumbnail_file(COLLECTION_THUMBNAIL_INDEX),
        root / fire_id / COLLECTION_THUMBNAIL_FILE,
    )
    hex_folder = (
        write_hex_collection(
            root,
            fire_id,
            {
                name: item_directory(workdir, fire_id, name) / f"{name}.tif"
                for name in cogs
            },
            hex_tables,
            sidecar["properties"].get("processing:lineage", ""),
        )  # fmt: skip
        if hex_tables is not None
        else None
    )
    sidecar_path = write_sidecar(sidecar, workdir / "sidecar.json")
    perimeter_folder = (
        write_perimeter_collection(root, fire_id, perimeter)
        if perimeter is not None
        else None
    )
    names = {
        "fire_id": fire_id,
        "fire_event_name": fire_event_name,
        "catalog_url": catalog_url,
        "processing_notes": processing_notes,
    }
    agents.write_agents(root, agents.CATALOG, **names)
    agents.write_agents(root / fire_id, agents.INDICES, **names)
    if perimeter_folder is not None:
        agents.write_agents(perimeter_folder, agents.PERIMETER, **names)
    if hex_folder is not None and hex_tables is not None:
        levels = ", ".join(f"r{r}" for r in hex_tables.resolutions)
        finest = max(hex_tables.resolutions)
        agents.write_agents(
            hex_folder, agents.HEX, levels=levels, finest=finest, **names
        )

    env = {**os.environ, SIDECAR_ENV: str(sidecar_path)}
    # portolan runs tippecanoe from PATH: this environment's, first.
    env["PATH"] = os.pathsep.join(
        [str(Path(sys.executable).parent), env.get("PATH", "")]
    )
    portolan = executable("portolan")
    run_tool(
        [
            portolan, "init", "--auto", "--license", LICENSE, "--id", fire_id,
            "--title", title, "--description", description,
        ],
        cwd=root,
        env=env,
    )  # fmt: skip
    # portolan's own asset-level render:colormap_name, one setting for the
    # catalog: the colormap the collection's renders use. No catalog-wide
    # rescale fits all three indices, so it stays unset.
    run_tool(
        [portolan, "config", "set", "styles.raster.colormap", RENDER_COLORMAP],
        root,
        env,
    )
    if hex_folder is not None:
        # The hex tables have no geometry: portolan tracks such Parquet files
        # as collection assets only with tabular support on.
        run_tool([portolan, "config", "set", "tabular.enabled", "true"], root, env)
    write_metadata(root, source_url, sidecar["properties"].get("processing:lineage"))
    write_collection_metadata(root / fire_id, title, description)
    run_tool([portolan, "add", f"{fire_id}/", "--datetime", item_datetime], root, env)
    if perimeter_folder is not None:
        run_tool([portolan, "add", f"{perimeter_folder.name}/", "--pmtiles"], root, env)
    if hex_folder is not None:
        run_tool([portolan, "add", f"{hex_folder.name}/"], root, env)
    run_tool([portolan, "check", "--fix"], root, env)
    run_tool([portolan, "readme"], root, env)
    result = validate(root)
    logger.info(f"Catalog {fire_id} passed rashid with {result.warnings} warning(s)")
    return result
