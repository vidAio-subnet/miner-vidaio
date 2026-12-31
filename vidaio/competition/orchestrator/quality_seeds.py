"""Where the orchestrator keeps the seed of a sealed quality mix until the scores open it.

The manifest anchors only the seed's sha256 (vidaio/scoring/sealed_mix.py). The seed itself
goes to ``<work_dir>/sealed-quality/<competition_id>.seed``, readable by the service account
alone. It is deliberately not a database column: rows are read by the admin page, copied into
backups and dumped by diagnostics. The scoring client reads it once scoring starts, and the
score packets publish it.
"""

from __future__ import annotations

import os
import re
import uuid
from pathlib import Path

from vidaio.competition.manifest import CompetitionManifest

__all__ = ["QualitySeedError", "quality_seed_problem", "read_quality_seed", "store_quality_seed"]

_DIRECTORY = "sealed-quality"
_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


class QualitySeedError(ValueError):
    """The seed is missing, unexpected or not the one the manifest committed to."""


def _path(work_dir: str | Path, competition_id: str) -> Path:
    if not _SAFE_ID.fullmatch(competition_id):
        raise QualitySeedError("the competition id cannot name a seed file")
    return Path(work_dir) / _DIRECTORY / f"{competition_id}.seed"


def store_quality_seed(
    work_dir: str | Path, manifest: CompetitionManifest, seed_hex: str | None, *, exists: bool = True
) -> None:
    """Check the seed against the manifest and keep it. Storing the same seed again is a
    no-op. ``exists``: this competition is already created, and then a different seed never
    replaces the stored one; before that, what a refused creation left behind may be."""
    if manifest.quality_mix is None:
        if seed_hex is not None:
            raise QualitySeedError("a quality seed was given, but the manifest has no quality_mix")
        return
    if seed_hex is None:
        raise QualitySeedError("the manifest has a sealed quality_mix: its seed is required")
    if not manifest.quality_mix.opens_with(seed_hex):
        raise QualitySeedError("the quality seed does not match the manifest's seed_commitment")
    path = _path(work_dir, manifest.competition_id)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        stored = read_quality_seed(work_dir, manifest.competition_id)
    except QualitySeedError:
        if exists:
            raise
        stored = None  # left behind by a creation that was refused: replaced below
    if stored == seed_hex:
        return
    if stored is not None and exists:
        raise QualitySeedError("another seed is already stored for this competition")
    # written whole under another name first: a crash never leaves half a seed
    part = path.with_name(f".{path.name}.{uuid.uuid4().hex}.part")
    try:
        with os.fdopen(os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="ascii") as handle:
            handle.write(seed_hex + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(part, path)
    finally:
        part.unlink(missing_ok=True)


def quality_seed_problem(work_dir: str | Path, manifest: CompetitionManifest) -> str | None:
    """Why this competition could not be scored for want of its seed, or None."""
    if manifest.quality_mix is None:
        return None
    try:
        seed_hex = read_quality_seed(work_dir, manifest.competition_id)
    except QualitySeedError as exc:
        return str(exc)
    if seed_hex is None:
        return "the seed of its sealed quality mix is missing"
    if not manifest.quality_mix.opens_with(seed_hex):
        return "the stored seed of its sealed quality mix does not match the manifest"
    return None


def read_quality_seed(work_dir: str | Path, competition_id: str) -> str | None:
    """The stored seed, or None when there is no file. A file that cannot be read is an
    error of its own, and its content is never repeated in the message."""
    path = _path(work_dir, competition_id)
    try:
        return path.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise QualitySeedError(
            f"the seed of its sealed quality mix cannot be read ({exc.strerror}): the file must "
            f"belong to the service account (uid {os.geteuid()})"
        ) from None
    except UnicodeDecodeError:
        raise QualitySeedError("the stored seed of its sealed quality mix is damaged") from None
