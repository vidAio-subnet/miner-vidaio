"""Sealed quality mix: streaming compression scored by several measures whose exact recipe
is fixed before enrollment, kept closed while the competition runs and opened with it.

A single public measure gets optimised instead of the picture. Here the *method* is public
and the *recipe* is not:

* **Public:** this file. The list of measures, what each one looks at, the range every
  share is drawn from and the way the parts are combined.
* **Sealed:** which optional measures count and every exact number. All of it is derived
  from one random 32-byte seed. The competition manifest anchors ``sha256(seed)`` before
  enrollment opens, so the recipe cannot be changed afterwards, by anybody.
* **Opened with the scores:** scoring starts after enrollment has closed, when no entry can
  change any more. The score packets carry the seed and the derived recipe. An
  auditor checks the seed against the anchored hash, derives the recipe again with this
  file and recomputes the score.

For one clip, each measure is read frame by frame. Every reading is placed on [0, 1] between
the measure's two public anchors, so one perfect frame cannot pay for bad ones, and the
frames are pooled as ``(1 - tail_weight) * mean + tail_weight * mean(worst tail_fraction of
the frames)``. The clip scores
``(1 - weakest_weight) * weighted mean + weakest_weight * lowest measure``: a file that
gives up one kind of quality to win another loses.

Dependency-light (no media tools): the worker measures the frames
(:mod:`vidaio.scoring_worker.sealed_mix_backend`), auditors recompute from the same data.
"""

from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass
from typing import Literal, Mapping, Sequence

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from vidaio.scoring.finite import require_finite

__all__ = [
    "MEASURES",
    "MIN_SIDE",
    "SEALED_MIX_FORMULA",
    "MeasureSpec",
    "SealedMix",
    "SealedMixComponent",
    "SealedMixRules",
    "derive_mix",
    "lpips_frame_indices",
    "pool_frames",
    "score_components",
    "seed_commitment",
]

#: Smallest short side of a clip: VMAF v1 has no value for smaller pictures.
MIN_SIDE = 240

#: Bumped whenever a measure, an anchor, a range or the derivation changes: the manifest
#: names the formula it was anchored with, and a different one is refused.
SEALED_MIX_FORMULA = "sealed-mix/1"

_SEED_HEX = re.compile(r"^[0-9a-f]{64}$")
_DOMAIN = b"vidaio-next/scoring/sealed-mix/1|"


@dataclass(frozen=True)
class MeasureSpec:
    """One public measure: higher raw value = better picture."""

    name: str
    #: raw value that earns 0 and raw value that earns 1 (linear between, clamped)
    zero: float
    full: float
    #: the range its share is drawn from, before the shares are scaled to sum to 1
    share_min: float
    share_max: float
    #: always part of the mix; the others are drawn
    always: bool = False


#: The public list. What each one looks at is described in docs/MINING.md.
#: The two anchors of each measure are set so that a plain AV1 encode of difficult clips at
#: the competition budget lands near the middle on every one of them.
MEASURES: tuple[MeasureSpec, ...] = (
    # Netflix VMAF v1 (1080p, 3 screen heights): luma detail, colour and banding, with the
    # model's own limit on what sharpening can gain
    MeasureSpec("vmaf_v1", 15.0, 100.0, 0.20, 0.35, always=True),
    # colour accuracy: mean CIEDE2000 difference, on libvmaf's logarithmic scale
    MeasureSpec("color", 22.0, 42.0, 0.10, 0.25, always=True),
    # VMAF v0.6.1 NEG: the classic model, without credit for enhancement
    MeasureSpec("vmaf_neg", 20.0, 95.0, 0.15, 0.30),
    # structure over several scales, in decibels
    MeasureSpec("ms_ssim", 5.0, 20.0, 0.15, 0.30),
    # error weighted by the eye's contrast sensitivity and masking, in decibels
    MeasureSpec("psnr_hvs", 16.0, 40.0, 0.15, 0.30),
    # frame-to-frame change against the original's: flicker, pumping, frozen grain
    MeasureSpec("temporal", 16.0, 40.0, 0.10, 0.25),
    # LPIPS on frames the seed picks: does it look the same to a neural network
    MeasureSpec("lpips", 0.45, 0.95, 0.15, 0.30),
)

#: LPIPS reads this many frames, evenly spaced, starting where the seed says.
LPIPS_FRAMES = 12

#: How many of the optional measures count (drawn, inclusive).
OPTIONAL_COUNT = (3, 4)
TAIL_WEIGHT = (0.20, 0.50)
TAIL_FRACTION = (0.05, 0.25)
WEAKEST_WEIGHT = (0.15, 0.35)
#: every derived number is rounded to this many decimals, so the published recipe is exact
_DECIMALS = 4


def seed_commitment(seed_hex: str) -> str:
    """The anchored commitment: sha256 of the 32 seed bytes."""
    if not isinstance(seed_hex, str) or not _SEED_HEX.fullmatch(seed_hex):
        raise ValueError("a sealed-mix seed is 32 bytes in lowercase hex")
    return hashlib.sha256(bytes.fromhex(seed_hex)).hexdigest()


class SealedMixRules(BaseModel):
    """What the competition manifest anchors: the public formula and the seed's hash."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    formula: Literal["sealed-mix/1"] = SEALED_MIX_FORMULA
    seed_commitment: str = Field(pattern=r"^[0-9a-f]{64}$")

    def opens_with(self, seed_hex: str) -> bool:
        try:
            return seed_commitment(seed_hex) == self.seed_commitment
        except ValueError:
            return False

    def as_params(self, seed_hex: str) -> dict[str, float | int | str]:
        """The scoring-request params (orchestrator and auditor build the same)."""
        if not self.opens_with(seed_hex):
            raise ValueError("the seed does not open the anchored commitment")
        return {"quality_mix": self.formula, "quality_seed": seed_hex}


class SealedMix(BaseModel):
    """The derived recipe: which measures count, their shares and the pooling numbers."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    formula: Literal["sealed-mix/1"] = SEALED_MIX_FORMULA
    #: measure -> share, in the public list's order; the shares sum to 1
    shares: dict[str, float]
    tail_weight: float
    tail_fraction: float
    weakest_weight: float
    #: where in each twelfth of the clip the LPIPS frame lies, in [0, 1)
    frame_phase: float


def _uniform(seed: bytes, label: str) -> float:
    """A number in [0, 1) from the seed and a label; the same on every machine."""
    digest = hashlib.sha256(_DOMAIN + seed + b"|" + label.encode("ascii")).digest()
    return (int.from_bytes(digest[:8], "big") >> 11) / float(1 << 53)


def _between(seed: bytes, label: str, bounds: tuple[float, float]) -> float:
    low, high = bounds
    return round(low + (high - low) * _uniform(seed, label), _DECIMALS)


def derive_mix(seed_hex: str, measures: Sequence[MeasureSpec] = MEASURES) -> SealedMix:
    """The recipe the seed stands for. Pure and reproducible."""
    seed_commitment(seed_hex)  # validates the form
    seed = bytes.fromhex(seed_hex)
    optional = [m for m in measures if not m.always]
    low, high = OPTIONAL_COUNT
    count = min(len(optional), low + int(_uniform(seed, "count") * (high - low + 1)))
    drawn = {
        m.name for m in sorted(optional, key=lambda m: (_uniform(seed, f"pick:{m.name}"), m.name))[:count]
    }
    raw = {
        m.name: _between(seed, f"share:{m.name}", (m.share_min, m.share_max))
        for m in measures
        if m.always or m.name in drawn
    }
    total = math.fsum(raw.values())
    shares = {name: round(value / total, _DECIMALS) for name, value in raw.items()}
    # rounding dust goes to the largest share, so the shares sum to exactly 1
    largest = max(shares, key=lambda name: (shares[name], name))
    others = math.fsum(value for name, value in shares.items() if name != largest)
    shares[largest] = round(1.0 - others, _DECIMALS)
    return SealedMix(
        shares=shares,
        tail_weight=_between(seed, "tail_weight", TAIL_WEIGHT),
        tail_fraction=_between(seed, "tail_fraction", TAIL_FRACTION),
        weakest_weight=_between(seed, "weakest_weight", WEAKEST_WEIGHT),
        frame_phase=min(0.9999, _between(seed, "frame_phase", (0.0, 1.0))),
    )


def lpips_frame_indices(frame_count: int, phase: float) -> list[int]:
    """The frames LPIPS reads: one in each of :data:`LPIPS_FRAMES` equal parts of the clip
    (every frame when the clip has fewer)."""
    if frame_count < 1:
        raise ValueError("the clip has no frames")
    parts = min(LPIPS_FRAMES, frame_count)
    return [min(frame_count - 1, int((k + phase) * frame_count / parts)) for k in range(parts)]


def pool_frames(values: Sequence[float], *, tail_weight: float, tail_fraction: float) -> float:
    """Mean over the frames, pulled towards the mean of the worst ones."""
    if not values:
        raise ValueError("no frames to pool")
    for value in values:
        require_finite("frame value", value)
    worst = max(1, math.ceil(tail_fraction * len(values)))
    mean = math.fsum(values) / len(values)
    tail = math.fsum(sorted(values)[:worst]) / worst
    return (1.0 - tail_weight) * mean + tail_weight * tail


class SealedMixComponent(BaseModel):
    """One measure of one clip: its plain mean in its own unit, its pooled place on [0, 1]
    and its share."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    raw: float
    normalized: float
    share: float

    @field_validator("raw", "normalized", "share")
    @classmethod
    def _finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("a sealed-mix component must be finite")
        return value

    @model_validator(mode="after")
    def _bounded(self) -> "SealedMixComponent":
        if not 0.0 <= self.normalized <= 1.0 or not 0.0 < self.share <= 1.0:
            raise ValueError("normalized and share must lie in [0, 1]")
        return self


def score_components(
    frames: Mapping[str, Sequence[float]], mix: SealedMix, measures: Sequence[MeasureSpec] = MEASURES
) -> tuple[float, dict[str, SealedMixComponent]]:
    """(clip quality in [0, 1], the parts). Every measure of the mix must have been read."""
    specs = {m.name: m for m in measures}
    parts: dict[str, SealedMixComponent] = {}
    for name, share in mix.shares.items():
        spec = specs[name]
        values = [require_finite(f"{name} frame", value) for value in frames[name]]
        placed = [min(1.0, max(0.0, (v - spec.zero) / (spec.full - spec.zero))) for v in values]
        pooled = pool_frames(placed, tail_weight=mix.tail_weight, tail_fraction=mix.tail_fraction)
        parts[name] = SealedMixComponent(
            raw=math.fsum(values) / len(values), normalized=min(1.0, max(0.0, pooled)), share=share
        )
    average = math.fsum(p.share * p.normalized for p in parts.values())
    weakest = min(p.normalized for p in parts.values())
    quality = (1.0 - mix.weakest_weight) * average + mix.weakest_weight * weakest
    return min(1.0, max(0.0, quality)), parts
