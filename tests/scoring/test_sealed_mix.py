"""The sealed quality mix: derivation from the seed, the anchored commitment, the formula."""

from __future__ import annotations

import hashlib
import math

import pytest

from vidaio.scoring import sealed_mix as sm
from vidaio.scoring.streaming import StreamingMeasurement, score_streaming_sealed

SEED = "11" * 32
OTHER = "22" * 32
SEEDS = [hashlib.sha256(str(i).encode()).hexdigest() for i in range(400)]


def _frames(mix: sm.SealedMix, place: float, frames: int = 50) -> dict[str, list[float]]:
    """Every measure at the same place between its two anchors."""
    specs = {m.name: m for m in sm.MEASURES}
    return {n: [specs[n].zero + place * (specs[n].full - specs[n].zero)] * frames for n in mix.shares}


def test_the_commitment_is_the_hash_of_the_seed_bytes() -> None:
    commitment = sm.seed_commitment(SEED)
    assert commitment == hashlib.sha256(bytes.fromhex(SEED)).hexdigest()
    rules = sm.SealedMixRules(seed_commitment=commitment)
    assert rules.opens_with(SEED) and not rules.opens_with(OTHER)
    assert not rules.opens_with("not a seed") and not rules.opens_with(SEED.upper() + "x")
    assert rules.as_params(SEED) == {"quality_mix": "sealed-mix/1", "quality_seed": SEED}
    with pytest.raises(ValueError):
        rules.as_params(OTHER)
    # the anchored block names the formula and the hash, nothing about the recipe
    assert set(rules.model_dump()) == {"formula", "seed_commitment"}


@pytest.mark.parametrize("bad", ["", "11" * 31, "11" * 33, "zz" * 32, "AA" * 32])
def test_malformed_seeds_are_refused(bad: str) -> None:
    with pytest.raises(ValueError):
        sm.derive_mix(bad)


def test_every_recipe_stays_inside_the_public_ranges() -> None:
    always = {m.name for m in sm.MEASURES if m.always}
    names = [m.name for m in sm.MEASURES]
    counts, seen = set(), set()
    for seed in SEEDS:
        mix = sm.derive_mix(seed)
        assert mix == sm.derive_mix(seed)
        assert always <= set(mix.shares) and set(mix.shares) <= set(names)
        assert list(mix.shares) == [n for n in names if n in mix.shares]
        counts.add(len(mix.shares) - len(always))
        seen |= set(mix.shares)
        assert math.isclose(math.fsum(mix.shares.values()), 1.0, abs_tol=1e-9)
        assert all(0.0 < share < 0.75 for share in mix.shares.values())
        assert sm.TAIL_WEIGHT[0] <= mix.tail_weight <= sm.TAIL_WEIGHT[1]
        assert sm.TAIL_FRACTION[0] <= mix.tail_fraction <= sm.TAIL_FRACTION[1]
        assert sm.WEAKEST_WEIGHT[0] <= mix.weakest_weight <= sm.WEAKEST_WEIGHT[1]
    assert counts == set(range(sm.OPTIONAL_COUNT[0], sm.OPTIONAL_COUNT[1] + 1))
    assert seen == set(names)  # every measure can count
    assert len({sm.derive_mix(s).model_dump_json() for s in SEEDS}) == len(SEEDS)


def test_pooling_pulls_towards_the_worst_frames() -> None:
    values = [90.0] * 90 + [40.0] * 10
    mean = 85.0
    assert sm.pool_frames(values, tail_weight=0.0, tail_fraction=0.1) == pytest.approx(mean)
    assert sm.pool_frames(values, tail_weight=0.5, tail_fraction=0.1) == pytest.approx((mean + 40.0) / 2)
    # the order of the frames does not matter; a single frame is its own tail
    assert sm.pool_frames(values[::-1], tail_weight=0.3, tail_fraction=0.2) == pytest.approx(
        sm.pool_frames(values, tail_weight=0.3, tail_fraction=0.2))
    assert sm.pool_frames([7.0], tail_weight=0.5, tail_fraction=0.05) == 7.0
    for bad in ([], [1.0, math.nan], [math.inf]):
        with pytest.raises(ValueError):
            sm.pool_frames(bad, tail_weight=0.2, tail_fraction=0.1)


def test_quality_is_linear_between_the_anchors_and_clamped() -> None:
    mix = sm.derive_mix(SEED)
    for place, expected in ((-0.5, 0.0), (0.0, 0.0), (0.4, 0.4), (1.0, 1.0), (1.7, 1.0)):
        quality, parts = sm.score_components(_frames(mix, place), mix)
        assert quality == pytest.approx(expected, abs=1e-9)
        assert set(parts) == set(mix.shares)


def test_one_perfect_frame_cannot_pay_for_bad_ones() -> None:
    mix = sm.derive_mix(SEED)
    frames = _frames(mix, 0.3)
    base, _ = sm.score_components(frames, mix)
    for name in frames:
        frames[name] = [1000.0] + frames[name][1:]  # one frame far above the upper anchor
    lifted, _ = sm.score_components(frames, mix)
    assert base < lifted < base + 0.7 / 50 + 1e-9


def test_giving_up_one_measure_to_win_another_loses() -> None:
    """The same average place, reached evenly or by trading one measure for the rest."""
    specs = {m.name: m for m in sm.MEASURES}
    for seed in SEEDS[:50]:
        mix = sm.derive_mix(seed)
        even, _ = sm.score_components(_frames(mix, 0.5), mix)
        victim = min(mix.shares, key=lambda n: mix.shares[n])
        gain = 0.3 * mix.shares[victim] / (1.0 - mix.shares[victim])
        frames = {}
        for name in mix.shares:
            place = 0.2 if name == victim else 0.5 + gain
            frames[name] = [specs[name].zero + place * (specs[name].full - specs[name].zero)] * 20
        traded, _ = sm.score_components(frames, mix)
        assert traded < even


def test_the_breakdown_opens_the_recipe() -> None:
    mix = sm.derive_mix(SEED)
    measurement = StreamingMeasurement(
        avg_kbps=900.0, peak_kbps=1200.0, max_keyframe_interval_seconds=2.0,
        first_frame_is_keyframe=True, keyframes=5, packets=50,
    )
    breakdown = score_streaming_sealed(
        frames=_frames(mix, 0.6), quality_seed=SEED, measurement=measurement, target_kbps=1000.0
    )
    assert breakdown.kind == "streaming_sealed" and breakdown.mix == mix
    assert sm.derive_mix(breakdown.quality_seed) == breakdown.mix
    assert breakdown.final == pytest.approx(0.6)
    again = type(breakdown).model_validate_json(breakdown.model_dump_json())
    assert again == breakdown
    with pytest.raises(KeyError):  # a measure of the recipe that was not read is an error, never a zero
        frames = _frames(mix, 0.6)
        frames.pop(next(iter(frames)))
        score_streaming_sealed(frames=frames, quality_seed=SEED, measurement=measurement, target_kbps=1000.0)
