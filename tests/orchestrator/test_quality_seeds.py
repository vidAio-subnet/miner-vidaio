"""A sealed quality mix in the manifest, its seed in the orchestrator and at the auditor."""

from __future__ import annotations

import stat

import pytest

from vidaio.audit import reward_parameter_digest
from vidaio.auditor import recomputer as rc
from vidaio.competition.orchestrator import persistence as pers
from vidaio.competition.orchestrator.quality_seeds import (
    QualitySeedError,
    quality_seed_problem,
    read_quality_seed,
    store_quality_seed,
)
from vidaio.scoring.sealed_mix import SealedMixRules, seed_commitment

from orchestrator_support import COMMITMENT_ROOT, START, T0, build_manifest, events_of
from test_anchor_claim import Clock, RecordingChain

SEED, OTHER = "ab" * 32, "cd" * 32
RULES = {"bits_per_pixel": 0.05, "max_keyframe_interval_seconds": 2.0, "peak_ratio": 1.5, "peak_window_seconds": 2.0}
MIX = {"formula": "sealed-mix/1", "seed_commitment": seed_commitment(SEED)}


def _sealed():
    return build_manifest("comp-sealed", compression_scoring="streaming", streaming_rules=RULES, quality_mix=MIX)


def _plain():
    return build_manifest("comp-sealed", compression_scoring="streaming", streaming_rules=RULES)


def test_the_manifest_carries_the_hash_only_and_old_digests_do_not_move() -> None:
    sealed, plain = _sealed(), _plain()
    assert MIX["seed_commitment"] in sealed.canonical_json() and SEED not in sealed.canonical_json()
    assert "quality_mix" not in plain.canonical_json()
    assert sealed.manifest_digest() != plain.manifest_digest()
    with pytest.raises(ValueError, match="quality_mix is valid only for streaming"):
        build_manifest("comp-sealed", quality_mix=MIX)
    with pytest.raises(ValueError):
        build_manifest(
            "comp-sealed", compression_scoring="streaming", streaming_rules=RULES,
            quality_mix={**MIX, "formula": "sealed-mix/2"},
        )


def test_the_seed_is_checked_kept_private_and_never_replaced(tmp_path) -> None:
    with pytest.raises(QualitySeedError, match="its seed is required"):
        store_quality_seed(tmp_path, _sealed(), None)
    with pytest.raises(QualitySeedError, match="does not match"):
        store_quality_seed(tmp_path, _sealed(), OTHER)
    with pytest.raises(QualitySeedError, match="no quality_mix"):
        store_quality_seed(tmp_path, _plain(), SEED)
    assert read_quality_seed(tmp_path, "comp-sealed") is None
    store_quality_seed(tmp_path, _sealed(), SEED)
    store_quality_seed(tmp_path, _sealed(), SEED)  # the same again is fine
    assert read_quality_seed(tmp_path, "comp-sealed") == SEED
    path = tmp_path / "sealed-quality" / "comp-sealed.seed"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700
    path.write_text(OTHER + "\n")
    with pytest.raises(QualitySeedError, match="another seed"):
        store_quality_seed(tmp_path, _sealed(), SEED)
    assert "does not match" in quality_seed_problem(tmp_path, _sealed())
    # left behind by a creation that was refused, or cut short: no competition holds it
    for left in (OTHER + "\n", ""):
        path.write_text(left)
        store_quality_seed(tmp_path, _sealed(), SEED, exists=False)
        assert read_quality_seed(tmp_path, "comp-sealed") == SEED
    assert [p.name for p in path.parent.iterdir()] == ["comp-sealed.seed"]
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert quality_seed_problem(tmp_path, _sealed()) is None and quality_seed_problem(tmp_path, _plain()) is None
    path.unlink()
    assert "missing" in quality_seed_problem(tmp_path, _sealed())
    with pytest.raises(QualitySeedError):
        read_quality_seed(tmp_path, "../escape")


@pytest.mark.parametrize("damage", ["unreadable", "not text"])
def test_a_seed_that_cannot_be_read_is_reported_and_never_shown(tmp_path, damage) -> None:
    import os

    store_quality_seed(tmp_path, _sealed(), SEED)
    path = tmp_path / "sealed-quality" / "comp-sealed.seed"
    if damage == "unreadable":
        if os.geteuid() == 0:
            pytest.skip("root reads everything")
        path.chmod(0)
    else:
        path.write_bytes(b"\xff\xfe" + SEED.encode())
    problem = quality_seed_problem(tmp_path, _sealed())
    assert problem is not None and SEED not in problem
    assert ("belong to the service account" if damage == "unreadable" else "damaged") in problem
    with pytest.raises(QualitySeedError):
        store_quality_seed(tmp_path, _sealed(), SEED)  # an existing competition's seed is never replaced
    store_quality_seed(tmp_path, _sealed(), SEED, exists=False)
    assert read_quality_seed(tmp_path, "comp-sealed") == SEED


def test_the_auditor_takes_the_seed_from_the_packet_only_when_it_opens_the_commitment() -> None:
    opened = rc_class()._opened_quality_mix
    assert opened(MIX, {"metrics": {"quality_seed": SEED}}) == SealedMixRules(**MIX).as_params(SEED)
    for packet in ({}, {"metrics": None}, {"metrics": {}}, {"metrics": {"quality_seed": OTHER}},
                   {"metrics": {"quality_seed": 7}}):
        with pytest.raises(RuntimeError, match="does not open"):
            opened(MIX, packet)
    with pytest.raises(RuntimeError, match="quality_mix invalid"):
        opened({"formula": "sealed-mix/1"}, {"metrics": {"quality_seed": SEED}})


def test_every_measure_has_an_audit_allowance_and_no_other_name_has_one() -> None:
    from vidaio.audit.recompute import DEFAULT_TOLERANCES
    from vidaio.scoring.sealed_mix import MEASURES

    allowed = {name for name in DEFAULT_TOLERANCES if name.startswith("mix_")}
    assert allowed == {f"mix_{measure.name}" for measure in MEASURES}
    assert all(0 < DEFAULT_TOLERANCES[name] <= 0.05 for name in allowed)


@pytest.mark.parametrize("lost", ["missing", "damaged"])
async def test_a_refused_plan_can_be_corrected_and_a_lost_seed_stops_before_anything_is_spent(
    orchestrator_factory, fixture_repos, lost
) -> None:
    def manifest(seed: str, **overrides):
        return build_manifest(
            "comp-sealed", compression_scoring="streaming", streaming_rules=RULES,
            quality_mix={**MIX, "seed_commitment": seed_commitment(seed)}, **overrides)

    chain = RecordingChain()
    orch = orchestrator_factory(repos=fixture_repos, chain=chain, clock=Clock(), control_token="t")
    stored = lambda: read_quality_seed(orch.cfg.work_dir, "comp-sealed")
    with pytest.raises(Exception, match="container_size_limit_gb"):
        orch.create_competition(manifest(OTHER, container_size_limit_gb=9000.0), T0, quality_seed=OTHER)
    # the corrected plan drew a new seed, and may replace what the refused one left
    orch.create_competition(manifest(SEED), T0, quality_seed=SEED)
    assert stored() == SEED
    # now the competition exists: another seed never replaces its own
    with pytest.raises(QualitySeedError, match="another seed"):
        orch.create_competition(manifest(OTHER), T0, quality_seed=OTHER)
    assert stored() == SEED

    path = orch.cfg.work_dir / "sealed-quality" / "comp-sealed.seed"
    if lost == "missing":
        path.unlink()
    else:
        path.write_bytes(b"\xff\xfe")
    with pytest.raises(ValueError, match=f"nothing was anchored: the .*seed .* is {lost}"):
        await orch.anchor_competition(
            "comp-sealed", reward_param_digest=reward_parameter_digest(orch.tokenomics), now=T0)
    assert chain.anchor_calls == []
    orch.anchor_commitment("comp-sealed", COMMITMENT_ROOT, T0)
    await orch.step(START)
    assert pers.is_halted(orch.conn, "comp-sealed")
    assert "quality-seed.secret" in str([dict(e) for e in events_of(orch, "comp-sealed", pers.EVENT_HALTED)])


def rc_class():
    return next(v for v in vars(rc).values() if isinstance(v, type) and hasattr(v, "_opened_quality_mix"))
