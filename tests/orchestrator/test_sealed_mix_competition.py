"""A competition scored by a sealed quality mix, end to end on real files: the orchestrator
runs two entries, the scoring worker measures their encodes with ffmpeg and libvmaf, the
packets open the seed and an auditor recomputes every score from what was published.

The two entries are the same encoder at the same budget; one fades the colour first, which
the luma-only VMAF of the earlier streaming score does not see."""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from datetime import timedelta
from pathlib import Path

import numpy as np
import pytest
from fastapi.testclient import TestClient

from vidaio.audit import ArtifactRef, AuditBundle
from vidaio.audit.recompute import CompetitionAuditContext, verify_bundle
from vidaio.auditor.recomputer import RealScoreRecomputer
from vidaio.competition import repository as repo
from vidaio.competition.interfaces import BatchOutput
from vidaio.competition.orchestrator import persistence as pers
from vidaio.competition.orchestrator.quality_seeds import read_quality_seed
from vidaio.competition.orchestrator.scoring_client import HttpScoringClient
from vidaio.competition.states import Phase
from vidaio.scoring import ScoringConfig
from vidaio.scoring.backends_real import (
    SECONDARY_VMAF_MODEL,
    CanonicalizeExecutor,
    CpuPerceptualCheckBackend,
    FfmpegVmafBackend,
    FfprobeBackend,
)
from vidaio.scoring.backends import DeterministicFakeBackend
from vidaio.scoring.perceptual_cpu import CpuPerceptualConfig
from vidaio.scoring.sealed_mix import derive_mix, seed_commitment
from vidaio.scoring_worker import ScoringBackends, ScoringWorkerConfig, create_app
from vidaio.scoring_worker.runtime_identity import payout_runtime_attestation, runtime_backend_stamp
from vidaio.scoring_worker.sealed_mix_backend import FfmpegSealedMixBackend
from vidaio.scoring_worker.streaming_backend import FfprobeStreamingBackend

from orchestrator_support import (
    COMMITMENT_ROOT,
    FINALIZATION,
    M,
    START,
    T0,
    FakeRunner,
    build_manifest,
    client_conn,
    enroll,
    events_of,
    phase,
)

CID = "comp-sealed-e2e"
RULES = {"bits_per_pixel": 0.4, "max_keyframe_interval_seconds": 2.0, "peak_ratio": 1.5, "peak_window_seconds": 2.0}
WIDTH, HEIGHT, FPS, FRAMES = 320, 240, 24, 48


def _has_models() -> bool:
    if shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None:
        return False
    source = "testsrc2=s=320x240:r=5:d=0.4,format=yuv420p"
    return subprocess.run(
        ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", source, "-f", "lavfi", "-i", source,
         "-lavfi", "libvmaf=model=version=vmaf_v1.0.16_3d0h", "-f", "null", "-"],
        capture_output=True,
    ).returncode == 0


pytestmark = pytest.mark.skipif(not _has_models(), reason="ffmpeg with libvmaf v1 models is not installed")


class PixelNet:
    """Stands in for LPIPS-VGG, whose weights a test machine need not have."""

    def distance(self, a: np.ndarray, b: np.ndarray) -> float:
        return float(np.abs(a.astype(float) - b.astype(float)).mean() / 255.0)


def _ffmpeg(*args: str) -> None:
    subprocess.run(["ffmpeg", "-v", "error", "-nostdin", "-y", *args], check=True)


def _clip(path: Path, source: str) -> Path:
    _ffmpeg("-f", "lavfi", "-i", f"{source},format=yuv420p", "-frames:v", str(FRAMES), "-c:v", "ffv1",
            "-colorspace", "bt709", "-color_primaries", "bt709", "-color_trc", "bt709", "-color_range", "tv", str(path))
    return path


class EncodingRunner(FakeRunner):
    """Runs the entries: x264 at the clip's budget, each behind its own filter."""

    def __init__(self, work: Path) -> None:
        super().__init__(work / "outputs")
        self.inputs_dir = work / "inputs"
        self.filter_for: dict[str, str] = {}

    def run_batch(self, image_digest, items, batch_index):
        kbps = RULES["bits_per_pixel"] * WIDTH * HEIGHT * FPS / 1000 * 0.85
        outputs = []
        for item in items:
            out = self.outputs_dir / "encoding.mkv"
            _ffmpeg("-i", str(self.inputs_dir / item.input_sha256), "-vf", self.filter_for[image_digest],
                    "-c:v", "libx264", "-preset", "fast", "-g", "24", "-b:v", f"{kbps:.0f}k",
                    "-maxrate", f"{kbps * 1.2:.0f}k", "-bufsize", f"{kbps:.0f}k", "-pix_fmt", "yuv420p", str(out))
            data = out.read_bytes()
            out.unlink()
            digest = hashlib.sha256(data).hexdigest()
            (self.outputs_dir / digest).write_bytes(data)
            outputs.append(BatchOutput(item_id=item.item_id, output_sha256=digest, output_bytes=len(data), wall_seconds=1.0))
        return outputs


def _halts(orch) -> str:
    return "; ".join(str(e["payload_json"]) for e in events_of(orch, CID, pers.EVENT_HALTED))


def _backends(config: ScoringWorkerConfig) -> ScoringBackends:
    work, fake = config.work_dir, DeterministicFakeBackend()
    attestation = payout_runtime_attestation(config, ScoringConfig())
    return ScoringBackends(
        probe=FfprobeBackend("ffprobe", timeout=60.0),
        vmaf_primary=FfmpegVmafBackend("ffmpeg", work_dir=work, timeout=120.0),
        vmaf_secondary=FfmpegVmafBackend("ffmpeg", model=SECONDARY_VMAF_MODEL, work_dir=work, timeout=120.0),
        pieapp=fake,
        perceptual=CpuPerceptualCheckBackend(CpuPerceptualConfig()),
        canonicalizer=CanonicalizeExecutor("ffmpeg", timeout=120.0),
        streaming=FfprobeStreamingBackend("ffprobe", timeout=60.0),
        sealed_mix=FfmpegSealedMixBackend("ffmpeg", timeout=120.0, lpips_loader=PixelNet),
        versions={**attestation["payout_backends"], "runtime": runtime_backend_stamp(attestation)},
        runtime_attestation=attestation,
    )


async def test_the_better_picture_wins_and_an_auditor_reaches_the_same_scores(
    orchestrator_factory, fixture_repos, tmp_path
) -> None:
    seed = next(s for s in (hashlib.sha256(b"%d" % n).hexdigest() for n in range(999))
                if "lpips" in derive_mix(s).shares and "vmaf_neg" in derive_mix(s).shares)
    (tmp_path / "worker").mkdir()
    worker_config = ScoringWorkerConfig(work_dir=tmp_path / "worker", request_timeout=300.0, subprocess_timeout=120.0)
    worker = create_app(worker_config, _backends(worker_config))
    runner = EncodingRunner(tmp_path / "work")
    with TestClient(worker) as http:
        identity = http.get("/healthz").json()["scorer_version"]
        manifest = build_manifest(
            CID, compression_scoring="streaming", streaming_rules=RULES, scoring_version=identity,
            quality_mix={"formula": "sealed-mix/1", "seed_commitment": seed_commitment(seed)},
            result_rules={"crown_margin": 0.05, "crown_min_score": 0.5, "podium_min_score": 0.1},
        )
        orch = orchestrator_factory(repos=fixture_repos, runner=runner)
        orch.scoring_client = HttpScoringClient(
            "http://testserver", client_conn(orch.core.db_path), inputs_dir=tmp_path / "work" / "inputs",
            outputs_dir=tmp_path / "work" / "outputs", transport=http._transport,
            allow_noncanonical_runtime_for_report_or_tests=True,
            quality_seed=lambda competition_id: read_quality_seed(orch.cfg.work_dir, competition_id),
        )
        orch.create_competition(manifest, T0, quality_seed=seed)
        orch.anchor_commitment(CID, COMMITMENT_ROOT, T0)
        await orch.step(START)
        for hotkey in ("hk-a", "hk-b"):
            enroll(orch, CID, hotkey)
        by_id = {c.contender_id: c for c in repo.list_contenders(orch.conn, CID)}
        for contender in by_id.values():
            runner.filter_for[runner.digest_for(contender.tree_sha)] = (
                "null" if contender.hotkey == "hk-a" else "eq=saturation=0.7")
        for index, source in enumerate(("mandelbrot=s=320x240:r=24", "testsrc2=s=320x240:r=24")):
            orch.add_evaluation_item(
                CID, input_path=_clip(tmp_path / f"clip{index}.mkv", source), item_index=index,
                threshold_commitment=hashlib.sha256(b"policy%d" % index).hexdigest(),
                length_seconds=FRAMES / FPS, now=START + timedelta(minutes=1),
            )
        for minutes in (0, 2, 3, 10):
            await orch.step(FINALIZATION + minutes * M)
            assert not pers.is_halted(orch.conn, CID), _halts(orch)
        # nothing written before the first score opens the seed
        assert phase(orch, CID) is Phase.SCORING
        kept = [p for p in tmp_path.rglob("*") if p.is_file() and p.parent.name != "sealed-quality"]
        assert not [p for p in kept if seed.encode() in p.read_bytes()]
        await orch.step(FINALIZATION + 15 * M)
        assert phase(orch, CID) is Phase.AWAITING_END_TIME, _halts(orch)

    contender_of = {r["performance_id"]: by_id[r["contender_id"]].hotkey for r in orch.conn.execute(
        "SELECT performance_id, contender_id FROM performance_history WHERE competition_id = ?", (CID,))}
    audit_config = ScoringWorkerConfig(work_dir=tmp_path / "auditor", request_timeout=300.0, subprocess_timeout=120.0)
    recomputer = RealScoreRecomputer(
        audit_config, _backends(audit_config), scoring_config=ScoringConfig(),
        allow_noncanonical_pre_marker_build_or_test_runtime=True,
    )
    scores: dict[str, list[float]] = {"hk-a": [], "hk-b": []}
    bundles = [json.loads(e["payload_json"]) for e in events_of(orch, CID, "audit_bundle_built")]
    assert len(bundles) == 4
    for row in orch._due_public_artifacts(CID):  # the hidden clips and outputs, as published at the result
        orch.store.put_file(row[1], row[0].kind)
    for built in bundles:
        bundle = AuditBundle.model_validate(built["bundle"])
        packet = json.loads(orch.store.get(ArtifactRef.model_validate(built["bundle"]["score_packet"])))
        assert packet["gate_passed"], packet["violations"]
        assert packet["breakdown"]["kind"] == "streaming_sealed"
        assert packet["metrics"]["quality_seed"] == seed
        assert {k[4:] for k in packet["metrics"] if k.startswith("mix_")} == set(derive_mix(seed).shares)
        scores[contender_of[built["performance_id"]]].append(packet["score"])
        item = orch.conn.execute(
            "SELECT * FROM evaluation_items WHERE competition_id = ? AND scoring_item_id = ?", (CID, bundle.item_id)
        ).fetchone()
        report = verify_bundle(bundle, orch.store, recomputer, strict=False, competition_context=CompetitionAuditContext(
            competition_id=CID, track="compression", manifest_digest=manifest.manifest_digest(),
            threshold_commitment=item["threshold_commitment"]))
        assert report.passed, [(c.name, c.reason) for c in report.failures()]
        # not strict: this run publishes no epoch, so there is no root to prove against
        assert {c.name for c in report.checks if c.skipped} <= {"bundle_digest", "merkle_inclusion"}
    assert all(a > b + 0.02 for a, b in zip(sorted(scores["hk-a"]), sorted(scores["hk-b"]))), scores
