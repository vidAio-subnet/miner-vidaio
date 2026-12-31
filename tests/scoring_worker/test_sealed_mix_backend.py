"""The sealed quality mix measured on real files (needs ffmpeg with libvmaf's v1 models)."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import numpy as np
import pytest

from vidaio.scoring.sealed_mix import MEASURES, SealedMix, lpips_frame_indices, score_components
from vidaio.scoring_worker.sealed_mix_backend import (
    FfmpegSealedMixBackend,
    SealedMixMeasurementError,
    _without_value,
    temporal_psnr,
)


def _has_models() -> bool:
    if shutil.which("ffmpeg") is None:
        return False
    source = "testsrc2=s=320x240:r=5:d=0.4,format=yuv420p"
    probe = subprocess.run(
        ["ffmpeg", "-v", "error", "-f", "lavfi", "-i", source, "-f", "lavfi", "-i", source,
         "-lavfi", "libvmaf=model=version=vmaf_v1.0.16_3d0h", "-f", "null", "-"],
        capture_output=True,
    )
    return probe.returncode == 0


needs_media = pytest.mark.skipif(not _has_models(), reason="ffmpeg with libvmaf v1 models is not installed")


class PixelNet:
    """Stands in for LPIPS-VGG: mean absolute difference."""

    def distance(self, a: np.ndarray, b: np.ndarray) -> float:
        return float(np.abs(a.astype(float) - b.astype(float)).mean() / 255.0)


def _mix(*names: str) -> SealedMix:
    names = names or tuple(m.name for m in MEASURES)
    return SealedMix(shares={n: 1.0 / len(names) for n in names}, tail_weight=0.3, tail_fraction=0.1,
                     weakest_weight=0.2, frame_phase=0.5)


def _y4m(path: Path, frames: np.ndarray, width: int, height: int) -> str:
    body = b"".join(b"FRAME\n" + frame.tobytes() for frame in frames)
    path.write_bytes(f"YUV4MPEG2 W{width} H{height} F25:1 Ip A1:1 C420jpeg\n".encode() + body)
    return str(path)


def test_lpips_frames_are_spread_over_the_clip_and_move_with_the_phase() -> None:
    assert lpips_frame_indices(120, 0.0) == list(range(0, 120, 10))
    assert lpips_frame_indices(120, 0.55) == list(range(5, 120, 10))
    assert lpips_frame_indices(5, 0.9999) == [0, 1, 2, 3, 4]
    assert max(lpips_frame_indices(121, 0.9999)) < 121
    with pytest.raises(ValueError):
        lpips_frame_indices(0, 0.1)


def test_the_temporal_measure_sees_flicker_that_single_frames_hide(tmp_path: Path) -> None:
    rng = np.random.default_rng(7)
    ref = np.tile(rng.integers(60, 180, (96, 64), dtype=np.uint8), (12, 1, 1))
    steady, flicker = ref + 4, ref.copy()
    flicker[::2] += 4
    flicker[1::2] -= 4
    reference = _y4m(tmp_path / "r.y4m", ref, 64, 64)
    # a constant offset of 4 never changes; the same error alternating is a swing of 8
    assert set(temporal_psnr(reference, _y4m(tmp_path / "s.y4m", steady, 64, 64))) == {60.0}
    swing = temporal_psnr(reference, _y4m(tmp_path / "f.y4m", flicker, 64, 64))
    assert len(swing) == 11 and swing[0] == pytest.approx(10 * np.log10(255**2 / 64))
    with pytest.raises(SealedMixMeasurementError, match="differ in size or length"):
        temporal_psnr(reference, _y4m(tmp_path / "short.y4m", ref[:5], 64, 64))


@needs_media
def test_real_encodes_are_ordered_and_tricks_do_not_pay(tmp_path: Path) -> None:
    def make(name: str, source: str | None, *args: str) -> str:
        out = tmp_path / f"{name}.y4m"
        first = ["-f", "lavfi", "-i", "mandelbrot=s=320x240:r=24,format=yuv420p"] if source is None else ["-i", source]
        subprocess.run(["ffmpeg", "-v", "error", "-y", *first, "-frames:v", "24", *args, "-pix_fmt", "yuv420p", str(out)],
                       check=True)
        return str(out)

    reference = make("ref", None)
    good = make("good", reference, "-vf", "noise=alls=12:allf=t:all_seed=1")
    bad = make("bad", reference, "-vf", "scale=80:60,scale=320:240")
    grey = make("grey", reference, "-vf", "eq=saturation=0.6")
    backend = FfmpegSealedMixBackend(lpips_loader=PixelNet)
    mix = _mix()

    def score(candidate: str):
        frames = backend.measure(reference, candidate, mix=mix)
        assert set(frames) == set(mix.shares)
        assert len(frames["vmaf_v1"]) == len(frames["color"]) == 24
        assert len(frames["temporal"]) == 23 and len(frames["lpips"]) == 12
        return score_components(frames, mix)

    same, _ = score(reference)
    q_good, _ = score(good)
    q_bad, _ = score(bad)
    q_grey, parts = score(grey)
    assert same > q_good > q_bad
    # faded colour keeps its luma score and still loses
    assert parts["vmaf_neg"].normalized > 0.95 and q_grey < same - 0.1
    # the same files give the same numbers, whatever the thread count
    one_thread = FfmpegSealedMixBackend(lpips_loader=PixelNet, threads=1)
    assert backend.measure(reference, bad, mix=mix) == backend.measure(reference, bad, mix=mix)
    assert backend.measure(reference, bad, mix=mix) == one_thread.measure(reference, bad, mix=mix)


def test_a_reading_that_does_not_exist_is_perfect_only_for_identical_frames(tmp_path: Path) -> None:
    rng = np.random.default_rng(3)
    ref = np.tile(rng.integers(60, 180, (96, 64), dtype=np.uint8), (2, 1, 1))
    other = ref.copy()
    other[1] = 240 - ref[1]  # the second frame runs against the reference
    reference, candidate = _y4m(tmp_path / "r.y4m", ref, 64, 64), _y4m(tmp_path / "c.y4m", other, 64, 64)
    for name in ("ms_ssim", "psnr_hvs", "color"):
        assert _without_value(reference, candidate, name, 0) == 60.0
    assert _without_value(reference, candidate, "ms_ssim", 1) == 0.0
    assert _without_value(reference, candidate, "color", 1) < 20
    key = {"ms_ssim": "float_ms_ssim", "vmaf_v1": "vmaf_v1"}
    read = FfmpegSealedMixBackend._series
    frames = [{"metrics": {k: v for k in key.values()}} for v in (0.99, None)]
    assert read(frames, "ms_ssim", lambda index: float(index)) == [pytest.approx(20.0), 1.0]
    with pytest.raises(ValueError, match="without a value"):
        read(frames, "vmaf_v1", lambda index: 0.0)


@needs_media
def test_inverted_detail_scores_below_lost_detail(tmp_path: Path) -> None:
    rng = np.random.default_rng(5)
    flat = np.full((6, 480, 320), 128.0)
    flat[:, 320:] = 128
    grain = np.zeros_like(flat)
    grain[:, :320] = rng.normal(0, 15, (6, 320, 320))
    clip = lambda amount: np.clip(np.rint(flat + amount * grain), 0, 255).astype(np.uint8)
    reference = _y4m(tmp_path / "r.y4m", clip(1.0), 320, 320)
    backend, mix = FfmpegSealedMixBackend(lpips_loader=PixelNet), _mix()
    score = {}
    for amount in (-0.2, 0.0, 0.3):
        frames = backend.measure(reference, _y4m(tmp_path / f"{amount}.y4m", clip(amount), 320, 320), mix=mix)
        score[amount] = score_components(frames, mix)[0]
        if amount < 0:
            assert max(frames["ms_ssim"]) < 10  # libvmaf has no value here: never a perfect one
    assert score[-0.2] <= score[0.0] < score[0.3]


def test_a_recipe_this_worker_cannot_read_is_an_error(tmp_path: Path) -> None:
    clip = _y4m(tmp_path / "r.y4m", np.zeros((2, 96, 64), dtype=np.uint8), 64, 64)
    with pytest.raises(SealedMixMeasurementError, match="no measure named"):
        FfmpegSealedMixBackend().measure(clip, clip, mix=_mix("temporal", "something_else"))
    with pytest.raises(SealedMixMeasurementError, match="LPIPS network is not loaded"):
        FfmpegSealedMixBackend().measure(clip, clip, mix=_mix("lpips"))


@needs_media
def test_frames_are_paired_by_number_whatever_the_container_says(tmp_path: Path) -> None:
    """59.94 fps reads as 60000/1001 in MP4 and as 19001/317 in Matroska. Paired by time, the
    two drift onto neighbouring frames from about frame 190."""
    from vidaio.scoring.backends_real import FfmpegVmafBackend

    rng = np.random.default_rng(5)
    frames = np.repeat(np.repeat(rng.integers(30, 220, (300, 30, 40), dtype=np.uint8), 8, 1), 8, 2)
    grey = np.full((320 * 240 // 2,), 128, dtype=np.uint8).tobytes()

    def clip(name: str, rate: str, add: int) -> str:
        path = tmp_path / name
        with path.open("wb") as out:
            out.write(f"YUV4MPEG2 W320 H240 F{rate} Ip A1:1 C420jpeg\n".encode())
            for frame in frames:
                out.write(b"FRAME\n" + (frame + np.uint8(add)).tobytes() + grey)
        return str(path)

    reads = {}
    for ref_rate in ("60000:1001", "19001:317"):
        for cand_rate in ("60000:1001", "19001:317"):
            ref, cand = clip("ref.y4m", ref_rate, 0), clip("cand.y4m", cand_rate, 2)
            sealed = FfmpegSealedMixBackend(threads=2).measure(ref, cand, mix=_mix("vmaf_neg", "psnr_hvs"))
            assert len(sealed["psnr_hvs"]) == 300 and min(sealed["psnr_hvs"]) > 35, (ref_rate, cand_rate)
            reads[ref_rate, cand_rate] = (sealed, FfmpegVmafBackend(work_dir=tmp_path).compute(ref, cand))
    first = reads["60000:1001", "60000:1001"]
    assert all(value == first for value in reads.values())


def test_the_sealed_mix_run_has_its_own_time_budget() -> None:
    from vidaio.scoring_worker.config import ScoringWorkerConfig

    config = ScoringWorkerConfig()
    assert config.subprocess_timeout == 120.0 and config.sealed_mix_timeout == 1200.0 < config.request_timeout
    with pytest.raises(ValueError, match="sealed_mix_timeout"):
        ScoringWorkerConfig(sealed_mix_timeout=0)
