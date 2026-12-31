"""Per-frame quality measures for the sealed quality mix (streaming compression).

One ffmpeg/libvmaf run reads the libvmaf measures the recipe needs on every frame of the
canonical candidate against the canonical reference, with the same pinned binary and the
same scratch rules as the VMAF runs (:class:`vidaio.scoring.backends_real.FfmpegVmafBackend`).
The temporal measure is exact integer arithmetic on the same two files, and LPIPS is the
CPU network the other tracks use. An auditor reads the same numbers up to the last decimals
of libvmaf's floating-point steps, which vidaio.audit.recompute allows for.
Pooling and the formula are pure code: :mod:`vidaio.scoring.sealed_mix`.
"""

from __future__ import annotations

import json
import math
import os
import tempfile
from functools import partial
from typing import Any, Callable, Mapping, Protocol, Sequence

import numpy as np

from vidaio.scoring.backends_real import (
    PAIR_BY_FRAME_NUMBER,
    UNTRUSTED_INPUT_ARGS,
    MediaToolError,
    MetricLogTooLarge,
    MediaWorkCancelled,
    _run,
    current_media_scratch,
    current_metric_log_limit,
    current_process_scope,
)
from vidaio.scoring.removal import Y4MReader, _bound_pair
from vidaio.scoring.sealed_mix import SealedMix, lpips_frame_indices

__all__ = ["FfmpegSealedMixBackend", "SealedMixBackend", "SealedMixMeasurementError"]


class SealedMixMeasurementError(RuntimeError):
    """The measures could not be read (never a statement about the candidate's quality)."""


class SealedMixBackend(Protocol):
    def measure(self, reference: str, candidate: str, *, mix: SealedMix) -> dict[str, list[float]]: ...

    def version(self) -> str: ...


def _ms_ssim_db(value: float) -> float:
    """MS-SSIM on a decibel scale: 0.9 -> 10 dB, 0.99 -> 20 dB (capped at 60 dB)."""
    return min(60.0, -10.0 * math.log10(max(1e-6, 1.0 - value)))


def _same(value: float) -> float:
    return value


#: Two identical frames have no error, and the logarithmic measures no finite value. They
#: are read as this, above every measure's upper anchor. libvmaf writes ``null`` for them,
#: but also for a value that does not exist (see ``_without_value``).
IDENTICAL_DB = 60.0


#: measure -> (libvmaf model or feature, the log's per-frame key, raw value -> measure)
_MODELS: Mapping[str, str] = {
    "vmaf_neg": "vmaf_v0.6.1neg",
    "vmaf_v1": "vmaf_v1.0.16_3d0h",
}
_FEATURES: Mapping[str, tuple[str, str, Callable[[float], float]]] = {
    "ms_ssim": ("float_ms_ssim", "float_ms_ssim", _ms_ssim_db),
    "psnr_hvs": ("psnr_hvs", "psnr_hvs_y", _same),
    "color": ("ciede", "ciede2000", _same),
}


#: LPIPS frames are scaled down to this long side first (the other tracks do the same).
LPIPS_MAX_SIDE = 960
#: the temporal measure of two identical changes (no error at all)
TEMPORAL_CAP_DB = IDENTICAL_DB
#: The per-frame log does not depend on the thread count: each frame is read on its own, and
#: the pooling happens here, in frame order (the other backends let libvmaf pool, with one).
LIBVMAF_THREADS = 8


def _stop_if_cancelled() -> None:
    scope = current_process_scope()
    if scope is not None and scope.cancelled:
        raise MediaWorkCancelled("cancelled while measuring the sealed quality mix")


def _open_pair(reference: str, candidate: str) -> tuple[Y4MReader, Y4MReader]:
    ref, cand = Y4MReader.open(reference), Y4MReader.open(candidate)
    if (ref.width, ref.height, ref.frame_count) != (cand.width, cand.height, cand.frame_count):
        raise SealedMixMeasurementError("the candidate and the reference differ in size or length")
    return ref, cand


def _without_value(reference: str, candidate: str, name: str, index: int) -> float:
    """The reading of a frame for which libvmaf wrote ``null``: perfect only when the two
    frames are the same bytes. MS-SSIM has no value when the candidate's structure runs
    against the reference's, which is the worst it can be; the two error measures fall back
    to the plain PSNR of the frame."""
    ref, cand = _open_pair(reference, candidate)
    error = cand.frame_i420(index).astype(np.int32) - ref.frame_i420(index)
    squares = int(np.square(error, dtype=np.int64).sum())
    if squares == 0:
        return IDENTICAL_DB
    if name == "ms_ssim":
        return 0.0
    return min(IDENTICAL_DB, 10.0 * math.log10(255.0 * 255.0 * error.size / squares))


def temporal_psnr(reference: str, candidate: str) -> list[float]:
    """For every pair of neighbouring frames, how closely the candidate's luma change follows
    the reference's, in decibels. A still, a frozen texture, flicker and pumping all show up
    here, and none of them does in a frame-by-frame comparison."""
    ref, cand = _open_pair(reference, candidate)
    height = ref.height
    values: list[float] = []
    before: np.ndarray | None = None
    for index in range(ref.frame_count):
        _stop_if_cancelled()
        # the error of the change is the change of the error
        error = cand.frame_i420(index)[:height].astype(np.int32) - ref.frame_i420(index)[:height]
        if before is not None:
            squares = int(np.square(error - before, dtype=np.int64).sum())
            mean = squares / error.size
            values.append(
                TEMPORAL_CAP_DB if squares == 0
                else min(TEMPORAL_CAP_DB, 10.0 * math.log10(255.0 * 255.0 / mean))
            )
        before = error
    return values or [TEMPORAL_CAP_DB]


class FfmpegSealedMixBackend:
    """The shipped backend: the pinned ffmpeg's libvmaf filter."""

    VERSION = "sealed-mix-metrics/1"  # keep equal to runtime_identity.SEALED_MIX_METRICS_VERSION

    def __init__(
        self, ffmpeg_path: str = "ffmpeg", *, timeout: float = 1800.0,
        lpips_loader: Callable[[], Any] | None = None, threads: int = LIBVMAF_THREADS,
    ) -> None:
        self._ffmpeg = ffmpeg_path
        self._threads = threads
        self._timeout = timeout
        #: the LPIPS-VGG network another backend already loaded
        self._lpips_loader = lpips_loader

    def version(self) -> str:
        return self.VERSION

    def measure(self, reference: str, candidate: str, *, mix: SealedMix) -> dict[str, list[float]]:
        """Every measure of the recipe, frame by frame."""
        read: dict[str, list[float]] = {}
        filtered = [name for name in mix.shares if name in _MODELS or name in _FEATURES]
        if filtered:
            read.update(self._libvmaf(reference, candidate, filtered))
        if "temporal" in mix.shares:
            read["temporal"] = temporal_psnr(reference, candidate)
        if "lpips" in mix.shares:
            read["lpips"] = self._lpips(reference, candidate, mix.frame_phase)
        missing = sorted(set(mix.shares) - set(read))
        if missing:
            raise SealedMixMeasurementError(f"this worker has no measure named {missing}")
        return read

    def _lpips(self, reference: str, candidate: str, phase: float) -> list[float]:
        net = None if self._lpips_loader is None else self._lpips_loader()
        if net is None:
            raise SealedMixMeasurementError("the LPIPS network is not loaded")
        ref, cand = _open_pair(reference, candidate)
        values = []
        for index in lpips_frame_indices(ref.frame_count, phase):
            _stop_if_cancelled()
            pair = _bound_pair(cand.frame_rgb(index), ref.frame_rgb(index), LPIPS_MAX_SIDE)
            values.append(1.0 - float(net.distance(*pair)))
        return values

    def _libvmaf(self, reference: str, candidate: str, measures: Sequence[str]) -> dict[str, list[float]]:
        with tempfile.TemporaryDirectory(dir=current_media_scratch(), prefix="sealed-mix-") as tmp:
            log_path = os.path.join(tmp, "frames.json")
            argv = self._argv(reference, candidate, log_path, measures)
            limit = current_metric_log_limit()
            _run(
                argv,
                timeout=self._timeout,
                output_limit=None if limit is None else (log_path, limit),
                oversize_cls=MetricLogTooLarge,
            )
            try:
                with open(log_path, encoding="utf-8") as handle:
                    frames = json.load(handle)["frames"]
                return {
                    name: self._series(frames, name, partial(_without_value, reference, candidate, name))
                    for name in measures
                }
            except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                raise MediaToolError("unreadable libvmaf frame log", argv=argv) from exc

    @staticmethod
    def _series(frames: list[dict], name: str, without_value: Callable[[int], float]) -> list[float]:
        key, convert = (name, _same) if name in _MODELS else _FEATURES[name][1:]
        read = [frame["metrics"][key] for frame in frames]
        if name in _MODELS and None in read:
            raise ValueError(f"{name}: a frame without a value")
        values = [
            without_value(index) if value is None else convert(float(value))
            for index, value in enumerate(read)
        ]
        if not values or not all(math.isfinite(value) for value in values):
            raise ValueError(f"{name}: no frames, or a frame without a finite value")
        return values

    def _argv(self, reference: str, candidate: str, log_path: str, measures: Sequence[str]) -> list[str]:
        models = "|".join(rf"version={_MODELS[m]}\:name={m}" for m in measures if m in _MODELS)
        features = "|".join(f"name={_FEATURES[m][0]}" for m in measures if m in _FEATURES)
        # libvmaf always runs a model: without one of ours it would add its default
        options = [f"model='{models}'" if models else r"model='version=vmaf_v0.6.1neg\:name=unused'"]
        if features:
            options.append(f"feature='{features}'")
        options += ["log_fmt=json", f"log_path='{log_path}'", f"n_threads={self._threads}", "n_subsample=1"]
        return [
            self._ffmpeg, "-hide_banner", "-loglevel", "error", "-nostdin",
            # libvmaf input order: first = the candidate, second = the reference
            *UNTRUSTED_INPUT_ARGS, "-i", candidate,
            *UNTRUSTED_INPUT_ARGS, "-i", reference,
            "-filter_complex", PAIR_BY_FRAME_NUMBER + "libvmaf=" + ":".join(options),
            "-f", "null", "-",
        ]
