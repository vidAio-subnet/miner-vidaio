"""HttpScoringClient wire behavior against a mock scoring worker."""

from __future__ import annotations

import copy
import hashlib
import json

import httpx
import pytest

from vidaio.competition import LifecycleEngine, migrate
from vidaio.competition import repository as repo
from vidaio.competition.interfaces import BatchItem, BatchOutput
from vidaio.competition.orchestrator import HttpScoringClient, ScoringClientError
from vidaio.core.db import connect
from vidaio.services.protocol import (
    SCORER_RUNTIME_BACKEND_KEY,
    SCORER_RUNTIME_BACKEND_PREFIX,
    SCORER_CANONICAL_RUNTIME_MARKER_SHA256,
    SCORER_RUNTIME_COMMITMENT_SCHEMA,
    SCORER_PIEAPP_WEIGHTS_SHA256,
    ScoreRequest,
    ScorerRuntimeMismatch,
    ScorerRuntimeUnavailable,
    scorer_runtime_contract_from_healthz,
)

from orchestrator_support import COMMITMENT_ROOT, START, T0, build_manifest


SCORER_IDENTITY = "v1.0.0"
PAYOUT_BACKENDS = {
    "ffmpeg": "ffmpeg/9.0",
    "ffprobe": "ffprobe/9.0",
    "libvmaf": "libvmaf/3.0.0",
    "pieapp": "pieapp-torch/piq/0.8.0:pieapp:cpu",
    "perceptual": "cpu-perceptual-checks/opencv/4.12.0:algorithm/2",
    "pieapp_weights": f"sha256:{SCORER_PIEAPP_WEIGHTS_SHA256}",
    "torch": "torch/2.8.0+cpu",
    "torchvision": "torchvision/0.23.0+cpu",
    "piq": "piq/0.8.0",
    "opencv": "opencv/4.12.0.88",
    "numpy": "numpy/2.2.6",
    "removal_metrics": "removal-metrics/2",
    "interpolation_metrics": "interpolation-metrics/1",
    "upscaling_faithful_metrics": "upscaling-faithful-metrics/1",
    "upscaling_generative_metrics": "upscaling-generative-metrics/1",
    "generative_weights": "sha256:6e830c1fce82220def169d0bba06febdb727911d6211fd1534afdcac3848df0e",
    "streaming_packets": "streaming-packets/1",
    "sealed_mix_metrics": "sealed-mix-metrics/1",
    "lpips": "lpips/0.1.4",
    "python": "cpython/3.13.15",
}
RUNTIME_ATTESTATION = {
    "schema": SCORER_RUNTIME_COMMITMENT_SCHEMA,
    "release": {
        "manifest_verified": True,
        "manifest_sha256": "a" * 64,
        "release_version": "0.3.1",
        "source_sha256": "b" * 64,
        "runtime_sha256": "c" * 64,
        "marker_sha256": SCORER_CANONICAL_RUNTIME_MARKER_SHA256,
        "marker_verified": True,
    },
    "execution_policy": {
        "required_os": "linux",
        "required_arch": "amd64",
        "actual_os": "linux",
        "actual_arch": "amd64",
        "libc": "glibc/2.36",
        "torch_intraop_threads": "1",
        "torch_interop_threads": "1",
        "mkl_threads": "1",
        "openblas_threads": "1",
        "omp_dynamic": "FALSE",
        "mkl_dynamic": "FALSE",
        "mkl_cbwr": "COMPATIBLE",
        "aten_cpu_capability_override": "default",
        "actual_torch_intraop_threads": 1,
        "actual_torch_interop_threads": 1,
        "actual_torch_deterministic_algorithms": True,
        "actual_torch_deterministic_warn_only": False,
        "actual_torch_mkldnn_enabled": False,
        "actual_torch_mkldnn_deterministic": True,
        "actual_torch_nnpack_enabled": False,
        "actual_torch_cpu_capability": "NO AVX",
        "actual_openmp_threads": 1,
        "actual_mkl_threads": 1,
        "actual_mkl_cbwr": "COMPATIBLE",
        "actual_mkl_dynamic": False,
    },
    "payout_backends": PAYOUT_BACKENDS,
}


def _canonical_digest(value) -> str:
    raw = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


RUNTIME_DIGEST = _canonical_digest(RUNTIME_ATTESTATION)
EXPECTED_BACKENDS = {
    **PAYOUT_BACKENDS,
    SCORER_RUNTIME_BACKEND_KEY: SCORER_RUNTIME_BACKEND_PREFIX + RUNTIME_DIGEST,
}


def _health_payload(*, digest: str = RUNTIME_DIGEST) -> dict:
    return {
        "scorer_version": SCORER_IDENTITY,
        "runtime_commitment": {
            "digest": digest,
            "attestation": copy.deepcopy(RUNTIME_ATTESTATION),
        },
    }


def _health_for_attestation(attestation: dict) -> dict:
    return {
        "scorer_version": SCORER_IDENTITY,
        "runtime_commitment": {
            "digest": _canonical_digest(attestation),
            "attestation": attestation,
        },
    }


EXPECTED_RUNTIME_CONTRACT = scorer_runtime_contract_from_healthz(_health_payload())


def _packet_json(**updates) -> str:
    packet = {
        "item_id": "0" * 64,
        "challenge_id": "chal-x",
        "track": "compression",
        "miner_hotkey": "hk-a",
        "content_digest": "1" * 64,
        "score": 0.5,
        "gate_passed": True,
        "violations": [],
        "skips": [],
        "breakdown": None,
        "metrics": {},
        "scorer_version": SCORER_IDENTITY,
        "backend_versions": dict(EXPECTED_BACKENDS),
        "canonicalization_plan_digest": None,
        "pieapp_start_frame": None,
        "scoring_config_digest": "a" * 64,
    }
    packet.update(updates)
    return json.dumps(packet, sort_keys=True, separators=(",", ":"))


@pytest.fixture
def seeded_conn():
    conn = connect(":memory:")
    migrate(conn)
    engine = LifecycleEngine()
    manifest = build_manifest()
    engine.create_competition(conn, manifest, T0)
    engine.mark_commitment_anchored(conn, manifest.competition_id, COMMITMENT_ROOT, T0)
    engine.tick(conn, START)
    contender_id = repo.enroll_contender(
        conn,
        manifest.competition_id,
        hotkey="hk-a",
        repo_url="local://hk-a",
        commit_sha="1a" * 20,
        tree_sha="2a" * 20,
        stake=1000.0,
        now=START,
    )
    item_id = repo.add_evaluation_item(
        conn,
        manifest.competition_id,
        item_index=0,
        input_sha256="0" * 64,
        input_bytes=4096,
        threshold_commitment="f" * 64,
        challenge_id="chal-x",
        length_seconds=10.0,
        now=START,
    )
    yield conn, manifest.competition_id, contender_id, item_id
    conn.close()


def _wire(
    seeded_conn,
    tmp_path,
    handler,
    *,
    health_payload: dict | None = None,
) -> tuple[HttpScoringClient, BatchItem, BatchOutput]:
    conn, cid, contender_id, item_id = seeded_conn

    def routed(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/healthz":
            return httpx.Response(200, json=health_payload or _health_payload())
        return handler(request)

    client = HttpScoringClient(
        "http://scoring.test",
        conn,
        inputs_dir=tmp_path / "in",
        outputs_dir=tmp_path / "out",
        transport=httpx.MockTransport(routed),
        expected_runtime_contract=EXPECTED_RUNTIME_CONTRACT,
    )
    item = BatchItem(
        item_id=item_id, item_index=0, input_sha256="0" * 64, input_bytes=4096
    )
    output = BatchOutput(item_id=item_id, output_sha256="1" * 64, output_bytes=512)
    return client, item, output


def test_returns_verbatim_packet_and_verifies_digest(seeded_conn, tmp_path):
    conn, cid, contender_id, item_id = seeded_conn
    packet_json = _packet_json()

    def handler(request: httpx.Request) -> httpx.Response:
        body = ScoreRequest.model_validate_json(request.content)
        # The client sent the full identity + paths + digests of the artifacts.
        assert body.challenge_id == "chal-x"
        assert body.miner_hotkey == "hk-a"
        assert body.item_id == "0" * 64  # scoring_item_id defaults to input sha
        assert body.output_digest == "1" * 64
        assert body.scorer_version == "v1.0.0"
        return httpx.Response(
            200,
            json={
                "item_score_json": packet_json,
                "packet_digest": hashlib.sha256(packet_json.encode()).hexdigest(),
            },
        )

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    packet = client.score_item(cid, contender_id, item, output)
    assert packet.packet_bytes == packet_json.encode()
    assert packet.contender_id == contender_id and packet.item_id == item_id


def test_rejects_packet_with_mismatched_digest(seeded_conn, tmp_path):
    conn, cid, contender_id, item_id = seeded_conn

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"item_score_json": "{}", "packet_digest": "a" * 64}
        )

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    with pytest.raises(ScoringClientError, match="do not hash"):
        client.score_item(cid, contender_id, item, output)


def test_http_error_is_typed(seeded_conn, tmp_path):
    conn, cid, contender_id, item_id = seeded_conn

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="worker down")

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    with pytest.raises(ScoringClientError, match="call failed"):
        client.score_item(cid, contender_id, item, output)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("challenge_id", "chal-moved"),
        ("item_id", "item-moved"),
        ("track", "upscaling"),
        ("miner_hotkey", "hk-moved"),
        ("content_digest", "2" * 64),
        ("scorer_version", "vidaio-scorer/1+moved0000000"),
    ],
)
def test_rejects_self_hashed_packet_moved_from_request(
    seeded_conn, tmp_path, field, value
):
    conn, cid, contender_id, item_id = seeded_conn
    packet_json = _packet_json(**{field: value})

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "item_score_json": packet_json,
                "packet_digest": hashlib.sha256(packet_json.encode()).hexdigest(),
            },
        )

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    with pytest.raises(ScoringClientError, match=field):
        client.score_item(cid, contender_id, item, output)


def test_rejects_packet_with_missing_scorer_stamp(seeded_conn, tmp_path):
    conn, cid, contender_id, item_id = seeded_conn
    packet = json.loads(_packet_json())
    packet.pop("scorer_version")
    packet_json = json.dumps(packet, sort_keys=True, separators=(",", ":"))

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "item_score_json": packet_json,
                "packet_digest": hashlib.sha256(packet_json.encode()).hexdigest(),
            },
        )

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    with pytest.raises(ScoringClientError, match="scorer_version"):
        client.score_item(cid, contender_id, item, output)


@pytest.mark.parametrize(
    ("mutation", "match"),
    [
        ("missing_runtime", "runtime stamp"),
        ("moved_runtime", "runtime stamp"),
        ("missing_backend", "backend_versions"),
        ("moved_backend", "backend_versions"),
        ("cuda_backend", "backend_versions"),
    ],
)
def test_rejects_packet_runtime_or_complete_backend_map_drift(
    seeded_conn, tmp_path, mutation, match
):
    conn, cid, contender_id, item_id = seeded_conn
    backends = dict(EXPECTED_BACKENDS)
    if mutation == "missing_runtime":
        backends.pop(SCORER_RUNTIME_BACKEND_KEY)
    elif mutation == "moved_runtime":
        backends[SCORER_RUNTIME_BACKEND_KEY] = SCORER_RUNTIME_BACKEND_PREFIX + "f" * 64
    elif mutation == "missing_backend":
        backends.pop("libvmaf")
    elif mutation == "moved_backend":
        backends["libvmaf"] = "libvmaf/9.9.9"
    else:
        # Reusing the correct health runtime stamp cannot conceal a CUDA scorer.
        backends["pieapp"] = "piq/0.8.0:cuda"
    packet_json = _packet_json(backend_versions=backends)

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "item_score_json": packet_json,
                "packet_digest": hashlib.sha256(packet_json.encode()).hexdigest(),
            },
        )

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    with pytest.raises(ScoringClientError, match=match):
        client.score_item(cid, contender_id, item, output)


def test_rejects_inconsistent_health_runtime_before_score_call(seeded_conn, tmp_path):
    conn, cid, contender_id, item_id = seeded_conn
    score_called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal score_called
        score_called = True
        return httpx.Response(500)

    client, item, output = _wire(
        seeded_conn,
        tmp_path,
        handler,
        health_payload=_health_payload(digest="f" * 64),
    )
    with pytest.raises(ScoringClientError, match="does not hash"):
        client.score_item(cid, contender_id, item, output)
    assert score_called is False


@pytest.mark.parametrize(
    "mutation",
    [
        "marker",
        "manifest",
        "os",
        "arch",
        "threads",
        "kernels",
        "missing_backend",
        "cuda_pieapp",
        "cuda_torch",
        "wrong_weights",
        "local_expected_digest",
    ],
)
def test_production_client_rejects_runtime_policy_mutations_before_score(
    seeded_conn, tmp_path, mutation
):
    attestation = copy.deepcopy(RUNTIME_ATTESTATION)
    if mutation == "marker":
        attestation["release"]["marker_verified"] = False
    elif mutation == "manifest":
        attestation["release"]["manifest_verified"] = False
    elif mutation == "os":
        attestation["execution_policy"]["actual_os"] = "darwin"
    elif mutation == "arch":
        attestation["execution_policy"]["actual_arch"] = "arm64"
    elif mutation == "threads":
        attestation["execution_policy"]["actual_torch_interop_threads"] = 8
    elif mutation == "kernels":
        attestation["execution_policy"]["actual_torch_mkldnn_enabled"] = True
    elif mutation == "missing_backend":
        del attestation["payout_backends"]["libvmaf"]
    elif mutation == "cuda_pieapp":
        attestation["payout_backends"]["pieapp"] = "pieapp/piq:cuda"
    elif mutation == "cuda_torch":
        attestation["payout_backends"]["torch"] = "torch/2.8.0+cu128"
    elif mutation == "wrong_weights":
        attestation["payout_backends"]["pieapp_weights"] = "sha256:" + "f" * 64
    else:
        # Still a canonical-shaped claim: only the exact locally derived contract
        # catches this self-consistent but different release digest.
        attestation["release"]["source_sha256"] = "f" * 64

    score_called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal score_called
        score_called = True
        return httpx.Response(500)

    client, item, output = _wire(
        seeded_conn,
        tmp_path,
        handler,
        health_payload=_health_for_attestation(attestation),
    )
    conn, cid, contender_id, item_id = seeded_conn
    with pytest.raises(ScorerRuntimeMismatch):
        client.score_item(cid, contender_id, item, output)
    assert score_called is False


def test_failed_health_refresh_clears_prior_runtime_contract(seeded_conn, tmp_path):
    conn, cid, contender_id, item_id = seeded_conn
    health_calls = 0
    score_called = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal health_calls, score_called
        if request.url.path == "/healthz":
            health_calls += 1
            if health_calls == 1:
                return httpx.Response(200, json=_health_payload())
            return httpx.Response(200, json={"scorer_version": SCORER_IDENTITY})
        score_called = True
        return httpx.Response(500)

    client = HttpScoringClient(
        "http://scoring.test",
        conn,
        inputs_dir=tmp_path / "in",
        outputs_dir=tmp_path / "out",
        transport=httpx.MockTransport(handler),
        expected_runtime_contract=EXPECTED_RUNTIME_CONTRACT,
    )
    assert client.scorer_identity() == SCORER_IDENTITY
    with pytest.raises(ScorerRuntimeUnavailable):
        client.scorer_identity()

    item = BatchItem(
        item_id=item_id,
        item_index=0,
        input_sha256="0" * 64,
        input_bytes=4096,
    )
    output = BatchOutput(
        item_id=item_id,
        output_sha256="1" * 64,
        output_bytes=512,
    )
    with pytest.raises(ScoringClientError, match="runtime identity is unavailable"):
        client.score_item(cid, contender_id, item, output)
    assert health_calls == 3
    assert score_called is False


def test_streaming_compression_request_carries_the_anchored_rules(tmp_path):
    rules = {"bits_per_pixel": 0.05, "max_keyframe_interval_seconds": 2.0, "peak_ratio": 1.5,
             "peak_window_seconds": 2.0}
    conn = connect(":memory:")
    migrate(conn)
    engine = LifecycleEngine()
    manifest = build_manifest("comp-streaming-client", compression_scoring="streaming", streaming_rules=rules)
    engine.create_competition(conn, manifest, T0)
    engine.mark_commitment_anchored(conn, manifest.competition_id, COMMITMENT_ROOT, T0)
    engine.tick(conn, START)
    contender_id = repo.enroll_contender(
        conn, manifest.competition_id, hotkey="hk-a", repo_url="local://hk-a",
        commit_sha="1a" * 20, tree_sha="2a" * 20, stake=1000.0, now=START,
    )
    item_id = repo.add_evaluation_item(
        conn, manifest.competition_id, item_index=0, input_sha256="0" * 64, input_bytes=4096,
        threshold_commitment="f" * 64, challenge_id="chal-x", length_seconds=10.0, now=START,
    )
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/healthz":
            return httpx.Response(200, json=_health_payload())
        seen["params"] = ScoreRequest.model_validate_json(request.content).params
        return httpx.Response(500)

    client = HttpScoringClient(
        "http://scoring.test", conn, inputs_dir=tmp_path / "in", outputs_dir=tmp_path / "out",
        transport=httpx.MockTransport(handler), expected_runtime_contract=EXPECTED_RUNTIME_CONTRACT,
    )
    item = BatchItem(item_id=item_id, item_index=0, input_sha256="0" * 64, input_bytes=4096)
    output = BatchOutput(item_id=item_id, output_sha256="1" * 64, output_bytes=512)
    with pytest.raises(ScoringClientError):
        client.score_item(manifest.competition_id, contender_id, item, output)
    assert seen["params"] == {
        "vmaf_threshold": 90.0, "scoring": "streaming", "bits_per_pixel": 0.05,
        "max_keyframe_interval_s": 2.0, "peak_ratio": 1.5, "peak_window_s": 2.0,
    }


def test_a_sealed_quality_mix_sends_only_the_seed_the_manifest_committed_to(tmp_path):
    from vidaio.scoring.sealed_mix import seed_commitment

    seed, other = "ab" * 32, "cd" * 32
    rules = {"bits_per_pixel": 0.05, "max_keyframe_interval_seconds": 2.0, "peak_ratio": 1.5,
             "peak_window_seconds": 2.0}
    conn = connect(":memory:")
    migrate(conn)
    engine = LifecycleEngine()
    manifest = build_manifest(
        "comp-sealed-client", compression_scoring="streaming", streaming_rules=rules,
        quality_mix={"formula": "sealed-mix/1", "seed_commitment": seed_commitment(seed)},
    )
    engine.create_competition(conn, manifest, T0)
    engine.mark_commitment_anchored(conn, manifest.competition_id, COMMITMENT_ROOT, T0)
    engine.tick(conn, START)
    contender_id = repo.enroll_contender(
        conn, manifest.competition_id, hotkey="hk-a", repo_url="local://hk-a",
        commit_sha="1a" * 20, tree_sha="2a" * 20, stake=1000.0, now=START,
    )
    item_id = repo.add_evaluation_item(
        conn, manifest.competition_id, item_index=0, input_sha256="0" * 64, input_bytes=4096,
        threshold_commitment="f" * 64, challenge_id="chal-x", length_seconds=10.0, now=START,
    )
    sent = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/healthz":
            return httpx.Response(200, json=_health_payload())
        sent.append(ScoreRequest.model_validate_json(request.content).params)
        return httpx.Response(500)

    def score(quality_seed):
        client = HttpScoringClient(
            "http://scoring.test", conn, inputs_dir=tmp_path / "in", outputs_dir=tmp_path / "out",
            transport=httpx.MockTransport(handler), expected_runtime_contract=EXPECTED_RUNTIME_CONTRACT,
            quality_seed=quality_seed,
        )
        client.score_item(
            manifest.competition_id, contender_id,
            BatchItem(item_id=item_id, item_index=0, input_sha256="0" * 64, input_bytes=4096),
            BatchOutput(item_id=item_id, output_sha256="1" * 64, output_bytes=512),
        )

    for missing in (None, lambda _: None, lambda _: other):
        with pytest.raises(ScoringClientError, match="its seed is missing or does not match"):
            score(missing)
    assert sent == []  # nothing is scored without the right seed
    with pytest.raises(ScoringClientError, match="scoring worker call failed"):
        score(lambda competition_id: seed if competition_id == manifest.competition_id else None)
    assert sent[0]["quality_seed"] == seed and sent[0]["quality_mix"] == "sealed-mix/1"
    assert sent[0]["bits_per_pixel"] == 0.05


# ---- a full worker (typed 503) is waited for; concurrent calls --------------------


def _ok_response() -> httpx.Response:
    packet_json = _packet_json()
    return httpx.Response(
        200,
        json={
            "item_score_json": packet_json,
            "packet_digest": hashlib.sha256(packet_json.encode()).hexdigest(),
        },
    )


def _shed_response(code: str, retry_after: str | None) -> httpx.Response:
    return httpx.Response(
        503,
        json={"detail": {"error": code}},
        headers={} if retry_after is None else {"Retry-After": retry_after},
    )


def _fake_clock(client: HttpScoringClient) -> list[float]:
    """Replace the client's clock and sleep; returns the list of sleeps."""
    now = [0.0]
    sleeps: list[float] = []

    def sleep(seconds: float, stop) -> bool:
        sleeps.append(seconds)
        now[0] += seconds
        return stop.is_set()

    client._sleep = sleep
    client._jitter = lambda low, high: low  # exactly what the worker asked for
    client._monotonic = lambda: now[0]
    return sleeps


@pytest.mark.parametrize(
    ("code", "retry_after", "waits"),
    [
        ("queue_saturated", "30", [30.0, 30.0]),
        ("scratch_budget_unavailable", "5", [5.0, 5.0]),
        ("queue_saturated", None, [5.0, 5.0]),  # no header: the default wait
        ("queue_saturated", "86400", [60.0, 60.0]),  # held to a sane maximum
    ],
)
def test_a_full_worker_is_waited_for_as_it_asks(
    seeded_conn, tmp_path, code, retry_after, waits
):
    conn, cid, contender_id, item_id = seeded_conn
    posts = []

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(request.content)
        return _shed_response(code, retry_after) if len(posts) <= 2 else _ok_response()

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    sleeps = _fake_clock(client)
    packet = client.score_item(cid, contender_id, item, output)
    assert packet.packet_bytes == _packet_json().encode()
    assert sleeps == waits
    assert len(posts) == 3 and len(set(posts)) == 1  # the same request each time


def test_a_worker_that_stays_full_fails_once_the_wait_cap_is_used(seeded_conn, tmp_path):
    from vidaio.competition.orchestrator.failures import Fault, classify_failure
    from vidaio.competition.orchestrator.scoring_client import ScoringWorkerSaturated

    conn, cid, contender_id, item_id = seeded_conn
    posts = []

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(1)
        return _shed_response("queue_saturated", "30")

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    client._shed_wait_cap_seconds = 100.0
    sleeps = _fake_clock(client)
    with pytest.raises(ScoringWorkerSaturated, match="still full after waiting 100s") as err:
        client.score_item(cid, contender_id, item, output)
    assert sleeps == [30.0, 30.0, 30.0]  # a fourth wait would pass the cap
    assert len(posts) == 4
    assert err.value.status_code == 503 and err.value.error_code == "queue_saturated"
    assert classify_failure(err.value) is Fault.INFRA  # ours, never the contender's


def test_the_wait_cap_defaults_to_the_call_timeout(seeded_conn, tmp_path):
    from vidaio.competition.orchestrator.scoring_client import ScoringWorkerSaturated

    conn, cid, contender_id, item_id = seeded_conn
    client, item, output = _wire(
        seeded_conn, tmp_path, lambda request: _shed_response("queue_saturated", "60")
    )
    sleeps = _fake_clock(client)
    with pytest.raises(ScoringWorkerSaturated):
        client.score_item(cid, contender_id, item, output)
    assert sum(sleeps) == 300.0  # HttpScoringClient's default timeout_seconds


def test_any_other_503_is_not_waited_for(seeded_conn, tmp_path):
    from vidaio.competition.orchestrator.scoring_client import ScoringWorkerSaturated

    conn, cid, contender_id, item_id = seeded_conn
    for response in (
        httpx.Response(503, text="worker down"),
        httpx.Response(503, json={"detail": {"error": "not_ready"}}),
    ):
        client, item, output = _wire(seeded_conn, tmp_path, lambda request, r=response: r)
        sleeps = _fake_clock(client)
        with pytest.raises(ScoringClientError) as err:
            client.score_item(cid, contender_id, item, output)
        assert not isinstance(err.value, ScoringWorkerSaturated)
        assert sleeps == []


class _WatchedConn:
    """A connection that notes whether two threads ever use it at once."""

    def __init__(self, conn) -> None:
        import threading

        self._conn = conn
        self._guard = threading.Lock()
        self.active = 0
        self.peak = 0
        self.uses = 0

    def execute(self, *args, **kwargs):
        import time

        with self._guard:
            self.active += 1
            self.peak = max(self.peak, self.active)
            self.uses += 1
        try:
            time.sleep(0.001)  # widen the window an unserialized caller would hit
            return self._conn.execute(*args, **kwargs)
        finally:
            with self._guard:
                self.active -= 1

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_concurrent_calls_overlap_on_the_wire_but_not_on_the_connection(
    seeded_conn, tmp_path
):
    import sqlite3
    import threading

    source, cid, contender_id, item_id = seeded_conn
    shared = sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
    source.backup(shared)
    shared.row_factory = sqlite3.Row
    watched = _WatchedConn(shared)
    calls = 4
    together = threading.Barrier(calls)

    def handler(request: httpx.Request) -> httpx.Response:
        together.wait(timeout=10)  # passes only with every POST in flight at once
        return _ok_response()

    client, item, output = _wire(
        (watched, cid, contender_id, item_id), tmp_path, handler
    )
    results: list[object] = []

    def call() -> None:
        try:
            results.append(client.score_item(cid, contender_id, item, output))
        except BaseException as exc:  # noqa: BLE001 - reported by the assertion
            results.append(exc)

    threads = [threading.Thread(target=call) for _ in range(calls)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(20)
    shared.close()
    assert not together.broken
    assert [type(r).__name__ for r in results] == ["ScorePacket"] * calls
    assert watched.uses >= calls * 3
    assert watched.peak == 1


def test_identity_refresh_takes_the_same_lock_as_scoring(seeded_conn, tmp_path):
    client, item, output = _wire(seeded_conn, tmp_path, lambda request: _ok_response())
    held = []

    class Recording:
        def __enter__(self):
            held.append("in")

        def __exit__(self, *exc):
            held.append("out")

    client._local_lock = Recording()
    assert client.scorer_identity() == SCORER_IDENTITY
    assert held == ["in", "out"]


def test_more_requests_at_once_than_the_worker_copy_says_is_only_a_warning():
    from vidaio.competition.orchestrator import OrchestratorConfig
    from vidaio.competition.orchestrator.scoring_client import scoring_parallelism_problem

    assert scoring_parallelism_problem(2, 2) is None
    assert scoring_parallelism_problem(1, 12) is None
    problem = scoring_parallelism_problem(12, 2)
    assert problem is not None
    assert "scoring_parallel_items 12 > scoring_worker.max_concurrent 2" in problem


def test_the_resend_wait_is_spread_but_never_sooner_than_asked(seeded_conn, tmp_path):
    import random

    conn, cid, contender_id, item_id = seeded_conn
    for retry_after, high, low in (("30", 45.0, 30.0), ("50", 60.0, 50.0), ("0", 1.5, 1.0)):
        posts = []

        def handler(request: httpx.Request) -> httpx.Response:
            posts.append(1)
            return (
                _shed_response("queue_saturated", retry_after)
                if len(posts) <= 20
                else _ok_response()
            )

        client, item, output = _wire(seeded_conn, tmp_path, handler)
        client._shed_wait_cap_seconds = 1e9
        sleeps = _fake_clock(client)
        client._jitter = random.uniform  # the real random factor
        client.score_item(cid, contender_id, item, output)
        assert len(sleeps) == 20 and len(set(sleeps)) > 1
        assert all(low <= s <= high for s in sleeps), sleeps
        client._jitter = lambda a, b: b  # the largest factor
        posts.clear()
        sleeps.clear()
        client.score_item(cid, contender_id, item, output)
        assert set(sleeps) == {high}


def test_a_full_worker_is_logged_once_per_request(seeded_conn, tmp_path, caplog):
    import logging

    conn, cid, contender_id, item_id = seeded_conn
    posts = []

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(1)
        return (
            _shed_response("scratch_budget_unavailable", "5")
            if len(posts) % 4
            else _ok_response()
        )

    client, item, output = _wire(seeded_conn, tmp_path, handler)
    _fake_clock(client)
    with caplog.at_level(logging.WARNING):
        client.score_item(cid, contender_id, item, output)  # shed three times
        client.score_item(cid, contender_id, item, output)
    lines = [r for r in caplog.records if "scoring worker is full" in r.message]
    assert len(lines) == 2  # one per request, not one per 503
    assert lines[0].fields["code"] == "scratch_budget_unavailable"
    assert lines[0].fields["item_id"] == item_id


def test_a_stopped_wait_gives_up_without_sending_again(seeded_conn, tmp_path):
    import threading
    import time

    from vidaio.competition.orchestrator.scoring_client import ScoringWorkerSaturated

    conn, cid, contender_id, item_id = seeded_conn
    posts = []
    shed = threading.Event()

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(1)
        shed.set()
        return _shed_response("queue_saturated", "30")

    import sqlite3

    shared = sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
    conn.backup(shared)  # the fixture's connection belongs to this thread only
    shared.row_factory = sqlite3.Row
    client, item, output = _wire((shared, cid, contender_id, item_id), tmp_path, handler)
    outcome: list[object] = []

    def call() -> None:
        try:
            outcome.append(client.score_item(cid, contender_id, item, output))
        except Exception as exc:  # noqa: BLE001 - asserted below
            outcome.append(exc)

    # the real wait (30 s and more) on the real event: stopping it ends the call
    waiter = threading.Thread(target=call)
    started = time.monotonic()
    waiter.start()
    assert shed.wait(10)
    time.sleep(0.05)
    client.stop_waiting()
    waiter.join(10)
    assert not waiter.is_alive() and time.monotonic() - started < 10
    assert isinstance(outcome[0], ScoringWorkerSaturated)
    assert "the wait was stopped" in str(outcome[0])
    assert len(posts) == 1

    # while stopped, a shed call does not wait at all; after resume it waits again
    with pytest.raises(ScoringWorkerSaturated, match="the wait was stopped"):
        client.score_item(cid, contender_id, item, output)
    assert len(posts) == 2
    client.resume_waiting()
    sleeps = _fake_clock(client)
    client._shed_wait_cap_seconds = 70.0
    with pytest.raises(ScoringWorkerSaturated, match="still full after waiting 70s"):
        client.score_item(cid, contender_id, item, output)
    assert sleeps == [30.0, 30.0]

    # closing the client stops the waits too
    client.close()
    assert client._stop_waiting.is_set()
    shared.close()


def test_the_health_read_has_its_own_short_timeout(seeded_conn, tmp_path):
    from vidaio.competition.orchestrator.scoring_client import HEALTH_TIMEOUT_SECONDS

    conn, cid, contender_id, item_id = seeded_conn
    seen: dict[str, dict] = {}

    def routed(request: httpx.Request) -> httpx.Response:
        seen[request.url.path] = dict(request.extensions["timeout"])
        if request.url.path == "/healthz":
            return httpx.Response(200, json=_health_payload())
        return _ok_response()

    client = HttpScoringClient(
        "http://scoring.test",
        conn,
        inputs_dir=tmp_path / "in",
        outputs_dir=tmp_path / "out",
        timeout_seconds=1900.0,
        transport=httpx.MockTransport(routed),
        expected_runtime_contract=EXPECTED_RUNTIME_CONTRACT,
    )
    item = BatchItem(item_id=item_id, item_index=0, input_sha256="0" * 64, input_bytes=4096)
    output = BatchOutput(item_id=item_id, output_sha256="1" * 64, output_bytes=512)
    client.score_item(cid, contender_id, item, output)  # reads health under its lock
    assert HEALTH_TIMEOUT_SECONDS == 10.0
    assert set(seen["/healthz"].values()) == {HEALTH_TIMEOUT_SECONDS}
    assert set(seen["/score"].values()) == {1900.0}
    seen.clear()
    assert client.scorer_identity() == SCORER_IDENTITY  # the pre-stage refresh
    assert set(seen["/healthz"].values()) == {HEALTH_TIMEOUT_SECONDS}
