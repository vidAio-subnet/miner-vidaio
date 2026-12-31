"""`orchestrator.scoring_worker_urls`: a pool of identical scoring workers.

Driven through the scoring stage with the real HTTP client of every worker over a fake
transport. What must hold: an item always goes to the same worker (item index modulo
the number of workers), a worker is never sent more than its slots, the rows and the
result are those of one worker scoring one item at a time, workers that differ (or one
that cannot be reached) halt the competition with the worker named, and the stage's
halt / pause / cancellation rules are the ones it has with a single worker."""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import logging
import random
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from vidaio.competition import repository as repo
from vidaio.competition.interfaces import BatchItem, BatchOutput
from vidaio.competition.orchestrator import HttpScoringClient, OrchestratorConfig
from vidaio.competition.orchestrator import persistence as pers
from vidaio.competition.orchestrator import service as orchestrator_service
from vidaio.competition.orchestrator.scoring_client import (
    ScoringPoolDisagreement,
    ScoringWorkerPool,
    build_scoring_client,
    text_without_credentials,
    url_without_credentials,
)
from vidaio.competition.states import Phase
from vidaio.services.protocol import ScoreRequest, ScorerIdentityUnavailable

from orchestrator_support import (
    END,
    FINALIZATION,
    M,
    FakeScoringClient,
    client_conn,
    events_of,
    phase,
)
from test_parallel_scoring import (
    HOTKEYS,
    ITEMS,
    _close,
    _orchestrator,
    _recorded,
    _serial_order,
    _snapshot,
    _stop_warnings,
    _to_scoring,
    _until,
)
from test_scoring_client import (
    EXPECTED_BACKENDS,
    RUNTIME_ATTESTATION,
    _health_for_attestation,
    _health_payload,
)


@pytest.fixture(autouse=True)
def _roomy_thread_pool(monkeypatch):
    monkeypatch.setattr(orchestrator_service, "default_executor_threads", lambda: 32)


def _urls(count: int) -> list[str]:
    return [f"http://w{n}.test:8201" for n in range(count)]


class _Bench:
    """What the fake workers share, as real ones share the orchestrator's pools: the
    database the measurement reads, and one in-process scorer (the same image)."""

    def __init__(self, conn) -> None:
        self.inner = FakeScoringClient(backend_versions=dict(EXPECTED_BACKENDS))
        self.inner.conn = conn
        self.guard = threading.Lock()
        self.together: threading.Barrier | None = None
        self.measured = 0
        self.posts: list[tuple[int, str, int]] = []  # (worker, hotkey, item index)

    def measure(self, body: ScoreRequest) -> tuple[int, httpx.Response]:
        with self.guard:
            conn = self.inner.conn
            item_row = conn.execute(
                "SELECT * FROM evaluation_items WHERE scoring_item_id = ?"
                " AND challenge_id = ?",
                (body.item_id, body.challenge_id),
            ).fetchone()
            contender = conn.execute(
                "SELECT contender_id FROM contenders WHERE hotkey = ?",
                (body.miner_hotkey,),
            ).fetchone()
            packet = self.inner.score_item(
                item_row["competition_id"],
                contender["contender_id"],
                BatchItem(
                    item_id=item_row["item_id"],
                    item_index=item_row["item_index"],
                    input_sha256=body.miner_input_digest,
                    input_bytes=item_row["input_bytes"],
                ),
                BatchOutput(
                    item_id=item_row["item_id"],
                    output_sha256=body.output_digest,
                    output_bytes=Path(body.output_path).stat().st_size,
                ),
            )
        return item_row["item_index"], httpx.Response(
            200,
            json={
                "item_score_json": packet.packet_bytes.decode("utf-8"),
                "packet_digest": hashlib.sha256(packet.packet_bytes).hexdigest(),
            },
        )

    def item_index(self, body: ScoreRequest) -> int:
        with self.guard:
            return self.inner.conn.execute(
                "SELECT item_index FROM evaluation_items WHERE scoring_item_id = ?"
                " AND challenge_id = ?",
                (body.item_id, body.challenge_id),
            ).fetchone()["item_index"]


class _Worker:
    """One scoring worker of the pool, behind a fake transport."""

    def __init__(self, number: int, bench: _Bench) -> None:
        self.number = number
        self.bench = bench
        self.health: dict[str, Any] = _health_payload()
        #: every request (health included) fails to connect
        self.unreachable = False
        #: the next N health reads fail to connect
        self.health_down = 0
        self.guard = threading.Lock()
        self.active = 0
        self.peak = 0
        self.score_requests = 0
        self.health_requests = 0
        self.gates: dict[tuple[str, int], threading.Event] = {}
        #: hooks for the randomized test: (hotkey, item index) -> ...
        self.delay: dict[tuple[str, int], float] = {}
        self.reject: set[tuple[str, int]] = set()
        self.refuse: dict[tuple[str, int], int] = {}  # connection failures left
        self.shed: dict[tuple[str, int], int] = {}  # typed 503s left
        #: the outputs pool is not mounted here: no output file can be read
        self.unmounted = False
        #: redeployed as another scorer: every request is refused with 409
        self.conflict = False

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def gate(self, hotkey: str, item_index: int) -> threading.Event:
        self.gates[(hotkey, item_index)] = threading.Event()
        return self.gates[(hotkey, item_index)]

    def _take(self, counts: dict[tuple[str, int], int], pair: tuple[str, int]) -> bool:
        with self.guard:
            left = counts.get(pair, 0)
            if left > 0:
                counts[pair] = left - 1
            return left > 0

    def handle(self, request: httpx.Request) -> httpx.Response:
        if self.unreachable:
            with self.guard:
                self.health_requests += request.url.path == "/healthz"
            raise httpx.ConnectError("connection refused", request=request)
        if request.url.path == "/healthz":
            with self.guard:
                self.health_requests += 1
                down = self.health_down > 0
                self.health_down -= down
            if down:
                raise httpx.ConnectError("connection refused", request=request)
            return httpx.Response(200, json=self.health)
        body = ScoreRequest.model_validate_json(request.content)
        pair = (body.miner_hotkey, self.bench.item_index(body))
        with self.guard:
            self.score_requests += 1
            self.active += 1
            self.peak = max(self.peak, self.active)
        try:
            with self.bench.guard:
                self.bench.posts.append((self.number, *pair))
            if self._take(self.refuse, pair):
                raise httpx.ConnectError("connection reset", request=request)
            if self._take(self.shed, pair):
                return httpx.Response(
                    503,
                    json={"detail": {"error": "queue_saturated"}},
                    headers={"Retry-After": "30"},
                )
            if self.conflict:
                return httpx.Response(
                    409, json={"detail": {"error": "scorer_version_mismatch"}}
                )
            if self.unmounted or not Path(body.output_path).is_file():
                return httpx.Response(
                    422, json={"detail": {"error": "file_missing", "field": "output"}}
                )
            if pair in self.reject:  # it read the file; the content is unusable
                return httpx.Response(
                    422,
                    json={"detail": {"error": "undecodable_media", "field": "output"}},
                )
            together = self.bench.together
            if together is not None:
                with self.bench.guard:
                    self.bench.measured += 1
                    nth = self.bench.measured
                if nth <= together.parties:
                    together.wait(timeout=10)  # that many measured at once
            gate = self.gates.get(pair)
            if gate is not None:
                gate.wait(20)
            time.sleep(self.delay.get(pair, 0))
            return self.bench.measure(body)[1]
        finally:
            with self.guard:
                self.active -= 1


def _pool_orchestrator(root: Path, repos, count: int, **overrides: Any):
    """An orchestrator whose scoring client is built from its configuration, as the
    stack builds it: a pool when `count` > 1 worker URLs are configured, the one
    worker of `scoring_worker_url` when `count` is 0."""
    if count:
        overrides.setdefault("scoring_worker_urls", _urls(count))
    else:
        overrides.setdefault("scoring_worker_url", _urls(1)[0])
    orch = _orchestrator(root, repos, FakeScoringClient(), **overrides)
    bench = _Bench(orch.scoring_client.conn)
    workers = [_Worker(n, bench) for n in range(max(count, 1))]
    by_url = dict(zip(_urls(max(count, 1)), workers))
    client = build_scoring_client(
        orch.cfg,
        client_conn(orch.core.db_path),
        inputs_dir=orch.inputs_dir,
        outputs_dir=orch.outputs_dir,
        expected_runtime_contract=None,
        transport_for=lambda url: by_url[url].transport(),
    )
    orch.scoring_client = client
    return orch, bench, workers


def _short_shed_waits(client) -> None:
    for one in getattr(client, "_clients", [client]):
        one._sleep = lambda seconds, stop: stop.wait(0.005)


def _halt_reason(orch, cid) -> str:
    (event,) = events_of(orch, cid, "orchestrator_halted")
    return json.loads(event["payload_json"])["reason"]


def _served(bench: _Bench) -> dict[int, set[int]]:
    """worker -> the item indexes it was sent."""
    served: dict[int, set[int]] = {}
    for worker, _hotkey, index in bench.posts:
        served.setdefault(worker, set()).add(index)
    return served


# ---- configuration -----------------------------------------------------------------


def test_the_list_is_empty_by_default_and_the_single_setting_is_what_is_built(tmp_path):
    cfg = OrchestratorConfig()
    assert cfg.scoring_worker_urls == [] and cfg.scoring_worker_slots == 1
    conn = client_conn(tmp_path / "empty.db")
    client = build_scoring_client(
        cfg, conn, inputs_dir=tmp_path, outputs_dir=tmp_path, expected_runtime_contract=None
    )
    assert type(client) is HttpScoringClient
    assert client._base_url == cfg.scoring_worker_url
    pool = build_scoring_client(
        OrchestratorConfig(scoring_worker_urls=_urls(3), scoring_worker_slots=2),
        conn,
        inputs_dir=tmp_path,
        outputs_dir=tmp_path,
        expected_runtime_contract=None,
    )
    assert type(pool) is ScoringWorkerPool
    assert pool.names == _urls(3) and pool.capacity == 6
    # one connection, so one lock for every worker's reads
    assert len({id(c._local_lock) for c in pool._clients}) == 1
    client.close()
    pool.close()
    conn.close()


def test_the_list_from_the_environment_is_a_yaml_list(monkeypatch):
    import os

    from vidaio.core import load_raw_config, section

    for name in list(os.environ):
        if name.startswith("VIDAIO__"):
            monkeypatch.delenv(name)
    default = Path(__file__).resolve().parents[2] / "config" / "default.yaml"
    assert section(load_raw_config(default), "orchestrator", OrchestratorConfig).scoring_worker_urls == []
    monkeypatch.setenv(
        "VIDAIO__ORCHESTRATOR__SCORING_WORKER_URLS",
        '["http://scoring-worker-1:8201", "http://scoring-worker-2:8201/"]',
    )
    monkeypatch.setenv("VIDAIO__ORCHESTRATOR__SCORING_WORKER_SLOTS", "1")
    cfg = section(load_raw_config(default), "orchestrator", OrchestratorConfig)
    assert cfg.scoring_worker_urls == [
        "http://scoring-worker-1:8201",
        "http://scoring-worker-2:8201",
    ]
    # a plain comma-separated value is read as well
    monkeypatch.setenv("VIDAIO__ORCHESTRATOR__SCORING_WORKER_URLS", "http://a:1,http://b:2")
    assert section(
        load_raw_config(default), "orchestrator", OrchestratorConfig
    ).scoring_worker_urls == ["http://a:1", "http://b:2"]
    for bad in (["http://a:1", "http://a:1/"], ["http://a:1", " "], 7):
        with pytest.raises(ValueError):
            OrchestratorConfig(scoring_worker_urls=bad)


@pytest.mark.parametrize(
    ("value", "problem"),
    [
        ("http://a:1,", "empty URL"),  # a trailing comma is not ignored
        ("http://A:1,http://a:1", "same worker twice"),
        ("http://a,http://a:80/", "same worker twice"),
        ("https://a:443,https://A", "same worker twice"),
        ("http://a:1/x,http://a:1/x/", "same worker twice"),
        ("a:1", "http:// or https://"),
        ("ftp://a:1", "http:// or https://"),
        ("http://", "with a host"),
        ("http://a:1/?token=x", "no query or fragment"),
        ("http://user:pw@a:1,http://b:1", "credentials in the URL"),
        ("http://user@a:1", "credentials in the URL"),
    ],
)
def test_worker_urls_that_are_refused(value, problem):
    with pytest.raises(ValueError, match=problem):
        OrchestratorConfig(scoring_worker_urls=value)


def test_worker_urls_that_differ_are_kept_as_written():
    urls = ["http://a:1", "http://a:2", "https://a:1", "http://b:1", "http://a:1/x"]
    assert OrchestratorConfig(scoring_worker_urls=urls).scoring_worker_urls == urls


def test_the_single_worker_url_may_not_carry_credentials_either():
    with pytest.raises(ValueError, match="scoring_worker_url: credentials in the URL") as refused:
        OrchestratorConfig(scoring_worker_url="http://user:s3cr3t@scoring-worker:8201")
    assert "s3cr3t" not in str(refused.value)  # the refusal does not print it
    with pytest.raises(ValueError) as refused:
        OrchestratorConfig(scoring_worker_urls=["http://user:s3cr3t@a:1", "http://b:1"])
    assert "s3cr3t" not in str(refused.value)
    assert OrchestratorConfig(scoring_worker_url="").scoring_worker_url == ""
    kept = "http://scoring-worker:8201"
    assert OrchestratorConfig(scoring_worker_url=kept).scoring_worker_url == kept


def test_an_error_text_for_a_halt_reason_is_one_bounded_line_without_credentials():
    text = text_without_credentials(
        "call failed: Client error for url 'http://user:s3cr3t@w1.test:8201/score?k=v'\n"
        "see (https://U:P@Example.test/x) " + "z" * 900
    )
    assert "s3cr3t" not in text and "U:P" not in text and "\n" not in text
    assert "'http://w1.test:8201/score'" in text and "(https://example.test/x)" in text
    assert len(text) == 400 and text.endswith("...")


def test_a_logged_worker_url_carries_no_credentials():
    assert (
        url_without_credentials("https://user:secret@w1.example:8443/base?token=abc#x")
        == "https://w1.example:8443/base"
    )
    assert url_without_credentials("http://w1:8201/") == "http://w1:8201"


@pytest.mark.parametrize(
    ("workers", "slots", "configured", "effective", "warns"),
    [
        (3, 1, 6, 6, False),  # 2 x workers x slots: as an operator should set it
        (3, 1, 8, 6, True),
        (3, 1, 3, 3, True),
        (3, 2, 4, 4, True),
        (2, 2, 8, 8, False),
        (3, 1, 1, 1, True),
    ],
)
def test_requests_at_once_are_the_smaller_of_the_setting_and_the_pool(
    fixture_repos, tmp_path, caplog, workers, slots, configured, effective, warns
):
    with caplog.at_level(logging.INFO):
        orch = _orchestrator(
            tmp_path,
            fixture_repos,
            FakeScoringClient(),
            scoring_parallel_items=configured,
            scoring_worker_urls=_urls(workers),
            scoring_worker_slots=slots,
        )
    assert orch._scoring_parallel == effective
    lines = [r for r in caplog.records if "pool_capacity" in getattr(r, "fields", {})]
    start = next(r for r in lines if r.levelno == logging.INFO)
    assert "its OWN scoring_worker.work_dir" in start.message
    assert start.fields["scoring_workers"] == _urls(workers)
    assert start.fields["pool_look_ahead"] == 2 * workers * slots
    assert start.fields["scoring_worker_slots"] == slots
    assert start.fields["pool_capacity"] == workers * slots
    assert start.fields["effective"] == effective
    assert any(r.levelno == logging.WARNING for r in lines) is warns
    _close(orch)


# ---- the pool through the stage ----------------------------------------------------


async def test_three_workers_score_three_at_once_and_equal_one_worker_serially(
    fixture_repos, tmp_path, caplog
):
    caplog.set_level(logging.INFO)
    runs = []
    for name, count, parallel in (("single", 0, 1), ("pool", 3, 3)):
        root = tmp_path / name
        orch, bench, workers = _pool_orchestrator(
            root, fixture_repos, count, scoring_parallel_items=parallel
        )
        if count:
            bench.together = threading.Barrier(count)  # one per worker, all at once
        # one output whose CONTENT the worker refuses (item 0: worker 0 of the pool,
        # which has the single worker's URL): a zero, with the same bytes both ways
        workers[0].reject = {(HOTKEYS[0], 0)}
        cid = await _to_scoring(orch, root)  # the middle entry has no output
        order = _serial_order(orch, cid)
        await orch.step(FINALIZATION + 15 * M)
        assert not pers.is_halted(orch.conn, cid)
        assert phase(orch, cid) is Phase.AWAITING_END_TIME
        assert _recorded(orch, cid) == order
        after_scoring = _snapshot(orch, cid)
        await orch.step(END + M)
        assert phase(orch, cid) is Phase.COMPLETED
        assert orch.engine.audit_linkage_gaps(orch.conn, cid) == []
        ranking = [
            (c.hotkey, c.final_rank, c.final_score) for c in repo.ranking(orch.conn, cid)
        ]
        zeroed = [json.loads(e["payload_json"]) for e in events_of(orch, cid, pers.EVENT_ITEM_ZEROED)]
        rejected = [z for z in zeroed if "scorer rejected the output" in z["detail"]]
        assert len(rejected) == 1
        # the text is the one worker's own: no pool prefix in a minted packet
        assert rejected[0]["detail"].startswith(
            "scorer rejected the output (SCORER_UNDECODABLE_MEDIA): scoring worker call failed:"
        )
        runs.append((after_scoring, _snapshot(orch, cid), ranking, zeroed))
        if count:
            assert not bench.together.broken
            assert [w.peak for w in workers] == [1, 1, 1]  # never two on one worker
            # an item always goes to the same worker: index modulo the workers
            assert _served(bench) == {
                n: {i for i in range(ITEMS) if i % count == n} for n in range(count)
            }
            assert len(bench.posts) == 2 * ITEMS  # every scored item, once
            named = [
                r for r in caplog.records
                if getattr(r, "fields", {}).get("scoring_worker") == "http://w0.test:8201"
            ]
            assert len(named) == 1  # the log says which worker refused it
        else:
            assert workers[0].peak == 1 and len(bench.posts) == 2 * ITEMS
        orch.scoring_client.close()
        orch.scoring_client = bench.inner
        _close(orch)
    assert len(runs[0][0]["performance_history"]) == len(HOTKEYS) * ITEMS
    assert runs[1] == runs[0]


async def test_two_slots_send_a_worker_two_at_once_and_never_three(fixture_repos, tmp_path):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 2, scoring_worker_slots=2, scoring_parallel_items=4
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    # the first four requests in the order are items 0..3: two for each worker
    bench.together = threading.Barrier(4)
    await orch.step(FINALIZATION + 15 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert not bench.together.broken
    assert [w.peak for w in workers] == [2, 2]
    assert _recorded(orch, cid) == order
    assert _served(bench) == {0: {0, 2, 4}, 1: {1, 3}}
    _close(orch)


async def test_a_request_waits_for_its_own_worker_rather_than_another(
    fixture_repos, tmp_path
):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=3
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    head = workers[0].gate("hk-a", 0)  # worker 0 is busy with the first item
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    # items 1, 2 and 4 are measured meanwhile; item 3 belongs to worker 0 and waits
    await _until(
        lambda: {(h, i) for _w, h, i in bench.posts}
        >= {("hk-a", 0), ("hk-a", 1), ("hk-a", 2), ("hk-a", 4)},
        "the other workers going on",
    )
    await asyncio.sleep(0.1)
    assert ("hk-a", 3) not in {(h, i) for _w, h, i in bench.posts}
    assert workers[0].score_requests == 1 and workers[0].peak == 1
    assert _recorded(orch, cid) == []  # the head is still out
    head.set()
    await step
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert _served(bench) == {0: {0, 3}, 1: {1, 4}, 2: {2}}
    assert [w.peak for w in workers] == [1, 1, 1]
    _close(orch)


# ---- workers that differ, or cannot be reached --------------------------------------


def _other_backends() -> dict[str, Any]:
    attestation = copy.deepcopy(RUNTIME_ATTESTATION)
    attestation["payout_backends"]["ffmpeg"] = "ffmpeg/9.1"
    return _health_for_attestation(attestation)


@pytest.mark.parametrize("difference", ["identity", "backends", "dubbing_runtime"])
async def test_a_worker_that_differs_halts_with_its_name_before_anything_is_scored(
    fixture_repos, tmp_path, difference
):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=3
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    odd = workers[1]
    if difference == "identity":
        odd.health = {**_health_payload(), "scorer_version": "v1.0.1"}
    elif difference == "backends":
        odd.health = _other_backends()
    else:
        for worker in workers:
            worker.health = {**_health_payload(), "dubbing_runtime": {"digest": "a" * 64}}
        odd.health = {**_health_payload(), "dubbing_runtime": {"digest": "b" * 64}}
    with pytest.raises(ScoringPoolDisagreement, match=r"http://w1\.test:8201"):
        orch.scoring_client.scorer_identity()
    await orch.step(FINALIZATION + 15 * M)  # the check before scoring halts
    assert pers.is_halted(orch.conn, cid)
    reason = _halt_reason(orch, cid)
    assert "scoring worker pool disagreement" in reason
    assert "scoring worker http://w1.test:8201" in reason
    await orch.step(FINALIZATION + 16 * M)
    assert _recorded(orch, cid) == []
    assert bench.posts == []  # no worker was sent a request

    # the worker is redeployed like the others: the halt is cleared and scoring runs
    odd.health = copy.deepcopy(workers[0].health)
    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="worker redeployed")
    await orch.step(FINALIZATION + 18 * M)
    await orch.step(FINALIZATION + 19 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == _serial_order(orch, cid)
    _close(orch)


async def test_a_dubbing_runtime_is_single_valued_or_refused(fixture_repos, tmp_path):
    orch, bench, workers = _pool_orchestrator(tmp_path, fixture_repos, 3)
    pool = orch.scoring_client
    for worker in workers:
        worker.health = {**_health_payload(), "dubbing_runtime": {"digest": "a" * 64}}
    assert pool.dubbing_runtime() == {"digest": "a" * 64}
    workers[2].health = {**_health_payload(), "dubbing_runtime": {"digest": "b" * 64}}
    with pytest.raises(Exception, match=r"pool disagreement.*http://w2\.test:8201"):
        pool.dubbing_runtime()
    workers[2].unreachable = True
    with pytest.raises(Exception, match=r"scoring worker http://w2\.test:8201"):
        pool.dubbing_runtime()
    with pytest.raises(ScorerIdentityUnavailable, match=r"http://w2\.test:8201"):
        pool.scorer_identity()
    _close(orch)


async def test_a_worker_found_to_differ_while_scoring_gives_no_row(fixture_repos, tmp_path):
    """Its health could not be read when the identity was checked (the check defers,
    as for one unreachable worker); by its first request it answers, with another
    backend map. Nothing it returns is used."""
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=3
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    workers[2].health = _other_backends()
    workers[2].health_down = 1  # the identity check of this step
    await orch.step(FINALIZATION + 15 * M)
    assert pers.is_halted(orch.conn, cid)
    assert phase(orch, cid) is Phase.SCORING
    reason = _halt_reason(orch, cid)
    assert "http://w2.test:8201" in reason
    assert "pool disagreement" in reason
    # no row from that worker: the rows stop before its first item at the latest
    # (once the difference is known, no worker's answer is used)
    recorded = _recorded(orch, cid)
    assert recorded == order[: len(recorded)] and len(recorded) <= 2
    _close(orch)


async def test_an_unreachable_worker_ends_in_the_infra_halt_after_the_retries(
    fixture_repos, tmp_path
):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=3
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    workers[2].unreachable = True
    before = workers[2].health_requests
    await orch.step(FINALIZATION + 15 * M)
    assert pers.is_halted(orch.conn, cid)
    assert phase(orch, cid) is Phase.SCORING  # halted, never failed
    assert len(events_of(orch, cid, "orchestrator_halted")) == 1
    reason = _halt_reason(orch, cid)
    assert "scoring failed" in reason and "scoring worker http://w2.test:8201" in reason
    assert _recorded(orch, cid) == order[:2]
    # the identity read of the step, then one health read per attempt of a request:
    # the retries stayed on that worker and ended, they did not hop or go on
    # (the same item of the next entry may have been sent to it meanwhile)
    attempts = orch.cfg.scoring_retry_attempts
    assert 1 + attempts <= workers[2].health_requests - before <= 1 + 2 * attempts
    assert 2 not in _served(bench)
    assert sum(w.active for w in workers) == 0

    workers[2].unreachable = False
    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="worker restarted")
    await orch.step(FINALIZATION + 18 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert _served(bench)[2] == {2}
    _close(orch)


# ---- pause, halt and cancellation are what they are with one worker -----------------


async def test_a_pause_with_a_pool_records_nothing_more_and_ends_the_slot_waits(
    fixture_repos, tmp_path, caplog
):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=3
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    head = workers[0].gate("hk-a", 0)
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(
        lambda: {(h, i) for _w, h, i in bench.posts}
        >= {("hk-a", 0), ("hk-a", 1), ("hk-a", 2), ("hk-a", 4)},
        "requests sent, one more waiting for worker 0",
    )
    assert orch.pause(cid, "ops", FINALIZATION + 15 * M, reason="worker maintenance")
    head.set()
    with caplog.at_level(logging.WARNING):
        await step
    assert _recorded(orch, cid) == []
    assert sum(w.active for w in workers) == 0
    (warning,) = _stop_warnings(caplog)
    assert warning.fields["requests_dropped"] >= 4
    posts = len(bench.posts)
    await orch.step(FINALIZATION + 16 * M)
    assert len(bench.posts) == posts

    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="worker back")
    await orch.step(FINALIZATION + 18 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    _close(orch)


async def test_cancelling_the_stage_with_a_pool_records_nothing(fixture_repos, tmp_path):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=3
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    gates = [workers[n].gate("hk-a", n) for n in range(3)]
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(lambda: len(bench.posts) == 3, "one request on every worker")
    step.cancel()
    with pytest.raises(asyncio.CancelledError):
        await step
    for gate in gates:
        gate.set()
    await _until(lambda: sum(w.active for w in workers) == 0, "the requests ending")
    await asyncio.sleep(0.05)
    assert _recorded(orch, cid) == []
    await orch.step(FINALIZATION + 16 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    _close(orch)


def test_a_waiting_request_takes_the_slot_in_scoring_order_and_gives_up_on_stop():
    from vidaio.competition.orchestrator.scoring_client import _WorkerSlots

    slots, stop, got = _WorkerSlots(1), threading.Event(), []
    assert slots.acquire((1, 0, 0), stop)

    def wait(key):
        if slots.acquire(key, stop):
            got.append(key)

    late = threading.Thread(target=wait, args=((2, 3, 1),))
    late.start()
    time.sleep(0.05)
    early = threading.Thread(target=wait, args=((1, 3, 2),))
    early.start()
    time.sleep(0.05)
    slots.release()
    early.join(5)
    assert got == [(1, 3, 2)] and late.is_alive()  # the earlier row first
    stop.set()
    slots.wake()
    late.join(5)
    assert not late.is_alive() and got == [(1, 3, 2)]  # the wait was ended
    slots.release()
    assert slots.acquire((9, 9, 9), threading.Event())  # and no slot was lost


async def test_a_stopped_pool_ends_a_wait_for_a_busy_worker(fixture_repos, tmp_path):
    from vidaio.competition.orchestrator.scoring_client import ScoringWorkerSaturated

    orch, bench, workers = _pool_orchestrator(tmp_path, fixture_repos, 2)
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    pool = orch.scoring_client
    assert pool._slots[0].acquire((0, 0, 0), threading.Event())  # worker 0 is busy
    item = BatchItem(item_id=1, item_index=0, input_sha256="0" * 64, input_bytes=1)
    output = BatchOutput(item_id=1, output_sha256="0" * 64, output_bytes=1)
    call = asyncio.create_task(asyncio.to_thread(pool.score_item, cid, 1, item, output))
    await asyncio.sleep(0.05)
    assert not call.done()
    pool.stop_waiting()
    with pytest.raises(ScoringWorkerSaturated, match="free slot") as stopped:
        await call
    assert stopped.value.scoring_worker == "http://w0.test:8201"
    assert bench.posts == []
    pool.resume_waiting()
    pool._slots[0].release()
    _close(orch)


# ---- randomized interleavings, with a pool ------------------------------------------


@pytest.mark.parametrize("seed", range(24))
async def test_random_faults_and_pauses_with_a_pool_keep_the_serial_order(
    fixture_repos, tmp_path, seed
):
    """As the single-worker randomized test, with two to four workers and one or two
    slots: random delays, rejected outputs, connection failures, a full worker,
    pauses and clears. Always: the rows are an exact prefix of the serial order,
    nothing is written while halted, a worker never exceeds its slots and only ever
    sees its own items, no request is left running when a step returns, and the
    phase moves on only with every row present."""
    rng = random.Random(1000 + seed)
    count = rng.choice([2, 3, 3, 4])
    slots = rng.choice([1, 1, 2])
    parallel = rng.choice([2 * count * slots, count * slots, 2, 8, 16])
    hotkeys = list(HOTKEYS)
    rng.shuffle(hotkeys)
    orch, bench, workers = _pool_orchestrator(
        tmp_path,
        fixture_repos,
        count,
        scoring_worker_slots=slots,
        scoring_parallel_items=parallel,
    )
    _short_shed_waits(orch.scoring_client)
    cid = await _to_scoring(orch, tmp_path, hotkeys)
    order = _serial_order(orch, cid)
    rejected: set[tuple[str, int]] = set()
    for hotkey in hotkeys:
        if hotkey == "hk-silent":
            continue
        for index in range(ITEMS):
            pair, worker = (hotkey, index), workers[index % count]
            worker.delay[pair] = rng.choice([0, 0, 0.002, 0.01, 0.03])
            roll = rng.random()
            if roll < 0.10:
                worker.reject.add(pair)
                rejected.add(pair)
            elif roll < 0.20:
                worker.refuse[pair] = rng.choice([1, 2, 3, 5])
            elif roll < 0.30:
                worker.shed[pair] = rng.choice([1, 2, 4])

    written: list[tuple[tuple[int, int], bool]] = []
    persist = orch._persist_scored_item

    def watched(competition_id, contender, item_row, *args, **kwargs):
        written.append(
            ((contender.contender_id, item_row["item_id"]), pers.is_halted(orch.conn, cid))
        )
        return persist(competition_id, contender, item_row, *args, **kwargs)

    orch._persist_scored_item = watched
    minute = 15
    for round_ in range(14):
        step = asyncio.create_task(orch.step(FINALIZATION + minute * M))
        minute += 1
        if rng.random() < 0.6:
            await asyncio.sleep(rng.choice([0, 0.005, 0.02, 0.05]))
            if not step.done():
                orch.pause(cid, "ops", FINALIZATION + minute * M, reason="fuzz")
                if rng.random() < 0.4:
                    await asyncio.sleep(rng.choice([0, 0.005, 0.02]))
                    if pers.is_halted(orch.conn, cid):
                        orch.clear_halt(cid, "ops", FINALIZATION + minute * M, reason="fuzz")
        await step
        recorded = _recorded(orch, cid)
        assert recorded == order[: len(recorded)], (seed, count, slots, parallel)
        assert [pair for pair, _ in written] == recorded
        if orch._scoring_parallel > 1:
            assert not any(halted for _, halted in written), seed
        assert sum(w.active for w in workers) == 0, seed
        assert all(w.peak <= slots for w in workers), seed
        assert all(index % count == worker for worker, _h, index in bench.posts), seed
        if phase(orch, cid) is not Phase.SCORING:
            assert phase(orch, cid) is Phase.AWAITING_END_TIME
            assert recorded == order
            break
        assert recorded != order or pers.is_halted(orch.conn, cid)
        if pers.is_halted(orch.conn, cid):
            orch.clear_halt(cid, "ops", FINALIZATION + minute * M, reason="fuzz")
        if round_ >= 3:
            for worker in workers:
                worker.refuse.clear()
    else:
        raise AssertionError(f"never finished: seed={seed}")
    hotkey_of = {c.contender_id: c.hotkey for c in repo.list_contenders(orch.conn, cid)}
    index_of = {
        r["item_id"]: r["item_index"] for r in pers.list_items(orch.conn, cid)
    }
    for row in orch.conn.execute(
        "SELECT contender_id, item_id, valid FROM performance_history WHERE competition_id = ?",
        (cid,),
    ):
        pair = (hotkey_of[row["contender_id"]], index_of[row["item_id"]])
        assert (row["valid"] == 0) is (pair in rejected or pair[0] == "hk-silent"), pair
    assert orch.engine.audit_linkage_gaps(orch.conn, cid) == []
    _close(orch)


# ---- a worker that cannot read the output pool ---------------------------------------


@pytest.mark.parametrize(("count", "parallel"), [(0, 1), (0, 3), (3, 6)])
async def test_a_worker_that_cannot_read_an_output_we_hold_halts_and_zeroes_nothing(
    fixture_repos, tmp_path, count, parallel
):
    """The worker answers 422 file_missing for the output; the orchestrator's own copy
    is there, whole, with the recorded sha256. That is a mount problem of the
    validator, not the entry's output: retried, then a halt, and not one zero."""
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, count, scoring_parallel_items=parallel
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    blind = workers[-1]
    blind.unmounted = True
    await orch.step(FINALIZATION + 15 * M)
    assert pers.is_halted(orch.conn, cid)
    assert phase(orch, cid) is Phase.SCORING
    assert events_of(orch, cid, pers.EVENT_ITEM_ZEROED) == []
    recorded = _recorded(orch, cid)
    assert recorded == order[: 2 if count else 0]  # nothing from the blind worker
    reason = _halt_reason(orch, cid)
    assert "failed after 3 attempts" in reason
    assert "answered file_missing for an output that the orchestrator holds intact" in reason
    assert ("scoring worker http://w2.test:8201" in reason) is bool(count)
    # the retry budget, on that worker
    first = (blind.number, "hk-a", blind.number if count else 0)
    assert bench.posts.count(first) == orch.cfg.scoring_retry_attempts

    blind.unmounted = False  # the mount is fixed
    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="mount fixed")
    await orch.step(FINALIZATION + 18 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert events_of(orch, cid, pers.EVENT_ITEM_ZEROED) == []
    _close(orch)


@pytest.mark.parametrize("damage", ["missing", "truncated", "other_bytes", "symlink"])
@pytest.mark.parametrize("count", [0, 3])
async def test_an_output_the_orchestrator_does_not_hold_intact_is_zeroed_as_before(
    fixture_repos, tmp_path, count, damage
):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, count, scoring_parallel_items=6 if count else 1
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    uses: dict[str, int] = {}
    for contender in repo.list_contenders(orch.conn, cid):
        for sha, _size in pers.outputs_for_contender(
            orch.conn, cid, contender.contender_id
        ).values():
            uses[sha] = uses.get(sha, 0) + 1
    sha = min(uses, key=lambda one: (uses[one], one))
    row = {"sha": sha, "n": uses[sha]}
    path = orch.outputs_dir / row["sha"]
    data = path.read_bytes()
    path.unlink()
    if damage == "truncated":
        path.write_bytes(data[:-1])
    elif damage == "other_bytes":
        path.write_bytes(bytes([data[0] ^ 1]) + data[1:])
    elif damage == "symlink":
        (tmp_path / "elsewhere").write_bytes(data)
        path.symlink_to(tmp_path / "elsewhere")
    if damage != "missing":
        for worker in workers:
            worker.unmounted = True  # whatever it sees, it refuses the path
    await orch.step(FINALIZATION + 15 * M)
    if damage == "missing":
        assert not pers.is_halted(orch.conn, cid)
        assert phase(orch, cid) is Phase.AWAITING_END_TIME
        assert _recorded(orch, cid) == order
        zeroed = events_of(orch, cid, pers.EVENT_ITEM_ZEROED)
        assert len(zeroed) == row["n"]
        assert all("SCORER_FILE_MISSING" in e["payload_json"] for e in zeroed)
    else:
        # the damaged file's items are zeroed (today's rule); every other output is
        # intact here and unreadable there, which halts
        assert pers.is_halted(orch.conn, cid)
        zeroed = events_of(orch, cid, pers.EVENT_ITEM_ZEROED)
        assert len(zeroed) <= row["n"]
        assert "holds intact" in _halt_reason(orch, cid)
    _close(orch)


def test_the_orchestrators_copy_is_checked_by_kind_size_and_sha256(tmp_path):
    from vidaio.competition.orchestrator.scoring_client import (
        ScoringClientError,
        output_copy_is_intact,
        rejection_names_the_output_path,
    )

    data = b"output bytes"
    sha = hashlib.sha256(data).hexdigest()
    output = BatchOutput(item_id=1, output_sha256=sha, output_bytes=len(data))
    assert not output_copy_is_intact(tmp_path, output)  # absent
    (tmp_path / sha).write_bytes(data)
    assert output_copy_is_intact(tmp_path, output)
    assert not output_copy_is_intact(
        tmp_path, BatchOutput(item_id=1, output_sha256=sha, output_bytes=len(data) + 1)
    )
    (tmp_path / sha).write_bytes(b"OUTPUT bytes")  # same size, other bytes
    assert not output_copy_is_intact(tmp_path, output)
    (tmp_path / sha).unlink()
    (tmp_path / sha).mkdir()
    assert not output_copy_is_intact(tmp_path, output)

    def rejection(code, field, status=422):
        return ScoringClientError("x", status_code=status, error_code=code, error_field=field)

    for code in ("file_missing", "not_a_regular_file", "unreadable_input", "symlink_rejected", "digest_mismatch"):
        assert rejection_names_the_output_path(rejection(code, "output"))
        assert not rejection_names_the_output_path(rejection(code, "reference"))
    assert not rejection_names_the_output_path(rejection("undecodable_media", "output"))
    assert not rejection_names_the_output_path(rejection("unsupported_media_type", "output"))
    assert not rejection_names_the_output_path(rejection("file_missing", "output", 400))


# ---- halt reasons ------------------------------------------------------------------


async def test_a_full_worker_is_named_once_and_its_error_is_not_repeated(
    fixture_repos, tmp_path
):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=6
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    workers[2].shed = {("hk-a", 2): 10**6}
    _short_shed_waits(orch.scoring_client)
    for client in orch.scoring_client._clients:
        client._shed_wait_cap_seconds = 0.0
    await orch.step(FINALIZATION + 15 * M)
    reason = _halt_reason(orch, cid)
    assert reason.endswith("(scoring worker http://w2.test:8201)")
    assert "last error" not in reason and reason.count("503 Service Unavailable") == 1
    _close(orch)


async def test_a_failure_while_recording_gets_no_worker_note(fixture_repos, tmp_path):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=6
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])

    def broken(*args, **kwargs):
        raise RuntimeError("disk full")

    orch._persist_scored_item = broken
    await orch.step(FINALIZATION + 15 * M)
    reason = _halt_reason(orch, cid)
    assert reason.endswith("item 1: disk full")
    _close(orch)


# ---- identity: nothing stale, the whole contract ------------------------------------


async def test_an_unreachable_worker_does_not_leave_later_workers_stale(
    fixture_repos, tmp_path
):
    orch, bench, workers = _pool_orchestrator(tmp_path, fixture_repos, 3)
    pool = orch.scoring_client
    pool.scorer_identity()
    before = pool._clients[2].runtime_contract()
    workers[2].health = _other_backends()  # redeployed
    workers[1].health_down = 1
    with pytest.raises(ScoringPoolDisagreement, match=r"http://w2\.test:8201"):
        pool.scorer_identity()  # worker 1 down; workers 0 and 2 are read and differ
    assert pool._clients[1].runtime_contract() is None
    assert pool._clients[2].runtime_contract() != before

    workers[2].health = copy.deepcopy(workers[0].health)
    workers[1].health_down = 1
    workers[2].health_down = 1
    with pytest.raises(ScorerIdentityUnavailable, match=r"http://w1\.test:8201"):
        pool.scorer_identity()
    assert [c.runtime_contract() is None for c in pool._clients] == [False, True, True]
    _close(orch)


async def test_the_whole_contract_is_compared(fixture_repos, tmp_path):
    orch, bench, workers = _pool_orchestrator(tmp_path, fixture_repos, 2)
    pool = orch.scoring_client
    pool.scorer_identity()
    assert pool._contract_problem() is None
    first = pool._clients[0].runtime_contract()
    # the same identity and backend map, another runtime digest
    pool._clients[1]._runtime_contract = first.model_copy(update={"runtime_digest": "f" * 64})
    assert "another runtime contract" in pool._contract_problem()
    with pytest.raises(Exception, match="pool disagreement"):
        pool.expected_backend_versions()
    _close(orch)


def test_reading_the_contracts_while_they_are_refreshed_does_not_fail(tmp_path):
    conn = client_conn(tmp_path / "x.db")
    pool = build_scoring_client(
        OrchestratorConfig(scoring_worker_urls=["http://a:1", "http://b:2"]),
        conn,
        inputs_dir=tmp_path,
        outputs_dir=tmp_path,
        expected_runtime_contract=None,
        transport_for=lambda url: httpx.MockTransport(
            lambda request: httpx.Response(200, json=_health_payload())
        ),
    )
    pool.scorer_identity()
    errors: list[str] = []
    done = threading.Event()

    def reader():
        while not done.is_set():
            try:
                pool._contract_problem()
            except Exception as exc:  # noqa: BLE001
                errors.append(repr(exc))
                return

    thread = threading.Thread(target=reader)
    thread.start()
    end = time.monotonic() + 1.0
    while time.monotonic() < end and not errors:
        pool.scorer_identity()
    done.set()
    thread.join()
    assert errors == []
    pool.close()
    conn.close()


async def test_a_worker_redeployed_mid_stage_halts_and_gives_no_further_row(
    fixture_repos, tmp_path
):
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 3, scoring_parallel_items=3
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    head = workers[0].gate("hk-a", 0)
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(
        lambda: {(1, "hk-a", 1), (1, "hk-a", 4)} <= set(bench.posts)
        and workers[1].active == 0,
        "worker 1 measuring the first entry's items",
    )
    # worker 1 comes back as another scorer: its health says so, and it refuses
    # requests made for the committed one
    workers[1].health = {**_health_payload(), "scorer_version": "v1.0.1"}
    workers[1].conflict = True
    head.set()
    await step
    assert pers.is_halted(orch.conn, cid)
    assert phase(orch, cid) is Phase.SCORING
    reason = _halt_reason(orch, cid)
    assert "scoring worker http://w1.test:8201" in reason and "409" in reason
    # the first entry's five items were measured by the committed scorer; worker 1's
    # next item is the second entry's item 1
    recorded = _recorded(orch, cid)
    assert recorded == order[: len(recorded)] and 5 <= len(recorded) <= 6
    assert bench.posts.count((1, "hk-b", 1)) == orch.cfg.scoring_retry_attempts
    assert events_of(orch, cid, pers.EVENT_ITEM_ZEROED) == []

    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="looked at it")
    await orch.step(FINALIZATION + 18 * M)  # the check before scoring sees it now
    assert pers.is_halted(orch.conn, cid)
    assert "scoring worker pool disagreement" in json.loads(
        events_of(orch, cid, "orchestrator_halted")[-1]["payload_json"]
    )["reason"]
    assert _recorded(orch, cid) == recorded
    _close(orch)


# ---- look-ahead, close, priority ---------------------------------------------------


async def test_with_look_ahead_a_free_worker_gets_its_next_request(fixture_repos, tmp_path):
    """Two workers; worker 0 is busy with item 0 and item 2 waits for it. With only
    workers x slots requests out, that wait would hold back item 3, which belongs to
    worker 1 and worker 1 is free."""
    orch, bench, workers = _pool_orchestrator(
        tmp_path, fixture_repos, 2, scoring_parallel_items=4
    )
    assert orch._scoring_parallel == 4
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    head = workers[0].gate("hk-a", 0)
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(
        lambda: {(1, "hk-a", 1), (1, "hk-a", 3)} <= set(bench.posts),
        "worker 1 measuring items 1 and 3 while worker 0 is busy",
    )
    assert workers[0].score_requests == 1  # item 2 waits; worker 0 has one slot
    assert _recorded(orch, cid) == []
    head.set()
    await step
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert [w.peak for w in workers] == [1, 1]
    _close(orch)


def test_closing_the_pool_closes_every_worker_even_if_one_fails(tmp_path):
    conn = client_conn(tmp_path / "x.db")
    pool = build_scoring_client(
        OrchestratorConfig(scoring_worker_urls=_urls(3)),
        conn,
        inputs_dir=tmp_path,
        outputs_dir=tmp_path,
        expected_runtime_contract=None,
    )
    closed = []
    for number, client in enumerate(pool._clients):
        def close(number=number, real=client.close):
            closed.append(number)
            real()
            if number == 0:
                raise RuntimeError("close failed")

        client.close = close
    with pytest.raises(RuntimeError, match="close failed"):
        pool.close()
    assert closed == [0, 1, 2]
    assert all(c._client.is_closed for c in pool._clients)
    conn.close()


def test_with_two_slots_the_two_earliest_waiting_rows_go_first():
    from vidaio.competition.orchestrator.scoring_client import _WorkerSlots

    slots, stop, got, guard = _WorkerSlots(2), threading.Event(), [], threading.Lock()
    assert slots.acquire((0, 0, 0), stop) and slots.acquire((0, 1, 1), stop)
    hold = threading.Event()

    def wait(key):
        if slots.acquire(key, stop):
            with guard:
                got.append(key)
            hold.wait(5)
            slots.release()

    keys = [(3, 1, 2), (1, 4, 3), (2, 0, 4), (1, 1, 5)]
    threads = [threading.Thread(target=wait, args=(key,)) for key in keys]
    for thread in threads:
        thread.start()
        time.sleep(0.02)
    slots.release()
    slots.release()
    time.sleep(0.1)
    with guard:
        assert sorted(got) == [(1, 1, 5), (1, 4, 3)]  # two slots: the two earliest
    hold.set()
    for thread in threads:
        thread.join(5)
    assert sorted(got) == sorted(keys) and slots._free == 2 and slots._waiting == []
