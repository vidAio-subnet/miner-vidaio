"""`orchestrator.scoring_parallel_items`: several scoring requests at once, the rows
recorded in the serial order.

What must hold whatever the setting: the same rows, events and result as a
one-at-a-time run; no new request once the competition is halted or paused; a scoring
fault handled as in the serial loop; re-entry scores only what is not recorded yet.
With more than one request at a time, nothing is recorded after the stage has seen a
halt or a pause, nor after the item that halted it."""

from __future__ import annotations

import asyncio
import gc
import hashlib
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
from vidaio.competition.orchestrator import HttpScoringClient, Orchestrator
from vidaio.competition.orchestrator import persistence as pers
from vidaio.competition.orchestrator.config import OrchestratorConfig
from vidaio.competition.orchestrator.scoring_client import (
    ScoringClientError,
    ScoringWorkerSaturated,
)
from vidaio.competition.orchestrator import service as orchestrator_service
from vidaio.competition.orchestrator.service import (
    _SCORING_BACKLOG_FACTOR,
    _SCORING_SPARE_THREADS,
)
from vidaio.services.protocol import ScoreRequest
from vidaio.competition.runners import LocalRepoProvider
from vidaio.competition.states import Phase

from orchestrator_support import (
    CONTENDER_SHAS,
    END,
    FINALIZATION,
    M,
    ContenderFaultRunner,
    FakeScoringClient,
    SimulatedCrash,
    build_manifest,
    client_conn,
    events_of,
    make_raw_config,
    phase,
    seed_items,
    start_and_enroll,
)

_REAL_DEFAULT_EXECUTOR_THREADS = orchestrator_service.default_executor_threads
ITEMS = 5


@pytest.fixture(autouse=True)
def _roomy_thread_pool(monkeypatch):
    """The setting is held to the host's default thread pool; these tests ask for up
    to 8 at once whatever machine runs them (the cap has its own test)."""
    monkeypatch.setattr(orchestrator_service, "default_executor_threads", lambda: 32)

#: enrolled in this order, so the contender without output sits in the middle
HOTKEYS = ["hk-a", "hk-silent", "hk-b"]


class _TrackingClient(FakeScoringClient):
    """Counts the calls in flight; the fake's own DB reads are serialized (one
    connection), the wait a test asks for is not."""

    def __init__(self) -> None:
        super().__init__()
        self._guard = threading.Lock()
        self.active = 0
        self.peak = 0
        self.started: list[tuple[int, int]] = []

    def wait(self, contender_id: int, item_id: int, nth: int) -> None:
        """Hook: what a call does while it is 'being measured'."""

    def fail(self, contender_id: int, item_id: int) -> None:
        """Hook: raise to make this call fail."""

    def score_item(self, competition_id, contender_id, item, output):
        with self._guard:
            self.active += 1
            self.peak = max(self.peak, self.active)
            self.started.append((contender_id, item.item_id))
            nth = len(self.started)
        try:
            self.wait(contender_id, item.item_id, nth)
            self.fail(contender_id, item.item_id)
            with self._guard:
                return super().score_item(competition_id, contender_id, item, output)
        finally:
            with self._guard:
                self.active -= 1


class _ReversedClient(_TrackingClient):
    """Later items answer sooner, so answers arrive out of order when parallel."""

    def wait(self, contender_id, item_id, nth):
        time.sleep(0.01 * (ITEMS - (nth - 1) % ITEMS))


class _BarrierClient(_TrackingClient):
    """The first `parties` calls return only once all of them are in flight."""

    def __init__(self, parties: int) -> None:
        super().__init__()
        self.parties = parties
        self.barrier = threading.Barrier(parties)

    def wait(self, contender_id, item_id, nth):
        if nth <= self.parties:
            self.barrier.wait(timeout=10)


class _GatedClient(_TrackingClient):
    """Every call waits until the test releases it."""

    def __init__(self) -> None:
        super().__init__()
        self.release = threading.Event()

    def wait(self, contender_id, item_id, nth):
        self.release.wait(10)


class _PlanClient(_TrackingClient):
    """A call for a gated (contender, item) waits until the test opens its gate; one
    pair can be made unreachable."""

    def __init__(self) -> None:
        super().__init__()
        self.gates: dict[tuple[int, int], threading.Event] = {}
        self.down: tuple[int, int] | None = None
        self.also_down: set[tuple[int, int]] = set()

    def gate(self, pair: tuple[int, int]) -> threading.Event:
        self.gates[pair] = threading.Event()
        return self.gates[pair]

    def wait(self, contender_id, item_id, nth):
        gate = self.gates.get((contender_id, item_id))
        if gate is not None:
            gate.wait(20)

    def fail(self, contender_id, item_id):
        if (contender_id, item_id) == self.down or (contender_id, item_id) in self.also_down:
            raise ConnectionError("scoring worker unreachable")


async def _until(condition, what: str) -> None:
    for _ in range(2000):
        if condition():
            return
        await asyncio.sleep(0.005)
    raise AssertionError(f"never happened: {what}")


def _stop_warnings(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if "scoring stopped before every item" in r.message]


def _orchestrator(root: Path, repos, client, *, silent: bool = True, **overrides: Any):
    """An orchestrator with its own state under `root` (two of them in one test
    never share a database)."""
    raw = make_raw_config(root, **overrides)
    runner = ContenderFaultRunner(Path(raw["orchestrator"]["work_dir"]) / "outputs")
    if silent:
        runner.silent_for.add(CONTENDER_SHAS["hk-silent"][1])
    orch = Orchestrator(
        raw, runner=runner, scoring_client=client, repo_provider=LocalRepoProvider(repos)
    )
    client.conn = client_conn(orch.core.db_path)
    return orch


def _close(*orchs) -> None:
    for orch in orchs:
        conn = getattr(orch.scoring_client, "conn", None)
        if conn is not None:
            conn.close()
        orch.conn.close()


async def _to_scoring(orch, root: Path, hotkeys=HOTKEYS) -> str:
    cid = await start_and_enroll(orch, build_manifest(), hotkeys)
    seed_items(orch, cid, root / "item-src", n=ITEMS)
    await orch.step(FINALIZATION)
    await orch.step(FINALIZATION + 2 * M)
    await orch.step(FINALIZATION + 3 * M)
    await orch.step(FINALIZATION + 10 * M)
    assert phase(orch, cid) is Phase.SCORING
    return cid


def _serial_order(orch, cid) -> list[tuple[int, int]]:
    contenders = [c for c in repo.list_contenders(orch.conn, cid) if c.status == "BUILT"]
    items = pers.list_items(orch.conn, cid)
    return [(c.contender_id, i["item_id"]) for c in contenders for i in items]


def _recorded(orch, cid) -> list[tuple[int, int]]:
    return [
        (r["contender_id"], r["item_id"])
        for r in orch.conn.execute(
            "SELECT contender_id, item_id FROM performance_history"
            " WHERE competition_id = ? ORDER BY performance_id",
            (cid,),
        )
    ]


def _snapshot(orch, cid) -> dict[str, list[tuple]]:
    """Everything the stage writes and everything derived from it later."""
    tables = {
        "performance_history": "performance_id",
        "events": "event_id",
        "contenders": "contender_id",
        "competitions": "competition_id",
    }
    return {
        table: [
            tuple(row)
            for row in orch.conn.execute(
                f"SELECT * FROM {table} WHERE competition_id = ? ORDER BY {key}", (cid,)
            )
        ]
        for table, key in tables.items()
    }


def test_default_is_one_request_at_a_time():
    assert OrchestratorConfig.model_fields["scoring_parallel_items"].default == 1


async def test_default_scores_one_item_at_a_time_in_order(fixture_repos, tmp_path):
    client = _ReversedClient()
    orch = _orchestrator(tmp_path, fixture_repos, client)
    assert orch.cfg.scoring_parallel_items == 1
    cid = await _to_scoring(orch, tmp_path)
    await orch.step(FINALIZATION + 15 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert client.peak == 1
    order = _serial_order(orch, cid)
    assert _recorded(orch, cid) == order
    silent = next(
        c.contender_id for c in repo.list_contenders(orch.conn, cid) if c.hotkey == "hk-silent"
    )
    # one request per item that has an output, sent in the order of the rows
    assert client.started == [pair for pair in order if pair[0] != silent]
    _close(orch)


@pytest.mark.parametrize("parallel", [2, 4])
async def test_several_requests_are_in_flight_at_once(fixture_repos, tmp_path, parallel):
    client = _BarrierClient(parallel)  # a serial run would break this barrier
    orch = _orchestrator(tmp_path, fixture_repos, client, scoring_parallel_items=parallel)
    cid = await _to_scoring(orch, tmp_path)
    await orch.step(FINALIZATION + 15 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert not client.barrier.broken
    assert client.peak == parallel  # that many at once, never more
    assert _recorded(orch, cid) == _serial_order(orch, cid)
    _close(orch)


async def test_rows_events_and_result_equal_the_serial_run(fixture_repos, tmp_path):
    snapshots = []
    for name, parallel in (("serial", 1), ("parallel", 4)):
        client = _ReversedClient()
        orch = _orchestrator(
            tmp_path / name, fixture_repos, client, scoring_parallel_items=parallel
        )
        cid = await _to_scoring(orch, tmp_path / name)
        await orch.step(FINALIZATION + 15 * M)
        assert phase(orch, cid) is Phase.AWAITING_END_TIME
        after_scoring = _snapshot(orch, cid)
        await orch.step(END + M)
        assert phase(orch, cid) is Phase.COMPLETED
        assert orch.engine.audit_linkage_gaps(orch.conn, cid) == []
        ranking = [
            (c.hotkey, c.final_rank, c.final_score) for c in repo.ranking(orch.conn, cid)
        ]
        snapshots.append((client.peak, after_scoring, _snapshot(orch, cid), ranking))
        _close(orch)
    (serial_peak, *serial), (parallel_peak, *parallel_run) = snapshots
    assert serial_peak == 1 and parallel_peak > 1
    assert len(serial[0]["performance_history"]) == len(HOTKEYS) * ITEMS
    assert parallel_run == serial


async def test_with_one_at_a_time_the_request_in_flight_at_a_pause_is_recorded(
    fixture_repos, tmp_path
):
    """The serial behaviour, kept: the pause is seen before the NEXT item."""
    client = _GatedClient()
    orch = _orchestrator(tmp_path, fixture_repos, client, silent=False)
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(lambda: len(client.started) == 1, "the first request")
    assert orch.pause(cid, "ops", FINALIZATION + 15 * M, reason="worker maintenance")
    client.release.set()
    await step
    assert client.started == order[:1]
    assert _recorded(orch, cid) == order[:1]
    _close(orch)


async def test_the_backlog_bound_stops_new_requests_behind_a_slow_head(
    fixture_repos, tmp_path
):
    client = _PlanClient()
    orch = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=2
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    bound = 2 * _SCORING_BACKLOG_FACTOR
    assert bound < len(order)
    head = client.gate(order[0])
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(lambda: len(client.started) == bound, "the backlog filling up")
    await _until(lambda: client.active == 1, "every request but the head answering")
    await asyncio.sleep(0.1)
    # sent but not recorded: exactly the bound, and not one request more
    assert sorted(client.started) == order[:bound]
    assert _recorded(orch, cid) == []
    head.set()
    await step
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert client.peak <= 2
    _close(orch)


async def test_a_pause_with_several_requests_sent_records_nothing_more(
    fixture_repos, tmp_path, caplog
):
    client = _PlanClient()
    orch = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=2
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    sent = 2 * _SCORING_BACKLOG_FACTOR
    head = client.gate(order[0])
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(lambda: len(client.started) == sent, "several requests sent")
    assert orch.pause(cid, "ops", FINALIZATION + 15 * M, reason="worker maintenance")
    head.set()
    with caplog.at_level(logging.WARNING):
        await step
    # nothing recorded after the pause, no new request, one warning with the count
    assert _recorded(orch, cid) == []
    assert sorted(client.started) == order[:sent]
    assert client.active == 0
    (warning,) = _stop_warnings(caplog)
    assert warning.fields["requests_dropped"] == sent
    assert phase(orch, cid) is Phase.SCORING
    await orch.step(FINALIZATION + 16 * M)
    assert len(client.started) == sent

    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="worker back")
    await orch.step(FINALIZATION + 18 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert sorted(client.started) == sorted(order[:sent] + order)
    _close(orch)


async def test_a_pause_stops_a_queued_no_output_zero_like_a_request(
    fixture_repos, tmp_path, caplog
):
    client = _PlanClient()
    orch = _orchestrator(tmp_path, fixture_repos, client, scoring_parallel_items=2)
    cid = await _to_scoring(orch, tmp_path)  # hk-a, hk-silent (no output), hk-b
    order = _serial_order(orch, cid)
    # the last item of the first entry is slow: the second entry's zeros and the
    # third entry's first requests queue up behind it
    head = client.gate(order[ITEMS - 1])
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(lambda: len(client.started) == ITEMS + 2, "requests behind the zeros")
    await _until(lambda: len(_recorded(orch, cid)) == ITEMS - 1, "the rows before the head")
    assert orch.pause(cid, "ops", FINALIZATION + 15 * M, reason="worker maintenance")
    head.set()
    with caplog.at_level(logging.WARNING):
        await step
    assert _recorded(orch, cid) == order[: ITEMS - 1]
    assert events_of(orch, cid, pers.EVENT_ITEM_ZEROED) == []
    (warning,) = _stop_warnings(caplog)
    assert warning.fields["requests_dropped"] == 3
    assert warning.fields["zeros_not_recorded"] == ITEMS

    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="worker back")
    await orch.step(FINALIZATION + 18 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert len(events_of(orch, cid, pers.EVENT_ITEM_ZEROED)) == ITEMS
    _close(orch)


@pytest.mark.parametrize("parallel", [1, 2, 4])
async def test_an_infra_fault_halts_and_records_nothing_after_it(
    fixture_repos, tmp_path, parallel
):
    """When parallel, the fault is found while an EARLIER item is still out and a
    LATER one is still being measured: the later one must never be recorded."""
    client = _PlanClient()
    orch = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=parallel
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    attempts = orch.cfg.scoring_retry_attempts
    client.down = order[1]
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    if parallel > 1:
        before, after = client.gate(order[0]), client.gate(order[2])
        await _until(
            lambda: client.started.count(order[1]) == attempts
            and order[2] in client.started,
            "the fault, with a later request sent",
        )
        assert _recorded(orch, cid) == []
        before.set()
        await _until(lambda: pers.is_halted(orch.conn, cid), "the halt")
        assert client.active >= 1  # the later request is still being measured
        assert _recorded(orch, cid) == order[:1]
        after.set()
    await step
    # halted, not failed, and the rows stop right before the item that could not be
    # scored, although later requests were answered when parallel
    assert pers.is_halted(orch.conn, cid)
    assert phase(orch, cid) is Phase.SCORING
    assert len(events_of(orch, cid, "orchestrator_halted")) == 1
    assert _recorded(orch, cid) == order[:1]
    assert client.started.count(order[1]) == attempts
    assert client.active == 0  # nothing left running behind the stage

    client.down = None
    client.gates.clear()
    client.started.clear()
    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="worker restored")
    await orch.step(FINALIZATION + 18 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert sorted(client.started) == sorted(order[1:])  # the recorded item is skipped
    _close(orch)


async def test_a_worker_that_stayed_full_is_not_asked_again(fixture_repos, tmp_path):
    """The client waits for a full worker itself; when it gives up, the stage halts
    without spending its own attempts on more waits."""

    class Full(_TrackingClient):
        def fail(self, contender_id, item_id):
            raise ScoringWorkerSaturated(
                "scoring worker call failed: 503 [queue_saturated]",
                status_code=503,
                error_code="queue_saturated",
            )

    client = Full()
    orch = _orchestrator(tmp_path, fixture_repos, client, silent=False)
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    await orch.step(FINALIZATION + 15 * M)
    assert pers.is_halted(orch.conn, cid)
    assert phase(orch, cid) is Phase.SCORING
    assert client.started == order[:1]
    assert _recorded(orch, cid) == []
    _close(orch)


async def test_cancelling_the_stage_records_nothing_and_observes_its_tasks(
    fixture_repos, tmp_path, caplog
):
    unobserved: list[dict] = []
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: unobserved.append(context))
    client = _GatedClient()
    orch = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=4
    )
    try:
        cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
        order = _serial_order(orch, cid)
        step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
        await _until(lambda: len(client.started) == 4, "four requests in flight")
        step.cancel()
        with caplog.at_level(logging.WARNING), pytest.raises(asyncio.CancelledError):
            await step
        # the stage does not wait for the worker: the calls already running in
        # threads go on, and the log says how many
        assert client.active == 4
        (warning,) = [r for r in caplog.records if "scoring stage cancelled" in r.message]
        assert warning.fields["threads_left_running"] == 4
        client.release.set()
        await _until(lambda: client.active == 0, "the threads ending")
        await asyncio.sleep(0.05)
        assert _recorded(orch, cid) == []
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous)
    assert unobserved == []

    client.started.clear()
    await orch.step(FINALIZATION + 16 * M)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert sorted(client.started) == order
    _close(orch)


@pytest.mark.parametrize(
    ("threads", "configured", "effective"),
    [(12, 8, 8), (12, 10, 10), (12, 11, 10), (12, 32, 10), (5, 4, 3), (2, 4, 1), (32, 32, 30)],
)
def test_the_setting_leaves_threads_of_the_default_pool_free(
    fixture_repos, tmp_path, caplog, monkeypatch, threads, configured, effective
):
    assert _SCORING_SPARE_THREADS == 2
    monkeypatch.setattr(orchestrator_service, "default_executor_threads", lambda: threads)
    with caplog.at_level(logging.INFO):
        orch = _orchestrator(
            tmp_path, fixture_repos, FakeScoringClient(), scoring_parallel_items=configured
        )
    assert orch._scoring_parallel == effective
    (line,) = [r for r in caplog.records if "scoring_parallel_items" in getattr(r, "fields", {})]
    assert line.fields == {
        "scoring_parallel_items": configured,
        "effective": effective,
        "default_executor_threads": threads,
        "limit": max(1, threads - 2),
    }
    assert (line.levelno == logging.WARNING) is (effective < configured)
    _close(orch)


def test_the_default_pool_size_is_the_interpreter_own():
    from concurrent.futures import ThreadPoolExecutor

    # (the fixture above replaces the module's function; this is the real one)
    pool = ThreadPoolExecutor()
    try:
        assert _REAL_DEFAULT_EXECUTOR_THREADS() == pool._max_workers
    finally:
        pool.shutdown()


@pytest.mark.parametrize("parallel", [1, 4])
async def test_a_rejected_output_is_zeroed_and_scoring_continues(
    fixture_repos, tmp_path, parallel
):
    class Rejecting(_ReversedClient):
        rejected: int | None = None

        def fail(self, contender_id, item_id):
            if contender_id == self.rejected:
                raise ScoringClientError(
                    "unusable container",
                    status_code=422,
                    error_code="undecodable_media",
                    error_field="output",
                )

    client = Rejecting()
    orch = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=parallel
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    client.rejected = order[0][0]
    await orch.step(FINALIZATION + 15 * M)
    assert not pers.is_halted(orch.conn, cid)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    rows = orch.conn.execute(
        "SELECT valid, item_score FROM performance_history WHERE contender_id = ?",
        (client.rejected,),
    ).fetchall()
    assert len(rows) == ITEMS and all(r["valid"] == 0 and r["item_score"] == 0 for r in rows)
    # a deterministic rejection is not retried
    assert sorted(client.started) == sorted(order)
    assert len(events_of(orch, cid, pers.EVENT_ITEM_ZEROED)) == ITEMS
    _close(orch)


async def test_a_crash_mid_stage_leaves_a_prefix_and_no_unobserved_task(
    fixture_repos, tmp_path
):
    unobserved: list[dict] = []
    loop = asyncio.get_running_loop()
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: unobserved.append(context))
    try:
        class Crasher(_TrackingClient):
            """Process death while measuring one chosen item (the shared fixture
            counts calls, which threads make in no fixed order)."""

            dies_on: tuple[int, int] | None = None

            def fail(self, contender_id, item_id):
                if (contender_id, item_id) == self.dies_on:
                    raise SimulatedCrash("process died mid-SCORING")

        crasher = Crasher()
        orch1 = _orchestrator(
            tmp_path, fixture_repos, crasher, silent=False, scoring_parallel_items=2
        )
        cid = await _to_scoring(orch1, tmp_path, ["hk-a", "hk-b"])
        order = _serial_order(orch1, cid)
        crasher.dies_on = order[2]
        with pytest.raises(SimulatedCrash):
            await orch1.step(FINALIZATION + 15 * M)
        committed = _recorded(orch1, cid)
        assert committed == order[:2]
        assert orch1.engine.audit_linkage_gaps(orch1.conn, cid) == []
        _close(orch1)
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous)
    assert unobserved == []

    client = _TrackingClient()
    orch2 = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=2
    )
    await orch2.step(FINALIZATION + 20 * M)
    assert phase(orch2, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch2, cid) == order
    assert sorted(client.started) == sorted(order[2:])
    _close(orch2)


# ---- stop signal: dropped requests make no further attempt ---------------------


async def test_a_dropped_request_is_not_retried_after_the_stage_stopped(
    fixture_repos, tmp_path
):
    client = _PlanClient()
    orch = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=2
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    attempts = orch.cfg.scoring_retry_attempts
    client.down = order[1]  # halts the stage
    client.also_down = {order[2]}  # would be retried `attempts` times if left alone
    before, later = client.gate(order[0]), client.gate(order[2])
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(
        lambda: client.started.count(order[1]) == attempts and order[2] in client.started,
        "the fault, with a later request on its first attempt",
    )
    before.set()
    await _until(lambda: pers.is_halted(orch.conn, cid), "the halt")
    later.set()  # its first attempt now fails; the stage has stopped
    await step
    assert client.started.count(order[2]) == 1
    assert _recorded(orch, cid) == order[:1]
    assert client.active == 0
    _close(orch)


async def test_the_stage_tells_the_client_to_stop_and_to_resume_waiting(
    fixture_repos, tmp_path
):
    class Signalled(_PlanClient):
        def __init__(self) -> None:
            super().__init__()
            self.signals: list[str] = []

        def stop_waiting(self) -> None:
            self.signals.append("stop")

        def resume_waiting(self) -> None:
            self.signals.append("resume")

    client = Signalled()
    orch = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=2
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    head = client.gate(order[0])
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(lambda: len(client.started) >= 2, "requests in flight")
    assert client.signals == ["resume"]
    assert orch.pause(cid, "ops", FINALIZATION + 15 * M, reason="worker maintenance")
    await asyncio.sleep(0.05)
    assert client.signals == ["resume"]  # not before the stage itself sees the pause
    head.set()
    await step
    assert client.signals == ["resume", "stop"]
    assert orch.clear_halt(cid, "ops", FINALIZATION + 17 * M, reason="worker back")
    await orch.step(FINALIZATION + 18 * M)
    assert client.signals == ["resume", "stop", "resume"]  # a full run stops nothing
    assert _recorded(orch, cid) == order
    _close(orch)


@pytest.mark.parametrize("parallel", [1, 2])
async def test_a_pause_cleared_before_the_stage_looks_again_changes_nothing(
    fixture_repos, tmp_path, caplog, parallel
):
    client = _PlanClient()
    orch = _orchestrator(
        tmp_path, fixture_repos, client, silent=False, scoring_parallel_items=parallel
    )
    cid = await _to_scoring(orch, tmp_path, ["hk-a", "hk-b"])
    order = _serial_order(orch, cid)
    head = client.gate(order[0])
    step = asyncio.create_task(orch.step(FINALIZATION + 15 * M))
    await _until(lambda: len(client.started) >= parallel, "requests in flight")
    assert orch.pause(cid, "ops", FINALIZATION + 15 * M, reason="worker maintenance")
    assert orch.clear_halt(cid, "ops", FINALIZATION + 15 * M, reason="false alarm")
    head.set()
    with caplog.at_level(logging.WARNING):
        await step
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert sorted(client.started) == order  # nothing dropped, nothing sent twice
    assert _stop_warnings(caplog) == []
    _close(orch)


# ---- the real HTTP client, driven by the stage ---------------------------------


class _HttpWorker:
    """A scoring worker behind a fake transport: measures with the in-process fake,
    answers over HTTP, and can be full (typed 503) the first time it sees a request."""

    def __init__(self, conn, *, together: int, shed_first: bool) -> None:
        from test_scoring_client import EXPECTED_BACKENDS, _health_payload

        self.health = _health_payload()
        self.inner = FakeScoringClient(backend_versions=dict(EXPECTED_BACKENDS))
        self.inner.conn = conn
        self.guard = threading.Lock()
        self.together = threading.Barrier(together)
        self.shed_first = shed_first
        self.seen: dict[tuple[str, str], int] = {}
        self.active = 0
        self.peak = 0
        self.measured = 0

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/healthz":
            return httpx.Response(200, json=self.health)
        body = ScoreRequest.model_validate_json(request.content)
        key = (body.miner_hotkey, body.item_id)
        with self.guard:
            self.seen[key] = self.seen.get(key, 0) + 1
            first = self.seen[key] == 1
            self.active += 1
            self.peak = max(self.peak, self.active)
            self.measured += 0 if (first and self.shed_first) else 1
            nth = self.measured
        try:
            if first and self.shed_first:
                return httpx.Response(
                    503,
                    json={"detail": {"error": "queue_saturated"}},
                    headers={"Retry-After": "30"},
                )
            if nth <= self.together.parties:
                self.together.wait(timeout=10)  # that many measured at once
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
                size = Path(body.output_path).stat().st_size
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
                        output_bytes=size,
                    ),
                )
            text = packet.packet_bytes.decode("utf-8")
            return httpx.Response(
                200,
                json={
                    "item_score_json": text,
                    "packet_digest": hashlib.sha256(packet.packet_bytes).hexdigest(),
                },
            )
        finally:
            with self.guard:
                self.active -= 1


@pytest.mark.parametrize("shed_first", [False, True])
async def test_the_http_client_through_the_stage_several_at_once(
    fixture_repos, tmp_path, caplog, shed_first
):
    parallel = 3
    orch = _orchestrator(
        tmp_path, fixture_repos, FakeScoringClient(), scoring_parallel_items=parallel
    )
    placeholder = orch.scoring_client
    worker = _HttpWorker(placeholder.conn, together=parallel, shed_first=shed_first)
    client = HttpScoringClient(
        "http://scoring.test",
        client_conn(orch.core.db_path),
        inputs_dir=orch.inputs_dir,
        outputs_dir=orch.outputs_dir,
        transport=worker.transport(),
        allow_noncanonical_runtime_for_report_or_tests=True,
    )
    waits: list[float] = []

    def short_wait(seconds: float, stop) -> bool:
        waits.append(seconds)
        return stop.wait(0.01)

    client._sleep = short_wait
    orch.scoring_client = client
    cid = await _to_scoring(orch, tmp_path)  # one entry has no output: zeros in line
    order = _serial_order(orch, cid)
    with caplog.at_level(logging.WARNING):
        await orch.step(FINALIZATION + 15 * M)
    assert not pers.is_halted(orch.conn, cid)
    assert phase(orch, cid) is Phase.AWAITING_END_TIME
    assert _recorded(orch, cid) == order
    assert orch.engine.audit_linkage_gaps(orch.conn, cid) == []
    assert not worker.together.broken and worker.peak >= parallel
    scored = 2 * ITEMS  # the entry without output never reaches the worker
    assert len(worker.seen) == scored
    assert set(worker.seen.values()) == ({2} if shed_first else {1})
    full = [r for r in caplog.records if "scoring worker is full" in r.message]
    assert len(full) == (scored if shed_first else 0)
    assert len(waits) == (scored if shed_first else 0)
    assert all(30.0 <= w <= 45.0 for w in waits)
    # measured rows carry real scores, in the same order a serial run records them
    rows = orch.conn.execute(
        "SELECT valid FROM performance_history WHERE competition_id = ?"
        " ORDER BY performance_id",
        (cid,),
    ).fetchall()
    assert [r["valid"] for r in rows] == [1] * ITEMS + [0] * ITEMS + [1] * ITEMS
    await orch.step(END + M)
    assert phase(orch, cid) is Phase.COMPLETED
    client._client.close()
    client._conn.close()
    _close(orch)


# ---- randomized interleavings ----------------------------------------------------


class _FuzzClient(_TrackingClient):
    def __init__(self) -> None:
        super().__init__()
        self.delay: dict[tuple[int, int], float] = {}
        self.infra: dict[tuple[int, int], int] = {}  # pair -> failures left
        self.reject: set[tuple[int, int]] = set()
        self.full: set[tuple[int, int]] = set()

    def wait(self, contender_id, item_id, nth):
        time.sleep(self.delay.get((contender_id, item_id), 0))

    def fail(self, contender_id, item_id):
        pair = (contender_id, item_id)
        if pair in self.reject:
            raise ScoringClientError(
                "unusable container",
                status_code=422,
                error_code="undecodable_media",
                error_field="output",
            )
        if pair in self.full:
            raise ScoringWorkerSaturated(
                "full", status_code=503, error_code="queue_saturated"
            )
        with self._guard:
            left = self.infra.get(pair, 0)
            if left > 0:
                self.infra[pair] = left - 1
        if left > 0:
            raise ConnectionError("scoring worker unreachable")


@pytest.mark.parametrize("seed", range(36))
async def test_random_faults_pauses_and_timings_keep_the_serial_order(
    fixture_repos, tmp_path, seed
):
    """Random delays, rejected outputs, transient and lasting worker faults, pauses
    and clears at random moments, over several steps. Whatever happens: the rows are
    an exact prefix of the serial order, nothing is written while halted (above one
    request at a time), no thread outlives a step, and the phase moves on only with
    every row present."""
    rng = random.Random(seed)
    parallel = rng.choice([1, 2, 2, 3, 4, 8])
    hotkeys = list(HOTKEYS)
    rng.shuffle(hotkeys)
    client = _FuzzClient()
    orch = _orchestrator(tmp_path, fixture_repos, client, scoring_parallel_items=parallel)
    cid = await _to_scoring(orch, tmp_path, hotkeys)
    order = _serial_order(orch, cid)
    silent = next(
        c.contender_id for c in repo.list_contenders(orch.conn, cid) if c.hotkey == "hk-silent"
    )
    for pair in order:
        client.delay[pair] = rng.choice([0, 0, 0.002, 0.01, 0.03])
        roll = rng.random()
        if pair[0] == silent:
            continue
        if roll < 0.10:
            client.reject.add(pair)
        elif roll < 0.20:
            client.infra[pair] = rng.choice([1, 2, 3, 5])
        elif roll < 0.24:
            client.full.add(pair)

    written: list[tuple[tuple[int, int], bool]] = []
    persist = orch._persist_scored_item

    def watched(competition_id, contender, item_row, *args, **kwargs):
        written.append(
            ((contender.contender_id, item_row["item_id"]), pers.is_halted(orch.conn, cid))
        )
        return persist(competition_id, contender, item_row, *args, **kwargs)

    orch._persist_scored_item = watched
    minute = 15
    for round_ in range(12):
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
        assert recorded == order[: len(recorded)], (seed, parallel)
        assert [pair for pair, _ in written] == recorded
        if parallel > 1:
            assert not any(halted for _, halted in written), (seed, parallel)
        assert client.active == 0, (seed, parallel)
        if phase(orch, cid) is not Phase.SCORING:
            assert phase(orch, cid) is Phase.AWAITING_END_TIME
            assert recorded == order
            break
        assert recorded != order or pers.is_halted(orch.conn, cid)
        if pers.is_halted(orch.conn, cid):
            orch.clear_halt(cid, "ops", FINALIZATION + minute * M, reason="fuzz")
        if round_ >= 1:
            client.full.clear()
        if round_ >= 3:
            client.infra.clear()
    else:
        raise AssertionError(f"never finished: seed={seed} parallel={parallel}")
    rows = {
        (r["contender_id"], r["item_id"]): r["valid"]
        for r in orch.conn.execute(
            "SELECT contender_id, item_id, valid FROM performance_history"
            " WHERE competition_id = ?",
            (cid,),
        )
    }
    for pair in order:
        assert (rows[pair] == 0) is (pair in client.reject or pair[0] == silent), pair
    assert orch.engine.audit_linkage_gaps(orch.conn, cid) == []
    _close(orch)
