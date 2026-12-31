"""HTTP CompetitionScoringClient — calls the trusted remote scoring worker.

Spec §05: whoever controls the scoring endpoint controls the numbers, so the
endpoint must be validator-operated.  A self-consistent response digest is not
enough: before returning the worker's verbatim ItemScore bytes, this client binds
their challenge/item/miner/track/output/scorer identity to the exact request and
their COMPLETE backend map to the independently validated ``GET /healthz``
runtime commitment.  Only then may repository.record_item_score derive economic
state from those bytes. Local-first wire contract: artifacts are exchanged as
absolute paths on the shared filesystem plus digests (vidaio.services.protocol).
"""

from __future__ import annotations

import hashlib
import itertools
import re
import logging
import random
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, Callable, Sequence
from urllib.parse import urlsplit

import httpx
from pydantic import ValidationError

from vidaio.competition import repository as repo
from vidaio.competition.orchestrator.quality_seeds import QualitySeedError, read_quality_seed
from vidaio.competition.item_commitment import (
    INTERPOLATION_FRAME_FACTOR,
    REMOVAL_MASK_STREAM_INDEX,
)
from vidaio.competition.interfaces import BatchItem, BatchOutput, ScorePacket
from vidaio.core.logging import log_fields
from vidaio.scoring.dubbing_formula import rules_json
from vidaio.scoring.dubbing_item import bundle_item_size
from vidaio.scoring.result import ItemScore
from vidaio.services.protocol import (
    SCORER_RUNTIME_BACKEND_KEY,
    ScoreRequest,
    ScoreResponse,
    ScorerIdentityUnavailable,
    ScorerRuntimeContract,
    ScorerRuntimeMismatch,
    fetch_scorer_runtime_contract,
    require_matching_scorer_runtime_contract,
)


#: The time one /score call for a dubbing item is given, when the orchestrator's config
#: says nothing else (orchestrator.dubbing_scoring_timeout_*): above the worker's own
#: budget for such a request by the margin every track's call has.
DUBBING_TIMEOUT_BASE_SECONDS = 1600.0
DUBBING_TIMEOUT_PER_LINE = 480.0
DUBBING_TIMEOUT_PER_CLIP_SECOND = 20.0


def dubbing_scoring_timeout(
    clip_seconds: float,
    lines: int,
    *,
    base_seconds: float = DUBBING_TIMEOUT_BASE_SECONDS,
    per_line: float = DUBBING_TIMEOUT_PER_LINE,
    per_clip_second: float = DUBBING_TIMEOUT_PER_CLIP_SECOND,
) -> float:
    """Seconds one /score call for a dubbing item of this size may take: by the lines of
    its script (the measurement works line by line) and the length of its clip."""
    return (
        float(base_seconds)
        + float(per_line) * max(0, int(lines))
        + float(per_clip_second) * max(0.0, float(clip_seconds))
    )


def dubbing_timeouts_problem(orchestrator: Any, worker_dubbing: Any) -> str | None:
    """Why the orchestrator's wait for a dubbing /score call could end before the
    worker's own budget for the request, or ``None``. The worker gives a request its
    fixed part and four runs (``request_base_seconds`` + 4 x (``timeout_base_seconds``
    + ``timeout_per_line`` x lines + ``timeout_per_clip_second`` x clip), the cap only
    lowering it); the orchestrator's three terms have to be at or above those, for every
    item size. Checked where both configurations are known (the local stack refuses to
    start the orchestrator otherwise)."""
    from vidaio.scoring_worker.dubbing_pipeline import RUNS_PER_REQUEST

    pairs = (
        (
            "dubbing_scoring_timeout_base_seconds",
            orchestrator.dubbing_scoring_timeout_base_seconds,
            worker_dubbing.request_base_seconds + RUNS_PER_REQUEST * worker_dubbing.timeout_base_seconds,
        ),
        (
            "dubbing_scoring_timeout_per_line",
            orchestrator.dubbing_scoring_timeout_per_line,
            RUNS_PER_REQUEST * worker_dubbing.timeout_per_line,
        ),
        (
            "dubbing_scoring_timeout_per_clip_second",
            orchestrator.dubbing_scoring_timeout_per_clip_second,
            RUNS_PER_REQUEST * worker_dubbing.timeout_per_clip_second,
        ),
    )
    short = [f"{name} {mine} < {theirs}" for name, mine, theirs in pairs if float(mine) < float(theirs)]
    if short:
        return (
            "the orchestrator would stop waiting for a dubbing /score call before the "
            "worker's own budget ends: " + "; ".join(short)
        )
    return None


def dubbing_score_params(dubbing, item_index: int) -> dict[str, float | int | str]:
    """The scoring parameters of one dubbing item, from the manifest's dubbing block.

    ``rules`` travels as JSON text (score parameters are flat values); the worker and
    the auditor parse the same text back into the same rule set."""
    if dubbing is None or not 0 <= item_index < len(dubbing.languages):
        raise ScoringClientError(
            f"the manifest names no dubbing language for item {item_index}"
        )
    return {
        "language": dubbing.languages[item_index],
        "rules": rules_json(dubbing.rules),
        "measure_runtime": dubbing.measure_runtime,
    }


class ScoringClientError(Exception):
    """Transport/consistency failure talking to the scoring worker.

    ``status_code`` carries the worker's HTTP status when there was one, and
    ``error_code`` / ``error_field`` carry the worker's TYPED rejection
    (``{"detail": {"error": ..., "field": ...}}`` — see
    vidaio.scoring_worker.inputs.ScoreRejected) when the body had one.

    The status alone is not enough to apportion blame (review service-review #14,
    round 2). The worker answers 422 both for "the contender's output is not a
    readable regular file" and for "the reference/miner input YOU named is missing"
    or "YOUR params are invalid". Zeroing a contender for our own bad request would
    silently corrupt the competition, so ``classify_failure`` reads the typed code
    plus the ``field`` it names: only ``field == "output"`` is contender-
    attributable. Everything else — and any 422 we cannot type — is INFRA.
    """

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_code: str | None = None,
        error_field: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        #: the worker's machine-readable rejection reason, e.g. "not_a_regular_file"
        self.error_code = error_code
        #: which of the request's three artifacts it names: reference | miner_input | output
        self.error_field = error_field


logger = logging.getLogger("vidaio.competition.orchestrator.scoring_client")


class ScoringWorkerSaturated(ScoringClientError):
    """The worker kept shedding the request (503 with one of ``_SHED_CODES``) for the
    client's whole wait cap, or the caller stopped the wait. Still an INFRA failure;
    the wait already was the retry."""


#: The worker's typed 503s that mean "come back": no slot within its queue wait, or
#: its scratch budget is in use by other requests. Both free themselves as running
#: requests finish (vidaio.scoring_worker.service / .inputs). Neither leaves anything
#: behind that a second identical request could meet: a request is a pure function
#: of the files and digests it names.
_SHED_CODES = frozenset({"queue_saturated", "scratch_budget_unavailable"})
_SHED_DEFAULT_WAIT_SECONDS = 5.0
_SHED_MAX_WAIT_SECONDS = 60.0
#: The resend waits the worker's Retry-After times a random factor in this range, so
#: requests shed together do not all come back in the same instant. Never sooner
#: than the worker asked, never under 1 s, never over ``_SHED_MAX_WAIT_SECONDS``.
_SHED_JITTER = (1.0, 1.5)
#: GET /healthz for the runtime contract (the default of
#: ``fetch_scorer_runtime_contract``, stated here because the call is made while
#: holding the client's lock and must never take a scoring call's timeout).
HEALTH_TIMEOUT_SECONDS = 10.0


def _retry_after_seconds(response: httpx.Response) -> float:
    """The worker's Retry-After in seconds, held to a sane range (a missing or
    unreadable header gives the default)."""
    try:
        value = float(response.headers.get("Retry-After", ""))
    except ValueError:
        value = _SHED_DEFAULT_WAIT_SECONDS
    return min(_SHED_MAX_WAIT_SECONDS, max(1.0, value))


def scoring_parallelism_problem(
    scoring_parallel_items: int,
    worker_max_concurrent: int,
    *,
    setting: str = "scoring_parallel_items",
) -> str | None:
    """Why the orchestrator would send the worker more requests at once than it
    takes, or ``None``. The caller decides what the comparison is worth: the
    orchestrator's configuration holds only its own copy of the worker's value."""
    if int(scoring_parallel_items) > int(worker_max_concurrent):
        return (
            f"orchestrator.{setting} {scoring_parallel_items} > "
            f"scoring_worker.max_concurrent {worker_max_concurrent}: a worker that "
            "takes fewer requests at once than it is sent sheds the rest (503), which "
            "means waits and, when they last too long, a halt"
        )
    return None


def _typed_rejection(response: httpx.Response) -> tuple[str | None, str | None]:
    """(error_code, error_field) out of the worker's typed error body, if any.

    Never raises: a worker that answered with something other than the documented
    ``{"detail": {"error": ...}}`` shape simply yields (None, None), which
    classify_failure treats as an untyped — therefore INFRA — failure.
    """
    try:
        body = response.json()
    except Exception:  # noqa: BLE001 - non-JSON error bodies are expected in the wild
        return None, None
    detail = body.get("detail") if isinstance(body, dict) else None
    if not isinstance(detail, dict):
        return None, None
    code = detail.get("error")
    field = detail.get("field")
    return (
        str(code) if isinstance(code, str) and code else None,
        str(field) if isinstance(field, str) and field else None,
    )


class HttpScoringClient:
    """CompetitionScoringClient over HTTP (POST {base_url}/score).

    Reads item/contender identity from the shared competition DB (read-only) and
    resolves artifact paths in the orchestrator's content-addressed pools. For the
    compression track the reference and the miner input are the same sealed
    original. Verifies the worker's own packet digest before handing the packet
    back — a worker whose bytes don't hash to its claimed digest is broken.

    NOTE: the orchestrator invokes score_item via asyncio.to_thread, several at
    once when ``orchestrator.scoring_parallel_items`` > 1, so `conn` must be its
    OWN connection opened with check_same_thread=False (never the orchestrator's
    main connection). Its reads and the one-time health contract are serialized by
    a lock here; only the HTTP call itself runs concurrently.

    A typed 503 that says the worker is full (``_SHED_CODES``) is not a failure of the
    call: the client waits the worker's Retry-After and sends the request again, for
    at most ``shed_wait_cap_seconds`` in all (default: the call's own timeout), then
    raises ``ScoringWorkerSaturated``.
    """

    def __init__(
        self,
        base_url: str,
        conn: sqlite3.Connection,
        *,
        inputs_dir: str | Path,
        outputs_dir: str | Path,
        timeout_seconds: float = 300.0,
        dubbing_timeout_base_seconds: float = DUBBING_TIMEOUT_BASE_SECONDS,
        dubbing_timeout_per_line: float = DUBBING_TIMEOUT_PER_LINE,
        dubbing_timeout_per_clip_second: float = DUBBING_TIMEOUT_PER_CLIP_SECOND,
        shed_wait_cap_seconds: float | None = None,
        local_lock: Any = None,
        transport: httpx.BaseTransport | None = None,
        expected_runtime_contract: ScorerRuntimeContract | None = None,
        allow_noncanonical_runtime_for_report_or_tests: bool = False,
        quality_seed: Callable[[str], str | None] | None = None,
    ) -> None:
        if expected_runtime_contract is None and not (
            allow_noncanonical_runtime_for_report_or_tests
        ):
            raise ValueError(
                "HttpScoringClient requires a locally derived canonical payout-"
                "runtime contract; only explicit report/test callers may opt out"
            )
        if expected_runtime_contract is not None and (
            allow_noncanonical_runtime_for_report_or_tests
        ):
            raise ValueError(
                "expected_runtime_contract and the report/test opt-out are mutually "
                "exclusive"
            )
        self._conn = conn
        #: competition id -> the sealed quality-mix seed kept by the orchestrator
        self._quality_seed = quality_seed
        self._inputs_dir = Path(inputs_dir)
        self._outputs_dir = Path(outputs_dir)
        self._base_url = base_url.rstrip("/")
        self._expected_runtime_contract = expected_runtime_contract
        self._allow_noncanonical_runtime = (
            allow_noncanonical_runtime_for_report_or_tests
        )
        self._runtime_contract: ScorerRuntimeContract | None = None
        #: one score_item at a time reads `conn` and establishes the health contract
        #: (the clients of one pool share `conn`, and so this lock)
        self._local_lock = local_lock if local_lock is not None else threading.Lock()
        self._timeout_seconds = float(timeout_seconds)
        self._dubbing_timeout_base_seconds = float(dubbing_timeout_base_seconds)
        self._dubbing_timeout_per_line = float(dubbing_timeout_per_line)
        self._dubbing_timeout_per_clip_second = float(dubbing_timeout_per_clip_second)
        self._shed_wait_cap_seconds = (
            None if shed_wait_cap_seconds is None else float(shed_wait_cap_seconds)
        )
        #: Set to make calls waiting for a full worker give up (the stage stopped,
        #: or the client is closed). A call keeps the event it started with, so
        #: `resume_waiting` does not revive calls stopped earlier.
        self._stop_waiting = threading.Event()
        #: replaceable in tests: wait(seconds, stop) -> True when stopped meanwhile
        self._sleep = lambda seconds, stop: stop.wait(seconds)
        self._monotonic = time.monotonic
        self._jitter = random.uniform
        self._client = httpx.Client(
            base_url=self._base_url,
            timeout=timeout_seconds,
            transport=transport,
        )

    def dubbing_timeout_seconds(self, scoring_bundle: Path) -> float:
        """How long one /score call for a dubbing item may take: a fixed part plus a
        number of seconds per script line and per second of clip, both read from the
        item's own scoring bundle. A bundle that cannot be read gets the client's one
        timeout: the worker refuses such an item at once."""
        try:
            clip, lines = bundle_item_size(scoring_bundle)
        except (ValueError, OSError):
            return self._timeout_seconds
        return dubbing_scoring_timeout(
            clip,
            lines,
            base_seconds=self._dubbing_timeout_base_seconds,
            per_line=self._dubbing_timeout_per_line,
            per_clip_second=self._dubbing_timeout_per_clip_second,
        )

    def stop_waiting(self) -> None:
        """Make every call now waiting for a full worker give up instead of sending
        its request again. A POST already on the wire is not interrupted."""
        self._stop_waiting.set()

    def resume_waiting(self) -> None:
        """Calls made from now on wait for a full worker again."""
        if self._stop_waiting.is_set():
            self._stop_waiting = threading.Event()

    def close(self) -> None:
        self._stop_waiting.set()
        self._client.close()

    def scorer_identity(self) -> str:
        """The worker's effective scorer identity from its GET /healthz.

        The orchestrator compares this to the PERSISTED manifest's
        `scoring_version` at competition start and again before SCORING, so a
        scorer disagreement is an explicit early INFRA halt instead of a 409
        surprise halfway through measuring a competition (services.protocol,
        THE SCORER-IDENTITY CONTRACT). Raises ScorerIdentityUnavailable.
        """
        # Never retain a prior worker's runtime contract across a failed refresh.
        # The orchestrator deliberately defers an unreachable health probe, so a
        # stale cache here would otherwise let the subsequent score path proceed
        # under yesterday's runtime expectations.
        with self._local_lock:  # score_item threads read and set the same field
            self._runtime_contract = None
            contract = self._fetch_runtime_contract()
            self._runtime_contract = contract
        return contract.scorer_version

    def stated_dubbing_runtime(self) -> dict[str, Any] | None:
        """What the worker's GET /healthz states as its dubbing measurement runtime,
        or ``None`` when it states none. Raises ``ScoringClientError`` when the health
        cannot be read."""
        try:
            response = self._client.get("/healthz")
            response.raise_for_status()
            stated = response.json().get("dubbing_runtime")
        except (httpx.HTTPError, ValueError, AttributeError) as exc:
            raise ScoringClientError(f"the scoring worker's health cannot be read: {exc}") from exc
        return stated if isinstance(stated, dict) else None

    def dubbing_runtime(self) -> dict[str, Any]:
        """The worker's dubbing measurement runtime from its GET /healthz: its digest
        and what it is the digest of (the decoder among it). Raises
        ``ScoringClientError`` when the worker does not state one."""
        stated = self.stated_dubbing_runtime()
        if stated is None:
            raise ScoringClientError("the scoring worker states no dubbing measurement runtime")
        return stated

    def runtime_contract(self) -> ScorerRuntimeContract | None:
        """The health contract this client last established, if any."""
        return self._runtime_contract

    def _fetch_runtime_contract(self) -> ScorerRuntimeContract:
        contract = fetch_scorer_runtime_contract(
            self._base_url,
            timeout=HEALTH_TIMEOUT_SECONDS,
            client=self._client,
            require_canonical=not self._allow_noncanonical_runtime,
        )
        expected = self._expected_runtime_contract
        if expected is not None:
            require_matching_scorer_runtime_contract(
                contract,
                expected,
                context="competition scoring worker healthz",
            )
        return contract

    def expected_backend_versions(self) -> dict[str, str]:
        """The health-bound exact backend map for defense-in-depth persistence.

        ``score_item`` guarantees this contract exists before calling ``/score``.
        The orchestrator re-reads it immediately before artifact/DB persistence so
        a later refactor cannot accidentally drop the HTTP-bound runtime check.
        """

        if self._runtime_contract is None:
            raise ScoringClientError(
                "scoring worker runtime contract has not been established"
            )
        return dict(self._runtime_contract.backend_versions)

    def _contract_for(self, expected_scorer: str) -> ScorerRuntimeContract:
        contract = self._runtime_contract
        if contract is None:
            try:
                contract = self._fetch_runtime_contract()
            except ScorerIdentityUnavailable as exc:
                raise ScoringClientError(
                    f"scoring worker runtime identity is unavailable: {exc}"
                ) from exc
            self._runtime_contract = contract
        if contract.scorer_version != expected_scorer:
            raise ScoringClientError(
                "scoring worker health identity does not match the anchored "
                f"competition manifest: health={contract.scorer_version!r}, "
                f"manifest={expected_scorer!r}"
            )
        return contract

    @staticmethod
    def _binding_problem(packet: ItemScore, request: ScoreRequest) -> str | None:
        expected: dict[str, object] = {
            "track": request.track,
            "challenge_id": request.challenge_id,
            "item_id": request.item_id,
            "miner_hotkey": request.miner_hotkey,
            "content_digest": request.output_digest,
            "scorer_version": request.scorer_version,
        }
        for field, wanted in expected.items():
            if getattr(packet, field, None) != wanted:
                return (
                    f"{field} differs from the committed scoring request "
                    f"(packet={getattr(packet, field, None)!r}, expected={wanted!r})"
                )
        return None

    def score_item(
        self,
        competition_id: str,
        contender_id: int,
        item: BatchItem,
        output: BatchOutput,
    ) -> ScorePacket:
        with self._local_lock:
            item_row = self._conn.execute(
                "SELECT * FROM evaluation_items WHERE item_id = ?", (item.item_id,)
            ).fetchone()
            if item_row is None or item_row["competition_id"] != competition_id:
                raise ScoringClientError(
                    f"evaluation item {item.item_id} not part of {competition_id}"
                )
            contender = repo.get_contender(self._conn, contender_id)
            if contender is None or contender.competition_id != competition_id:
                raise ScoringClientError(
                    f"contender {contender_id} not part of {competition_id}"
                )
            manifest = repo.get_manifest(self._conn, competition_id)
            # Re-derive every row's reference/input/factor binding from the anchored
            # manifest before trusted scoring.  DB metadata alone is never authoritative.
            repo.validate_evaluation_item_bindings(self._conn, competition_id)
        input_path = self._inputs_dir / item.input_sha256
        reference_sha256 = str(item_row["reference_sha256"])
        reference_path = self._inputs_dir / reference_sha256
        output_path = self._outputs_dir / output.output_sha256
        params: dict[str, float | int | str]
        if manifest.track == "upscaling":
            params = {
                "upscale_factor": int(item_row["upscale_factor"]),
                "target_width": int(item_row["target_width"]),
                "target_height": int(item_row["target_height"]),
            }
            if manifest.upscaling_scoring is not None:
                # The anchored manifest picks the scorer (faithful: the frames against
                # the sealed original, credited over the Lanczos upscale).
                params["scoring"] = manifest.upscaling_scoring
        elif manifest.track == "removal":
            # The mask stream index is fixed by the item commitment preimage.
            params = {"mask_stream_index": REMOVAL_MASK_STREAM_INDEX}
        elif manifest.track == "interpolation":
            # The frame factor is fixed by the item commitment preimage.
            params = {"frame_factor": INTERPOLATION_FRAME_FACTOR}
        elif manifest.track == "dubbing":
            # Everything the score depends on comes from the anchored manifest: the
            # item's language (bound by its commitment), the rule set and the
            # measurement runtime the competition committed to.
            params = dubbing_score_params(manifest.dubbing, int(item_row["item_index"]))
        else:
            params = {"vmaf_threshold": manifest.vmaf_threshold}
            if manifest.streaming_rules is not None:
                # streaming compression: the anchored budget rule and delivery rules
                params.update(manifest.streaming_rules.as_params())
            if manifest.quality_mix is not None:
                # the sealed recipe: only the seed the manifest committed to is ever sent
                try:
                    seed = None if self._quality_seed is None else self._quality_seed(competition_id)
                except QualitySeedError as exc:
                    raise ScoringClientError(f"competition {competition_id}: {exc}") from exc
                if seed is None or not manifest.quality_mix.opens_with(seed):
                    raise ScoringClientError(
                        f"competition {competition_id} is scored by a sealed quality mix, but "
                        "its seed is missing or does not match the anchored commitment"
                    )
                params.update(manifest.quality_mix.as_params(seed))
        request = ScoreRequest(
            track=manifest.track,
            challenge_id=item_row["challenge_id"],
            item_id=item_row["scoring_item_id"],
            miner_hotkey=contender.hotkey,
            reference_path=str(reference_path),
            reference_digest=reference_sha256,
            miner_input_path=str(input_path),
            miner_input_digest=item.input_sha256,
            output_path=str(output_path),
            output_digest=output.output_sha256,
            params=params,
            scorer_version=manifest.scoring_version,
        )
        # Fail closed BEFORE score work unless healthz provides a self-consistent
        # runtime preimage whose identity is exactly the anchored manifest pin.
        with self._local_lock:
            contract = self._contract_for(manifest.scoring_version)
        post_kwargs: dict[str, float] = {}
        if manifest.track == "dubbing":
            # the only track whose call does not get the client's one timeout
            post_kwargs["timeout"] = self.dubbing_timeout_seconds(reference_path)
        wait_cap = (
            self._shed_wait_cap_seconds
            if self._shed_wait_cap_seconds is not None
            else float(post_kwargs.get("timeout", self._timeout_seconds))
        )
        first_shed_at: float | None = None
        stop = self._stop_waiting
        while True:
            try:
                response = self._client.post(
                    "/score", json=request.model_dump(), **post_kwargs
                )
                response.raise_for_status()
                break
            except httpx.HTTPStatusError as exc:
                error_code, error_field = _typed_rejection(exc.response)
                shed = exc.response.status_code == 503 and error_code in _SHED_CODES
                gave_up = ""
                if shed:
                    # The worker is full, not broken. It either never started this
                    # request (no slot) or dropped it for want of scratch, possibly
                    # after copying its inputs; either way it kept nothing, and the
                    # same request sent again is measured from the start. Come back
                    # when it says, within the cap.
                    moment = self._monotonic()
                    if first_shed_at is None:
                        first_shed_at = moment
                        logger.warning(
                            "scoring worker is full; waiting and sending the request "
                            "again",
                            extra=log_fields(
                                code=error_code,
                                contender_id=contender_id,
                                item_id=item.item_id,
                                wait_cap_seconds=wait_cap,
                            ),
                        )
                    delay = min(
                        _SHED_MAX_WAIT_SECONDS,
                        max(1.0, _retry_after_seconds(exc.response) * self._jitter(*_SHED_JITTER)),
                    )
                    if stop.is_set():
                        gave_up = " (the wait was stopped)"
                    elif moment - first_shed_at + delay > wait_cap:
                        gave_up = f" (still full after waiting {wait_cap:g}s)"
                    elif self._sleep(delay, stop):
                        gave_up = " (the wait was stopped)"
                    else:
                        continue
                raise (ScoringWorkerSaturated if shed else ScoringClientError)(
                    f"scoring worker call failed: {exc}"
                    + (f" [{error_code}" + (f" {error_field}]" if error_field else "]")
                       if error_code else "")
                    + gave_up,
                    status_code=exc.response.status_code,
                    error_code=error_code,
                    error_field=error_field,
                ) from exc
            except httpx.HTTPError as exc:  # transport: connect/read/timeout — infra
                raise ScoringClientError(f"scoring worker call failed: {exc}") from exc
        try:
            parsed = ScoreResponse.model_validate(response.json())
        except ValidationError as exc:
            raise ScoringClientError(
                f"scoring worker returned a malformed response envelope: {exc}"
            ) from exc
        packet_bytes = parsed.item_score_json.encode("utf-8")
        if hashlib.sha256(packet_bytes).hexdigest() != parsed.packet_digest:
            raise ScoringClientError(
                "scoring worker returned a packet whose bytes do not hash to its "
                "claimed packet_digest — refusing to persist"
            )
        try:
            item_score = ItemScore.model_validate_json(packet_bytes)
        except ValidationError as exc:
            raise ScoringClientError(
                f"scoring worker returned a malformed ItemScore packet: {exc}"
            ) from exc
        binding_problem = self._binding_problem(item_score, request)
        if binding_problem is not None:
            raise ScoringClientError(
                "scoring worker returned a packet that is not bound to this request: "
                + binding_problem
            )

        expected_runtime = contract.backend_versions[SCORER_RUNTIME_BACKEND_KEY]
        packet_runtime = item_score.backend_versions.get(SCORER_RUNTIME_BACKEND_KEY)
        if packet_runtime != expected_runtime:
            raise ScoringClientError(
                "scoring worker packet runtime stamp differs from its validated "
                f"health commitment (packet={packet_runtime!r}, "
                f"expected={expected_runtime!r})"
            )
        if item_score.backend_versions != contract.backend_versions:
            changed = sorted(
                key
                for key in (
                    set(item_score.backend_versions) | set(contract.backend_versions)
                )
                if item_score.backend_versions.get(key)
                != contract.backend_versions.get(key)
            )
            raise ScoringClientError(
                "scoring worker packet backend_versions differs from the COMPLETE "
                "validated health runtime map; mismatched key(s): " + ", ".join(changed)
            )
        return ScorePacket(
            item_id=item.item_id, contender_id=contender_id, packet_bytes=packet_bytes
        )


# ---- a pool of identical workers ------------------------------------------------


#: A worker's typed 422 codes that say "I cannot read the file at this path" (as
#: opposed to "I read it and it is not usable media"). When they name the OUTPUT, the
#: orchestrator first looks at its own copy: see ``output_copy_is_intact``.
OUTPUT_PATH_REJECTIONS = frozenset(
    {
        "file_missing",
        "symlink_rejected",
        "unreadable_input",
        "not_a_regular_file",
        "digest_mismatch",
    }
)


class ScoringWorkerCannotReadOutput(ScoringClientError):
    """The worker says it cannot read an output file that the orchestrator holds
    intact in its output pool (a missing, wrong or stale outputs mount on the
    worker). The validator's problem, never the entry's: INFRA, so it is retried and
    then halts; the item is not zeroed. Carries no status code on purpose."""


def rejection_names_the_output_path(exc: BaseException) -> bool:
    """Is this a worker 422 that says it cannot read the output file itself?"""
    return (
        getattr(exc, "status_code", None) == 422
        and getattr(exc, "error_field", None) == "output"
        and getattr(exc, "error_code", None) in OUTPUT_PATH_REJECTIONS
    )


def output_copy_is_intact(outputs_dir: str | Path, output: BatchOutput) -> bool:
    """Is the orchestrator's own copy of this output a regular file with the recorded
    size and sha256? Read only after a worker rejected the path, never per item."""
    path = Path(outputs_dir) / output.output_sha256
    try:
        if path.is_symlink() or not path.is_file():
            return False
        if path.stat().st_size != int(output.output_bytes):
            return False
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for block in iter(lambda: handle.read(1 << 20), b""):
                digest.update(block)
    except OSError:
        return False
    return digest.hexdigest() == output.output_sha256


_URL_IN_TEXT = re.compile(r"https?://[^\s'\"<>)\]]+")


def text_without_credentials(text: str, *, limit: int = 400) -> str:
    """An error text as it may go into a halt reason: one line, every URL reduced to
    scheme://host:port/path, at most ``limit`` characters."""
    flat = " ".join(str(text).split())
    flat = _URL_IN_TEXT.sub(lambda m: url_without_credentials(m.group(0)), flat)
    return flat if len(flat) <= limit else flat[: limit - 3] + "..."


class ScoringPoolDisagreement(ScorerRuntimeMismatch):
    """Two workers of one pool do not state the same scorer identity, backend map or
    dubbing runtime. Systemic (INFRA): the orchestrator halts; nothing is scored by a
    pool whose workers could give different packets for the same request."""


def url_without_credentials(url: str) -> str:
    """A worker URL as it may be logged: scheme, host, port and path only."""
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
        if ":" in host:
            host = f"[{host}]"
        if parts.port is not None:
            host = f"{host}:{parts.port}"
        return f"{parts.scheme}://{host}{parts.path}".rstrip("/")
    except ValueError:
        return "<unreadable url>"


class _WorkerSlots:
    """The requests one worker is sent at once. A caller waits for a free slot; among
    the waiting, the lowest key goes first (the key is the item's place in the scoring
    order, so the row the stage needs next is never behind a later one)."""

    def __init__(self, slots: int) -> None:
        self._free = int(slots)
        self._waiting: list[tuple] = []
        self._turn = threading.Condition()

    def acquire(self, key: tuple, stop: threading.Event) -> bool:
        """True with a slot held; False when `stop` was set while waiting."""
        with self._turn:
            self._waiting.append(key)
            try:
                while not stop.is_set():
                    if self._free > 0 and key == min(self._waiting):
                        self._free -= 1
                        return True
                    # the timeout only bounds how late a stop is noticed if the
                    # stopper's own wake-up were lost
                    self._turn.wait(1.0)
                return False
            finally:
                self._waiting.remove(key)
                self._turn.notify_all()

    def release(self) -> None:
        with self._turn:
            self._free += 1
            self._turn.notify_all()

    def wake(self) -> None:
        with self._turn:
            self._turn.notify_all()


class ScoringWorkerPool:
    """Several scoring workers of the same image and settings behind one
    CompetitionScoringClient.

    ROUTING. An item always goes to the same worker: item index modulo the number of
    workers. A dubbing worker measures an item's original once before it scores
    anything on the item and remembers it in its own process, so with this rule each
    worker measures only its own items' originals; consecutive items go to different
    workers, so the load stays even. A request whose worker has no free slot WAITS for
    it (never another worker); that wait ends when the stage stops. Retries of a
    request go to the same worker, so an unreachable worker ends in the same halt as
    a single unreachable worker does.

    ONE IDENTITY. Every worker passes, through its own ``HttpScoringClient``, exactly
    the checks a single worker passes. On top, all workers must state the same scorer
    identity, the same complete backend map and the same dubbing runtime:
    ``scorer_identity()`` reads every worker and raises ``ScoringPoolDisagreement``
    otherwise, and a packet is handed back only from a worker whose health contract
    equals the pool's. ``scorer_identity``, ``expected_backend_versions`` and
    ``dubbing_runtime`` therefore keep their single-valued meaning.
    """

    def __init__(self, clients: Sequence[HttpScoringClient], *, slots: int = 1) -> None:
        if not clients:
            raise ValueError("a scoring worker pool needs at least one worker")
        if slots < 1:
            raise ValueError("scoring_worker_slots must be >= 1")
        self._clients = list(clients)
        self.names = [url_without_credentials(c._base_url) for c in self._clients]
        self._slots = [_WorkerSlots(slots) for _ in self._clients]
        self.slots = int(slots)
        self._stop_waiting = threading.Event()
        self._arrival = itertools.count()

    @property
    def capacity(self) -> int:
        """Requests the pool takes at once."""
        return len(self._clients) * self.slots

    def worker_index(self, item: BatchItem) -> int:
        return int(item.item_index) % len(self._clients)

    # -- stop / resume / close: the stage's signals, passed to every worker --------

    def stop_waiting(self) -> None:
        self._stop_waiting.set()
        for client in self._clients:
            client.stop_waiting()
        for slots in self._slots:
            slots.wake()

    def resume_waiting(self) -> None:
        if self._stop_waiting.is_set():
            self._stop_waiting = threading.Event()
        for client in self._clients:
            client.resume_waiting()

    def close(self) -> None:
        self._stop_waiting.set()
        for slots in self._slots:
            slots.wake()
        failure: Exception | None = None
        for client in self._clients:
            try:
                client.close()
            except Exception as exc:  # noqa: BLE001 - the others are still closed
                failure = failure or exc
        if failure is not None:
            raise failure

    # -- one identity -------------------------------------------------------------

    def _contract_problem(self) -> str | None:
        """Why the health contracts established so far are not one, or ``None``."""
        known = []
        for name, client in zip(self.names, self._clients):
            contract = client.runtime_contract()  # read ONCE: a refresh may clear it
            if contract is not None:
                known.append((name, contract))
        if len(known) < 2:
            return None
        first_name, first = known[0]
        for name, contract in known[1:]:
            if contract.scorer_version != first.scorer_version:
                return (
                    f"scoring worker {name} states scorer identity "
                    f"{contract.scorer_version!r}, worker {first_name} states "
                    f"{first.scorer_version!r}"
                )
            if contract.backend_versions != first.backend_versions:
                keys = sorted(
                    key
                    for key in set(contract.backend_versions) | set(first.backend_versions)
                    if contract.backend_versions.get(key) != first.backend_versions.get(key)
                )
                return (
                    f"scoring worker {name} states another backend map than worker "
                    f"{first_name}; differing key(s): {', '.join(keys)}"
                )
            if contract != first:  # the whole contract: digest and attestation too
                return (
                    f"scoring worker {name} states another runtime contract than "
                    f"worker {first_name} (runtime digest {contract.runtime_digest[:12]} "
                    f"against {first.runtime_digest[:12]})"
                )
        return None

    def _dubbing_problem(self, stated: Sequence[dict[str, Any] | None]) -> str | None:
        for name, value in zip(self.names[1:], stated[1:]):
            if value != stated[0]:
                def digest(v: dict[str, Any] | None) -> str:
                    return "none" if v is None else repr(v.get("digest"))

                return (
                    f"scoring worker {name} states dubbing measurement runtime "
                    f"{digest(value)}, worker {self.names[0]} states {digest(stated[0])}"
                )
        return None

    def scorer_identity(self) -> str:
        """The one identity of the pool, read from EVERY worker's GET /healthz.

        A worker that cannot be read raises ``ScorerIdentityUnavailable`` naming it
        (the caller defers, as for a single unreachable worker; that worker's own
        requests then fail and halt the stage). A worker that fails its own runtime
        check raises ``ScorerRuntimeMismatch`` naming it. Workers that differ from
        each other raise ``ScoringPoolDisagreement``."""
        identities: list[str] = []
        failure: Exception | None = None
        # EVERY worker is read (each read first drops that worker's previous
        # contract), and only then is a failure raised: a worker after an
        # unreachable one must not keep the contract it had before a redeploy.
        for name, client in zip(self.names, self._clients):
            try:
                identities.append(client.scorer_identity())
            except ScorerRuntimeMismatch as exc:
                wrapped: Exception = ScorerRuntimeMismatch(f"scoring worker {name}: {exc}")
                wrapped.__cause__ = exc
                # a worker that fails its own check outranks one that is unreachable
                if failure is None or isinstance(failure, ScorerIdentityUnavailable):
                    failure = wrapped
            except ScorerIdentityUnavailable as exc:
                wrapped = ScorerIdentityUnavailable(f"scoring worker {name}: {exc}")
                wrapped.__cause__ = exc
                failure = failure or wrapped
        early = self._contract_problem()
        if early is not None:  # among those that answered; outranks an unreachable one
            if failure is None or isinstance(failure, ScorerIdentityUnavailable):
                raise ScoringPoolDisagreement(early)
        if failure is not None:
            raise failure
        problem = self._contract_problem()
        if problem is None:
            try:
                stated = [client.stated_dubbing_runtime() for client in self._clients]
            except ScoringClientError as exc:
                raise ScorerIdentityUnavailable(str(exc)) from exc
            problem = self._dubbing_problem(stated)
        if problem is not None:
            raise ScoringPoolDisagreement(problem)
        return identities[0]

    def expected_backend_versions(self) -> dict[str, str]:
        problem = self._contract_problem()
        if problem is not None:
            raise ScoringClientError(f"scoring worker pool disagreement: {problem}")
        for client in self._clients:
            if client.runtime_contract() is not None:
                return client.expected_backend_versions()
        raise ScoringClientError(
            "scoring worker runtime contract has not been established"
        )

    def dubbing_runtime(self) -> dict[str, Any]:
        stated = []
        for name, client in zip(self.names, self._clients):
            try:
                stated.append(client.dubbing_runtime())
            except ScoringClientError as exc:
                raise ScoringClientError(f"scoring worker {name}: {exc}") from exc
        problem = self._dubbing_problem(stated)
        if problem is not None:
            raise ScoringClientError(f"scoring worker pool disagreement: {problem}")
        return stated[0]

    # -- scoring --------------------------------------------------------------------

    def score_item(
        self,
        competition_id: str,
        contender_id: int,
        item: BatchItem,
        output: BatchOutput,
    ) -> ScorePacket:
        index = self.worker_index(item)
        name, client, slots = self.names[index], self._clients[index], self._slots[index]
        stop = self._stop_waiting
        # contender ids ascend in the stage's order, then the item index; the arrival
        # number only separates two calls for the same pair
        key = (int(contender_id), int(item.item_index), next(self._arrival))
        if not slots.acquire(key, stop):
            stopped = ScoringWorkerSaturated(
                "the wait for a free slot of the scoring worker was stopped",
                status_code=503,
                error_code="queue_saturated",
            )
            stopped.scoring_worker = name  # type: ignore[attr-defined]
            raise stopped
        try:
            self._require_one_contract(name)
            try:
                packet = client.score_item(competition_id, contender_id, item, output)
            except Exception as exc:
                # The text stays what the one worker gives (a rejected output's text
                # goes into the zero packet, which must not depend on the pool);
                # the worker is named beside it.
                exc.scoring_worker = name  # type: ignore[attr-defined]
                raise
            # the call may have been the one that established this worker's contract
            self._require_one_contract(name)
            return packet
        finally:
            slots.release()

    def _require_one_contract(self, name: str) -> None:
        problem = self._contract_problem()
        if problem is not None:
            disagreement = ScoringClientError(
                f"scoring worker pool disagreement (request for worker {name} not "
                f"used): {problem}"
            )
            disagreement.scoring_worker = name  # type: ignore[attr-defined]
            raise disagreement


def build_scoring_client(
    cfg: Any,
    conn: sqlite3.Connection,
    *,
    inputs_dir: str | Path,
    outputs_dir: str | Path,
    expected_runtime_contract: ScorerRuntimeContract | None,
    transport_for: Callable[[str], httpx.BaseTransport | None] | None = None,
) -> "HttpScoringClient | ScoringWorkerPool":
    """The orchestrator's scoring client from its configuration: the one worker of
    ``scoring_worker_url``, or the pool of ``scoring_worker_urls`` when that is set.
    ``transport_for`` (tests) gives the transport for a worker URL."""

    def one(url: str, lock: Any) -> HttpScoringClient:
        return HttpScoringClient(
            url,
            conn,
            inputs_dir=inputs_dir,
            outputs_dir=outputs_dir,
            timeout_seconds=cfg.scoring_timeout_seconds,
            dubbing_timeout_base_seconds=cfg.dubbing_scoring_timeout_base_seconds,
            dubbing_timeout_per_line=cfg.dubbing_scoring_timeout_per_line,
            dubbing_timeout_per_clip_second=cfg.dubbing_scoring_timeout_per_clip_second,
            local_lock=lock,
            transport=None if transport_for is None else transport_for(url),
            expected_runtime_contract=expected_runtime_contract,
            allow_noncanonical_runtime_for_report_or_tests=(
                expected_runtime_contract is None
            ),
            quality_seed=lambda competition_id: read_quality_seed(cfg.work_dir, competition_id),
        )

    urls = list(cfg.scoring_worker_urls)
    if not urls:
        return one(cfg.scoring_worker_url, None)
    shared = threading.Lock()  # one connection, read by one worker's call at a time
    return ScoringWorkerPool(
        [one(url, shared) for url in urls], slots=cfg.scoring_worker_slots
    )
