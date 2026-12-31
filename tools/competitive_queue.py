"""Durable Standard queue submission and retrieval for the competitive collector."""
from concurrent.futures import ThreadPoolExecutor, as_completed
import datetime as dt
import json
import math
import re
from pathlib import Path
from study_contract import digest

POST_ENDPOINT = "/serp/google/maps/task_post"
_TASK_ID_RE = r"[A-Za-z0-9-]+"


def _require_provider_id(task_id, what="provider task ID"):
    """Exact provider-ID identity: a nonempty JSON string matching
    the provider grammar, checked BEFORE any conversion. A JSON
    number 7 and the string "7" address one GET path but compare
    as two typed keys, so every non-string ID refuses here --
    at acknowledgement, on reload, and before the GET path is
    built. Identity thereafter is the string itself, everywhere."""
    if type(task_id) is not str or not re.fullmatch(_TASK_ID_RE, task_id):
        raise ValueError(f"invalid provider task ID ({what}): must be a nonempty string")
    return task_id


def _row_key(data):
    data = data if isinstance(data, dict) else {}
    return data.get("keyword"), data.get("tag")


def _envelope_rows(envelope):
    """Validate one saved/returned queue acknowledgement envelope.

    Returns {keyword/tag key: row}. Every row must be an accepted
    queue task with a syntactically valid provider ID, provider IDs
    and keyword/tag keys must each be distinct within the envelope,
    and row costs must be finite, nonnegative, and (when the
    envelope carries a total) sum to it. An envelope that pairs two
    requests with one provider task -- or one request key with two
    rows -- is ambiguous and refuses here, before any credit."""
    if not isinstance(envelope, dict) or envelope.get("status_code") != 20000:
        raise ValueError("Queue acknowledgement envelope is not a successful batch receipt")
    rows = envelope.get("tasks")
    if not isinstance(rows, list) or not rows:
        raise ValueError("Queue acknowledgement envelope carries no task rows")
    by_key, seen_ids = {}, {}
    for row in rows:
        if not isinstance(row, dict) or row.get("status_code") != 20100:
            raise ValueError("Queue acknowledgement row is not an accepted task")
        task_id = _require_provider_id(row.get("id"), "in queue acknowledgement row")
        if task_id in seen_ids:
            raise ValueError(
                "Ambiguous provider task identity: one provider task ID "
                "acknowledges more than one request in a batch")
        seen_ids[task_id] = row
        key = _row_key(row.get("data"))
        # Conflicting tag representations (outer task tag vs the
        # nested request echo) can never coexist: the outer tag
        # must not override the authenticated keyword/tag
        # association at any acknowledgement boundary.
        if row.get("tag") is not None and row.get("tag") != key[1]:
            raise ValueError(
                "Conflicting acknowledgement tag representations: outer "
                "task tag disagrees with its nested request echo")
        if key in by_key:
            raise ValueError(
                "Ambiguous provider task identity: duplicate request "
                "keyword/tag in one batch acknowledgement")
        by_key[key] = row
        cost = float(row.get("cost") or 0)
        if not math.isfinite(cost) or cost < 0:
            raise ValueError("Invalid provider queue cost")
    if "cost" in envelope and envelope.get("cost") is not None:
        if abs(sum(float(r.get("cost") or 0) for r in rows)
               - float(envelope.get("cost") or 0)) > 1e-8:
            raise ValueError("Queue cost mismatch; inspect saved receipt")
    return by_key


def _validate_event_sequence(events):
    """Per-request ledger order: one reserve, then at most one queued
    and at most one response, tags agreeing throughout. Conflicting
    or repeated assignments refuse instead of silently replacing an
    earlier row."""
    seen = {}
    for event in events:
        fp = event.get("request_sha256")
        kind = event.get("event")
        if not fp or kind not in ("reserve", "queued", "response"):
            raise ValueError("Saved queue ledger event malformed")
        state = seen.setdefault(fp, {"kinds": [], "tag": event.get("tag")})
        if event.get("tag") != state["tag"]:
            raise ValueError("Conflicting queue ledger events for one request")
        if kind in state["kinds"]:
            raise ValueError("Repeated queue ledger assignment for one request")
        if kind == "queued" and "reserve" not in state["kinds"]:
            raise ValueError("Queue ledger queued event without its reservation")
        if kind == "response" and "reserve" not in state["kinds"]:
            raise ValueError("Queue ledger response event without its reservation")
        state["kinds"].append(kind)


def load_submissions(ledger: Path):
    submissions = {}
    if ledger.exists():
        events = [json.loads(line) for line in ledger.read_text(encoding="utf-8").splitlines() if line.strip()]
        _validate_event_sequence(events)
        claimed_ids = {}
        for event in events:
            if event["event"] != "queued":
                continue
            raw = ledger.parent / "submissions" / f"{event['request_sha256']}.json"
            if not raw.is_file() or digest(raw) != event["envelope_sha256"]:
                raise ValueError("Saved queue submission missing or changed; do not resubmit")
            _require_provider_id(event.get("task_id"), "saved in queue ledger")
            if event["task_id"] in claimed_ids:
                raise ValueError(
                    "Ambiguous provider task identity: one provider task ID "
                    "is assigned to more than one saved request")
            claimed_ids[event["task_id"]] = event["request_sha256"]
            try:
                envelope = json.loads(raw.read_text(encoding="utf-8"))
            except ValueError:
                raise ValueError("Saved queue submission envelope does not parse") from None
            by_key = _envelope_rows(envelope)
            rows = [r for r in by_key.values() if r.get("id") == event["task_id"]]
            if len(rows) != 1:
                raise ValueError(
                    "Saved queue ledger task ID is not acknowledged by its "
                    "saved batch receipt")
            row = rows[0]
            if _row_key(row.get("data"))[1] != event.get("tag"):
                raise ValueError(
                    "Saved queue ledger task ID belongs to a different "
                    "request in its batch receipt (swapped identity)")
            if abs(float(row.get("cost") or 0) - float(event.get("actual_usd") or 0)) > 1e-9:
                raise ValueError("Saved queue ledger cost does not match its batch receipt row")
            _ack_data = row.get("data") if isinstance(row.get("data"), dict) else None
            if _ack_data is not None and _ack_data.get("location_coordinate") is not None \
                    and _parse_point(_ack_data.get("location_coordinate")) is None:
                raise ValueError(
                    "Saved queue acknowledgement carries an invalid point; "
                    "identity unproven on reload")
            submissions[event["request_sha256"]] = event
    return submissions


def validate_submission_identity(*, tasks, submissions, output):
    """Reconstruct each expected request and match it to exactly one
    row of its (possibly shared) saved batch envelope: keyword/tag
    pairing, provider ID, tag, and cost must all agree with the
    ledger event, and provider IDs must be injective across every
    saved submission. Runs before any reservation, POST, or GET
    against restored state; bad state makes zero provider calls."""
    expected = {}
    for task, fp in tasks:
        if fp in expected:
            raise ValueError("Duplicate request fingerprint in queue task set")
        expected[fp] = task
    claimed_ids = {}
    for fp, event in submissions.items():
        task = expected.get(fp)
        if task is None:
            raise ValueError("Saved queue submission has no matching expected request")
        task_id = _require_provider_id(event.get("task_id"), "saved in queue ledger")
        if task_id in claimed_ids:
            raise ValueError(
                "Ambiguous provider task identity: one provider task ID "
                "is assigned to more than one saved request")
        claimed_ids[task_id] = fp
        if event.get("tag") != task.get("tag"):
            raise ValueError("Saved queue submission tag does not match its request")
        raw = Path(output) / "submissions" / f"{fp}.json"
        if not raw.is_file():
            raise ValueError("Saved queue submission missing; do not resubmit")
        try:
            envelope = json.loads(raw.read_text(encoding="utf-8"))
        except ValueError:
            raise ValueError("Saved queue submission envelope does not parse") from None
        by_key = _envelope_rows(envelope)
        row = by_key.get(_row_key(task))
        if row is None:
            raise ValueError(
                "Saved batch receipt does not acknowledge the expected request")
        if row.get("id") != task_id:
            raise ValueError(
                "Saved queue ledger task ID does not match the batch "
                "receipt row for its request (swapped identity)")
        if abs(float(row.get("cost") or 0) - float(event.get("actual_usd") or 0)) > 1e-9:
            raise ValueError("Saved queue ledger cost does not match its batch receipt row")
        # Same echo rule as batch acceptance: a contradictory
        # acknowledgement echo (point, OS, language, depth, ...)
        # defeats the saved association before any new transport.
        _require_echo_identity(row.get("data"), task,
                               require_keyword=True,
                               context="Saved queue acknowledgement")


_PENDING_STATUS_CODES = (20100, 20101, 20102, 40601, 40602)


_MOBILE_OS = {"android", "ios"}
_DESKTOP_OS = {"windows", "macos", "mac os", "linux"}

# One field policy for every echo boundary, enumerated from the
# producer (competitive_collect.make_task_payload): keyword,
# location_coordinate, depth, device, language_code, se_domain,
# search_this_area, search_places, tag, optional os, and Standard
# priority. Typed comparisons below name the legitimate
# representations per field; a genuine omission stays an omission
# and no represented value may contradict (or silently extend)
# the submitted request. When the producer gains a field, it MUST
# gain a comparison -- or a stated justified-omission -- here in
# the same change: a produced field with no policy is a defect.
_STRING_ECHO_FIELDS = ("tag", "device", "os", "language_code", "se_domain")
_INT_ECHO_FIELDS = ("depth", "priority")
_BOOL_ECHO_FIELDS = ("search_this_area", "search_places")


def _parse_point(value):
    """Strict coordinate format: 'lat,lng' or 'lat,lng,<zoom>z'.

    Returns (lat, lng, zoom) with Decimal axes and zoom as int, or
    None when no explicit zoom component is present. Equivalent
    decimal formatting of the same point is fine; appended or
    invalid components are not a point at all."""
    from decimal import Decimal, InvalidOperation
    if type(value) is not str:
        return None
    parts = [p.strip() for p in value.split(",")]
    if len(parts) not in (2, 3) or any(not p for p in parts):
        return None
    zoom = None
    if len(parts) == 3:
        match = re.fullmatch(r"(\d{1,2})z?", parts[2])
        if not match:
            return None
        zoom = int(match.group(1))
    try:
        lat, lng = Decimal(parts[0]), Decimal(parts[1])
    except InvalidOperation:
        return None
    if not (-90 <= lat <= 90 and -180 <= lng <= 180):
        return None
    return (lat, lng, zoom)


def _int_representation(value):
    """Legitimate integer representations only: a JSON int (never
    a bool) or a plain decimal digit string. Floats and every
    other type are not the submitted integer setting."""
    if type(value) is int:
        return value
    if type(value) is str and re.fullmatch(r"-?\d+", value.strip()):
        return int(value.strip())
    return None


def _typed_field_equal(field, echoed, wanted):
    if field in _STRING_ECHO_FIELDS:
        return type(echoed) is str and type(wanted) is str and echoed == wanted
    if field in _BOOL_ECHO_FIELDS:
        return type(echoed) is bool and type(wanted) is bool and echoed == wanted
    echo_int = _int_representation(echoed)
    want_int = _int_representation(wanted)
    return echo_int is not None and echo_int == want_int


def _require_echo_identity(data, request, *, require_keyword, context):
    """One comparison rule at every boundary (batch acceptance,
    saved-submission validation, completed GET, completed
    reload): every identity-bearing echo must agree with the
    exact saved request. Genuine omissions stay omissions (sparse
    completion is proved by fingerprint + unique acknowledgement
    + returned ID/keyword around this check); a PRESENT echo can
    never contradict -- including an OS echo the request omitted
    when it is incompatible with the requested device."""
    if not isinstance(data, dict):
        raise ValueError(
            f"{context} returned no request identity "
            "(absent or non-object task data); credit held")
    if require_keyword and request.get("keyword") is not None \
            and data.get("keyword") != request.get("keyword"):
        raise ValueError(
            f"{context} returned request keyword does not "
            "match the exact saved request; credit refused")
    if data.get("location_coordinate") is not None:
        echo_point = _parse_point(data.get("location_coordinate"))
        if echo_point is None:
            raise ValueError(
                f"{context} returned request location_coordinate is not a "
                "valid point; credit refused")
        if request.get("location_coordinate") is not None:
            want_point = _parse_point(request.get("location_coordinate"))
            if want_point is None or echo_point[:2] != want_point[:2]:
                raise ValueError(
                    f"{context} returned request location_coordinate does not "
                    "match the exact saved request; credit refused")
            # Explicit zoom is part of the submitted definition:
            # equal decimal axes with a different represented zoom
            # are a different request. An echo that merely omits
            # the zoom component stays a genuine omission.
            if echo_point[2] is not None and echo_point[2] != want_point[2]:
                raise ValueError(
                    f"{context} returned request location_coordinate zoom "
                    "conflicts with the exact saved request; credit refused")
        elif echo_point[2] is not None:
            raise ValueError(
                f"{context} returned an explicit location_coordinate zoom "
                "the saved request cannot support; credit refused")
    for field in (_STRING_ECHO_FIELDS + _INT_ECHO_FIELDS + _BOOL_ECHO_FIELDS):
        echoed = data.get(field)
        if echoed is None:
            continue
        wanted = request.get(field)
        if wanted is not None:
            if not _typed_field_equal(field, echoed, wanted):
                raise ValueError(
                    f"{context} returned request {field} conflicts "
                    "with the exact saved request; credit refused")
        elif field == "os":
            # Request omitted OS: only a device-compatible echo is
            # a legitimate default. A mobile-only OS can never
            # complete a desktop request (and vice versa).
            if type(echoed) is not str:
                raise ValueError(
                    f"{context} returned request os conflicts "
                    "with the exact saved request; credit refused")
            echoed_l = echoed.strip().lower()
            device = str(request.get("device") or "").strip().lower()
            if device == "desktop" and echoed_l not in _DESKTOP_OS:
                raise ValueError(
                    f"{context} returned request os conflicts with the "
                    "requested desktop device; credit refused")
            if device == "mobile" and echoed_l not in _MOBILE_OS:
                raise ValueError(
                    f"{context} returned request os conflicts with the "
                    "requested mobile device; credit refused")
            if device not in ("desktop", "mobile"):
                raise ValueError(
                    f"{context} returned an OS echo the saved request "
                    "cannot support; credit refused")
        else:
            # A represented setting the request never submitted
            # silently extends the effective request; no such
            # contradiction may be discarded. (Standard priority
            # is a submitted service setting: consistency is
            # required whenever it is represented, without
            # inferring any fee from it.)
            raise ValueError(
                f"{context} returned an unrequested {field} echo the "
                "saved request cannot support; credit refused")


def _require_returned_identity(returned_task, request):
    """D1 returned-request identity at Standard completion,
    established BEFORE any normalization can fill fields."""
    data = returned_task.get("data") if isinstance(returned_task, dict) else None
    _require_echo_identity(data, request, require_keyword=True,
                           context="Standard completion")
    if returned_task.get("tag") is not None \
            and returned_task.get("tag") != request.get("tag"):
        raise ValueError("Standard completion returned tag conflicts; credit refused")


def validate_completed_identity(*, tasks, submissions, ledger, output, normalize):
    """D1: every saved Standard completion must prove, per request
    fingerprint, the full reserve -> queued -> response order and
    exact identity at each hop -- expected request, saved queued
    acknowledgement (unique provider ID), raw returned envelope
    (returned ID + request identity), and a credited ledger
    response equal to the response rederived from that raw
    envelope under production normalization with queue cost
    semantics (submission billed once). A matching raw digest
    alone never credits a ledger response. Queued-only pending
    work is untouched. Runs before estimate/credit and again
    under the collector lock; an empty submissions map never
    skips a completed fingerprint. Standard scope only: live
    reserve -> response state is the collector's separate path
    and is never fed here."""
    ledger = Path(ledger)
    if not ledger.is_file():
        return set()
    events = [json.loads(line) for line in ledger.read_text(encoding="utf-8").splitlines() if line.strip()]
    _validate_event_sequence(events)
    expected = {}
    for task, fp in tasks:
        if fp in expected:
            raise ValueError("Duplicate request fingerprint in queue task set")
        expected[fp] = task
    by_fp = {}
    for idx, event in enumerate(events):
        by_fp.setdefault(event.get("request_sha256"), []).append((idx, event))
    completed = set()
    for fp, entries in by_fp.items():
        kinds = [e["event"] for _, e in entries]
        if "response" not in kinds:
            continue
        if kinds != ["reserve", "queued", "response"]:
            raise ValueError(
                "Saved Standard completed request lacks reserve -> queued -> "
                "response order; completed identity unproven, do not credit")
        task = expected.get(fp)
        if task is None:
            raise ValueError("Saved completed response has no matching expected request")
        submission = submissions.get(fp)
        if submission is None:
            raise ValueError(
                "Saved completed response has no queued acknowledgement; "
                "completed identity unproven, do not credit")
        task_id = _require_provider_id(submission.get("task_id"), "saved in queue ledger")
        # Acknowledgement-side echoes at reload, same rule: the
        # queued row that supposedly acknowledges this fingerprint
        # must not contradict the saved request on any echoed field.
        _sub_raw = Path(output) / "submissions" / f"{fp}.json"
        if not _sub_raw.is_file():
            raise ValueError("Saved queue submission missing at completed reload")
        try:
            _sub_env = json.loads(_sub_raw.read_text(encoding="utf-8"))
        except ValueError:
            raise ValueError("Saved queue submission envelope does not parse") from None
        _ack_rows = [r for r in _envelope_rows(_sub_env).values()
                     if r.get("id") == task_id]
        if len(_ack_rows) != 1:
            raise ValueError(
                "Saved completed acknowledgement is not unique for its task ID")
        _require_echo_identity(_ack_rows[0].get("data"), task,
                               require_keyword=True,
                               context="Saved queue acknowledgement")
        entry = entries[-1][1]
        if entry.get("tag") != task.get("tag"):
            raise ValueError("Saved completed response tag does not match its request")
        raw = Path(output) / "responses" / f"{fp}.json"
        if not raw.is_file() or digest(raw) != entry.get("envelope_sha256"):
            raise ValueError("Saved completed response envelope missing or changed")
        if abs(float(entry.get("submission_cost_usd") or 0)
               - float(submission.get("actual_usd") or 0)) > 1e-9:
            raise ValueError("Saved completed response cost does not match its queued submission")
        try:
            envelope = json.loads(raw.read_text(encoding="utf-8"))
        except ValueError:
            raise ValueError("Saved completed response envelope does not parse") from None
        returned = envelope.get("tasks") if isinstance(envelope, dict) else None
        if not isinstance(returned, list) or len(returned) != 1:
            raise ValueError("Saved completed response envelope is not one returned task")
        if _require_provider_id(returned[0].get("id"), "returned by provider") != task_id:
            raise ValueError(
                "Saved completed response returned ID does not match its "
                "queued acknowledgement (completed identity swapped)")
        _require_returned_identity(returned[0], task)
        rederived = normalize(envelope, task)
        if rederived.get("status_code") in _PENDING_STATUS_CODES:
            raise ValueError("Saved completed response is still pending; not a completion")
        rederived["_actual_cost"] = submission["actual_usd"]
        if entry.get("response") != rederived:
            raise ValueError(
                "Credited ledger response does not rederive from its saved "
                "raw envelope (completed identity unproven)")
        completed.add(fp)
    return completed


def process_queue(*, tasks, completed, submissions, output, append_event,
                  api_request, check_plan, budget, task_cost, workers, normalize,
                  get_only=False):
    """Submit once, then make one retrieval pass. Pending tasks resume by GET only."""
    output = Path(output)
    if submissions:
        # Restored state is validated against the reconstructed
        # requests before any directory is created, any reservation
        # is written, or any provider call is made.
        validate_submission_identity(tasks=tasks, submissions=submissions, output=output)
    fresh = [(task, fp) for task, fp in tasks if fp not in completed and fp not in submissions]
    if get_only and fresh:
        # Defense in depth behind the collector's locked check: a
        # GET-only pass never reserves, never POSTs, and refuses
        # before any purchase-state mutation.
        raise ValueError(
            f"GET-only refusal: {len(fresh)} task(s) were never submitted; "
            "retrieve never creates or reserves tasks")
    (output / "submissions").mkdir(exist_ok=True)
    new_cost = 0.0
    for start in range(0, len(fresh), 100):
        check_plan()
        if (output / "STOP").exists():
            raise ValueError("STOP requested; no more queue tasks submitted")
        batch = fresh[start:start + 100]
        estimate = round(len(batch) * task_cost, 6)
        if new_cost + estimate > budget + 1e-9:
            raise ValueError("Actual queue cost plus next reservations exceeds budget")
        for task, fp in batch:
            with (output / "requests" / f"{fp}.json").open("x", encoding="utf-8") as f:
                json.dump({"endpoint": POST_ENDPOINT, "tasks": [task]}, f)
            append_event({"event": "reserve", "request_sha256": fp, "tag": task["tag"],
                          "reserved_usd": task_cost, "observed_at": dt.datetime.now(dt.timezone.utc).isoformat()})
        # A failed/ambiguous POST is never retried. Its reservations survive.
        envelope = api_request(POST_ENDPOINT, [t for t, _ in batch], timeout=90,
                               confirm=True, consumer="legends-geogrid",
                               estimated_cost_usd=estimate, max_cost_usd=estimate)
        for _, fp in batch:
            with (output / "submissions" / f"{fp}.json").open("x", encoding="utf-8") as f:
                json.dump(envelope, f, allow_nan=False)
        # Validate EVERY row before any queued event is appended:
        # one unambiguous request-to-task mapping for the whole
        # batch, injective against saved state too. The POST may
        # already be billed, so on refusal the reservations and the
        # raw saved receipts above stay exactly as they are, no
        # queued credit is recorded, and recovery is reconciliation
        # by a human -- never an automatic retry or release.
        try:
            by_key = _envelope_rows(envelope)
        except ValueError as exc:
            raise ValueError(
                f"{exc}; possibly billed submission preserved for reconciliation") from None
        results = envelope.get("tasks") or []
        if len(results) != len(batch) or set(by_key) != {_row_key(t) for t, _ in batch}:
            raise ValueError(
                "Queue acknowledgement mismatch; possibly billed submission "
                "preserved for reconciliation")
        prior_ids = {event.get("task_id") for event in submissions.values()}
        queued_events = []
        for task, fp in batch:
            result = by_key[_row_key(task)]
            # ENTIRE batch validated before queued credit: every
            # identity-bearing acknowledgement echo must agree
            # with its saved request. A post-POST conflict keeps
            # the raw receipts + reservations (already written)
            # with ZERO queued credit for this batch.
            try:
                _require_echo_identity(result.get("data"), task,
                                       require_keyword=True,
                                       context="Queue acknowledgement")
            except ValueError as exc:
                raise ValueError(
                    f"{exc}; possibly billed submission preserved "
                    "for reconciliation (zero queued credit)") from None
            if result["id"] in prior_ids:
                raise ValueError(
                    "Ambiguous provider task identity: batch reuses a "
                    "provider task ID already assigned to a saved request; "
                    "possibly billed submission preserved for reconciliation")
            queued_events.append({"event": "queued", "request_sha256": fp, "tag": task["tag"],
                     "task_id": result["id"], "actual_usd": float(result.get("cost") or 0),
                     "observed_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                     "envelope_sha256": digest(output / "submissions" / f"{fp}.json")})
        for (task, fp), event in zip(batch, queued_events):
            append_event(event)
            submissions[fp] = event
            new_cost += event["actual_usd"]
        if new_cost > budget + 1e-9:
            raise ValueError("Provider queue charge exceeded estimate; stopped before more tasks")

    pending = [(task, fp) for task, fp in tasks if fp not in completed]
    def retrieve(pair):
        task, fp = pair
        task_id = _require_provider_id(submissions[fp].get("task_id"), "for retrieval")
        envelope = api_request(f"/serp/google/maps/task_get/advanced/{task_id}", None,
                               timeout=90, confirm=False, consumer="legends-geogrid",
                               estimated_cost_usd=0, max_cost_usd=0)
        return task, fp, envelope

    failures = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for future in as_completed([pool.submit(retrieve, p) for p in pending]):
            try:
                task, fp, envelope = future.result()
                returned = envelope.get("tasks") or []
                if len(returned) != 1 or returned[0].get("id") != submissions[fp]["task_id"]:
                    raise ValueError("Queue retrieval identity mismatch")
                # Pending stays pending: no credit, no identity
                # demand on a sparse in-progress envelope.
                if returned[0].get("status_code") in _PENDING_STATUS_CODES:
                    continue
                # Receipt-time identity, before normalization fills
                # anything and before the envelope/response is saved.
                _require_returned_identity(returned[0], task)
                response = normalize(envelope, task)
                if response.get("status_code") in (20100, 20101, 20102, 40601, 40602):
                    continue
                # Submission is billed once; retrieval does not count it again.
                response["_actual_cost"] = submissions[fp]["actual_usd"]
                raw = output / "responses" / f"{fp}.json"
                with raw.open("x", encoding="utf-8") as f:
                    json.dump(envelope, f, allow_nan=False)
                append_event({"event": "response", "request_sha256": fp, "tag": task["tag"],
                              "actual_usd": 0, "submission_cost_usd": submissions[fp]["actual_usd"],
                              "observed_at": dt.datetime.now(dt.timezone.utc).isoformat(),
                              "envelope_sha256": digest(raw), "response": response})
                completed[fp] = response
                if response.get("status_code") not in (20000, 40102):
                    raise ValueError("Provider queue task failed; no automatic repurchase")
            except Exception as exc:
                failures.append(str(exc))
    if failures:
        raise ValueError("; ".join(failures))
    return round(new_cost, 6)
