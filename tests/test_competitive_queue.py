import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from competitive_collect import adapt_plan, collect, fingerprint_task, load_ledger
from competitive_queue import (POST_ENDPOINT, load_submissions, process_queue,
                               validate_completed_identity, validate_submission_identity)
from study_contract import digest
from test_competitive_collect import make_sample_plan, make_mock_serp_response


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.plan_path, self.plan = make_sample_plan(self.root)
        self.plan["measurement_settings"].pop("method")
        self.source = self.root / "source.json"
        self.source.write_text("{}")
        self.plan["source_study_plan"] = str(self.source)
        self.plan_path.write_text(json.dumps(self.plan))
        self.out = self.root / "out"
        p = patch("competitive_collect.validate_study_plan", return_value=(
            {"business": self.plan["target_business"],
             "queries": [dict(q, selected=True) for q in self.plan["query_selection"]]},
            {"plan_sha256": digest(self.source)}))
        p.start()
        self.addCleanup(p.stop)
        self.calls = []
        self.tasks = {}
        self.ready = False

    def api(self, endpoint, payload=None, **kwargs):
        self.calls.append((endpoint, payload, kwargs))
        if endpoint == POST_ENDPOINT:
            results = []
            for task in payload:
                self.assertEqual(task["priority"], 1)
                task_id = f"task-{len(self.tasks)}"
                self.tasks[task_id] = task
                results.append({"id": task_id, "status_code": 20100, "cost": .0006, "data": task})
            return {"status_code": 20000, "cost": len(results) * .0006, "tasks": results}
        self.assertIn("/task_get/advanced/", endpoint)
        task_id = endpoint.rsplit("/", 1)[1]
        if not self.ready:
            return {"status_code": 20000, "cost": 0, "tasks": [{"id": task_id, "status_code": 40602}]}
        task = self.tasks[task_id]
        response = make_mock_serp_response(task["keyword"], task["tag"], 38.6442, -121.2678)
        response["cost"] = 0
        response["tasks"][0].update(id=task_id, cost=0)
        return response

    def run_collect(self, **kwargs):
        with patch.dict(sys.modules, legends_dataforseo=types.SimpleNamespace(api_request=self.api)):
            return collect(plan_path=self.plan_path, output_dir=self.out, execute=True, **kwargs)

    def test_default_standard_wait_resume_without_repurchase(self):
        self.assertEqual(adapt_plan(self.plan)["settings"]["method"], "standard")
        first = self.run_collect(confirm_cost_usd=.0036)
        self.assertEqual(first["status"], "queued")
        self.assertEqual(first["pending_tasks"], 6)
        self.assertAlmostEqual(first["run_total_cost_usd"], .0036)
        self.assertEqual(len([c for c in self.calls if c[0] == POST_ENDPOINT]), 1)
        self.assertFalse(load_ledger(self.out / "collection-ledger.jsonl")[1])
        self.ready = True
        self.calls.clear()
        final = self.run_collect(confirm_cost_usd=0)
        self.assertEqual(final["status"], "collected")
        self.assertEqual(final["actual_cost_usd"], 0)
        self.assertAlmostEqual(final["run_total_cost_usd"], .0036)
        self.assertTrue(all("/task_get/" in c[0] for c in self.calls))
        self.calls.clear()
        self.run_collect(confirm_cost_usd=0)
        self.assertEqual(self.calls, [])
        self.assertEqual(json.loads((self.out / "lane-1/parsed-grid.json").read_text())["measurement_settings"]["method"], "standard")

    def test_live_plan_requires_opt_in_before_dispatch(self):
        self.plan["measurement_settings"]["method"] = "live"
        self.plan_path.write_text(json.dumps(self.plan))
        with self.assertRaisesRegex(ValueError, "explicit user choice"):
            self.run_collect(confirm_cost_usd=1)
        self.assertEqual(self.calls, [])

    def test_live_research_requires_opt_in(self):
        from study import research
        request = self.root / "probe.json"
        request.write_text(json.dumps({"kind": "maps_probe", "body": [{"keyword": "example"}],
                                       "estimated_cost_usd": .002}))
        with self.assertRaisesRegex(ValueError, "explicit user choice"):
            research(request, self.out, execute=True, ceiling=.01)
        self.assertFalse(self.out.exists())

    def test_budget_rejection_never_posts(self):
        with self.assertRaisesRegex(ValueError, "exceeds confirmed"):
            self.run_collect(confirm_cost_usd=.0035)
        self.assertEqual(self.calls, [])

    def test_ambiguous_post_cannot_be_retried(self):
        def broken(*args, **kwargs):
            raise TimeoutError("ambiguous POST")
        with patch.dict(sys.modules, legends_dataforseo=types.SimpleNamespace(api_request=broken)):
            with self.assertRaises(TimeoutError):
                collect(plan_path=self.plan_path, output_dir=self.out, execute=True, confirm_cost_usd=.01)
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            self.run_collect(confirm_cost_usd=.01)
        self.assertEqual(self.calls, [])

    def test_submission_tampering_blocks_resume(self):
        self.run_collect(confirm_cost_usd=.01)
        next((self.out / "submissions").glob("*.json")).write_text("{}")
        self.calls.clear()
        with self.assertRaisesRegex(ValueError, "missing or changed"):
            self.run_collect(confirm_cost_usd=0)
        self.assertEqual(self.calls, [])


class QueueIdentityTests(unittest.TestCase):
    """D: one unambiguous request-to-provider-task mapping, enforced
    at batch acceptance and reconstructed on every reload. Mirrors
    Astra's executed witness (two synthetic tasks sharing one batch
    receipt through the unmodified queue entry points)."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.out = Path(self.tmp.name) / "out"
        (self.out / "requests").mkdir(parents=True)
        (self.out / "responses").mkdir()
        self.ledger = self.out / "collection-ledger.jsonl"
        self.tasks = []
        for kw, tag in (("alpha gym", "csp_001"), ("beta gym", "csp_002")):
            task = {"keyword": kw, "tag": tag, "priority": 1,
                    "location_coordinate": "38.0000000,-122.0000000,14z"}
            self.tasks.append((task, fingerprint_task(task, POST_ENDPOINT)))
        self.calls = []
        self.ack_ids = ["a1", "b2"]
        self.reorder_ack = False
        self.ack_mutate = None

    def append_event(self, entry):
        with self.ledger.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry) + "\n")

    def events(self):
        if not self.ledger.is_file():
            return []
        return [json.loads(line) for line in self.ledger.read_text().splitlines() if line.strip()]

    def api(self, endpoint, payload=None, **kwargs):
        self.calls.append(endpoint)
        if endpoint == POST_ENDPOINT:
            rows = [{"id": self.ack_ids[i], "status_code": 20100, "cost": .0006,
                     "data": dict(t)}
                    for i, t in enumerate(payload)]
            if self.ack_mutate:
                self.ack_mutate(rows)
            if self.reorder_ack:
                rows = list(reversed(rows))
            return {"status_code": 20000, "cost": round(.0006 * len(rows), 6), "tasks": rows}
        task_id = endpoint.rsplit("/", 1)[1]
        return {"status_code": 20000, "cost": 0, "tasks": [{"id": task_id, "status_code": 40602}]}

    def run_queue(self, submissions=None, get_only=False):
        return process_queue(
            tasks=self.tasks, completed={}, submissions=submissions if submissions is not None else {},
            output=self.out, append_event=self.append_event, api_request=self.api,
            check_plan=lambda: None, budget=1.0, task_cost=.0006, workers=1,
            normalize=lambda env, task: dict(env["tasks"][0]),
            get_only=get_only)

    def get_ids(self):
        return sorted(c.rsplit("/", 1)[1] for c in self.calls if "task_get" in c)

    def test_valid_control_reload_gets_distinct_ids_zero_new_cost(self):
        self.assertAlmostEqual(self.run_queue(), .0012)
        self.calls.clear()
        subs = load_submissions(self.ledger)
        self.assertEqual(self.run_queue(submissions=subs, get_only=True), 0)
        self.assertEqual(self.get_ids(), ["a1", "b2"])

    def test_reordered_valid_acknowledgement_control(self):
        self.reorder_ack = True
        self.assertAlmostEqual(self.run_queue(), .0012)
        subs = load_submissions(self.ledger)
        self.assertEqual({e["task_id"] for e in subs.values()}, {"a1", "b2"})
        by_tag = {e["tag"]: e["task_id"] for e in subs.values()}
        self.assertEqual(by_tag, {"csp_001": "a1", "csp_002": "b2"})

    def test_duplicate_ack_id_refused_before_any_queued_credit(self):
        self.ack_ids = ["a1", "a1"]
        with self.assertRaisesRegex(ValueError, "Ambiguous provider task identity"):
            self.run_queue()
        kinds = [e["event"] for e in self.events()]
        self.assertEqual(kinds, ["reserve", "reserve"])  # preserved, not released
        self.assertEqual(len(list((self.out / "submissions").glob("*.json"))), 2)

    def test_cross_batch_collision_refused(self):
        first, second = self.tasks
        self.ack_ids = ["a1"]
        process_queue(tasks=[first], completed={}, submissions={}, output=self.out,
                      append_event=self.append_event, api_request=self.api,
                      check_plan=lambda: None, budget=1.0, task_cost=.0006, workers=1,
                      normalize=lambda env, task: dict(env["tasks"][0]))
        subs = load_submissions(self.ledger)
        self.ack_ids = ["a1"]  # provider reuses the first batch's ID
        with self.assertRaisesRegex(ValueError, "already assigned"):
            process_queue(tasks=self.tasks, completed={}, submissions=dict(subs), output=self.out,
                          append_event=self.append_event, api_request=self.api,
                          check_plan=lambda: None, budget=1.0, task_cost=.0006, workers=1,
                          normalize=lambda env, task: dict(env["tasks"][0]))
        queued = [e for e in self.events() if e["event"] == "queued"]
        self.assertEqual(len(queued), 1)

    def test_swapped_ledger_ids_refused_on_reload_with_zero_calls(self):
        self.run_queue()
        lines = self.ledger.read_text().splitlines()
        swapped = []
        for line in lines:
            e = json.loads(line)
            if e["event"] == "queued":
                e["task_id"] = {"a1": "b2", "b2": "a1"}[e["task_id"]]
            swapped.append(json.dumps(e))
        self.ledger.write_text("\n".join(swapped) + "\n")
        before = self.ledger.read_bytes()
        with self.assertRaisesRegex(ValueError, "swapped identity"):
            load_submissions(self.ledger)
        self.assertEqual(self.ledger.read_bytes(), before)
        self.assertEqual(self.calls.count(POST_ENDPOINT), 1)  # no new call
        forged = {fp: dict(e) for (t, fp), e in zip(self.tasks, [json.loads(x) for x in swapped if json.loads(x)["event"] == "queued"])}
        with self.assertRaisesRegex(ValueError, "swapped identity"):
            validate_submission_identity(tasks=self.tasks, submissions=forged, output=self.out)

    def test_duplicate_ledger_assignment_refused_on_reload(self):
        self.run_queue()
        ev = self.events()
        for e in ev:
            if e["event"] == "queued":
                e["task_id"] = "a1"
        self.ledger.write_text("".join(json.dumps(e) + "\n" for e in ev))
        with self.assertRaisesRegex(ValueError, "Ambiguous provider task identity"):
            load_submissions(self.ledger)

    def test_conflicting_repeated_queued_event_refused(self):
        self.run_queue()
        extra = dict([e for e in self.events() if e["event"] == "queued"][0])
        extra["task_id"] = "zz9"
        self.append_event(extra)
        with self.assertRaisesRegex(ValueError, "Repeated queue ledger assignment"):
            load_submissions(self.ledger)

    def test_mixed_type_ack_ids_refused_before_any_credit_or_get(self):
        # D2: JSON number 7 and string "7" are one GET path but two
        # typed dict keys; a non-string provider ID must refuse the
        # whole batch before queued credit. The possibly billed POST
        # preserves reservations/receipts; zero GETs may follow.
        self.ack_ids = [7, "7"]
        with self.assertRaisesRegex(ValueError, "invalid provider task ID"):
            self.run_queue()
        self.assertEqual([e["event"] for e in self.events()], ["reserve", "reserve"])
        self.assertEqual(self.calls, [POST_ENDPOINT])
        self.assertEqual(self.get_ids(), [])

    def test_numeric_string_ids_control_preserved(self):
        # D2 neighbor: genuine string IDs that look numeric stay valid
        # and address distinct GET paths.
        self.ack_ids = ["7", "8"]
        self.assertAlmostEqual(self.run_queue(), .0012)
        self.calls.clear()
        subs = load_submissions(self.ledger)
        self.assertEqual(self.run_queue(submissions=subs, get_only=True), 0)
        self.assertEqual(self.get_ids(), ["7", "8"])

    def test_numeric_ledger_and_envelope_ids_refused_on_reload(self):
        # D2 restore: rewriting both the ledger event and its saved
        # envelope row to JSON number 7 (mutually consistent) still
        # refuses on reload -- type identity precedes any matching.
        self.ack_ids = ["7", "b2"]
        self.run_queue()
        ev = self.events()
        for e in ev:
            if e["event"] == "queued" and e["task_id"] == "7":
                e["task_id"] = 7
        self.ledger.write_text("".join(json.dumps(e) + "\n" for e in ev))
        for sub in (self.out / "submissions").glob("*.json"):
            doc = json.loads(sub.read_text())
            for row in doc["tasks"]:
                if row["id"] == "7":
                    row["id"] = 7
            sub.write_text(json.dumps(doc))
            # Keep the ledger envelope binding honest so ONLY the
            # type defect can refuse.
            ev2 = self.events()
            for e in ev2:
                if e["event"] == "queued" and e["request_sha256"] == sub.stem:
                    from study_contract import digest as _digest
                    e["envelope_sha256"] = _digest(sub)
            self.ledger.write_text("".join(json.dumps(e) + "\n" for e in ev2))
        calls_before = list(self.calls)
        with self.assertRaisesRegex(ValueError, "provider task ID"):
            load_submissions(self.ledger)
        self.assertEqual(self.calls, calls_before)

    # ---- D1: completed-response identity and event ordering ----
    def _norm(self, env, task):
        row = dict(env["tasks"][0])
        row.setdefault("data", task)
        row["tag"] = task["tag"]
        row["_actual_cost"] = float(env.get("cost") or row.get("cost") or 0)
        return row

    def _complete(self, idx, env_idx=None, response_idx=None):
        """Append a saved Standard completion for tasks[idx] built
        from tasks[env_idx]'s envelope / tasks[response_idx]'s
        credited response (defaults: its own). Returns the fp."""
        subs = load_submissions(self.ledger)
        task, fp = self.tasks[idx]
        etask, _ = self.tasks[idx if env_idx is None else env_idx]
        rtask, rfp = self.tasks[idx if response_idx is None else response_idx]
        eid = {e["tag"]: e["task_id"] for e in subs.values()}[etask["tag"]]
        envelope = {"status_code": 20000, "cost": 0, "tasks": [
            {"id": eid, "status_code": 20000, "data": etask, "result": []}]}
        raw = self.out / "responses" / f"{fp}.json"
        raw.write_text(json.dumps(envelope))
        renv = {"status_code": 20000, "cost": 0, "tasks": [
            {"id": {e["tag"]: e["task_id"] for e in subs.values()}[rtask["tag"]],
             "status_code": 20000, "data": rtask, "result": []}]}
        response = self._norm(renv, rtask)
        response["_actual_cost"] = subs[rfp]["actual_usd"]
        self.append_event({"event": "response", "request_sha256": fp,
                           "tag": task["tag"], "actual_usd": 0,
                           "submission_cost_usd": subs[fp]["actual_usd"],
                           "envelope_sha256": digest(raw), "response": response})
        return fp

    def _validate_completed(self):
        validate_completed_identity(
            tasks=self.tasks, submissions=load_submissions(self.ledger),
            ledger=self.ledger, output=self.out, normalize=self._norm)

    def test_completed_valid_control_and_queued_only_pending_preserved(self):
        self.run_queue()
        self._complete(0)  # task 2 stays queued-only pending
        self._validate_completed()  # must not raise
        completed, _ = load_ledger(self.ledger)
        self.assertEqual(len(completed), 1)

    def test_completed_other_task_raw_and_ledger_together_refused(self):
        self.run_queue()
        self._complete(0, env_idx=1, response_idx=1)
        with self.assertRaisesRegex(ValueError, "completed"):
            self._validate_completed()

    def test_completed_raw_alone_swapped_refused(self):
        self.run_queue()
        self._complete(0, env_idx=1)
        with self.assertRaisesRegex(ValueError, "completed"):
            self._validate_completed()

    def test_completed_ledger_response_alone_swapped_refused(self):
        self.run_queue()
        self._complete(0, response_idx=1)
        with self.assertRaisesRegex(ValueError, "completed"):
            self._validate_completed()

    def test_completed_response_before_queued_refused(self):
        self.run_queue()
        self._complete(0)
        ev = self.events()
        resp = [e for e in ev if e["event"] == "response"]
        rest = [e for e in ev if e["event"] != "response"]
        first_queued = next(i for i, e in enumerate(rest) if e["event"] == "queued")
        reordered = rest[:first_queued] + resp + rest[first_queued:]
        self.ledger.write_text("".join(json.dumps(e) + "\n" for e in reordered))
        with self.assertRaisesRegex(ValueError, "order"):
            self._validate_completed()

    def test_completed_missing_queued_refused(self):
        self.run_queue()
        fp = self._complete(0)
        ev = [e for e in self.events()
              if not (e["event"] == "queued" and e["request_sha256"] == fp)]
        self.ledger.write_text("".join(json.dumps(e) + "\n" for e in ev))
        with self.assertRaisesRegex(ValueError, "completed"):
            self._validate_completed()

    def test_completed_reciprocal_two_task_swap_refused(self):
        self.run_queue()
        self._complete(0, env_idx=1, response_idx=1)
        self._complete(1, env_idx=0, response_idx=0)
        with self.assertRaisesRegex(ValueError, "completed"):
            self._validate_completed()

    def _complete_with_data(self, data, tasks=None):
        subs = load_submissions(self.ledger)
        task, fp = (tasks or self.tasks)[0]
        envelope = {"status_code": 20000, "cost": 0, "tasks": [
            {"id": subs[fp]["task_id"], "status_code": 20000,
             "data": data, "result": []}]}
        raw = self.out / "responses" / f"{fp}.json"
        raw.write_text(json.dumps(envelope))
        response = self._norm(envelope, task)
        response["_actual_cost"] = subs[fp]["actual_usd"]
        self.append_event({"event": "response", "request_sha256": fp,
                           "tag": task["tag"], "actual_usd": 0,
                           "submission_cost_usd": subs[fp]["actual_usd"],
                           "envelope_sha256": digest(raw), "response": response})

    def test_completed_absent_task_data_refused(self):
        self.run_queue()
        task = self.tasks[0][0]
        self._complete_with_data(None)
        with self.assertRaisesRegex(ValueError, "no request identity"):
            self._validate_completed()

    def test_completed_nonobject_task_data_refused(self):
        self.run_queue()
        self._complete_with_data("not-an-object")
        with self.assertRaisesRegex(ValueError, "no request identity"):
            self._validate_completed()

    def test_completed_conflicting_coordinate_refused(self):
        self.run_queue()
        task = dict(self.tasks[0][0])
        bad = {**task, "location_coordinate": "39.0000000,-122.0000000,14z"}
        self._complete_with_data(bad)
        with self.assertRaisesRegex(ValueError, "location_coordinate"):
            self._validate_completed()

    def test_ack_conflicting_point_zero_queued_credit(self):
        def mutate(rows):
            rows[0]["data"]["location_coordinate"] = "47.0000000,-122.0000000,14z"
        self.ack_mutate = mutate
        with self.assertRaisesRegex(ValueError, "zero queued credit"):
            self.run_queue()
        kinds = [e["event"] for e in self.events()]
        self.assertEqual(kinds, ["reserve", "reserve"])
        self.assertEqual(len(list((self.out / "submissions").glob("*.json"))), 2)
        self.assertEqual(self.get_ids(), [])

    def test_reload_ack_conflicting_point_refused_zero_calls(self):
        self.run_queue()
        for sub in (self.out / "submissions").glob("*.json"):
            env = json.loads(sub.read_text())
            env["tasks"][0]["data"]["location_coordinate"] = "47.0000000,-122.0000000,14z"
            sub.write_text(json.dumps(env))
        events = self.events()
        for e in events:
            if e["event"] == "queued":
                e["envelope_sha256"] = digest(
                    self.out / "submissions" / f"{e['request_sha256']}.json")
        self.ledger.write_text("".join(json.dumps(e) + "\n" for e in events))
        subs = load_submissions(self.ledger)
        self.calls.clear()
        with self.assertRaisesRegex(ValueError, "location_coordinate"):
            self.run_queue(submissions=subs, get_only=True)
        self.assertEqual(self.calls, [])

    def _rich_tasks(self, suffix, **over):
        tasks = []
        for kw, tag in (("alpha gym", "csp_001"), ("beta gym", "csp_002")):
            task = {"keyword": kw, "tag": tag,
                    "location_coordinate": "38.0000000,-122.0000000,14z",
                    "device": "desktop", "language_code": "en", "depth": 20}
            task.update(over)
            tasks.append((task, fingerprint_task(task, POST_ENDPOINT)))
        self.tasks = tasks
        self.run_queue()
        return tasks

    def test_completion_echo_os_ios_on_desktop_refused(self):
        tasks = self._rich_tasks("os")
        data = {**tasks[0][0], "os": "ios"}
        self._complete_with_data(data, tasks)
        with self.assertRaisesRegex(ValueError, "desktop device"):
            self._validate_completed()

    def test_completion_echo_language_and_depth_refused(self):
        for field, bad in (("language_code", "fr"), ("depth", 10)):
            with self.subTest(field=field):
                self.setUp()
                tasks = self._rich_tasks(field)
                self._complete_with_data({**tasks[0][0], field: bad}, tasks)
                with self.assertRaisesRegex(ValueError, field):
                    self._validate_completed()

    def test_completion_coordinate_appended_component_refused(self):
        tasks = self._rich_tasks("coord")
        data = {**tasks[0][0],
                "location_coordinate": "38.0000000,-122.0000000,14z,extra"}
        self._complete_with_data(data, tasks)
        with self.assertRaisesRegex(ValueError, "not a valid point"):
            self._validate_completed()

    def test_completion_sparse_and_explicit_os_neighbors(self):
        tasks = self._rich_tasks("sparse")
        self._complete_with_data({"keyword": tasks[0][0]["keyword"],
                                  "tag": tasks[0][0]["tag"]}, tasks)
        self._validate_completed()  # sparse neighbor: must not raise
        self.setUp()
        tasks = self._rich_tasks("explicit", device="mobile", os="android")
        self._complete_with_data({**tasks[0][0], "os": "ios"}, tasks)
        with self.assertRaisesRegex(ValueError, "os conflicts"):
            self._validate_completed()

    def test_get_returning_other_request_refused_before_credit(self):
        self.run_queue()
        subs = load_submissions(self.ledger)
        def lying_get(endpoint, payload=None, **kwargs):
            task_id = endpoint.rsplit("/", 1)[1]
            return {"status_code": 20000, "cost": 0, "tasks": [
                {"id": task_id, "status_code": 20000,
                 "data": {"keyword": "unrelated", "tag": "csp_999"}, "result": []}]}
        with self.assertRaisesRegex(ValueError, "does not match the exact saved request"):
            process_queue(tasks=self.tasks, completed={}, submissions=dict(subs), output=self.out,
                          append_event=self.append_event, api_request=lying_get,
                          check_plan=lambda: None, budget=1.0, task_cost=.0006, workers=1,
                          normalize=lambda env, task: dict(env["tasks"][0]), get_only=True)
        self.assertFalse([e for e in self.events() if e["event"] == "response"])


if __name__ == "__main__":
    unittest.main()
