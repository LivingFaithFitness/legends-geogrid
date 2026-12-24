import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from competitive_collect import adapt_plan, collect, fingerprint_task, load_ledger
from competitive_queue import POST_ENDPOINT, load_submissions, process_queue, validate_submission_identity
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
            rows = [{"id": self.ack_ids[i], "status_code": 20100, "cost": .0006, "data": t}
                    for i, t in enumerate(payload)]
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

    def test_get_returning_other_request_refused_before_credit(self):
        self.run_queue()
        subs = load_submissions(self.ledger)
        def lying_get(endpoint, payload=None, **kwargs):
            task_id = endpoint.rsplit("/", 1)[1]
            return {"status_code": 20000, "cost": 0, "tasks": [
                {"id": task_id, "status_code": 20000,
                 "data": {"keyword": "unrelated", "tag": "csp_999"}, "result": []}]}
        with self.assertRaisesRegex(ValueError, "different request"):
            process_queue(tasks=self.tasks, completed={}, submissions=dict(subs), output=self.out,
                          append_event=self.append_event, api_request=lying_get,
                          check_plan=lambda: None, budget=1.0, task_cost=.0006, workers=1,
                          normalize=lambda env, task: dict(env["tasks"][0]), get_only=True)
        self.assertFalse([e for e in self.events() if e["event"] == "response"])


if __name__ == "__main__":
    unittest.main()
