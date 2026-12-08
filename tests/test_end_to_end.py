"""End-to-end integration tests for CLI, HTTP server, and orchestrator."""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from tailor_fit_ab.cli import main as cli_main
from tailor_fit_ab.pipeline import TailorFitOrchestrator
from tailor_fit_ab.server import create_server


class TestTailorFitEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "e2e.sqlite3"
        self.export_dir = Path(self.tmp_dir.name) / "exports"
        self.project_root = Path(__file__).resolve().parents[1]
        self.config_dir = self.project_root / "configs"
        self.sample_dir = self.project_root / "sample_data"

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def _run_cli(self, args: list[str]) -> dict:
        buf = io.StringIO()
        full_args = [
            "--db-path",
            str(self.db_path),
            "--config-dir",
            str(self.config_dir),
            "--sample-dir",
            str(self.sample_dir),
            "--export-dir",
            str(self.export_dir),
            *args,
        ]
        with redirect_stdout(buf):
            code = cli_main(full_args)
        self.assertEqual(code, 0)
        return json.loads(buf.getvalue())

    def test_cli_demo_and_degraded_subcommands(self) -> None:
        demo_out = self._run_cli(["demo"])
        self.assertEqual(demo_out["status"], "ok")
        self.assertTrue(demo_out["ledger_chain"]["valid"])
        self.assertTrue(demo_out["probe_audit"]["passed"])
        self.assertTrue(Path(demo_out["export_receipt"]["output_path"]).is_file())

        deg_out = self._run_cli(["degraded"])
        self.assertEqual(deg_out["status"], "degraded_cases_verified")
        self.assertTrue(deg_out["srm_skew_alert"]["is_srm_alert"])
        self.assertTrue(deg_out["zero_variance_telemetry"]["zero_variance_guarded"])
        self.assertEqual(deg_out["empty_cohort_uplift"]["status_code"], "EMPTY_COHORT")
        self.assertEqual(deg_out["all_negative_uplift"]["status_code"], "ALL_NEGATIVE_BUCKET")
        self.assertTrue(deg_out["ood_and_rate_breaker_trip"]["certificate"]["tripped"])
        self.assertTrue(deg_out["order_invariant_match"])

    def test_cli_assign_breaker_eval_subcommands(self) -> None:
        assign_out = self._run_cli(
            [
                "assign",
                "--order-id",
                "ORD-CLI-88",
                "--fitter-id",
                "FTR-SH-019",
                "--chest-cm",
                "102.0",
                "--waist-cm",
                "86.0",
            ]
        )
        self.assertEqual(assign_out["ticket"]["order_id"], "ORD-CLI-88")

        brk_out = self._run_cli(
            [
                "breaker",
                "--order-id",
                "ORD-CLI-88",
                "--alteration-rate",
                "0.15",
            ]
        )
        self.assertTrue(brk_out["certificate"]["tripped"])
        self.assertEqual(brk_out["certificate"]["effective_block"], "baseline_bespoke_block")

        eval_out = self._run_cli(["eval", "--cohort-key", "healthy"])
        self.assertEqual(eval_out["status_code"], "UPLIFT_PASSED")

    def test_http_server_routes_and_error_handling(self) -> None:
        orch = TailorFitOrchestrator(
            db_path=self.db_path,
            config_dir=self.config_dir,
            sample_dir=self.sample_dir,
            export_dir=self.export_dir,
        )
        server = create_server(host="127.0.0.1", port=0, orchestrator=orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "healthy")

            with urlopen(f"http://127.0.0.1:{port}/routes", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                routes = json.loads(resp.read().decode("utf-8"))
                paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/tailor/pipeline/run", paths)

            req_ok = Request(
                f"http://127.0.0.1:{port}/api/tailor/pipeline/run",
                data=json.dumps(
                    {
                        "order_id": "ORD-HTTP-1",
                        "fitter_id": "FTR-SH-019",
                        "timestamp": "2026-12-06T10:00:00Z",
                        "chest_cm": "102.0",
                        "waist_cm": "86.0",
                        "alteration_rate": 0.04,
                        "risk_logits": [11.0, -1.5, -2.5],
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(req_ok, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                pipe_res = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(pipe_res["order_id"], "ORD-HTTP-1")

            req_bad = Request(
                f"http://127.0.0.1:{port}/api/tailor/route/assign",
                data=b"{bad-json",
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(HTTPError) as ctx:
                urlopen(req_bad, timeout=3)
            self.assertEqual(ctx.exception.code, 400)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_http_registry_mutation_and_stale_conflict(self) -> None:
        orch = TailorFitOrchestrator(
            db_path=self.db_path,
            config_dir=self.config_dir,
            sample_dir=self.sample_dir,
            export_dir=self.export_dir,
        )
        server = create_server(host="127.0.0.1", port=0, orchestrator=orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            mut_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/registry/mutate",
                data=json.dumps(
                    {
                        "exp_id": "EXP_SAVILE_ARMHOLE_V2",
                        "action": "TRIP",
                        "expected_rev": 1,
                        "actor": "http_guard",
                        "reason": "e2e_trip",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(mut_req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                receipt = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(receipt["new_rev"], 2)

            stale_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/registry/mutate",
                data=json.dumps(
                    {
                        "exp_id": "EXP_SAVILE_ARMHOLE_V2",
                        "action": "ROLLOUT",
                        "expected_rev": 1,
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(HTTPError) as ctx:
                urlopen(stale_req, timeout=3)
            self.assertEqual(ctx.exception.code, 409)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_http_snapshot_and_probe_endpoints(self) -> None:
        orch = TailorFitOrchestrator(
            db_path=self.db_path,
            config_dir=self.config_dir,
            sample_dir=self.sample_dir,
            export_dir=self.export_dir,
        )
        orch.run_demo_workflow()
        server = create_server(host="127.0.0.1", port=0, orchestrator=orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            snap_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/ledger/snapshot",
                data=json.dumps({"filename": "http_export.json"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(snap_req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                snap = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(snap["atomic_verified"])
                self.assertTrue(Path(snap["output_path"]).is_file())

            probe_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/probe/audit",
                data=json.dumps({"num_requests": 200}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(probe_req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                probe_res = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(probe_res["passed"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_orchestrator_cache_invalidation_flow(self) -> None:
        orch = TailorFitOrchestrator(
            db_path=self.db_path,
            config_dir=self.config_dir,
            sample_dir=self.sample_dir,
            export_dir=self.export_dir,
        )
        old_hash = orch.active_config_hash()
        orch.assign_fitting_request(
            {
                "order_id": "ORD-FLOW-1",
                "fitter_id": "FTR-SH-019",
                "timestamp": "2026-12-06T12:00:00Z",
                "chest_cm": 100.0,
                "waist_cm": 85.0,
            }
        )
        receipt = orch.transition_experiment(
            {
                "exp_id": "EXP_SAVILE_ARMHOLE_V2",
                "action": "TRIP",
                "expected_rev": 1,
                "reason": "flow_test",
            }
        )
        self.assertNotEqual(receipt["new_config_hash"], old_hash)
        self.assertEqual(len(receipt["invalidated_caches"]), 3)


class TestScaleupEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "scaleup_e2e.sqlite3"
        self.export_dir = Path(self.tmp_dir.name) / "exports"
        self.project_root = Path(__file__).resolve().parents[1]
        self.config_dir = self.project_root / "configs"
        self.sample_dir = self.project_root / "sample_data"

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def _build_orchestrator(self) -> TailorFitOrchestrator:
        return TailorFitOrchestrator(
            db_path=self.db_path,
            config_dir=self.config_dir,
            sample_dir=self.sample_dir,
            export_dir=self.export_dir,
        )

    def _seed_healthy_evidence(self, orch: TailorFitOrchestrator, exp_id: str) -> None:
        for seq in range(1, 34):
            event_type = "ALTERATION" if seq in (3, 17) else "CLOSED_CLEAN"
            orch.ingest_alteration_evidence(
                {
                    "exp_id": exp_id,
                    "order_id": f"ORD-E2E-{seq:03d}",
                    "event_type": event_type,
                    "detail": "e2e_evidence",
                    "cutoff_utc": "2026-12-08T12:00:00Z",
                }
            )
        orch.ingest_alteration_evidence(
            {
                "exp_id": exp_id,
                "order_id": "ORD-E2E-034",
                "event_type": "PENDING",
                "cutoff_utc": "2026-12-08T12:00:00Z",
            }
        )

    def test_cli_scaleup_demo_subcommand(self) -> None:
        buf = io.StringIO()
        full_args = [
            "--db-path",
            str(self.db_path),
            "--config-dir",
            str(self.config_dir),
            "--sample-dir",
            str(self.sample_dir),
            "--export-dir",
            str(self.export_dir),
            "scaleup",
            "--action",
            "demo",
        ]
        with redirect_stdout(buf):
            code = cli_main(full_args)
        self.assertEqual(code, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["status"], "scaleup_workflow_verified")
        first = out["first_scaleup_decision"]
        self.assertEqual(first["decision_code"], "SCALE_UP_APPROVED")
        self.assertTrue(first["reusable"])
        self.assertEqual(first["recommended_trial_quota"], 50)
        # Version and order basis are both captured on the decision.
        self.assertEqual(first["experiment_rev_no"], 1)
        self.assertTrue(first["config_hash"])
        self.assertEqual(len(first["evidence_orders"]), 35)
        # Retry never duplicated the order evidence.
        self.assertEqual(out["retry_receipt"]["ingest_action"], "RETRY_DEDUPED")
        # Late withdrawal invalidated the decision that cited the order.
        withdrawn_ids = out["late_withdrawal_receipt"]["invalidated_decision_ids"]
        self.assertEqual(withdrawn_ids, [first["decision_id"]])
        self.assertFalse(out["readback_after_withdrawal"]["reusable"])
        self.assertEqual(
            out["readback_after_withdrawal"]["invalidation_trigger"],
            "LATE_WITHDRAWAL",
        )
        # Hold scenario keeps quota unchanged.
        self.assertEqual(
            out["hold_decision"]["decision_code"], "HOLD_INSUFFICIENT_EVIDENCE"
        )
        # Rollback batch-invalidated the hold experiment's decision in one txn.
        self.assertEqual(
            out["rollback_receipt"]["invalidated_scaleup_decisions"],
            [out["hold_decision"]["decision_id"]],
        )

    def test_http_scaleup_flow_withdrawal_and_rollback_conflict(self) -> None:
        orch = self._build_orchestrator()
        exp_id = "EXP_SAVILE_ARMHOLE_V2"
        self._seed_healthy_evidence(orch, exp_id)
        server = create_server(host="127.0.0.1", port=0, orchestrator=orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            # Evidence listing endpoint.
            with urlopen(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/evidence?exp_id={exp_id}",
                timeout=3,
            ) as resp:
                self.assertEqual(resp.status, 200)
                listing = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(listing["count"], 34)

            # Idempotent retry over HTTP must not add a second row.
            retry_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/evidence",
                data=json.dumps(
                    {
                        "exp_id": exp_id,
                        "order_id": "ORD-E2E-003",
                        "event_type": "ALTERATION",
                        "detail": "http_retry",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(retry_req, timeout=3) as resp:
                retry_out = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(retry_out["ingest_action"], "RETRY_DEDUPED")
                self.assertEqual(retry_out["retry_count"], 1)
            with urlopen(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/evidence?exp_id={exp_id}",
                timeout=3,
            ) as resp:
                self.assertEqual(json.loads(resp.read().decode("utf-8"))["count"], 34)

            # Cut-off decision.
            decide_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/decide",
                data=json.dumps(
                    {
                        "exp_id": exp_id,
                        "cutoff_utc": "2026-12-08T12:00:00Z",
                        "current_trial_quota": 40,
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(decide_req, timeout=3) as resp:
                decision = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(decision["decision_code"], "SCALE_UP_APPROVED")
            self.assertEqual(decision["recommended_trial_quota"], 50)
            decision_id = decision["decision_id"]

            # Readback exposes the frozen experiment version and order basis.
            with urlopen(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/decision?decision_id={decision_id}",
                timeout=3,
            ) as resp:
                readback = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(readback["experiment_rev_no"], 1)
            self.assertEqual(readback["active_block"], "BLK_HIGH_ARMHOLE_SLIM")
            self.assertEqual(len(readback["evidence_orders"]), 34)

            # Late withdrawal over HTTP retracts the decision.
            withdrawal_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/evidence",
                data=json.dumps(
                    {
                        "exp_id": exp_id,
                        "order_id": "ORD-E2E-017",
                        "event_type": "WITHDRAWAL",
                        "detail": "http_late_withdrawal",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(withdrawal_req, timeout=3) as resp:
                withdrawal = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(withdrawal["invalidated_decision_ids"], [decision_id])

            with urlopen(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/decision?decision_id={decision_id}",
                timeout=3,
            ) as resp:
                after = json.loads(resp.read().decode("utf-8"))
            self.assertFalse(after["reusable"])
            self.assertEqual(after["invalidation_trigger"], "LATE_WITHDRAWAL")

            # A report on a withdrawn order is a 409 conflict.
            bad_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/evidence",
                data=json.dumps(
                    {
                        "exp_id": exp_id,
                        "order_id": "ORD-E2E-017",
                        "event_type": "ALTERATION",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(HTTPError) as ctx:
                urlopen(bad_req, timeout=3)
            self.assertEqual(ctx.exception.code, 409)

            # Rollback: decision on the pulled version can never be (re)created.
            rollback_req = Request(
                f"http://127.0.0.1:{port}/api/tailor/registry/mutate",
                data=json.dumps(
                    {
                        "exp_id": exp_id,
                        "action": "ROLLBACK",
                        "expected_rev": 1,
                        "reason": "e2e_pull",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(rollback_req, timeout=3) as resp:
                rollback = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(rollback["new_status"], "ROLLED_BACK")

            decide_again = Request(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/decide",
                data=json.dumps(
                    {
                        "exp_id": exp_id,
                        "cutoff_utc": "2026-12-09T12:00:00Z",
                        "current_trial_quota": 40,
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(HTTPError) as ctx:
                urlopen(decide_again, timeout=3)
            self.assertEqual(ctx.exception.code, 409)
            payload = json.loads(ctx.exception.read().decode("utf-8"))
            self.assertEqual(payload["code"], "ExperimentNotActiveError")

            # Listing endpoint still returns the historical, now-invalid decision.
            with urlopen(
                f"http://127.0.0.1:{port}/api/tailor/scaleup/decisions?exp_id={exp_id}",
                timeout=3,
            ) as resp:
                listing = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(listing["count"], 1)
            self.assertFalse(listing["decisions"][0]["reusable"])
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
