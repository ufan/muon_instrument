#!/usr/bin/env python3
"""M6 verification for nanobind GIL-safe muon_sdk Python bindings (ADR-023 §4, instrument:FR-009)."""

from __future__ import annotations

import gc
import json
import os
import shutil
import tempfile
import threading
import time
import unittest

import muon_sdk


class TestMuonPythonSdk(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.mkdtemp(prefix=f"muon_py_sdk_{os.getpid()}_")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_abi_and_inproc_instrument_and_domain_clients(self) -> None:
        self.assertEqual(muon_sdk.abi_version(), muon_sdk.ABI_VERSION)

        cfg = muon_sdk.InstrumentRuntimeConfig()
        cfg.station_id = "py-sdk-lab-bench"
        cfg.deployment_profile = "lab"
        cfg.conditions_dir = os.path.join(self.tmp_dir, "cond")
        cfg.daq_output_dir = os.path.join(self.tmp_dir, "daq")
        cfg.synthetic_rate_hz = 120.0
        cfg.enable_hv_controller = True
        cfg.bench_hv_limit_v = 950.0

        with muon_sdk.InstrumentRuntime(cfg) as rt:
            self.assertTrue(rt.is_running)
            self.assertTrue(rt.rpc_endpoint.startswith("inproc://"))
            self.assertTrue(rt.can_close_safely().can_close_safely)

            sess = rt.create_client_session()
            ic = muon_sdk.InstrumentClient(sess)
            ic.start()

            st = json.loads(ic.get_status_json())
            self.assertEqual(st["identity"]["instance_id"], "py-sdk-lab-bench")
            self.assertEqual(len(json.loads(ic.list_actions_json())["actions"]), 22)

            # Exercise real InstrumentCore RPCs that were previously NOT_IMPLEMENTED in SDK!
            recipes = ic.list_recipes()["recipes"]
            self.assertGreaterEqual(len(recipes), 4)
            first_recipe_id = recipes[0]["recipe_id"]

            auth = json.loads(
                ic.request_authority(
                    kind="AUTHORITY_KIND_OPERATOR",
                    principal="pytest-operator",
                    ttl_seconds=120,
                    reason="py_sdk_m6_test",
                )
            )
            self.assertTrue(auth.get("granted", False), auth)
            self.assertTrue(len(ic.authority_token) > 0)

            hv_cli = muon_sdk.DomainClient(sess, "hv")
            hv_cli.set_authority_token(ic.authority_token)
            hv_resp = json.loads(
                hv_cli.set_hv_channel("mesh_top", 780.0, True, reason="py_hv_energize")
            )
            self.assertTrue(hv_resp.get("accepted", False), hv_resp)
            chk = rt.can_close_safely()
            self.assertFalse(chk.can_close_safely)
            self.assertTrue(chk.hv_energized)

            off_resp = json.loads(hv_cli.ramp_all_hv_off(reason="py_hv_off"))
            self.assertTrue(off_resp.get("accepted", False), off_resp)
            self.assertTrue(rt.can_close_safely().can_close_safely)

            start_rec = json.loads(ic.start_recipe(first_recipe_id, reason="py_start_rec"))
            self.assertTrue(start_rec.get("accepted", False), start_rec)
            stop_rec = json.loads(ic.stop_recipe(reason="py_stop_rec"))
            self.assertTrue(stop_rec.get("accepted", False), stop_rec)

            preempt = json.loads(ic.safety_preempt(reason="py_emergency_test"))
            self.assertTrue(preempt.get("accepted", False), preempt)
            ack = json.loads(ic.safety_ack(reason="py_ack_safety"))
            self.assertTrue(ack.get("accepted", False), ack)

            journal = json.loads(ic.query_journal_json(limit=20))
            self.assertGreaterEqual(len(journal.get("entries", [])), 3)

            rel = json.loads(ic.release_authority(reason="py_done"))
            self.assertTrue(rel.get("released", False), rel)
            ic.stop()

    def test_daq_only_profile_and_gil_deadlock_stress(self) -> None:
        cfg = muon_sdk.InstrumentRuntimeConfig()
        cfg.station_id = "py-daq-only-bench"
        cfg.deployment_profile = "daq_only"
        cfg.conditions_dir = os.path.join(self.tmp_dir, "cond_daq")
        cfg.daq_output_dir = os.path.join(self.tmp_dir, "daq_out")
        cfg.synthetic_rate_hz = 200.0
        cfg.enable_hv_controller = False

        with muon_sdk.InstrumentRuntime(cfg) as rt:
            rt.start_run("py-stress-run", "cosmic")
            wakeups = 0
            samples = 0
            lock = threading.Lock()

            # Concurrently create, subscribe, drain, unsubscribe, stop, and GC sessions across
            # multiple Python threads while background ZMQ publishers emit high-rate status/metrics
            # to prove zero GIL vs C++ mutex AB-BA deadlock.
            errors: list[BaseException] = []

            def worker(tid: int) -> None:
                nonlocal wakeups, samples
                try:
                    for _ in range(12):
                        s = rt.create_client_session()
                        ev = threading.Event()

                        def on_wake() -> None:
                            nonlocal wakeups
                            with lock:
                                wakeups += 1
                            ev.set()

                        def on_topic(sample: muon_sdk.RawTopicSample) -> None:
                            nonlocal samples
                            if sample.topic and len(sample.proto_bytes) >= 0:
                                with lock:
                                    samples += 1

                        s.set_wakeup_notifier(on_wake)
                        sid1 = s.subscribe("daq/", on_topic, True)
                        sid2 = s.subscribe("instrument/", on_topic, False)
                        s.start()
                        ev.wait(timeout=0.05)
                        s.drain_pending_callbacks(32)
                        _ = s.call_rpc_json("instrument", "GetStatus", "{}")
                        if tid % 2 == 0:
                            s.unsubscribe(sid1)
                            s.unsubscribe(sid2)
                            s.stop()
                        del s
                    gc.collect()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=15.0)
                self.assertFalse(t.is_alive(), "GIL deadlock detected in worker thread!")

            self.assertEqual(errors, [])
            self.assertGreater(wakeups + samples, 0)
            rt.stop_run()


if __name__ == "__main__":
    unittest.main()
