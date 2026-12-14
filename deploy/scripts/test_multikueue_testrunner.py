#!/usr/bin/env python3
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for MultiKueue scenario config, loader, offline metrics fallback, and testrunner dry-run."""

from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
from typing import Any
import unittest
from unittest import mock

import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber.constants import (
    DEFAULT_MULTIKUEUE_GC_INTERVAL_SEC,
    DEFAULT_MULTIKUEUE_WORKER_LOST_TIMEOUT_SEC,
)
from chamber.lifecycle import ChamberManager
from chamber.manifests import (
    parse_kueue_configuration_payload,
    patch_kueue_multikueue_config,
    resolve_multikueue_config,
)
from chamber.multikueue import MultiKueueFederation  # noqa: E402
from metrics.multikueue import (  # noqa: E402
    ChamberMetricsPayload,
    MultiKueueMetricsBundle,
    WorkerTarget,
    collect_multikueue_metrics,
    compute_multikueue_report,
)
from metrics.prometheus import PrometheusClient  # noqa: E402
from runner import multikueue_replay  # noqa: E402
from runner.controller_config import resolve_chamber_controller_config  # noqa: E402
from runner.loader import (  # noqa: E402
    InitialPodSpec,
    InitialWorkloadPodGroup,
    ScheduledInfraEvent,
    ScheduledWorkflowDeletion,
    ScheduledWorkflowItem,
    load_scenario_bundle,
)
from runner.multikueue_bootstrap import (  # noqa: E402
    FederationT0State,
    _PairedT0BootstrapResult,
    _T0Link,
    _build_mgr_t0_parent,
    _build_pod_set_assignments,
    _build_worker_t0_parent,
    _clear_chamber_objects_https,
    _format_request_quantities,
    _iwl_is_finite,
    _match_pod_placements_for_podsets,
    _normalize_kueue_pod_gates,
    _pin_parent_manifest_to_hosts,
    _pod_belongs_to_parent,
    _sync_pod_service_account_mounts,
    _t0_placement_hosts,
    _wait_for_worker_adoption,
    release_t0_pod_completion_hold,
    restore_pod_complete_stages,
    setup_and_activate_federation,
)
from runner.multikueue_loader import (  # noqa: E402
    MANAGEMENT_CLUSTER_KEY,
    InitialMultiKueueWorkloadLink,
    _match_initial_links,
    ensure_multikueue_cluster_kubeconfig,
    is_multikueue_scenario_dir,
    load_multikueue_scenario_bundle,
    plan_multikueue_chambers,
)
from runner.multikueue_replay import (  # noqa: E402
    CLUSTER_OUTAGE_ANNOTATION,
    VANISHED_WORKLOAD_GRACE_SEC,
    _ClusterProgress,
    _MultiKueueReplaySession,
    _hot_swap_reused_chambers_kueue_image,
    _namespace_explicitly_set,
    _poll_workloads_detailed,
    _replayed_initial_deployments,
    _report_metrics,
    _restore_simulated_outage_workers,
    _simulate_worker_cluster_outage,
    _strip_post_t0_template_holds_on_worker,
)
from runner.replay import (  # noqa: E402
    T0_COMPLETION_HOLD_ANNOTATION,
    ReplayResult,
    _delete_rest_path,
    plan_creation_batch,
)
from runner.scraper_proc import (  # noqa: E402
    HASH_SALT_ENV,
    ClusterScraper,
    shared_hash_salt_env,
    start_cluster_scraper,
    stop_cluster_scrapers,
    wait_for_scraper_t0_barrier,
)
import testrunner  # noqa: E402


_SCRUBBED_ENV_KEYS: tuple[str, ...] = (
    "LOCAL_PROMETHEUS_PORT",
    "LOCAL_APISERVER_PORT",
    "LOCAL_REGISTRY_PORT",
    "KUBECONFIG_OUT",
    "PROMETHEUS_SCRAPE_INTERVAL",
    "FAIR_SHARING",
    "FAIR_SHARING_STRATEGIES",
    "AFS_USAGE_HALF_LIFE",
    "AFS_SAMPLING_INTERVAL",
    "AFS_RESOURCE_WEIGHTS",
    "NAMESPACE",
    "WORKLOAD_NAMESPACE",
    "MULTIKUEUE_NAMESPACE_PREFIX",
    "MANAGER_NAMESPACE",
    "WORKER_NAMESPACES",
    "WORKER_CLUSTER_NAMES",
    "QUEUEING_MODE",
    "QUEUEING_STRATEGY",
    "CLEANUP",
    "CLEANUP_WORKLOADS",
    "NO_CLEANUP",
    "DRY_RUN",
    "PAUSE_IMAGE",
    "REGISTRY_MEMORY_LIMIT",
    "KUEUE_IMAGE",
    "MANAGER_KUEUE_IMAGE",
    "WORKER_KUEUE_IMAGE",
    "KUEUE_BUILD_DIR",
    "KUEUE_FEATURE_GATES",
    "SCENARIO_DIR",
    "INFRA_PODS_NAMESPACE",
    "SCRAPE_OUTPUT_DIR",
    "CLUSTER_SCRAPER_INTERVAL",
    "CLUSTER_SCRAPER_BIN",
    "KUEUE_OPTIMIZER_HASH_SALT",
    "KUEUE_OPTIMIZER_READY_FILE",
)


class _ScrubbedEnvTestCase(unittest.TestCase):
    """Base TestCase isolating unit tests from host chamber/runner environment variables."""

    def setUp(self) -> None:
        super().setUp()
        env_patch = mock.patch.dict(os.environ, clear=False)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        for key in _SCRUBBED_ENV_KEYS:
            os.environ.pop(key, None)


def _ts(offset_sec: float) -> str:
    sec = int(offset_sec)
    return f"2026-07-01T00:00:{sec:02d}Z"


class MultiKueueConfigUnitTests(_ScrubbedEnvTestCase):
    def test_resolve_and_patch_multikueue_config_with_speedup(self) -> None:
        raw_doc = {
            "apiVersion": "config.kueue.x-k8s.io/v1beta2",
            "kind": "Configuration",
            "multiKueue": {
                "workerLostTimeout": "20s",
                "gcInterval": "4s",
                "origin": "mk-origin",
                "dispatcherName": "kueue.x-k8s.io/multikueue-dispatcher",
            },
        }
        parsed = parse_kueue_configuration_payload(raw_doc, source_desc="test cfg")
        self.assertIsNotNone(parsed.multikueue_raw)
        resolved = resolve_multikueue_config(
            scenario_multikueue=parsed.multikueue_raw,
            speedup=4.0,
        )
        self.assertTrue(resolved.configured)
        self.assertAlmostEqual(resolved.effective_worker_lost_timeout_sec or 0.0, 5.0)
        self.assertAlmostEqual(resolved.effective_gc_interval_sec or 0.0, 1.0)
        self.assertEqual(resolved.origin, "mk-origin")
        self.assertEqual(resolved.dispatcher_name, "kueue.x-k8s.io/multikueue-dispatcher")

        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp) / "config"
            cfg_dir.mkdir(parents=True)
            cfg_yaml = cfg_dir / "controller_manager_config.yaml"
            cfg_yaml.write_text(
                "apiVersion: config.kueue.x-k8s.io/v1beta2\nkind: Configuration\nhealth:\n  healthProbeBindAddress: :8081\n",
                encoding="utf-8",
            )
            patch_kueue_multikueue_config(Path(tmp), resolved)
            txt = cfg_yaml.read_text(encoding="utf-8")
            self.assertIn("multiKueue:", txt)
            self.assertIn("workerLostTimeout: 5s", txt)
            self.assertIn("gcInterval: 1s", txt)
            self.assertIn("origin: mk-origin", txt)
            self.assertIn("dispatcherName: kueue.x-k8s.io/multikueue-dispatcher", txt)

        # CLI overrides take precedence over scenario values.
        cli_ovr = resolve_multikueue_config(
            scenario_multikueue=parsed.multikueue_raw,
            raw_worker_lost_timeout="12s",
            raw_gc_interval="0s",
            speedup=2.0,
        )
        self.assertAlmostEqual(cli_ovr.effective_worker_lost_timeout_sec or 0.0, 6.0)
        self.assertEqual(cli_ovr.effective_gc_interval_sec, 0.0)
        self.assertGreater(DEFAULT_MULTIKUEUE_WORKER_LOST_TIMEOUT_SEC, DEFAULT_MULTIKUEUE_GC_INTERVAL_SEC)


class MultiKueueLoaderAndMetricsUnitTests(_ScrubbedEnvTestCase):
    @staticmethod
    def _write_minimal_mk_dir(root: Path) -> None:
        mgr = root / "management"
        w1 = root / "worker-01"
        w2 = root / "worker-02"
        for d in (mgr, w1, w2):
            d.mkdir(parents=True)

        mgr_inf = [
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "team"}},
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ResourceFlavor",
                    "metadata": {"name": "default-flavor"},
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "MultiKueueCluster",
                    "metadata": {"name": "worker-01"},
                    "spec": {"clusterSource": {"kubeConfig": {"location": "custom-w1-sec", "locationType": "Secret"}}},
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "MultiKueueCluster",
                    "metadata": {"name": "worker-02"},
                    "spec": {"clusterSource": {"kubeConfig": {"location": "custom-w2-sec", "locationType": "Secret"}}},
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "MultiKueueConfig",
                    "metadata": {"name": "mk-cfg"},
                    "spec": {"clusters": ["worker-01", "worker-02"]},
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "AdmissionCheck",
                    "metadata": {"name": "mk-ac"},
                    "spec": {
                        "controllerName": "kueue.x-k8s.io/multikueue",
                        "parameters": {"apiGroup": "kueue.x-k8s.io", "kind": "MultiKueueConfig", "name": "mk-cfg"},
                    },
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "ClusterQueue",
                    "metadata": {"name": "cq"},
                    "spec": {
                        "namespaceSelector": {},
                        "admissionChecksStrategy": {"admissionChecks": [{"name": "mk-ac"}]},
                        "resourceGroups": [
                            {"coveredResources": ["cpu"], "flavors": [{"name": "default-flavor", "resources": [{"name": "cpu", "nominalQuota": "8"}]}]}
                        ],
                    },
                },
            },
            {
                "timestamp": _ts(0),
                "eventType": "New",
                "clusterName": "management",
                "payload": {
                    "apiVersion": "kueue.x-k8s.io/v1beta2",
                    "kind": "LocalQueue",
                    "metadata": {"name": "lq", "namespace": "team"},
                    "spec": {"clusterQueue": "cq"},
                },
            },
        ]
        (mgr / "infra.json").write_text("\n".join(json.dumps(x) for x in mgr_inf) + "\n")
        (mgr / "workflows.json").write_text(
            json.dumps(
                {
                    "timestamp": _ts(10),
                    "eventType": "New",
                    "clusterName": "management",
                    "workloadState": "NotAdmitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": "arr-1",
                        "namespace": "team",
                        "creationTime": _ts(10),
                        "localQueueName": "lq",
                        "object": {
                            "apiVersion": "batch/v1",
                            "kind": "Job",
                            "metadata": {"name": "arr-1", "namespace": "team", "labels": {"kueue.x-k8s.io/queue-name": "lq"}},
                            "spec": {
                                "suspend": True,
                                "managedBy": "kueue.x-k8s.io/multikueue",
                                "parallelism": 1,
                                "completions": 1,
                                "template": {"spec": {"restartPolicy": "Never", "containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "2"}}}]}},
                            },
                        },
                    },
                }
            )
            + "\n"
        )
        (mgr / "execution-time.json").write_text("", encoding="utf-8")

        for idx, (wn, wd) in enumerate([("worker-01", w1), ("worker-02", w2)]):
            w_inf = [
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {
                        "apiVersion": "v1",
                        "kind": "Node",
                        "metadata": {"name": f"{wn}-n0", "labels": {"kubernetes.io/hostname": f"{wn}-n0", "type": "kwok"}},
                        "status": {"capacity": {"cpu": "4", "pods": "110"}, "allocatable": {"cpu": "4", "pods": "110"}},
                    },
                },
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "team"}},
                },
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "ResourceFlavor", "metadata": {"name": "default-flavor"}},
                },
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "ClusterQueue",
                        "metadata": {"name": "cq"},
                        "spec": {
                            "namespaceSelector": {},
                            "resourceGroups": [{"coveredResources": ["cpu"], "flavors": [{"name": "default-flavor", "resources": [{"name": "cpu", "nominalQuota": "4"}]}]}],
                        },
                    },
                },
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": wn,
                    "payload": {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "LocalQueue", "metadata": {"name": "lq", "namespace": "team"}, "spec": {"clusterQueue": "cq"}},
                },
            ]
            (wd / "infra.json").write_text("\n".join(json.dumps(x) for x in w_inf) + "\n")
            (wd / "workflows.json").write_text("", encoding="utf-8")
            (wd / "execution-time.json").write_text("", encoding="utf-8")

    def test_preserve_multikueue_and_multikueue_loader(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_minimal_mk_dir(root)
            self.assertTrue(is_multikueue_scenario_dir(root))
            self.assertFalse(is_multikueue_scenario_dir(root / "management"))

            # Single-chamber loader keeps stripping managedBy & admissionChecks for backward compat.
            single_b = load_scenario_bundle(root / "management", preserve_multikueue=False)
            self.assertNotIn("managedBy", single_b.scheduled_workflows[0].manifest["spec"])

            # MultiKueue loader preserves them, secret names, and aligns global t0!
            mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utmk", base_port=16550, speedup=2.0)
            self.assertEqual(mk_b.worker_order, ["worker-01", "worker-02"])
            self.assertEqual(mk_b.workers["worker-01"].secret_name, "custom-w1-sec")
            self.assertEqual(mk_b.workers["worker-02"].secret_name, "custom-w2-sec")
            self.assertEqual(
                mk_b.management.scheduled_workflows[0].manifest["spec"].get("managedBy"),
                "kueue.x-k8s.io/multikueue",
            )
            self.assertAlmostEqual(mk_b.management.scheduled_workflows[0].target_wall_offset_sec, 0.0)
            self.assertEqual(mk_b.topology.workers[0].apiserver_port, 16551)
            self.assertEqual(mk_b.topology.workers[1].apiserver_port, 16552)

            # Verify --dry-run succeeds cleanly without contacting a cluster; `--dry-run-limit 0` prints
            # every management object, as documented for single-chamber dry runs.
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                rc = testrunner.main(
                    ["--dry-run", "--dry-run-limit", "0", "--namespace-prefix", "utmk", "--base-port", "16550", str(root)]
                )
            self.assertEqual(rc, 0)
            self.assertIn("showing 9 of 9", out.getvalue())
            self.assertIn("kind: MultiKueueCluster", out.getvalue())

    def test_cleanup_dry_run_on_multikueue_scenario_dir_resolves_namespace_prefix(self) -> None:
        """`--cleanup --dry-run` on a MultiKueue directory must not crash and must report the chamber prefix."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_minimal_mk_dir(root)
            for extra_args, expected_prefix in (
                ([], "kueue-optimizer-mk"),
                (["--namespace-prefix", "utmk"], "utmk"),
                (["--namespace", "legacy-ns"], "legacy-ns"),
            ):
                with self.subTest(extra_args=extra_args):
                    buf = io.StringIO()
                    with contextlib.redirect_stdout(buf):
                        rc = testrunner.main(["--cleanup", "--dry-run", *extra_args, str(root)])
                    self.assertEqual(rc, 0)
                    self.assertIn(
                        f"MultiKueue chambers prefixed '{expected_prefix}-*': {expected_prefix}-mgr, "
                        f"{expected_prefix}-worker-01, {expected_prefix}-worker-02.",
                        buf.getvalue(),
                    )

    def test_prometheus_client_explicit_url_does_not_probe_default_ports(self) -> None:
        probed: list[str] = []

        def _fake_ready(self_obj: PrometheusClient, url: str, timeout: float = 1.5) -> bool:
            probed.append(url)
            # Even if 19090/9090 were live on localhost, explicit URL mode must never probe/hijack them.
            return url in ("http://127.0.0.1:19090", "http://127.0.0.1:9090")

        mock_proc = mock.MagicMock()
        mock_proc.poll.return_value = 1
        with (
            mock.patch.object(PrometheusClient, "_is_url_ready", _fake_ready),
            mock.patch("metrics.prometheus.subprocess.Popen", return_value=mock_proc),
        ):
            cli = PrometheusClient(prometheus_url="http://127.0.0.1:59999", namespace="ns-test")
            self.assertEqual(cli.prometheus_url, "http://127.0.0.1:59999")
            self.assertNotIn("http://127.0.0.1:19090", probed)
            self.assertNotIn("http://127.0.0.1:9090", probed)
            cli.close()

            # Multi-chamber collectors pass no URL but must still never bind to a shared default port.
            probed.clear()
            cli = PrometheusClient(prometheus_url=None, namespace="ns-test", probe_default_ports=False)
            self.assertEqual(probed, [])
            self.assertIsNone(cli.prometheus_url)
            cli.close()

    def test_offline_worker_snapshot_fallback_and_manager_evictions(self) -> None:
        snap_w1 = {
            "nodes": [
                {"metadata": {"name": "w1-n0"}, "status": {"allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"}}}
            ],
            "workloads": [],
            "pods": [],
        }
        with (
            mock.patch("metrics.multikueue.PrometheusClient", side_effect=RuntimeError("offline")),
            mock.patch("metrics.multikueue.load_or_fetch_cluster_snapshot", return_value=None),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            bundle = collect_multikueue_metrics(
                worker_targets=[
                    WorkerTarget(cluster_name="worker-01", chamber_namespace="mk-worker-01", prometheus_url="http://127.0.0.1:59998")
                ],
                manager_target=WorkerTarget(cluster_name="manager", chamber_namespace="mk-mgr", prometheus_url="http://127.0.0.1:59997"),
                start_epoch=100.0,
                end_epoch=120.0,
                query_end_epoch=121.0,
                pre_collected_snapshots={"worker-01": snap_w1, "__manager__": {"nodes": [], "workloads": [], "pods": []}},
            )
        self.assertIsNotNone(bundle.workers["worker-01"].snapshot)
        assert bundle.workers["worker-01"].snapshot is not None
        self.assertEqual(len(bundle.workers["worker-01"].snapshot["nodes"]), 1)
        # The failure is recorded and surfaced in the report instead of being swallowed.
        self.assertIn("offline", bundle.workers["worker-01"].prometheus_error)
        warnings = compute_multikueue_report(bundle)["metadata"]["collectionWarnings"]
        self.assertEqual(len(warnings), 2)
        self.assertTrue(any("'worker-01'" in w and "offline" in w for w in warnings))

        # Synthetic manager eviction counter appears in managerEvictionsSummary.
        mgr_payload = ChamberMetricsPayload(
            name="manager",
            namespace="mk-mgr",
            range_by_name={
                "kueue_evicted_workloads_total": [
                    {
                        "metric": {"cluster_queue": "cq", "reason": "AdmissionCheck"},
                        "values": [[100, "0"], [120, "4"]],
                    }
                ]
            },
            snapshot={"nodes": [], "workloads": [], "pods": []},
        )
        b2 = MultiKueueMetricsBundle(
            workers={"worker-01": bundle.workers["worker-01"]},
            manager=mgr_payload,
            start_epoch=100.0,
            end_epoch=120.0,
            query_end_epoch=121.0,
            step=1.0,
        )
        rep = compute_multikueue_report(b2)
        self.assertIn("managerEvictionsSummary", rep)
        self.assertTrue(any(r[0] == "Total Evictions" and r[2] == "4" for r in rep["managerEvictionsSummary"]))

    def test_generated_self_test_multikueue_suite_dry_runs(self) -> None:
        mk_root = SCRIPT_DIR.parent.parent / "testscenarios" / "self-test-multikueue"
        sys.path.insert(0, str(mk_root))
        try:
            import generate_multikueue_self_test_suite as gen_mk  # noqa: PLC0415

            specs = gen_mk.build_all_30_scenarios()
        finally:
            if sys.path and sys.path[0] == str(mk_root):
                sys.path.pop(0)
        spec_by_dir = {sp.dir_name: sp for sp in specs}

        sc_dirs = sorted(
            d for d in mk_root.iterdir() if d.is_dir() and d.name.startswith("mk") and is_multikueue_scenario_dir(d)
        )
        self.assertEqual(len(sc_dirs), 30, f"Expected 30 MultiKueue self-test scenarios, found {len(sc_dirs)}")
        for idx, sc_dir in enumerate(sc_dirs):
            spec = spec_by_dir[sc_dir.name]
            self.assertGreaterEqual(len(spec.workers), 2)
            self.assertLessEqual(len(spec.workers), 4)
            extra_flags = shlex.split(spec.cmd_flags) if spec.cmd_flags else []
            with self.subTest(scenario=sc_dir.name):
                out = io.StringIO()
                with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
                    rc = testrunner.main(
                        [
                            "--dry-run",
                            "--namespace-prefix",
                            f"drymk{idx + 1:02d}",
                            "--base-port",
                            str(16450 + idx * 10),
                            *extra_flags,
                            str(sc_dir),
                        ]
                    )
                self.assertEqual(rc, 0)
                self.assertIn(f"Worker Chambers ({len(spec.workers)})", out.getvalue())

    def test_loader_filters_post_t0_multikueue_worker_events_and_anchors_skewed_t0(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_minimal_mk_dir(root)

            # 1) Add a t0 MultiKueue workload on management + worker-01, a post-t0 MultiKueue-origin
            #    copy on worker-01 (must be filtered!), a worker-local t0 workload (kept), and a
            #    post-t0 worker-local workload (kept).
            def _job_obj(name: str, *, labels: dict[str, str] | None = None, managed_by: str | None = None) -> dict[str, Any]:
                spec: dict[str, Any] = {
                    "suspend": True,
                    "parallelism": 1,
                    "completions": 1,
                    "template": {"spec": {"restartPolicy": "Never", "containers": [{"name": "c", "image": "pause", "resources": {"requests": {"cpu": "1"}}}]}},
                }
                if managed_by:
                    spec["managedBy"] = managed_by
                return {
                    "apiVersion": "batch/v1",
                    "kind": "Job",
                    "metadata": {"name": name, "namespace": "team", "labels": {"kueue.x-k8s.io/queue-name": "lq", **(labels or {})}},
                    "spec": spec,
                }

            mgr_wfs = [
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": "management",
                    "workloadState": "Admitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": "t0-mk",
                        "namespace": "team",
                        "creationTime": _ts(0),
                        "localQueueName": "lq",
                        "assignedClusterName": "worker-01",
                        "workloadName": "job-t0-mk-11111",
                        "object": _job_obj("t0-mk", managed_by="kueue.x-k8s.io/multikueue"),
                    },
                },
                {
                    "timestamp": _ts(10),
                    "eventType": "New",
                    "clusterName": "management",
                    "workloadState": "NotAdmitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": "arr-mk",
                        "namespace": "team",
                        "creationTime": _ts(10),
                        "localQueueName": "lq",
                        "object": _job_obj("arr-mk", managed_by="kueue.x-k8s.io/multikueue"),
                    },
                },
            ]
            (root / "management" / "workflows.json").write_text("\n".join(json.dumps(x) for x in mgr_wfs) + "\n", encoding="utf-8")

            # Shift worker-02's entire infra.json by +5s (>1s global t0 skew) to verify per-cluster initial_window anchoring.
            w2_events = [json.loads(line) for line in (root / "worker-02" / "infra.json").read_text(encoding="utf-8").splitlines() if line.strip()]
            for ev in w2_events:
                ev["timestamp"] = _ts(5)
            (root / "worker-02" / "infra.json").write_text("\n".join(json.dumps(x) for x in w2_events) + "\n", encoding="utf-8")

            # Add t0 Pods on worker-01 for t0-mk and t0-local.
            w1_inf_lines = (root / "worker-01" / "infra.json").read_text(encoding="utf-8").splitlines()
            for pname, jname in (("t0-mk-pod", "t0-mk"), ("t0-local-pod", "t0-local")):
                w1_inf_lines.append(
                    json.dumps(
                        {
                            "timestamp": _ts(0),
                            "eventType": "New",
                            "clusterName": "worker-01",
                            "payload": {
                                "apiVersion": "v1",
                                "kind": "Pod",
                                "name": pname,
                                "namespace": "team",
                                "placement": "worker-01-n0",
                                "resourceRequest": {"cpu": "1"},
                                "metadata": {"name": pname, "namespace": "team", "labels": {"job-name": jname}},
                            },
                        }
                    )
                )
            (root / "worker-01" / "infra.json").write_text("\n".join(w1_inf_lines) + "\n", encoding="utf-8")

            w1_wfs = [
                # t0 MultiKueue copy -> kept for initial_links, NOT local_initial_workloads, NOT scheduled.
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": "worker-01",
                    "workloadState": "Admitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": "t0-mk",
                        "namespace": "team",
                        "creationTime": _ts(0),
                        "localQueueName": "lq",
                        "multiKueueOrigin": "default-multikueue",
                        "prebuiltWorkloadName": "job-t0-mk-11111",
                        "object": _job_obj(
                            "t0-mk",
                            labels={
                                "kueue.x-k8s.io/multikueue-origin": "default-multikueue",
                                "kueue.x-k8s.io/prebuilt-workload-name": "job-t0-mk-11111",
                            },
                        ),
                    },
                },
                # Post-t0 MultiKueue copy on worker -> must be filtered out from scheduled_workflows & deletions!
                {
                    "timestamp": _ts(11),
                    "eventType": "New",
                    "clusterName": "worker-01",
                    "workloadState": "NotAdmitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": "arr-mk",
                        "namespace": "team",
                        "creationTime": _ts(11),
                        "localQueueName": "lq",
                        "multiKueueOrigin": "default-multikueue",
                        "prebuiltWorkloadName": "job-arr-mk-22222",
                        "object": _job_obj(
                            "arr-mk",
                            labels={"kueue.x-k8s.io/multikueue-origin": "default-multikueue"},
                        ),
                    },
                },
                {
                    "timestamp": _ts(15),
                    "eventType": "Deleted",
                    "clusterName": "worker-01",
                    "workloadState": "NotAdmitted",
                    "payload": {"objectKind": "Job", "name": "arr-mk", "namespace": "team"},
                },
                # Worker-local t0 workflow -> kept in local_initial_workloads.
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": "worker-01",
                    "workloadState": "Admitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": "t0-local",
                        "namespace": "team",
                        "creationTime": _ts(0),
                        "localQueueName": "lq",
                        "object": _job_obj("t0-local"),
                    },
                },
                # Worker-local post-t0 arrival -> kept in worker scheduled_workflows.
                {
                    "timestamp": _ts(12),
                    "eventType": "New",
                    "clusterName": "worker-01",
                    "workloadState": "NotAdmitted",
                    "payload": {
                        "objectKind": "Job",
                        "name": "arr-local",
                        "namespace": "team",
                        "creationTime": _ts(12),
                        "localQueueName": "lq",
                        "object": _job_obj("arr-local"),
                    },
                },
            ]
            (root / "worker-01" / "workflows.json").write_text("\n".join(json.dumps(x) for x in w1_wfs) + "\n", encoding="utf-8")

            mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="filt", base_port=16560, skip_initial_offset=False)
            # t0-mk paired across management + worker-01; worker-01 only schedules arr-local and locally bootstraps t0-local.
            self.assertEqual(len(mk_b.initial_links), 1)
            self.assertEqual(mk_b.initial_links[0].worker_cluster_name, "worker-01")
            self.assertIsNotNone(mk_b.initial_links[0].worker_iwl)
            self.assertEqual([w.owner_name for w in mk_b.workers["worker-01"].local_initial_workloads], ["t0-local"])
            self.assertEqual([w.name for w in mk_b.workers["worker-01"].bundle.scheduled_workflows], ["arr-local"])
            self.assertEqual(mk_b.workers["worker-01"].bundle.scheduled_workflow_deletions, [])
            # Skewed worker-02 (+5s > 1s initial_window) keeps its initial Node & ClusterQueue at t0!
            self.assertEqual(len(mk_b.workers["worker-02"].bundle.nodes), 1)
            self.assertEqual(mk_b.workers["worker-02"].bundle.cluster_queue_names, ["cq"])
            self.assertEqual(mk_b.workers["worker-02"].bundle.scheduled_infra_events, [])

    def test_loader_kubeconfig_synthesis_path_deleted_mkc_non_mk_ac_and_chunked_links(self) -> None:
        # 1) Direct ensure_multikueue_cluster_kubeconfig synthesis onto spec-less scraped MultiKueueCluster.
        specless = {"apiVersion": "kueue.x-k8s.io/v1beta2", "kind": "MultiKueueCluster", "metadata": {"name": "w1"}}
        ensure_multikueue_cluster_kubeconfig(specless, "multikueue-w1-kubeconfig")
        self.assertEqual(
            specless["spec"]["clusterSource"]["kubeConfig"],
            {"locationType": "Secret", "location": "multikueue-w1-kubeconfig"},
        )
        # Path locationType is replaced with Secret; existing valid Secret is preserved.
        path_doc = {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "MultiKueueCluster",
            "metadata": {"name": "w1"},
            "spec": {"clusterSource": {"kubeConfig": {"locationType": "Path", "location": "/etc/kueue/w1.kc"}}},
        }
        ensure_multikueue_cluster_kubeconfig(path_doc, "multikueue-w1-kubeconfig")
        self.assertEqual(
            path_doc["spec"]["clusterSource"]["kubeConfig"],
            {"locationType": "Secret", "location": "multikueue-w1-kubeconfig"},
        )
        sec_doc = {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "MultiKueueCluster",
            "metadata": {"name": "w1"},
            "spec": {"clusterSource": {"kubeConfig": {"locationType": "Secret", "location": "my-explicit-sec"}}},
        }
        ensure_multikueue_cluster_kubeconfig(sec_doc, "multikueue-w1-kubeconfig")
        self.assertEqual(sec_doc["spec"]["clusterSource"]["kubeConfig"]["location"], "my-explicit-sec")

        # 2) End-to-end loader: spec-less t0 & post-t0 MultiKueueCluster, locationType: Path,
        #    Deleted MultiKueueCluster ignored in discovery, and non-MultiKueue AdmissionCheck filtered out.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_minimal_mk_dir(root)
            mgr_events = [
                json.loads(line)
                for line in (root / "management" / "infra.json").read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            for ev in mgr_events:
                pl = ev["payload"]
                if pl["kind"] == "MultiKueueCluster" and pl["metadata"]["name"] == "worker-01":
                    # Spec-less scraped MultiKueueCluster (as produced by cluster-scraper).
                    pl.pop("spec", None)
                elif pl["kind"] == "MultiKueueCluster" and pl["metadata"]["name"] == "worker-02":
                    # locationType: Path must NOT be used as Secret name; falls back to default Secret name.
                    pl["spec"] = {"clusterSource": {"kubeConfig": {"locationType": "Path", "location": "/etc/kc/w2"}}}
                elif pl["kind"] == "ClusterQueue":
                    pl["spec"]["admissionChecksStrategy"] = {
                        "admissionChecks": [{"name": "mk-ac"}, {"name": "dws-prov-ac"}]
                    }
            # Add a non-MultiKueue AdmissionCheck (must be filtered out from admission_checks AND ClusterQueue).
            mgr_events.append(
                {
                    "timestamp": _ts(0),
                    "eventType": "New",
                    "clusterName": "management",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "AdmissionCheck",
                        "metadata": {"name": "dws-prov-ac"},
                        "spec": {"controllerName": "kueue.x-k8s.io/provisioning-request"},
                    },
                }
            )
            # Add a Deleted MultiKueueCluster for a non-existent worker -> must be ignored during discovery!
            mgr_events.append(
                {
                    "timestamp": _ts(0),
                    "eventType": "Deleted",
                    "clusterName": "management",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "MultiKueueCluster",
                        "metadata": {"name": "deleted-ghost-worker"},
                        "spec": {"clusterSource": {"kubeConfig": {"locationType": "Secret", "location": "ghost-sec"}}},
                    },
                }
            )
            # Add a post-t0 spec-less MultiKueueCluster Update -> must also get kubeConfig synthesized.
            mgr_events.append(
                {
                    "timestamp": _ts(8),
                    "eventType": "Update",
                    "clusterName": "management",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "MultiKueueCluster",
                        "metadata": {"name": "worker-01"},
                    },
                }
            )
            (root / "management" / "infra.json").write_text("\n".join(json.dumps(x) for x in mgr_events) + "\n", encoding="utf-8")

            mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="synth", base_port=16570)
            self.assertEqual(mk_b.worker_order, ["worker-01", "worker-02"])
            self.assertEqual(mk_b.workers["worker-01"].secret_name, "multikueue-worker-01-kubeconfig")
            self.assertEqual(mk_b.workers["worker-02"].secret_name, "multikueue-worker-02-kubeconfig")
            # Both t0 and post-t0 MultiKueueClusters have valid Secret kubeConfig synthesized.
            self.assertEqual(
                mk_b.management.multikueue_clusters["worker-01"]["spec"]["clusterSource"]["kubeConfig"],
                {"locationType": "Secret", "location": "multikueue-worker-01-kubeconfig"},
            )
            self.assertEqual(
                mk_b.management.multikueue_clusters["worker-02"]["spec"]["clusterSource"]["kubeConfig"],
                {"locationType": "Secret", "location": "multikueue-worker-02-kubeconfig"},
            )
            post_mkc = next(ie for ie in mk_b.management.scheduled_infra_events if ie.object_kind == "MultiKueueCluster")
            self.assertEqual(
                post_mkc.manifest["spec"]["clusterSource"]["kubeConfig"],
                {"locationType": "Secret", "location": "multikueue-worker-01-kubeconfig"},
            )
            # Non-MultiKueue AdmissionCheck stripped from management admission_checks & ClusterQueue.
            self.assertEqual(list(mk_b.management.admission_checks.keys()), ["mk-ac"])
            cq_doc = next(d for d in mk_b.management.prereq_and_queue_docs if d["kind"] == "ClusterQueue")
            self.assertEqual(
                cq_doc["spec"]["admissionChecksStrategy"]["admissionChecks"],
                [{"name": "mk-ac"}],
            )

        # 3) Chunked (>8-PodSet) _match_initial_links merges chunks into one link & records every chunk key.
        def _chunk_iwl(wl_name: str, chunk_idx: int, pod_name: str, *, assigned: str = "", origin: str = "") -> InitialWorkloadPodGroup:
            return InitialWorkloadPodGroup(
                workload_name=wl_name,
                namespace="team",
                local_queue_name="lq",
                cluster_queue_name="cq",
                owner_kind="JobSet",
                owner_name="big-js",
                priority_class_name="",
                priority=None,
                is_tas=False,
                pods=[InitialPodSpec(name=pod_name, namespace="team", placement="n0", resource_request={"cpu": "1"}, remaining_duration_sec=10.0, is_infinite=False, manifest={})],
                workload_manifest={},
                workload_status={},
                assigned_cluster_name=assigned,
                multi_kueue_origin=origin,
                scraped_workload_name="jobset-big-js-12345",
                chunk_index=chunk_idx,
                chunk_count=2,
            )

        mgr_stub = SimpleNamespace(
            initial_workloads=[
                _chunk_iwl("big-js-c0", 0, "p0", assigned="worker-01"),
                _chunk_iwl("big-js-c1", 1, "p1", assigned="worker-01"),
            ],
            admission_checks={},
            prereq_and_queue_docs=[],
        )
        w1_stub = SimpleNamespace(
            initial_workloads=[
                _chunk_iwl("big-js-w-c0", 0, "wp0", origin="mk-orig"),
                _chunk_iwl("big-js-w-c1", 1, "wp1", origin="mk-orig"),
            ]
        )
        links, linked_keys = _match_initial_links(
            mgr_stub,  # type: ignore[arg-type]
            {"worker-01": w1_stub},  # type: ignore[dict-item]
            ["worker-01"],
            default_origin="default-multikueue",
        )
        self.assertEqual(len(links), 1)
        self.assertEqual([p.name for p in links[0].manager_iwl.pods], ["p0", "p1"])
        assert links[0].worker_iwl is not None
        self.assertEqual([p.name for p in links[0].worker_iwl.pods], ["wp0", "wp1"])
        self.assertEqual(linked_keys["worker-01"], {("team", "big-js-w-c0"), ("team", "big-js-w-c1")})


class MultiKueueRegressionUnitTests(_ScrubbedEnvTestCase):
    def test_ssa_apply_workload_status_uses_kueue_admission_field_manager(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-unit", apiserver_port=16480)
        try:
            with mock.patch.object(mgr, "api_request", return_value=(200, b"{}")) as m_req:
                mgr.ssa_apply_workload_status(
                    name="wl-test",
                    namespace="mk-workloads",
                    status_body={"clusterName": "worker-01", "conditions": []},
                )
            m_req.assert_called_once()
            args, kwargs = m_req.call_args
            self.assertEqual(args[0], "PATCH")
            self.assertIn(
                "/apis/kueue.x-k8s.io/v1beta2/namespaces/mk-workloads/workloads/wl-test/status"
                "?fieldManager=kueue-admission&force=true",
                args[1],
            )
            self.assertEqual(kwargs["headers"], {"Content-Type": "application/apply-patch+yaml"})
            payload = json.loads(kwargs["body"].decode("utf-8"))
            self.assertEqual(payload["kind"], "Workload")
            self.assertEqual(payload["status"]["clusterName"], "worker-01")
        finally:
            mgr.close()

    def test_build_psas_skips_delayed_topology_ready_for_non_tas_pod_index_only(self) -> None:
        bundle_non_tas = SimpleNamespace(
            nodes=[],
            prereq_and_queue_docs=[{"kind": "ResourceFlavor", "metadata": {"name": "rf-plain"}, "spec": {}}],
        )
        cq_doc = {
            "kind": "ClusterQueue",
            "spec": {"resourceGroups": [{"coveredResources": ["cpu", "memory"], "flavors": [{"name": "rf-plain"}]}]},
        }
        wl_spec_non_tas = {
            "podSets": [
                {
                    "name": "main",
                    "count": 2,
                    "topologyRequest": {"podIndexLabel": "batch.kubernetes.io/job-completion-index"},
                    "template": {
                        "spec": {
                            "containers": [{"name": "c", "resources": {"requests": {"cpu": "4", "memory": "16Gi"}}}]
                        }
                    },
                }
            ]
        }
        psas, ta_by_ps = _build_pod_set_assignments(
            wl_spec=wl_spec_non_tas,
            cq_doc=cq_doc,
            bundle=bundle_non_tas,
            placements=[],
            delayed_topology_ready=True,
        )
        self.assertEqual(ta_by_ps, {})
        self.assertEqual(len(psas), 1)
        self.assertNotIn("delayedTopologyRequest", psas[0])
        self.assertNotIn("topologyAssignment", psas[0])

        # True TAS topologyRequest DOES emit delayedTopologyRequest=Ready + topologyAssignment when TAS nodes match.
        bundle_tas = SimpleNamespace(
            nodes=[
                {"metadata": {"name": "w01-node-00", "labels": {"kubernetes.io/hostname": "w01-node-00"}}},
                {"metadata": {"name": "w01-node-01", "labels": {"kubernetes.io/hostname": "w01-node-01"}}},
            ],
            prereq_and_queue_docs=[
                {"kind": "ResourceFlavor", "metadata": {"name": "rf-tas"}, "spec": {"topologyName": "topo"}},
                {"kind": "Topology", "metadata": {"name": "topo"}, "spec": {"levels": [{"nodeLabel": "kubernetes.io/hostname"}]}},
            ],
        )
        cq_tas = {
            "kind": "ClusterQueue",
            "spec": {"resourceGroups": [{"coveredResources": ["cpu", "memory"], "flavors": [{"name": "rf-tas"}]}]},
        }
        wl_spec_tas = {
            "podSets": [
                {
                    "name": "main",
                    "count": 2,
                    "topologyRequest": {"required": "kubernetes.io/hostname"},
                    "template": {
                        "spec": {
                            "containers": [{"name": "c", "resources": {"requests": {"cpu": "4", "memory": "16Gi"}}}]
                        }
                    },
                }
            ]
        }
        psas_tas, ta_tas = _build_pod_set_assignments(
            wl_spec=wl_spec_tas,
            cq_doc=cq_tas,
            bundle=bundle_tas,
            placements=["w01-node-00", "w01-node-01"],
            delayed_topology_ready=True,
        )
        self.assertIn("main", ta_tas)
        self.assertEqual(psas_tas[0].get("delayedTopologyRequest"), "Ready")
        self.assertIn("topologyAssignment", psas_tas[0])

    def test_pin_parent_manifest_node_selector_and_affinity_all_kinds(self) -> None:
        pod_doc = {"kind": "Pod", "metadata": {"name": "p1"}, "spec": {"containers": []}}
        job_doc = {"kind": "Job", "metadata": {"name": "j1"}, "spec": {"template": {"spec": {"containers": []}}}}
        js_doc = {
            "kind": "JobSet",
            "metadata": {"name": "js1"},
            "spec": {"replicatedJobs": [{"name": "w", "template": {"spec": {"template": {"spec": {"containers": []}}}}}]},
        }
        _pin_parent_manifest_to_hosts(pod_doc, ["w01-node-00"])
        _pin_parent_manifest_to_hosts(job_doc, ["w01-node-01"])
        _pin_parent_manifest_to_hosts(js_doc, ["w01-node-02"])
        self.assertEqual(pod_doc["spec"]["nodeSelector"]["kubernetes.io/hostname"], "w01-node-00")
        self.assertEqual(job_doc["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/hostname"], "w01-node-01")
        self.assertEqual(
            js_doc["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]["spec"]["nodeSelector"][
                "kubernetes.io/hostname"
            ],
            "w01-node-02",
        )

        # Multi-host non-TAS workloads get required nodeAffinity (`In`) across allowed hosts.
        js_multi = {
            "kind": "JobSet",
            "metadata": {"name": "js-multi"},
            "spec": {
                "replicatedJobs": [
                    {
                        "name": "w",
                        "template": {
                            "spec": {
                                "template": {
                                    "spec": {
                                        "affinity": {
                                            "nodeAffinity": {
                                                "requiredDuringSchedulingIgnoredDuringExecution": {
                                                    "nodeSelectorTerms": [
                                                        {"matchExpressions": [{"key": "tier", "operator": "In", "values": ["gpu"]}]}
                                                    ]
                                                }
                                            }
                                        },
                                        "containers": [],
                                    }
                                }
                            }
                        },
                    }
                ]
            },
        }
        _pin_parent_manifest_to_hosts(js_multi, ["w01-node-03", "w01-node-02", "w01-node-02"])
        terms = js_multi["spec"]["replicatedJobs"][0]["template"]["spec"]["template"]["spec"]["affinity"][
            "nodeAffinity"
        ]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
        self.assertEqual(len(terms[0]["matchExpressions"]), 2)
        self.assertEqual(
            terms[0]["matchExpressions"][1],
            {"key": "kubernetes.io/hostname", "operator": "In", "values": ["w01-node-02", "w01-node-03"]},
        )

        # Stage/pod-complete must require .spec.nodeName Exists and exclude t0-completion-hold.
        stages_txt = (SCRIPT_DIR.parent / "base" / "manifests" / "kwok-stages.yaml").read_text(encoding="utf-8")
        stage_docs = [d for d in yaml.safe_load_all(stages_txt) if isinstance(d, dict)]
        pod_complete = next(d for d in stage_docs if (d.get("metadata") or {}).get("name") == "pod-complete")
        match_exprs = (pod_complete.get("spec") or {}).get("selector", {}).get("matchExpressions") or []
        self.assertIn({"key": ".spec.nodeName", "operator": "Exists"}, match_exprs)
        self.assertIn(
            {
                "key": f'.metadata.annotations["{T0_COMPLETION_HOLD_ANNOTATION}"]',
                "operator": "NotIn",
                "values": ["true"],
            },
            match_exprs,
        )

    def test_normalize_kueue_pod_gates_and_sync_sa_mounts(self) -> None:
        self.assertEqual(
            _normalize_kueue_pod_gates([{"name": "kueue.x-k8s.io/pod"}, {"name": "example.com/extra"}]),
            [{"name": "kueue.x-k8s.io/admission"}, {"name": "example.com/extra"}],
        )
        self.assertEqual(_normalize_kueue_pod_gates([]), [{"name": "kueue.x-k8s.io/admission"}])

        # Preserves user volumes/mounts (e.g. emptyDir) while syncing kube-api-access-* on containers & initContainers.
        worker_spec = {
            "containers": [
                {
                    "name": "worker",
                    "image": "pause",
                    "volumeMounts": [
                        {"name": "scratch", "mountPath": "/scratch"},
                        {"name": "kube-api-access-old99", "mountPath": "/var/run/secrets"},
                    ],
                }
            ],
            "initContainers": [
                {
                    "name": "init",
                    "image": "pause",
                    "volumeMounts": [{"name": "scratch", "mountPath": "/scratch"}],
                }
            ],
            "volumes": [
                {"name": "scratch", "emptyDir": {}},
                {"name": "kube-api-access-old99", "projected": {"defaultMode": 420}},
            ],
        }
        mgr_pod = {
            "spec": {
                "serviceAccountName": "default",
                "serviceAccount": "default",
                "volumes": [{"name": "kube-api-access-abcde", "projected": {"defaultMode": 420}}],
                "containers": [
                    {
                        "name": "worker",
                        "volumeMounts": [{"name": "kube-api-access-abcde", "mountPath": "/var/run/secrets"}],
                    }
                ],
                "initContainers": [
                    {
                        "name": "init",
                        "volumeMounts": [{"name": "kube-api-access-abcde", "mountPath": "/var/run/secrets"}],
                    }
                ],
            }
        }
        _sync_pod_service_account_mounts(worker_spec, mgr_pod)
        self.assertEqual(worker_spec["serviceAccountName"], "default")
        self.assertEqual([v["name"] for v in worker_spec["volumes"]], ["scratch", "kube-api-access-abcde"])
        self.assertEqual(
            [m["name"] for m in worker_spec["containers"][0]["volumeMounts"]],
            ["scratch", "kube-api-access-abcde"],
        )
        self.assertEqual(
            [m["name"] for m in worker_spec["initContainers"][0]["volumeMounts"]],
            ["scratch", "kube-api-access-abcde"],
        )

    def test_bootstrap_psa_multi_podset_besteffort_exact_memory_and_zero_count(self) -> None:
        # 1) Exact memory formatting (sub-MiB Ki, decimal 1G, Mi, Gi) and BestEffort {}.
        self.assertEqual(_format_request_quantities({}), {})
        self.assertEqual(
            _format_request_quantities({"cpu": 0.5, "memory": 256 * 1024 / (1024**3)}),
            {"cpu": "500m", "memory": "256Ki"},
        )
        self.assertEqual(
            _format_request_quantities({"memory": 1536 * 1024 / (1024**3)}),
            {"memory": "1536Ki"},
        )
        self.assertEqual(
            _format_request_quantities({"memory": 1_000_000_000 / (1024**3)}),
            {"memory": "1000000000"},
        )
        self.assertEqual(
            _format_request_quantities({"cpu": 2.0, "memory": 4.0}),
            {"cpu": "2", "memory": "4Gi"},
        )

        # 2) Multi-PodSet GPU vs CPU placement matching (even when `pods` list order is reversed vs podSets),
        #    plus BestEffort {} and count=0 PodSet.
        bundle = SimpleNamespace(
            nodes=[
                {"metadata": {"name": "cpu-node-0", "labels": {"pool": "cpu"}}},
                {"metadata": {"name": "gpu-node-0", "labels": {"pool": "gpu"}}},
            ],
            prereq_and_queue_docs=[
                {"kind": "ResourceFlavor", "metadata": {"name": "rf-cpu"}, "spec": {"nodeLabels": {"pool": "cpu"}}},
                {"kind": "ResourceFlavor", "metadata": {"name": "rf-gpu"}, "spec": {"nodeLabels": {"pool": "gpu"}}},
            ],
        )
        cq_doc = {
            "kind": "ClusterQueue",
            "spec": {
                "resourceGroups": [
                    {
                        "coveredResources": ["cpu", "memory", "nvidia.com/gpu"],
                        "flavors": [{"name": "rf-cpu"}, {"name": "rf-gpu"}],
                    }
                ]
            },
        }
        wl_spec = {
            "podSets": [
                {
                    "name": "leader",
                    "count": 1,
                    "template": {"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "2", "memory": "512Ki"}}}]}},
                },
                {
                    "name": "worker",
                    "count": 1,
                    "template": {
                        "spec": {
                            "containers": [
                                {"name": "c", "resources": {"requests": {"cpu": "4", "memory": "16Gi", "nvidia.com/gpu": "1"}}}
                            ]
                        }
                    },
                },
                {
                    "name": "best-effort",
                    "count": 1,
                    "template": {"spec": {"containers": [{"name": "c"}]}},
                },
                {
                    "name": "scaled-zero",
                    "count": 0,
                    "template": {"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "2"}}}]}},
                },
            ]
        }
        # Reversed pod order: GPU pod first, CPU pod second — resource-profile matching must NOT swap them.
        pods = [
            InitialPodSpec(
                name="gpu-pod-0",
                namespace="team",
                placement="gpu-node-0",
                resource_request={"cpu": "4", "memory": "16Gi", "nvidia.com/gpu": "1"},
                remaining_duration_sec=10.0,
                is_infinite=False,
                manifest={"metadata": {"name": "gpu-pod-0"}},
            ),
            InitialPodSpec(
                name="cpu-pod-0",
                namespace="team",
                placement="cpu-node-0",
                resource_request={"cpu": "2", "memory": "512Ki"},
                remaining_duration_sec=10.0,
                is_infinite=False,
                manifest={"metadata": {"name": "cpu-pod-0"}},
            ),
        ]
        psas, _ta = _build_pod_set_assignments(
            wl_spec=wl_spec,
            cq_doc=cq_doc,
            bundle=bundle,  # type: ignore[arg-type]
            placements=["gpu-node-0", "cpu-node-0"],
            pods=pods,
        )
        by_ps = {p["name"]: p for p in psas}
        self.assertEqual(by_ps["leader"]["flavors"]["cpu"], "rf-cpu")
        self.assertEqual(by_ps["leader"]["resourceUsage"]["memory"], "512Ki")
        self.assertEqual(by_ps["worker"]["flavors"]["nvidia.com/gpu"], "rf-gpu")
        self.assertEqual(by_ps["worker"]["flavors"]["cpu"], "rf-gpu")
        self.assertEqual(by_ps["best-effort"]["flavors"], {})
        self.assertEqual(by_ps["best-effort"]["resourceUsage"], {})
        self.assertEqual(by_ps["scaled-zero"]["count"], 0)
        self.assertEqual(by_ps["scaled-zero"]["resourceUsage"]["cpu"], "0")

    def test_build_worker_t0_parent_mismatch_guard_and_hold_annotation(self) -> None:
        mgr_parent = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": "t0-job", "namespace": "team"},
            "spec": {
                "suspend": True,
                "managedBy": "kueue.x-k8s.io/multikueue",
                "template": {"metadata": {"annotations": {}}, "spec": {"containers": [{"name": "c", "image": "pause"}]}},
            },
        }
        mismatched_worker_raw = {
            "apiVersion": "jobset.x-k8s.io/v1alpha2",
            "kind": "JobSet",
            "metadata": {"name": "other-name", "namespace": "team"},
            "spec": {"replicatedJobs": []},
        }
        finite_pod = InitialPodSpec(
            name="p0", namespace="team", placement="n0", resource_request={}, remaining_duration_sec=10.0, is_infinite=False, manifest={}
        )
        m_iwl = SimpleNamespace(namespace="team", pods=[finite_pod], local_queue_name="lq")
        w_iwl = SimpleNamespace(raw_parent_manifest=mismatched_worker_raw, pods=[finite_pod], local_queue_name="lq")
        link = InitialMultiKueueWorkloadLink(
            manager_iwl=m_iwl,  # type: ignore[arg-type]
            worker_cluster_name="worker-01",
            worker_iwl=w_iwl,  # type: ignore[arg-type]
            origin="mk-origin",
        )
        item = _T0Link(
            link=link,
            kind="Job",
            name="t0-job",
            mgr_parent=mgr_parent,
            age_offset_sec=0.0,
            mgr_workload={"metadata": {"name": "job-t0-job-abc12"}},
        )
        doc = _build_worker_t0_parent(item)
        # Kind/name mismatch on worker_iwl.raw_parent_manifest falls back safely to mgr_parent.
        self.assertEqual((doc["kind"], doc["metadata"]["name"]), ("Job", "t0-job"))
        self.assertNotIn("managedBy", doc["spec"])
        self.assertEqual(doc["metadata"]["labels"]["kueue.x-k8s.io/prebuilt-workload-name"], "job-t0-job-abc12")
        self.assertEqual(doc["spec"]["template"]["metadata"]["annotations"].get(T0_COMPLETION_HOLD_ANNOTATION), "true")

    def test_wait_for_worker_adoption_sums_podsets_counts_and_filters_unrelated_pods(self) -> None:
        w_mgr = ChamberManager(chamber_namespace="kueue-optimizer-adopt-unit", apiserver_port=16485)
        self.addCleanup(w_mgr.close)

        finite_pod = InitialPodSpec(
            name="p0", namespace="team", placement="n0", resource_request={}, remaining_duration_sec=10.0, is_infinite=False, manifest={}
        )
        m_iwl = SimpleNamespace(namespace="team", pods=[finite_pod])
        link = InitialMultiKueueWorkloadLink(manager_iwl=m_iwl, worker_cluster_name="worker-01")  # type: ignore[arg-type]
        # wl_spec.podSets sums to 1 + 2 = 3 pods even though source_iwl.pods only listed 1.
        item = _T0Link(
            link=link,
            kind="JobSet",
            name="js-multi",
            mgr_parent={},
            age_offset_sec=0.0,
            mgr_workload={
                "metadata": {"name": "jobset-js-multi-abc12"},
                "spec": {"podSets": [{"name": "leader", "count": 1}, {"name": "worker", "count": 2}]},
            },
            worker_parent_name="js-multi",
        )

        pod_polls = 0

        def _fake_list(path: str):
            nonlocal pod_polls
            if path.endswith("/workloads"):
                return [
                    {
                        "metadata": {
                            "name": "jobset-js-multi-abc12",
                            "namespace": "team",
                            "ownerReferences": [{"kind": "JobSet", "name": "js-multi"}],
                        }
                    }
                ]
            if path.endswith("/pods"):
                pod_polls += 1
                unrelated = {"metadata": {"name": "other-pod", "namespace": "team", "labels": {"jobset.sigs.k8s.io/jobset-name": "other"}}}
                if pod_polls == 1:
                    # Only 2 matching pods + 1 unrelated pod -> must NOT return early.
                    return [
                        unrelated,
                        {"metadata": {"name": "js-multi-l-0", "namespace": "team", "labels": {"jobset.sigs.k8s.io/jobset-name": "js-multi"}}},
                        {"metadata": {"name": "js-multi-w-0", "namespace": "team", "labels": {"jobset.sigs.k8s.io/jobset-name": "js-multi"}}},
                    ]
                return [
                    unrelated,
                    {"metadata": {"name": "js-multi-l-0", "namespace": "team", "labels": {"jobset.sigs.k8s.io/jobset-name": "js-multi"}}},
                    {"metadata": {"name": "js-multi-w-0", "namespace": "team", "labels": {"jobset.sigs.k8s.io/jobset-name": "js-multi"}}},
                    {"metadata": {"name": "js-multi-w-1", "namespace": "team", "labels": {"jobset.sigs.k8s.io/jobset-name": "js-multi"}}},
                ]
            return []

        with (
            mock.patch.object(w_mgr, "list_items", side_effect=_fake_list),
            mock.patch("runner.multikueue_bootstrap.time.sleep"),
        ):
            pods_by_item = _wait_for_worker_adoption(w_mgr, "worker-01", [item], timeout_sec=5.0)
        self.assertEqual(pod_polls, 2)
        self.assertEqual(len(pods_by_item[0]), 3)

    def test_clear_chamber_objects_https_follows_strict_dependency_order(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-clear-ord", apiserver_port=16486)
        self.addCleanup(mgr.close)
        deleted_paths: list[str] = []

        def _fake_list(path: str):
            if path == "/api/v1/namespaces":
                return [{"metadata": {"name": "team"}}]
            if path.endswith("/clusterqueues"):
                return [] if any("/clusterqueues/cq-1" in p for p in deleted_paths) else [{"metadata": {"name": "cq-1"}}]
            if path.endswith("/admissionchecks"):
                return [] if any("/admissionchecks/mk-ac" in p for p in deleted_paths) else [{"metadata": {"name": "mk-ac"}}]
            if path.endswith("/multikueueconfigs"):
                return [] if any("/multikueueconfigs/mk-cfg" in p for p in deleted_paths) else [{"metadata": {"name": "mk-cfg"}}]
            if path.endswith("/multikueueclusters"):
                return [] if any("/multikueueclusters/worker-01" in p for p in deleted_paths) else [{"metadata": {"name": "worker-01"}}]
            if path == "/api/v1/namespaces/kueue-system/secrets":
                return [{"metadata": {"name": "multikueue-worker-01-kubeconfig"}}]
            if path.endswith("/resourceflavors"):
                return [] if any("/resourceflavors/default-flavor" in p for p in deleted_paths) else [{"metadata": {"name": "default-flavor"}}]
            if path.endswith("/topologies"):
                return [{"metadata": {"name": "tas-topo"}}]
            if path.endswith("/priorityclasses"):
                return [
                    {"metadata": {"name": "system-cluster-critical"}},
                    {"metadata": {"name": "custom-high"}},
                ]
            return []

        with (
            mock.patch.object(mgr, "list_items", side_effect=_fake_list),
            mock.patch.object(mgr, "api_delete", side_effect=lambda p, **_kw: deleted_paths.append(p)),
            mock.patch("runner.multikueue_bootstrap.time.sleep"),
        ):
            _clear_chamber_objects_https(
                mgr,
                extra_namespaces=("team",),
                is_manager=True,
                known_secret_names={"multikueue-worker-01-kubeconfig"},
            )

        idx = {
            "jobsets": next(i for i, p in enumerate(deleted_paths) if "/namespaces/team/jobsets?" in p),
            "deployments": next(i for i, p in enumerate(deleted_paths) if "/namespaces/team/deployments?" in p),
            "statefulsets": next(i for i, p in enumerate(deleted_paths) if "/namespaces/team/statefulsets?" in p),
            "jobs": next(i for i, p in enumerate(deleted_paths) if "/namespaces/team/jobs?" in p),
            "replicasets": next(i for i, p in enumerate(deleted_paths) if "/namespaces/team/replicasets?" in p),
            "pods": next(i for i, p in enumerate(deleted_paths) if p.endswith("/namespaces/team/pods")),
            "workloads": next(i for i, p in enumerate(deleted_paths) if p.endswith("/namespaces/team/workloads")),
            "localqueues": next(i for i, p in enumerate(deleted_paths) if p.endswith("/namespaces/team/localqueues")),
            "clusterqueues": next(i for i, p in enumerate(deleted_paths) if p.endswith("/clusterqueues/cq-1")),
            "admissionchecks": next(i for i, p in enumerate(deleted_paths) if p.endswith("/admissionchecks/mk-ac")),
            "multikueueconfigs": next(i for i, p in enumerate(deleted_paths) if p.endswith("/multikueueconfigs/mk-cfg")),
            "multikueueclusters": next(i for i, p in enumerate(deleted_paths) if p.endswith("/multikueueclusters/worker-01")),
            "secrets": next(i for i, p in enumerate(deleted_paths) if p.endswith("/secrets/multikueue-worker-01-kubeconfig")),
            "resourceflavors": next(i for i, p in enumerate(deleted_paths) if p.endswith("/resourceflavors/default-flavor")),
            "topologies": next(i for i, p in enumerate(deleted_paths) if p.endswith("/topologies/tas-topo")),
            "priorityclasses": next(i for i, p in enumerate(deleted_paths) if p.endswith("/priorityclasses/custom-high")),
        }
        self.assertLess(idx["jobsets"], idx["jobs"])
        self.assertLess(idx["jobs"], idx["pods"])
        self.assertLess(idx["deployments"], idx["replicasets"])
        self.assertLess(idx["replicasets"], idx["pods"])
        self.assertLess(idx["statefulsets"], idx["pods"])
        self.assertLess(idx["statefulsets"], idx["workloads"])
        self.assertLess(idx["pods"], idx["workloads"])
        parent_markers = ("/jobsets", "/deployments", "/statefulsets", "/jobs", "/replicasets")
        for p in deleted_paths:
            if any(m in p for m in parent_markers):
                self.assertIn("propagationPolicy=Background", p)
            if p.endswith("/pods") or "/pods?" in p:
                self.assertNotIn("propagationPolicy=Background", p)
        self.assertLess(idx["workloads"], idx["localqueues"])
        self.assertLess(idx["localqueues"], idx["clusterqueues"])
        self.assertLess(idx["clusterqueues"], idx["admissionchecks"])
        self.assertLess(idx["admissionchecks"], idx["multikueueconfigs"])
        self.assertLess(idx["multikueueconfigs"], idx["multikueueclusters"])
        self.assertLess(idx["multikueueclusters"], idx["secrets"])
        self.assertLess(idx["secrets"], idx["resourceflavors"])
        self.assertLess(idx["resourceflavors"], idx["topologies"])
        self.assertFalse(any("system-cluster-critical" in p for p in deleted_paths))

    def test_release_and_restore_t0_pod_completion_holds_prunes_partial_failures(self) -> None:
        w_mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-unit-w1", apiserver_port=16481)
        try:
            call_seq: list[tuple[str, Any]] = []
            patch_bodies: list[dict[str, Any]] = []

            def _fake_api(method: str, path: str, **kwargs: Any) -> tuple[int, bytes]:
                call_seq.append((method, path))
                if method == "PATCH" and kwargs.get("body"):
                    patch_bodies.append(json.loads(kwargs["body"].decode("utf-8")))
                return 200, b"{}"

            with mock.patch.object(w_mgr, "api_request", side_effect=_fake_api):
                fed = MultiKueueFederation(manager=w_mgr, workers={"worker-01": w_mgr}, topology=mock.MagicMock())
                state = FederationT0State(
                    held_pods_by_manager=[("mk-workloads", "mgr-p0")],
                    held_pods_by_worker={"worker-01": [("mk-workloads", "p0")]},
                )
                release_t0_pod_completion_hold(fed, state)
                self.assertEqual(state.held_pods_by_manager, [])
                self.assertEqual(state.held_pods_by_worker["worker-01"], [])
            # Verify T0_COMPLETION_HOLD_ANNOTATION is removed via merge-patch without touching Stage/pod-complete.
            self.assertEqual(len(patch_bodies), 2)
            for pb in patch_bodies:
                self.assertEqual(pb, {"metadata": {"annotations": {T0_COMPLETION_HOLD_ANNOTATION: None}}})
            self.assertCountEqual(
                call_seq,
                [
                    ("PATCH", "/api/v1/namespaces/mk-workloads/pods/mgr-p0"),
                    ("PATCH", "/api/v1/namespaces/mk-workloads/pods/p0"),
                ],
            )

            # Partial failure in restore_pod_complete_stages MUST prune already-released pods before raising.
            def _partial_fail(method: str, path: str, **_kwargs: Any) -> tuple[int, bytes]:
                if path.endswith("/pods/p-fail"):
                    return 503, b'{"message":"apiserver busy"}'
                return 200, b"{}"

            with mock.patch.object(w_mgr, "api_request", side_effect=_partial_fail):
                fed2 = MultiKueueFederation(manager=w_mgr, workers={"worker-01": w_mgr}, topology=mock.MagicMock())
                state2 = FederationT0State(
                    held_pods_by_worker={"worker-01": [("mk-workloads", "p-ok"), ("mk-workloads", "p-fail")]},
                )
                with self.assertRaises(RuntimeError):
                    restore_pod_complete_stages(fed2, state2)
                self.assertEqual(state2.held_pods_by_worker["worker-01"], [("mk-workloads", "p-fail")])
        finally:
            w_mgr.close()

    def test_setup_and_activate_federation_applies_admission_check_before_t0_bootstrap(self) -> None:
        mk06_dir = SCRIPT_DIR.parent.parent / "testscenarios" / "self-test-multikueue" / "mk06-t0-2w-saturated-worker1-overflow-worker2"
        mk_b = load_multikueue_scenario_bundle(mk06_dir, namespace_prefix="ordtest", base_port=16500)

        timeline: list[str] = []

        def _make_fake_mgr(ns: str) -> ChamberManager:
            m = ChamberManager(chamber_namespace=ns, apiserver_port=16500)

            def _rec_apply(docs: list[dict[str, Any]], **_kwargs: Any) -> None:
                kinds = [str(d.get("kind") or "") for d in docs]
                if kinds:
                    timeline.append(f"{ns}:apply:{','.join(sorted(set(kinds)))}")

            m.ensure_kwok_connection = mock.MagicMock()  # type: ignore[method-assign]
            m.wait_for_crds = mock.MagicMock()  # type: ignore[method-assign]
            m.apply_kwok_stages = mock.MagicMock()  # type: ignore[method-assign]
            m.ensure_kueue_webhook_namespace_exclusions = mock.MagicMock()  # type: ignore[method-assign]
            m.sync_kueue_configuration_to_kwok_apiserver = mock.MagicMock()  # type: ignore[method-assign]
            m.clear_workload_namespace = mock.MagicMock()  # type: ignore[method-assign]
            m.sync_kwok_nodes = mock.MagicMock()  # type: ignore[method-assign]
            m.apply_manifests_parallel = mock.MagicMock(side_effect=_rec_apply)  # type: ignore[method-assign]
            m.apply_and_wait_queues = mock.MagicMock(side_effect=lambda docs, **_kw: _rec_apply(docs))  # type: ignore[method-assign]
            return m

        mgr_c = _make_fake_mgr("ordtest-mgr")
        wrk_c = {w: _make_fake_mgr(f"ordtest-{w}") for w in mk_b.worker_order}
        fed = MultiKueueFederation(manager=mgr_c, workers=wrk_c, topology=mk_b.topology)
        try:
            def _fake_t0_mk(*_args: Any, **_kwargs: Any) -> _PairedT0BootstrapResult:
                timeline.append("bootstrap_multikueue_t0")
                return _PairedT0BootstrapResult(
                    finite_mgr_keys={("mk-workloads", "wl-t0")},
                    held_pods_by_worker={"worker-01": [("mk-workloads", "pod-t0")]},
                    held_template_workers={"worker-01"},
                    held_template_workloads_by_worker={"worker-01": {("mk-workloads", "wl-t0")}},
                    mgr_live_workload_by_synthetic={("mk-workloads", "t0pg-wl-t0"): ("mk-workloads", "wl-t0")},
                    mgr_parent_by_synthetic={("mk-workloads", "t0pg-wl-t0"): ("JobSet", "wl-t0")},
                )

            boot = "runner.multikueue_bootstrap."
            with (
                mock.patch(boot + "_clear_manager_multikueue_crs"),
                mock.patch(boot + "_bootstrap_worker_local_initial_state", return_value=([], [])),
                mock.patch(boot + "_bootstrap_multikueue_initial_workloads", side_effect=_fake_t0_mk),
                mock.patch(boot + "extract_worker_external_kubeconfig", return_value="apiVersion: v1\nkind: Config\n"),
                mock.patch(boot + "_wait_for_federation_active"),
                mock.patch(boot + "time.sleep"),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                t0_state = setup_and_activate_federation(fed, mk_b)

            # Under unified T0_COMPLETION_HOLD_ANNOTATION (C25), Stage/pod-complete is never mutated;
            # finite t0 pods, paired template workloads, and synthetic->live mappings are populated cleanly.
            self.assertEqual(t0_state.finite_workload_keys[MANAGEMENT_CLUSTER_KEY], {("mk-workloads", "wl-t0")})
            self.assertEqual(t0_state.held_pods_by_worker["worker-01"], [("mk-workloads", "pod-t0")])
            self.assertEqual(t0_state.t0_held_template_workers, {"worker-01"})
            self.assertEqual(
                t0_state.t0_held_template_workloads_by_worker["worker-01"],
                {("mk-workloads", "wl-t0")},
            )
            self.assertEqual(
                t0_state.mgr_t0_live_workload_by_synthetic[("mk-workloads", "t0pg-wl-t0")],
                ("mk-workloads", "wl-t0"),
            )
            self.assertEqual(
                t0_state.mgr_t0_parent_by_synthetic[("mk-workloads", "t0pg-wl-t0")],
                ("JobSet", "wl-t0"),
            )

            t0_idx = timeline.index("bootstrap_multikueue_t0")
            before_t0 = "\n".join(timeline[:t0_idx])
            after_t0 = "\n".join(timeline[t0_idx + 1 :])
            self.assertIn("AdmissionCheck", before_t0)
            self.assertIn("MultiKueueConfig", before_t0)
            self.assertNotIn("MultiKueueCluster", before_t0)
            self.assertIn("Secret", after_t0)
            self.assertIn("MultiKueueCluster", after_t0)
            self.assertIn("ClusterQueue", after_t0)
        finally:
            mgr_c.close()
            for wm in wrk_c.values():
                wm.close()

    def test_generated_suite_builder_invariants(self) -> None:
        suite_dir = SCRIPT_DIR.parent.parent / "testscenarios" / "self-test-multikueue"
        sys.path.insert(0, str(suite_dir))
        try:
            import generate_multikueue_self_test_suite as gen_mk  # noqa: PLC0415

            specs = gen_mk.build_all_30_scenarios()
        finally:
            if sys.path and sys.path[0] == str(suite_dir):
                sys.path.pop(0)

        self.assertEqual(len(specs), 30)
        for sp in specs:
            self.assertGreaterEqual(len(sp.workers), 2)
            self.assertLessEqual(len(sp.workers), 4)
            for ev in sp.management.workflows:
                pl = ev.get("payload") or {}
                if pl.get("objectKind") == "Pod":
                    gates = (((pl.get("object") or {}).get("spec") or {}).get("schedulingGates")) or []
                    gate_names = {g.get("name") for g in gates if isinstance(g, dict)}
                    self.assertIn("kueue.x-k8s.io/admission", gate_names)
                    self.assertNotIn("kueue.x-k8s.io/pod", gate_names)


class MultiKueueRunnerUnitTests(_ScrubbedEnvTestCase):
    """Entrypoint error contracts, shared configuration precedence, scraper salt, and replay bookkeeping."""

    def _mk_dir(self) -> Path:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        MultiKueueLoaderAndMetricsUnitTests._write_minimal_mk_dir(root)
        return root

    def test_runtime_value_error_is_not_reported_as_usage_error(self) -> None:
        root = self._mk_dir()
        # A ValueError raised while chambers are running (for example a JSON decode error) must propagate.
        with mock.patch.object(multikueue_replay, "_execute_run", side_effect=ValueError("boom while running")):
            with self.assertRaisesRegex(ValueError, "boom while running"):
                testrunner.main([str(root)])
        # An invalid flag value is still a usage error (argparse exit code 2).
        with self.assertRaises(SystemExit) as cm, contextlib.redirect_stderr(io.StringIO()):
            testrunner.main(["--duration", "not-a-duration", str(root)])
        self.assertEqual(cm.exception.code, 2)

    def test_unsupported_flag_combinations_are_rejected(self) -> None:
        root = self._mk_dir()
        mk27_dir = (
            SCRIPT_DIR.parent.parent
            / "testscenarios"
            / "self-test-multikueue"
            / "mk27-failure-3w-total-worker-outage-failover"
        )
        cases = (
            (["--cleanup-workloads", str(root)], "--cleanup-workloads is not supported"),
            (["--skip-chamber-deploy", "--worker-lost-timeout", "10s", str(root)], "--skip-chamber-deploy"),
            # mk27 carries a scenario Kueue Configuration, which a reused chamber would silently ignore.
            (["--skip-chamber-deploy", str(mk27_dir)], "--skip-chamber-deploy"),
        )
        for argv, expected in cases:
            err = io.StringIO()
            with self.subTest(argv=argv[:-1]), self.assertRaises(SystemExit), contextlib.redirect_stderr(err):
                testrunner.main(argv)
            self.assertIn(expected, err.getvalue())

    def test_cleanup_tears_down_every_chamber_and_reports_all_failures(self) -> None:
        root = self._mk_dir()
        attempted: list[str] = []

        class _FakeChamber:
            def __init__(self, chamber_namespace: str, **_kwargs: Any) -> None:
                self.chamber_namespace = chamber_namespace

            def cleanup_chamber(self) -> None:
                attempted.append(self.chamber_namespace)
                if self.chamber_namespace.endswith("worker-01"):
                    raise RuntimeError("namespace is not a chamber")
                if self.chamber_namespace.endswith("worker-02"):
                    raise RuntimeError("forbidden deleting namespace")

        with mock.patch.object(multikueue_replay, "ChamberManager", _FakeChamber):
            with self.assertRaises(RuntimeError) as ctx:
                testrunner.main(["--cleanup", "--namespace-prefix", "utmk", "--base-port", "16550", str(root)])
        err_msg = str(ctx.exception)
        self.assertIn("utmk-worker-01: namespace is not a chamber", err_msg)
        self.assertIn("utmk-worker-02: forbidden deleting namespace", err_msg)
        self.assertEqual(sorted(attempted), ["utmk-mgr", "utmk-worker-01", "utmk-worker-02"])

    def test_cleanup_installs_termination_handlers_and_closes_every_chamber(self) -> None:
        root = self._mk_dir()
        closed: list[str] = []
        handler_entered = False

        @contextlib.contextmanager
        def _fake_handlers():
            nonlocal handler_entered
            handler_entered = True
            yield {}

        class _CloseableChamber:
            def __init__(self, chamber_namespace: str, **_kwargs: Any) -> None:
                self.chamber_namespace = chamber_namespace

            def cleanup_chamber(self) -> None:
                if self.chamber_namespace.endswith("worker-01"):
                    raise RuntimeError("cleanup boom")

            def close(self) -> None:
                closed.append(self.chamber_namespace)

        with (
            mock.patch.object(multikueue_replay, "ChamberManager", _CloseableChamber),
            mock.patch.object(multikueue_replay, "termination_signal_handlers", side_effect=_fake_handlers, create=True),
        ):
            with self.assertRaises(RuntimeError):
                testrunner.main(["--cleanup", "--namespace-prefix", "utmk", "--base-port", "16550", str(root)])

        self.assertTrue(handler_entered)
        self.assertEqual(sorted(closed), ["utmk-mgr", "utmk-worker-01", "utmk-worker-02"])

    def test_plan_multikueue_chambers_addresses_and_reserved_worker_names(self) -> None:
        root = self._mk_dir()
        addrs = plan_multikueue_chambers(root, namespace_prefix="utmk", base_port=16550)
        self.assertEqual(
            [(a.cluster_key, a.chamber_namespace, a.apiserver_port) for a in addrs],
            [
                (MANAGEMENT_CLUSTER_KEY, "utmk-mgr", 16550),
                ("worker-01", "utmk-worker-01", 16551),
                ("worker-02", "utmk-worker-02", 16552),
            ],
        )
        self.assertEqual(addrs[1].secret_name, "custom-w1-sec")
        # The loader derives its chambers from the same plan, so run and cleanup always address the same ones.
        topo = load_multikueue_scenario_bundle(root, namespace_prefix="utmk", base_port=16550).topology
        self.assertEqual(
            [(w.chamber_namespace, w.apiserver_port, w.prometheus_port, w.registry_port) for w in topo.workers],
            [(a.chamber_namespace, a.apiserver_port, a.prometheus_port, a.registry_port) for a in addrs[1:]],
        )

        (root / "manager").mkdir()
        (root / "manager" / "infra.json").write_text("", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "reserved for the management cluster"):
            plan_multikueue_chambers(root)

    def test_controller_config_precedence_matches_single_chamber(self) -> None:
        parser = testrunner.build_arg_parser()
        sc_cfg = parse_kueue_configuration_payload(
            {
                "apiVersion": "config.kueue.x-k8s.io/v1beta2",
                "kind": "Configuration",
                "fairSharing": {"enable": True},
                "admissionFairSharing": {"usageHalfLifeTime": "10m", "usageSamplingInterval": "5m"},
                "multiKueue": {"workerLostTimeout": "40s"},
            },
            source_desc="test cfg",
        )

        def _resolve(argv: list[str], **kwargs: Any) -> Any:
            return resolve_chamber_controller_config(
                parser.parse_args(argv), sc_cfg, parser=parser, max_run_seconds=None, **kwargs
            )

        # FAIR_SHARING beats the scenario Configuration for every chamber, and --no-fair-sharing beats both.
        with mock.patch.dict(os.environ, {"FAIR_SHARING": "false"}):
            self.assertFalse(_resolve([]).enable_fair_sharing)
            self.assertTrue(_resolve(["--fair-sharing"]).enable_fair_sharing)
        with mock.patch.dict(os.environ):
            os.environ.pop("FAIR_SHARING", None)
            self.assertTrue(_resolve([]).enable_fair_sharing)
            self.assertFalse(_resolve(["--no-fair-sharing"]).enable_fair_sharing)

            # AdmissionFairSharing flags override single fields and keep the scenario's other fields.
            afs = _resolve(["--afs-sampling-interval", "1m"]).admission_fair_sharing
            self.assertTrue(afs.enabled)
            self.assertAlmostEqual(afs.effective_usage_sampling_interval_sec, 60.0)
            self.assertAlmostEqual(afs.effective_usage_half_life_sec, 600.0)

            # Only the management chamber resolves Configuration.multiKueue; durations scale with --speedup.
            self.assertIsNone(_resolve(["--speedup", "4"]).multi_kueue_config)
            self.assertNotIn("multi_kueue_config", _resolve([]).chamber_kwargs())
            mgr_cfg = _resolve(["--speedup", "4"], multikueue_manager=True).multi_kueue_config
            self.assertAlmostEqual(mgr_cfg.effective_worker_lost_timeout_sec, 10.0)
            cli_cfg = _resolve(
                ["--speedup", "4", "--worker-lost-timeout", "20s"], multikueue_manager=True
            ).multi_kueue_config
            self.assertAlmostEqual(cli_cfg.effective_worker_lost_timeout_sec, 5.0)

    def test_cluster_progress_completion_incarnations_reappearance_and_vanished_grace(self) -> None:
        t0_key = ("ns", "wl-t0")
        job_wl = ("ns", "job-job-a-abc12")
        by_owner = {("ns", "Job", "job-a"): job_wl[1]}
        prog = _ClusterProgress(namespaces=["ns"], finite_init={t0_key})
        prog.submitted.append(("ns", "Job", "job-a", 0))

        prog.observe(set(), by_owner, {t0_key, job_wl}, now=0.0)
        self.assertFalse(prog.all_done())
        prog.observe({job_wl}, by_owner, {t0_key, job_wl}, now=1.0)
        self.assertFalse(prog.all_done(), "the finite t0 workload is still running")

        # Kueue may delete and re-create a Workload under the same name: a short absence is not completion.
        prog.observe({job_wl}, by_owner, {job_wl}, now=2.0)
        prog.observe({job_wl}, by_owner, {t0_key, job_wl}, now=3.0)
        prog.observe({job_wl}, by_owner, {job_wl}, now=4.0)
        prog.observe({job_wl}, by_owner, {job_wl}, now=4.0 + VANISHED_WORKLOAD_GRACE_SEC - 0.1)
        self.assertFalse(prog.all_done())
        # A workload that stays gone (its parent was deleted) is terminal, so replay cannot hang on it.
        prog.observe({job_wl}, by_owner, {job_wl}, now=4.0 + VANISHED_WORKLOAD_GRACE_SEC)
        self.assertTrue(prog.all_done())

        # Reappearing vanished Workload (present & unfinished again) reactivates progress tracking (C27).
        prog.observe({job_wl}, by_owner, {t0_key, job_wl}, now=4.0 + VANISHED_WORKLOAD_GRACE_SEC + 1.0)
        self.assertFalse(prog.all_done())

        # C27: A vanished finite_init workload (already existed at t0, deleted/GC'd before first poll)
        # resolves after VANISHED_WORKLOAD_GRACE_SEC (never deadlocking replay).
        vanished_init = _ClusterProgress(namespaces=["ns"], finite_init={t0_key})
        vanished_init.observe(set(), {}, set(), now=0.0)
        vanished_init.observe(set(), {}, set(), now=VANISHED_WORKLOAD_GRACE_SEC - 0.1)
        self.assertFalse(vanished_init.all_done())
        vanished_init.observe(set(), {}, set(), now=VANISHED_WORKLOAD_GRACE_SEC)
        self.assertTrue(vanished_init.all_done())

        # An unseen submitted scheduled workflow (whose Workload has never appeared yet) is NOT presumed finished.
        unseen_sched = _ClusterProgress(namespaces=["ns"], finite_init=set())
        unseen_sched.submitted.append(("ns", "Job", "pending-job", 0))
        unseen_sched.observe(set(), {}, set(), now=0.0)
        unseen_sched.observe(set(), {}, set(), now=1000.0)
        self.assertFalse(unseen_sched.all_done())

        # t0 deletion (cancelled_init) and cancelled scheduled workflow satisfy all_done().
        t0_del = _ClusterProgress(namespaces=["ns"], finite_init={t0_key})
        self.assertFalse(t0_del.all_done())
        t0_del.cancelled_init.add(t0_key)
        self.assertTrue(t0_del.all_done())

        cancelled = _ClusterProgress(namespaces=["ns"], finite_init=set())
        cancelled.submitted.append(("ns", "Job", "never-admitted", 0))
        self.assertFalse(cancelled.all_done())
        cancelled.cancelled.add(("ns", "Job", "never-admitted", 0))
        self.assertTrue(cancelled.all_done())

        # Incarnation tracking: incarnation 0 & 1 of the same (ns, Job, name) bind distinct Workloads.
        inc_prog = _ClusterProgress(namespaces=["ns"], finite_init=set())
        inc0 = ("ns", "Job", "recreated", 0)
        inc1 = ("ns", "Job", "recreated", 1)
        wl0 = ("ns", "job-recreated-11111")
        wl1 = ("ns", "job-recreated-22222")
        inc_prog.submitted.append(inc0)
        inc_prog.observe({wl0}, {("ns", "Job", "recreated"): wl0[1]}, {wl0}, now=1.0)
        self.assertTrue(inc_prog.all_done())
        inc_prog.submitted.append(inc1)
        # While only wl0 is listed, inc1 must NOT reuse wl0 (already bound to inc0).
        inc_prog.observe({wl0}, {("ns", "Job", "recreated"): wl0[1]}, {wl0}, now=2.0)
        self.assertNotIn(inc1, inc_prog.workload_of)
        self.assertFalse(inc_prog.all_done())
        # Once wl1 appears and finishes, inc1 binds wl1 and completes.
        inc_prog.observe({wl0, wl1}, {("ns", "Job", "recreated"): wl1[1]}, {wl1}, now=3.0)
        self.assertEqual(inc_prog.workload_of[inc1], wl1[1])
        self.assertTrue(inc_prog.all_done())

        # Scheduled Deployments live in submitted_deployments and never block all_done().
        dep_prog = _ClusterProgress(namespaces=["ns"], finite_init=set())
        dep_prog.submitted_deployments.append(("ns", "Deployment", "serving-dep", 0))
        self.assertTrue(dep_prog.all_done())

    def test_poll_workloads_detailed_owner_kind_matching_and_delete_rest_path(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-poll-unit", apiserver_port=16487)
        self.addCleanup(mgr.close)
        workloads = [
            # Older terminating Job Workload
            {
                "metadata": {
                    "name": "job-shared-11111",
                    "namespace": "team",
                    "creationTimestamp": "2026-07-01T00:00:01Z",
                    "deletionTimestamp": "2026-07-01T00:00:05Z",
                    "ownerReferences": [{"kind": "Job", "name": "shared"}],
                },
                "status": {"conditions": [{"type": "Finished", "status": "True", "reason": "Succeeded"}]},
            },
            # Newer active Job Workload for same owner name
            {
                "metadata": {
                    "name": "job-shared-22222",
                    "namespace": "team",
                    "creationTimestamp": "2026-07-01T00:00:06Z",
                    "ownerReferences": [{"kind": "Job", "name": "shared"}],
                },
                "status": {"conditions": [{"type": "Admitted", "status": "True"}]},
            },
            # JobSet Workload sharing the same owner name "shared" -> must NOT collide with Job!
            {
                "metadata": {
                    "name": "jobset-shared-33333",
                    "namespace": "team",
                    "creationTimestamp": "2026-07-01T00:00:02Z",
                    "ownerReferences": [{"kind": "JobSet", "name": "shared"}],
                },
                "status": {"conditions": [{"type": "Evicted", "status": "True"}]},
            },
        ]
        with mock.patch.object(mgr, "list_items", return_value=workloads):
            res = _poll_workloads_detailed(mgr, ["team"], fast_fail=True)
        assert res is not None
        finished, by_owner, present, evicted = res
        self.assertEqual(by_owner[("team", "Job", "shared")], "job-shared-22222")
        self.assertEqual(by_owner[("team", "JobSet", "shared")], "jobset-shared-33333")
        self.assertEqual(finished, {("team", "job-shared-11111")})
        self.assertEqual(evicted, {("team", "jobset-shared-33333")})
        self.assertEqual(len(present), 3)

        # _delete_rest_path covers MultiKueue CRDs, LWS, and Ray CRDs accurately.
        self.assertEqual(
            _delete_rest_path("", "AdmissionCheck", "ignored", "mk-ac"),
            "/apis/kueue.x-k8s.io/v1beta2/admissionchecks/mk-ac",
        )
        self.assertEqual(
            _delete_rest_path("", "MultiKueueConfig", "ignored", "mk-cfg"),
            "/apis/kueue.x-k8s.io/v1beta2/multikueueconfigs/mk-cfg",
        )
        self.assertEqual(
            _delete_rest_path("", "MultiKueueCluster", "ignored", "worker-01"),
            "/apis/kueue.x-k8s.io/v1beta2/multikueueclusters/worker-01",
        )
        self.assertEqual(
            _delete_rest_path("", "LeaderWorkerSet", "team", "lws-1"),
            "/apis/leaderworkerset.x-k8s.io/v1/namespaces/team/leaderworkersets/lws-1",
        )
        self.assertEqual(
            _delete_rest_path("", "RayJob", "team", "rj-1"),
            "/apis/ray.io/v1/namespaces/team/rayjobs/rj-1",
        )
        self.assertEqual(
            _delete_rest_path("", "RayCluster", "team", "rc-1"),
            "/apis/ray.io/v1/namespaces/team/rayclusters/rc-1",
        )

    def test_replay_deferred_infra_repush_and_outage_annotation_deleted_guard(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utrep", base_port=16580)
        # Clear scheduled workflows and add two infra events:
        # 1) Deferred CQ deletion (deferred on first call, succeeds on retry)
        # 2) Deleted MultiKueueCluster carrying CLUSTER_OUTAGE_ANNOTATION (must NOT trigger outage simulation!)
        mk_b.management.scheduled_workflows = []
        mk_b.management.scheduled_infra_events = [
            ScheduledInfraEvent(
                target_wall_offset_sec=0.0,
                seq=0,
                raw_offset_sec=0.0,
                raw_offset_from_t0_sec=0.0,
                event_timestamp=_ts(1),
                event_type="Deleted",
                object_kind="ClusterQueue",
                name="cq-temp",
                manifest={},
            ),
            ScheduledInfraEvent(
                target_wall_offset_sec=0.0,
                seq=1,
                raw_offset_sec=0.0,
                raw_offset_from_t0_sec=0.0,
                event_timestamp=_ts(1),
                event_type="Deleted",
                object_kind="MultiKueueCluster",
                name="worker-01",
                manifest={"metadata": {"name": "worker-01", "annotations": {CLUSTER_OUTAGE_ANNOTATION: "true"}}},
            ),
        ]
        mgr_c = ChamberManager(chamber_namespace="utrep-mgr", apiserver_port=16580)
        w1_c = ChamberManager(chamber_namespace="utrep-worker-01", apiserver_port=16581)
        w2_c = ChamberManager(chamber_namespace="utrep-worker-02", apiserver_port=16582)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        cq_calls = 0
        seen_events: list[tuple[str, str]] = []

        def _fake_exec_infra(_c_mgr, _bundle, ie, _wall_elapsed, **_kw):
            nonlocal cq_calls
            seen_events.append((ie.object_kind, ie.event_type))
            if ie.object_kind == "ClusterQueue":
                cq_calls += 1
                if cq_calls == 1:
                    return True, "dependent workloads still active"
            return False, ""

        # Drive session.run() with a mocked monotonic clock so deferred re-push executes immediately without sleeping.
        clock = [0.0]

        def _fake_sleep(sec: float) -> None:
            clock[0] += max(sec, 1.1)

        with (
            mock.patch.object(multikueue_replay, "execute_scheduled_infra_event", side_effect=_fake_exec_infra),
            mock.patch.object(multikueue_replay, "_simulate_worker_cluster_outage") as m_outage,
            mock.patch.object(multikueue_replay, "_poll_workloads_detailed", return_value=(set(), {}, set(), set())),
            mock.patch.object(multikueue_replay, "query_multikueue_status", side_effect=RuntimeError("skip")),
            mock.patch("runner.multikueue_replay.time.monotonic", side_effect=lambda: clock[0]),
            mock.patch("runner.multikueue_replay.time.sleep", side_effect=_fake_sleep),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            session = _MultiKueueReplaySession(
                fed,
                mk_b,
                max_run_seconds=10.0,
                status_interval_sec=30.0,
                wait_for_completion=True,
                finite_initial_workload_keys={},
                cached_snapshots={},
                offline_workers=set(),
            )
            res = session.run()

        self.assertEqual(res.stop_reason, "completed")
        # CQ deletion was deferred once and re-pushed onto infra_heap until it succeeded on attempt 2.
        self.assertEqual(cq_calls, 2)
        # Deleted MultiKueueCluster ignored CLUSTER_OUTAGE_ANNOTATION and went to execute_scheduled_infra_event.
        m_outage.assert_not_called()
        self.assertIn(("MultiKueueCluster", "Deleted"), seen_events)

        # Direct test of _simulate_worker_cluster_outage (down=True and recovery down=False).
        cached: dict[str, dict[str, Any] | None] = {}
        offline: set[str] = set()
        outage_epochs: dict[str, float] = {}
        unreachable: set[str] = {"worker-01"}
        snap_pre = {"nodes": [{"metadata": {"name": "n0"}}], "workloads": [], "pods": []}
        ok_proc = subprocess.CompletedProcess(["kubectl"], 0, "", "")
        with (
            mock.patch.object(w1_c, "capture_cluster_saturation_snapshot", return_value=dict(snap_pre)),
            mock.patch.object(w1_c, "host_kubectl", return_value=ok_proc) as m_hk,
            mock.patch.object(w1_c, "ensure_kwok_connection") as m_conn,
            mock.patch.object(multikueue_replay, "_run_interruptible_kubectl", return_value=ok_proc),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            _simulate_worker_cluster_outage(
                fed,
                "worker-01",
                down=True,
                wall_elapsed=2.0,
                cached_snapshots=cached,
                offline_workers=offline,
                worker_outage_epochs=outage_epochs,
                unreachable_workers=unreachable,
            )
            self.assertIn("worker-01", offline)
            self.assertIn("worker-01", outage_epochs)
            self.assertIsNotNone(cached["worker-01"])
            assert cached["worker-01"] is not None
            self.assertIn("capturedAtEpoch", cached["worker-01"])
            self.assertIn("--replicas=0", m_hk.call_args.args[0])

            _simulate_worker_cluster_outage(
                fed,
                "worker-01",
                down=False,
                wall_elapsed=5.0,
                cached_snapshots=cached,
                offline_workers=offline,
                worker_outage_epochs=outage_epochs,
                unreachable_workers=unreachable,
            )
            self.assertNotIn("worker-01", offline)
            self.assertNotIn("worker-01", outage_epochs)
            self.assertNotIn("worker-01", unreachable)
            self.assertIn("--replicas=1", m_hk.call_args.args[0])
            m_conn.assert_called_once()

            # Outage must mark offline_workers BEFORE scale --replicas=0, and abort cleanly on stop.
            offline_at_scale: list[bool] = []
            with (
                mock.patch.object(w1_c, "capture_cluster_saturation_snapshot", return_value=dict(snap_pre)),
                mock.patch.object(
                    w1_c,
                    "host_kubectl",
                    side_effect=lambda cmd, **_kw: (
                        offline_at_scale.append("worker-01" in offline_2) if "--replicas=0" in cmd else None,
                        ok_proc,
                    )[1],
                ),
                mock.patch.object(multikueue_replay, "_run_interruptible_kubectl", return_value=ok_proc),
            ):
                offline_2: set[str] = set()
                epochs_2: dict[str, float] = {}
                ivs_2: dict[str, list[tuple[float, float | None]]] = {}
                _simulate_worker_cluster_outage(
                    fed,
                    "worker-01",
                    down=True,
                    wall_elapsed=1.0,
                    cached_snapshots={},
                    offline_workers=offline_2,
                    worker_outage_epochs=epochs_2,
                    worker_outage_intervals=ivs_2,
                )
                self.assertEqual(offline_at_scale, [True])

            # Stop requested before outage starts -> no host_kubectl, no offline/epoch/interval mutations.
            offline_stop: set[str] = set()
            epochs_stop: dict[str, float] = {}
            ivs_stop: dict[str, list[tuple[float, float | None]]] = {}
            with mock.patch.object(w1_c, "host_kubectl") as m_hk_stop:
                _simulate_worker_cluster_outage(
                    fed,
                    "worker-01",
                    down=True,
                    wall_elapsed=1.0,
                    cached_snapshots={},
                    offline_workers=offline_stop,
                    worker_outage_epochs=epochs_stop,
                    worker_outage_intervals=ivs_stop,
                    is_stop_requested=lambda: True,
                )
            m_hk_stop.assert_not_called()
            self.assertEqual(offline_stop, set())
            self.assertEqual(epochs_stop, {})
            self.assertEqual(ivs_stop, {})

            # Stop flips True only after snapshot -> no --replicas=0 and open interval/epoch rolled back.
            stop_flag = [False]
            offline_mid: set[str] = set()
            epochs_mid: dict[str, float] = {}
            ivs_mid: dict[str, list[tuple[float, float | None]]] = {}

            def _snap_then_stop(**_kw: Any) -> dict[str, Any]:
                stop_flag[0] = True
                return dict(snap_pre)

            with (
                mock.patch.object(w1_c, "capture_cluster_saturation_snapshot", side_effect=_snap_then_stop),
                mock.patch.object(w1_c, "host_kubectl") as m_hk_mid,
            ):
                _simulate_worker_cluster_outage(
                    fed,
                    "worker-01",
                    down=True,
                    wall_elapsed=1.0,
                    cached_snapshots={},
                    offline_workers=offline_mid,
                    worker_outage_epochs=epochs_mid,
                    worker_outage_intervals=ivs_mid,
                    is_stop_requested=lambda: stop_flag[0],
                )
            m_hk_mid.assert_not_called()
            self.assertEqual(offline_mid, set())
            self.assertEqual(epochs_mid, {})
            self.assertEqual(ivs_mid, {})

            # Per-worker FIFO outage ordering even when multiple transitions launch while first blocks.
            fifo_session = _MultiKueueReplaySession(
                fed,
                mk_b,
                max_run_seconds=10.0,
                status_interval_sec=30.0,
                wait_for_completion=True,
                finite_initial_workload_keys={},
                cached_snapshots={},
                offline_workers=set(),
            )
            self.addCleanup(fifo_session.close)
            first_started = threading.Event()
            release_first = threading.Event()
            seen_downs: list[bool] = []

            def _ordered_outage(_fed: Any, _cname: str, *, down: bool, **_kw: Any) -> None:
                is_first = not seen_downs
                seen_downs.append(down)
                if is_first:
                    first_started.set()
                    release_first.wait(timeout=5.0)

            with mock.patch.object(multikueue_replay, "_simulate_worker_cluster_outage", side_effect=_ordered_outage):
                seq = [True, False, True, False, True]
                for idx_o, d_flag in enumerate(seq):
                    fifo_session._launch_worker_outage_async("worker-01", down=d_flag, wall_elapsed=float(idx_o))
                self.assertTrue(first_started.wait(timeout=5.0))
                self.assertEqual(seen_downs, [True])
                release_first.set()
                for th in list(fifo_session._outage_threads):
                    th.join(timeout=5.0)
            self.assertEqual(seen_downs, seq)

            # 0-node management initial Deployments and _has_wall_cap(--duration 0).
            self.assertEqual(
                _replayed_initial_deployments(
                    MANAGEMENT_CLUSTER_KEY,
                    SimpleNamespace(nodes=[], initial_deployments=[SimpleNamespace(desired_replicas=1)]),  # type: ignore[arg-type]
                ),
                [],
            )
            fifo_session.bundles[MANAGEMENT_CLUSTER_KEY].nodes = []
            fifo_session.bundles[MANAGEMENT_CLUSTER_KEY].initial_deployments = [
                SimpleNamespace(namespace="team", applied_name="web", local_queue_name="lq", desired_replicas=1)  # type: ignore[list-item]
            ]
            rebuilt_zero_mgr = _MultiKueueReplaySession(
                fed,
                mk_b,
                max_run_seconds=0.0,
                status_interval_sec=30.0,
                wait_for_completion=True,
                finite_initial_workload_keys={},
                cached_snapshots={},
                offline_workers=set(),
            )
            self.addCleanup(rebuilt_zero_mgr.close)
            self.assertFalse(rebuilt_zero_mgr.has_serving_deployments)
            self.assertFalse(rebuilt_zero_mgr._has_active_serving_deployments())
            self.assertEqual(rebuilt_zero_mgr.submitted_non_cancelled[MANAGEMENT_CLUSTER_KEY], {})
            self.assertFalse(rebuilt_zero_mgr._has_wall_cap())
            rebuilt_zero_mgr.max_run_seconds = None
            self.assertFalse(rebuilt_zero_mgr._has_wall_cap())
            rebuilt_zero_mgr.max_run_seconds = 5.0
            self.assertTrue(rebuilt_zero_mgr._has_wall_cap())

    def test_report_metrics_concurrent_scrape_and_outage_t0_handoff(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utmet", base_port=16590)
        mgr_c = ChamberManager(chamber_namespace="utmet-mgr", apiserver_port=16590, prometheus_port=19590)
        w1_c = ChamberManager(chamber_namespace="utmet-worker-01", apiserver_port=16591, prometheus_port=19591)
        w2_c = ChamberManager(chamber_namespace="utmet-worker-02", apiserver_port=16592, prometheus_port=19592)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        mgr_c.wait_for_prometheus_scrape = mock.MagicMock(return_value=205)  # type: ignore[method-assign]
        w1_c.ensure_prometheus_connection = mock.MagicMock()  # type: ignore[method-assign]
        w1_c.wait_for_prometheus_scrape = mock.MagicMock(side_effect=AssertionError("offline worker must not wait for scrape"))  # type: ignore[method-assign]
        w2_c.wait_for_prometheus_scrape = mock.MagicMock(return_value=206)  # type: ignore[method-assign]

        captured_collect: dict[str, Any] = {}
        captured_compute: dict[str, Any] = {}

        def _fake_collect(**kwargs: Any) -> MultiKueueMetricsBundle:
            captured_collect.update(kwargs)
            return MultiKueueMetricsBundle(workers={}, start_epoch=100.0, end_epoch=200.0, query_end_epoch=206.0)

        def _fake_compute(bundle: Any, **kwargs: Any) -> dict[str, Any]:
            captured_compute.update(kwargs)
            return {"metadata": {}, "dispatchSummary": {}, "latencies": {}, "saturation": {}}

        with tempfile.TemporaryDirectory() as tmp_out:
            json_out = Path(tmp_out) / "sub" / "mk-report.json"
            args = SimpleNamespace(metrics_json_out=str(json_out))
            with (
                mock.patch.object(multikueue_replay, "collect_multikueue_metrics", side_effect=_fake_collect),
                mock.patch.object(multikueue_replay, "compute_multikueue_report", side_effect=_fake_compute),
                mock.patch.object(multikueue_replay, "print_multikueue_report"),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                _report_metrics(
                    args,  # type: ignore[arg-type]
                    fed,
                    mk_b,
                    ReplayResult(start_epoch=100.0, end_epoch=200.0, submitted_count=5, total_pods=12),
                    cached_snapshots={"worker-01": {"nodes": [], "workloads": [], "pods": []}},
                    end_snapshots={"__manager__": {"nodes": [], "workloads": [], "pods": []}, "worker-02": {"nodes": [], "workloads": [], "pods": []}},
                    offline_workers={"worker-01"},
                    worker_outage_epochs={"worker-01": 150.0},
                    t0_workload_count=3,
                )
            self.assertTrue(json_out.is_file())

        mgr_c.wait_for_prometheus_scrape.assert_called_once_with(200.0)
        w2_c.wait_for_prometheus_scrape.assert_called_once_with(200.0)
        w1_c.ensure_prometheus_connection.assert_called_once_with(timeout_sec=5.0)
        self.assertEqual(captured_collect["offline_workers"], frozenset({"worker-01"}))
        self.assertEqual(captured_collect["worker_outage_epochs"], {"worker-01": 150.0})
        self.assertIn("worker-01", captured_collect["pre_collected_snapshots"])
        self.assertEqual(captured_compute["jobset_count"], 8)  # 5 submitted + 3 t0_workload_count
        self.assertEqual(captured_compute["total_pods"], 12)

        # Fallback path when t0_state is None must read lk.source_iwl.pods on initial_links (mk28 t0-only).
        mk28_dir = SCRIPT_DIR.parents[1] / "testscenarios" / "self-test-multikueue" / "mk28-failure-3w-node-failure-accelerated-wfpr-tas"
        mk28_b = load_multikueue_scenario_bundle(mk28_dir, namespace_prefix="utmk28", base_port=16690)
        t0_wls, t0_pods = multikueue_replay._count_t0_workloads_and_pods(mk28_b, None)
        self.assertGreater(t0_wls, 0)
        self.assertGreater(t0_pods, 0)

    def test_multikueue_auto_scrape_base_ports_and_no_cleanup_port_forward_output(self) -> None:
        root = self._mk_dir()
        parser = testrunner.build_arg_parser()

        # 1) Short MultiKueue replay (<=120s) auto-selects 2s scrape interval unless overridden or --skip-chamber-deploy.
        argv_short = ["--namespace-prefix", "utauto", "--base-port", "16600", "--base-prometheus-port", "19600", "--base-registry-port", "30600", str(root)]
        args_short = parser.parse_args(argv_short)
        args_short.scenario_dir = Path(args_short.scenario_pos)
        plan_short = multikueue_replay._plan_run(args_short, parser, raw_argv=argv_short)
        self.assertEqual(args_short.scrape_interval, "2s")
        self.assertIsNotNone(plan_short.auto_scrape_planned_sec)
        self.assertEqual(plan_short.mk_bundle.topology.manager_prometheus_port, 19600)
        self.assertEqual([w.prometheus_port for w in plan_short.mk_bundle.topology.workers], [19601, 19602])
        self.assertEqual(plan_short.mk_bundle.topology.manager_registry_port, 30600)
        self.assertEqual([w.registry_port for w in plan_short.mk_bundle.topology.workers], [30601, 30602])

        # Explicit --scrape-interval 10s, PROMETHEUS_SCRAPE_INTERVAL, and --skip-chamber-deploy do NOT auto-switch to 2s.
        argv_exp = ["--scrape-interval", "10s", str(root)]
        args_exp = parser.parse_args(argv_exp)
        args_exp.scenario_dir = Path(args_exp.scenario_pos)
        plan_exp = multikueue_replay._plan_run(args_exp, parser, raw_argv=argv_exp)
        self.assertEqual(args_exp.scrape_interval, "10s")
        self.assertIsNone(plan_exp.auto_scrape_planned_sec)

        with mock.patch.dict(os.environ, {"PROMETHEUS_SCRAPE_INTERVAL": "15s"}):
            env_parser = testrunner.build_arg_parser()
            argv_env = [str(root)]
            args_env = env_parser.parse_args(argv_env)
            args_env.scenario_dir = Path(args_env.scenario_pos)
            plan_env = multikueue_replay._plan_run(args_env, env_parser, raw_argv=argv_env)
            self.assertEqual(args_env.scrape_interval, "15s")
            self.assertIsNone(plan_env.auto_scrape_planned_sec)

        argv_skip = ["--skip-chamber-deploy", str(root)]
        args_skip = parser.parse_args(argv_skip)
        args_skip.scenario_dir = Path(args_skip.scenario_pos)
        plan_skip = multikueue_replay._plan_run(args_skip, parser, raw_argv=argv_skip)
        self.assertEqual(args_skip.scrape_interval, "10s")
        self.assertIsNone(plan_skip.auto_scrape_planned_sec)

        # Conflicting --base-prometheus-port / --prometheus-port (or registry) raises usage error.
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            testrunner.main(["--dry-run", "--base-prometheus-port", "19600", "--prometheus-port", "19700", str(root)])
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            testrunner.main(["--dry-run", "--base-registry-port", "30600", "--registry-port", "30700", str(root)])
        # MultiKueue-only --base-prometheus-port / --base-registry-port rejected on single-chamber scenario.
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            testrunner.main(["--dry-run", "--base-prometheus-port", "19600", str(root / "management")])

        # 2) --no-cleanup prints `make port-forward` instructions for manager and every worker.
        argv_keep = ["--no-cleanup", "--no-metrics-report", "--namespace-prefix", "utkeep", "--base-port", "16610", str(root)]
        args_keep = parser.parse_args(argv_keep)
        args_keep.scenario_dir = Path(args_keep.scenario_pos)
        plan_keep = multikueue_replay._plan_run(args_keep, parser, raw_argv=argv_keep)

        @contextlib.contextmanager
        def _fake_managed(fed_obj, **_kw):
            yield fed_obj

        out_keep = io.StringIO()
        with (
            mock.patch.object(multikueue_replay, "managed_multikueue_chambers", side_effect=_fake_managed),
            mock.patch.object(multikueue_replay, "setup_and_activate_federation", return_value=FederationT0State()),
            mock.patch.object(multikueue_replay, "release_t0_pod_completion_hold"),
            mock.patch.object(multikueue_replay, "restore_pod_complete_stages"),
            mock.patch.object(
                multikueue_replay,
                "run_multikueue_scenario_replay",
                return_value=ReplayResult(start_epoch=10.0, end_epoch=12.0, submitted_count=1, total_pods=1),
            ),
            contextlib.redirect_stdout(out_keep),
        ):
            rc = multikueue_replay._execute_run(args_keep, plan_keep, raw_argv=argv_keep)
        self.assertEqual(rc, 0)
        keep_txt = out_keep.getvalue()
        self.assertIn("make port-forward NAMESPACE=utkeep-mgr LOCAL_APISERVER_PORT=16610", keep_txt)
        self.assertIn("make port-forward-prometheus NAMESPACE=utkeep-mgr LOCAL_PROMETHEUS_PORT=", keep_txt)
        self.assertNotIn("LOCAL_APISERVER_PORT=16610 LOCAL_PROMETHEUS_PORT=", keep_txt)
        self.assertIn("make port-forward NAMESPACE=utkeep-worker-01 LOCAL_APISERVER_PORT=16611", keep_txt)
        self.assertIn("make port-forward-prometheus NAMESPACE=utkeep-worker-01 LOCAL_PROMETHEUS_PORT=", keep_txt)
        self.assertIn("make port-forward NAMESPACE=utkeep-worker-02 LOCAL_APISERVER_PORT=16612", keep_txt)
        self.assertIn("make port-forward-prometheus NAMESPACE=utkeep-worker-02 LOCAL_PROMETHEUS_PORT=", keep_txt)

    def test_scrapers_share_one_random_per_run_hash_salt(self) -> None:
        env_a = shared_hash_salt_env({})
        env_b = shared_hash_salt_env({})
        self.assertRegex(env_a[HASH_SALT_ENV], r"^[0-9a-f]{64}$")
        self.assertNotEqual(env_a[HASH_SALT_ENV], env_b[HASH_SALT_ENV], "the salt must differ between runs")
        self.assertEqual(shared_hash_salt_env({HASH_SALT_ENV: "operator-salt"})[HASH_SALT_ENV], "operator-salt")

        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utmk", base_port=16550)
        fake_chamber = SimpleNamespace(kubeconfig_path=Path("/nonexistent/kubeconfig"))
        federation = SimpleNamespace(manager=fake_chamber, workers={w: fake_chamber for w in mk_b.worker_order})
        args = SimpleNamespace(
            scrape_output_dir=str(root / "scrapes"),
            scraper_bin="cluster-scraper",
            scrape_hash_names=True,
            scrape_interval_sec=30,
        )
        started: list[dict[str, Any]] = []
        barriers: list[int] = []

        def _fake_start(_bin: Path, _kubeconfig: Path, out_dir: Path, **kwargs: Any) -> Any:
            started.append({"dir": out_dir.name, **kwargs})
            return SimpleNamespace(output_dir=out_dir, proc=mock.MagicMock(), log_fh=mock.MagicMock())

        def _fake_barrier(_dir: Path, _proc: Any, *, expected_multikueue_clusters: int, **_kwargs: Any) -> None:
            barriers.append(expected_multikueue_clusters)

        with (
            mock.patch.object(multikueue_replay, "resolve_scraper_binary", return_value=Path("cluster-scraper")),
            mock.patch.object(multikueue_replay, "start_cluster_scraper", side_effect=_fake_start),
            mock.patch.object(multikueue_replay, "wait_for_scraper_t0_barrier", side_effect=_fake_barrier),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            scrapers = multikueue_replay._start_scrapers(args, federation, mk_b)
        self.assertEqual(len(scrapers), 3)
        self.assertEqual([c["cluster_name"] for c in started], ["management", "worker-01", "worker-02"])
        self.assertEqual([c["dir"] for c in started], ["management", "worker-01", "worker-02"])
        salts = {c["env"][HASH_SALT_ENV] for c in started}
        self.assertEqual(len(salts), 1, "management and workers must hash with the same salt")
        self.assertRegex(salts.pop(), r"^[0-9a-f]{64}$")
        self.assertCountEqual(barriers, [2, 0, 0])

        # A scraper that fails its t0 barrier stops the ones already started instead of leaking them.
        with (
            mock.patch.object(multikueue_replay, "resolve_scraper_binary", return_value=Path("cluster-scraper")),
            mock.patch.object(multikueue_replay, "start_cluster_scraper", side_effect=_fake_start),
            mock.patch.object(multikueue_replay, "wait_for_scraper_t0_barrier", side_effect=RuntimeError("barrier")),
            mock.patch.object(multikueue_replay, "stop_cluster_scrapers") as m_stop,
        ):
            with self.assertRaisesRegex(RuntimeError, "barrier"):
                multikueue_replay._start_scrapers(args, federation, mk_b)
        self.assertEqual(len(m_stop.call_args.args[0]), 3)

    def test_scraper_t0_barrier_ready_file_jsonl_fallback_empty_guard_and_stop(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            scrape_dir = Path(tmp)
            proc = mock.MagicMock()
            proc.poll.return_value = None

            # 1) KUEUE_OPTIMIZER_READY_FILE fast-path returns immediately even without infra.json.
            ready_file = scrape_dir / "ready.marker"
            ready_file.write_text("ready\n", encoding="utf-8")
            with mock.patch("runner.scraper_proc.time.sleep") as m_sleep:
                wait_for_scraper_t0_barrier(
                    scrape_dir,
                    proc,
                    expected_nodes=5,
                    expected_cqs=2,
                    expected_multikueue_clusters=2,
                    ready_file=ready_file,
                )
            m_sleep.assert_not_called()

            # 2) Empty infra.json with all-zero expected counts must NOT pass (times out cleanly).
            (scrape_dir / "infra.json").write_text("", encoding="utf-8")
            with mock.patch("runner.scraper_proc.time.sleep"):
                with self.assertRaisesRegex(RuntimeError, "Timed out"):
                    wait_for_scraper_t0_barrier(
                        scrape_dir,
                        proc,
                        expected_nodes=0,
                        expected_cqs=0,
                        expected_multikueue_clusters=0,
                        timeout_sec=0.01,
                    )

            # 3) JSONL eventType == "New" fallback ignores Update/Deleted events and only counts New / omitted eventType.
            lines = [
                '{"eventType":"Update","payload":{"kind":"Node"}}',
                '{"eventType":"Deleted","payload":{"kind":"ClusterQueue"}}',
                '{"eventType":"New","payload":{"kind":"Node"}}',
                '{"eventType":"New","payload":{"kind":"ClusterQueue"}}',
            ]
            (scrape_dir / "infra.json").write_text("\n".join(lines) + "\n", encoding="utf-8")
            with mock.patch("runner.scraper_proc.time.sleep"):
                wait_for_scraper_t0_barrier(scrape_dir, proc, expected_nodes=1, expected_cqs=1)
                # Update/Deleted did not satisfy a 2-Node requirement.
                with self.assertRaisesRegex(RuntimeError, "Timed out"):
                    wait_for_scraper_t0_barrier(scrape_dir, proc, expected_nodes=2, expected_cqs=1, timeout_sec=0.01)
                with self.assertRaisesRegex(RuntimeError, "Timed out"):
                    wait_for_scraper_t0_barrier(
                        scrape_dir,
                        proc,
                        expected_nodes=1,
                        expected_cqs=1,
                        expected_multikueue_clusters=1,
                        timeout_sec=0.01,
                    )
                proc.poll.return_value = 3
                proc.returncode = 3
                with self.assertRaisesRegex(RuntimeError, "exited prematurely with code 3"):
                    wait_for_scraper_t0_barrier(scrape_dir, proc, expected_nodes=1, expected_cqs=1)

            # 4) stop_cluster_scrapers catches ProcessLookupError & TimeoutExpired, kills hung proc, closes all log_fh, unlinks ready_file.
            rf1 = scrape_dir / "r1.ready"
            rf2 = scrape_dir / "r2.ready"
            rf1.write_text("1", encoding="utf-8")
            rf2.write_text("1", encoding="utf-8")

            p_gone = mock.MagicMock()
            p_gone.poll.return_value = None
            p_gone.send_signal.side_effect = ProcessLookupError("already exited")
            p_gone.wait.return_value = 0
            fh1 = mock.MagicMock()

            p_hung = mock.MagicMock()
            p_hung.poll.return_value = None
            p_hung.wait.side_effect = [subprocess.TimeoutExpired(["cluster-scraper"], 1.0), 0]
            fh2 = mock.MagicMock()

            stop_cluster_scrapers(
                [
                    ClusterScraper(output_dir=scrape_dir, proc=p_gone, log_fh=fh1, ready_file=rf1),
                    ClusterScraper(output_dir=scrape_dir, proc=p_hung, log_fh=fh2, ready_file=rf2),
                ],
                settle_sec=0.0,
                grace_sec=0.01,
            )
            p_gone.send_signal.assert_called_once_with(signal.SIGTERM)
            p_hung.send_signal.assert_called_once_with(signal.SIGTERM)
            p_hung.kill.assert_called_once()
            fh1.close.assert_called_once()
            fh2.close.assert_called_once()
            self.assertFalse(rf1.exists())
            self.assertFalse(rf2.exists())

            # 5) SystemExit during settle_sec sleep still triggers SIGKILL + log_fh close cleanup.
            p_sys = mock.MagicMock()
            p_sys.poll.return_value = None
            fh_sys = mock.MagicMock()
            with (
                mock.patch("runner.scraper_proc.time.sleep", side_effect=SystemExit(143)),
                self.assertRaises(SystemExit),
            ):
                stop_cluster_scrapers(
                    [ClusterScraper(output_dir=scrape_dir, proc=p_sys, log_fh=fh_sys)],
                    settle_sec=1.0,
                    grace_sec=0.1,
                )
            p_sys.kill.assert_called_once()
            fh_sys.close.assert_called_once()

    def test_t0_pod_matching_and_placement_hosts(self) -> None:
        def _meta(name: str, labels: dict[str, str] | None = None, wl: str = "") -> dict[str, Any]:
            return {"name": name, "labels": labels or {}, "annotations": {"kueue.x-k8s.io/workload": wl} if wl else {}}

        job_pod = _meta("train-abcde", {"batch.kubernetes.io/job-name": "train"})
        sibling_pod = _meta("train-2-abcde", {"batch.kubernetes.io/job-name": "train-2"})
        js_pod = _meta("js-w-0-0-abcde", {"jobset.sigs.k8s.io/jobset-name": "js", "job-name": "js-w-0"})
        self.assertTrue(_pod_belongs_to_parent(job_pod, "Job", "train", "job-train-1a2b3"))
        # A sibling Job whose name merely starts with the parent's name must not be counted.
        self.assertFalse(_pod_belongs_to_parent(sibling_pod, "Job", "train", "job-train-1a2b3"))
        self.assertTrue(_pod_belongs_to_parent(js_pod, "JobSet", "js", ""))
        self.assertFalse(_pod_belongs_to_parent(js_pod, "Job", "js", ""))
        self.assertTrue(_pod_belongs_to_parent(_meta("anything", wl="jobset-js-9f8e7"), "JobSet", "js", "jobset-js-9f8e7"))
        self.assertTrue(_pod_belongs_to_parent(_meta("solo"), "Pod", "solo", "pod-solo-12345"))
        self.assertFalse(_pod_belongs_to_parent(_meta("solo-2", wl="pod-solo-12345"), "Pod", "solo", "pod-solo-12345"))

        nodes = {"n0": {}, "n1": {}}

        def _iwl(*placements: str) -> Any:
            return SimpleNamespace(pods=[SimpleNamespace(placement=p) for p in placements])

        self.assertEqual(_t0_placement_hosts(_iwl("n1", "n0", "n1"), nodes), ["n0", "n1"])
        # Pin only complete, known placements: a pod without a node or on an unknown node leaves it unpinned.
        self.assertEqual(_t0_placement_hosts(_iwl("n0", ""), nodes), [])
        self.assertEqual(_t0_placement_hosts(_iwl("n0", "n9"), nodes), [])
        self.assertEqual(_t0_placement_hosts(_iwl(), nodes), [])

    def test_synthesized_management_parent_keeps_replay_annotations(self) -> None:
        pod_manifest = {
            "metadata": {
                "name": "t0-pod-0",
                "annotations": {
                    "kueue-optimizer.gke.io/pod-execution-time-seconds": "12",
                    "kueue.x-k8s.io/workload": "stale",
                },
            },
            "spec": {"nodeName": "n0", "containers": [{"name": "c", "image": "pause"}]},
        }
        m_iwl = SimpleNamespace(
            raw_parent_manifest={},
            pods=[SimpleNamespace(manifest=pod_manifest), SimpleNamespace(manifest=pod_manifest)],
            owner_name="t0-job",
            owner_kind="Job",
            workload_name="job-t0-job-abc12",
            namespace="team",
            local_queue_name="lq",
        )
        doc = _build_mgr_t0_parent(m_iwl)
        self.assertEqual((doc["kind"], doc["metadata"]["name"]), ("Job", "t0-job"))
        self.assertEqual(doc["metadata"]["labels"]["kueue.x-k8s.io/queue-name"], "lq")
        self.assertEqual((doc["spec"]["suspend"], doc["spec"]["parallelism"]), (True, 2))
        self.assertEqual(doc["spec"]["managedBy"], "kueue.x-k8s.io/multikueue")
        tpl = doc["spec"]["template"]
        # Without the execution-time annotation the KWOK pod-complete stage could not time the pods.
        self.assertEqual(tpl["metadata"]["annotations"], {"kueue-optimizer.gke.io/pod-execution-time-seconds": "12"})
        self.assertNotIn("nodeName", tpl["spec"])
        self.assertEqual(tpl["spec"]["restartPolicy"], "Never")

    def test_plan_creation_batch_tiers_sequential_and_parallel(self) -> None:
        def _items(epochs: list[float]) -> list[Any]:
            return [
                SimpleNamespace(target_wall_offset_sec=0.0, creation_epoch=ep, seq=i) for i, ep in enumerate(epochs)
            ]

        # Several creation seconds in a small batch: create the earliest tier now, defer the rest.
        plan = plan_creation_batch(_items([12.0, 10.0, 10.0, 11.0]), None)
        self.assertEqual([x.creation_epoch for x in plan.create_now], [10.0, 10.0])
        self.assertEqual([x.creation_epoch for x in plan.deferred], [11.0, 12.0])
        self.assertTrue(plan.wait_next_second)
        self.assertEqual(plan.max_workers, 2)
        # Too short a run to space tiers: keep order by creating sequentially.
        plan = plan_creation_batch(_items([12.0, 10.0, 11.0]), 3.0)
        self.assertEqual(([x.creation_epoch for x in plan.create_now], plan.deferred), ([10.0, 11.0, 12.0], []))
        self.assertEqual((plan.max_workers, plan.wait_next_second), (1, False))
        # A single creation second (or a large batch) is created in parallel.
        plan = plan_creation_batch(_items([10.0] * 5), None)
        self.assertEqual((len(plan.create_now), plan.deferred, plan.max_workers), (5, [], 24))
        plan = plan_creation_batch(_items([float(i) for i in range(30)]), None)
        self.assertEqual((len(plan.create_now), plan.deferred, plan.max_workers), (30, [], 24))

    def test_scrapers_propagate_full_anonymization_and_per_cluster_dictionary_file(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utmkfa", base_port=16560)
        fake_chamber = SimpleNamespace(kubeconfig_path=Path("/nonexistent/kubeconfig"))
        federation = SimpleNamespace(manager=fake_chamber, workers={w: fake_chamber for w in mk_b.worker_order})
        dict_base = root / "dict" / "anon-map.txt"
        args = SimpleNamespace(
            scrape_output_dir=str(root / "scrapes"),
            scraper_bin="cluster-scraper",
            scrape_hash_names=False,
            scrape_full_anonymization=True,
            scrape_dictionary_file=str(dict_base),
            scrape_interval_sec=30,
        )
        started: list[dict[str, Any]] = []

        def _fake_start(_bin: Path, _kubeconfig: Path, out_dir: Path, **kwargs: Any) -> Any:
            started.append({"dir": out_dir.name, **kwargs})
            return SimpleNamespace(output_dir=out_dir, proc=mock.MagicMock(), log_fh=mock.MagicMock())

        with (
            mock.patch.object(multikueue_replay, "resolve_scraper_binary", return_value=Path("cluster-scraper")),
            mock.patch.object(multikueue_replay, "start_cluster_scraper", side_effect=_fake_start),
            mock.patch.object(multikueue_replay, "wait_for_scraper_t0_barrier"),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            scrapers = multikueue_replay._start_scrapers(args, federation, mk_b)

        self.assertEqual(len(scrapers), 3)
        self.assertTrue(all(c["full_anonymization"] is True for c in started))
        self.assertEqual(len({c["env"][HASH_SALT_ENV] for c in started}), 1)
        self.assertEqual(
            [Path(c["dictionary_file"]).name for c in started],
            ["anon-map.management.txt", "anon-map.worker-01.txt", "anon-map.worker-02.txt"],
        )
        self.assertTrue(all(Path(c["dictionary_file"]).parent == (root / "dict").resolve() for c in started))

        # Bare relative --scrape-dictionary-file also resolves relative to cwd (never inside --scrape-output-dir).
        started_rel: list[dict[str, Any]] = []

        def _fake_start_rel(_bin: Path, _kubeconfig: Path, out_dir: Path, **kwargs: Any) -> Any:
            started_rel.append({"dir": out_dir, **kwargs})
            return SimpleNamespace(output_dir=out_dir, proc=mock.MagicMock(), log_fh=mock.MagicMock())

        with tempfile.TemporaryDirectory() as rel_cwd_raw:
            rel_cwd = Path(rel_cwd_raw)
            args_rel = SimpleNamespace(
                scrape_output_dir=str(root / "scrapes"),
                scraper_bin="cluster-scraper",
                scrape_hash_names=False,
                scrape_full_anonymization=True,
                scrape_dictionary_file="bare-dict.txt",
                scrape_interval_sec=30,
            )
            old_cwd = Path.cwd()
            os.chdir(rel_cwd)
            try:
                with (
                    mock.patch.object(multikueue_replay, "resolve_scraper_binary", return_value=Path("cluster-scraper")),
                    mock.patch.object(multikueue_replay, "start_cluster_scraper", side_effect=_fake_start_rel),
                    mock.patch.object(multikueue_replay, "wait_for_scraper_t0_barrier"),
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    multikueue_replay._start_scrapers(args_rel, federation, mk_b)
            finally:
                os.chdir(old_cwd)

            self.assertEqual(
                [Path(c["dictionary_file"]) for c in started_rel],
                [
                    rel_cwd.resolve() / "bare-dict.management.txt",
                    rel_cwd.resolve() / "bare-dict.worker-01.txt",
                    rel_cwd.resolve() / "bare-dict.worker-02.txt",
                ],
            )

        # Reject MultiKueue dictionary placed inside --scrape-output-dir.
        args_bad = SimpleNamespace(
            scrape_output_dir=str(root / "scrapes"),
            scraper_bin="cluster-scraper",
            scrape_hash_names=False,
            scrape_full_anonymization=True,
            scrape_dictionary_file=str(root / "scrapes" / "anon-map.txt"),
            scrape_interval_sec=30,
        )
        with (
            mock.patch.object(multikueue_replay, "resolve_scraper_binary", return_value=Path("cluster-scraper")),
            self.assertRaisesRegex(ValueError, "must not reside inside"),
        ):
            multikueue_replay._start_scrapers(args_bad, federation, mk_b)

    def test_mk28_paired_t0_template_hold_stripper_runs_when_worker_finite_init_empty(self) -> None:
        """PR #28 R2 #1: _observe_progress must strip t0-completion-hold on workers hosting paired mgmt t0 workloads."""
        mk28_dir = (
            SCRIPT_DIR.parents[1]
            / "testscenarios"
            / "self-test-multikueue"
            / "mk28-failure-3w-node-failure-accelerated-wfpr-tas"
        )
        mk28_b = load_multikueue_scenario_bundle(mk28_dir, namespace_prefix="utmk28h", base_port=16710)
        # Confirm mk28 has 0 worker-local finite t0 workloads (the exact condition that broke Round 2).
        for w in mk28_b.worker_order:
            self.assertEqual(len(mk28_b.workers[w].local_initial_workloads), 0)

        mgr_c = ChamberManager(chamber_namespace="utmk28h-mgr", apiserver_port=16710)
        workers_c = {
            w: ChamberManager(chamber_namespace=f"utmk28h-{w}", apiserver_port=16711 + i)
            for i, w in enumerate(mk28_b.worker_order)
        }
        for c in (mgr_c, *workers_c.values()):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk28_b.topology, manager=mgr_c, workers=workers_c)

        live_wl = ("mk-workloads", "jobset-js-hotswap-w2-abc12")
        t0_state = FederationT0State(
            finite_workload_keys={
                MANAGEMENT_CLUSTER_KEY: {live_wl},
                **{w: set() for w in mk28_b.worker_order},
            },
            t0_held_template_workers={"worker-02"},
            t0_held_template_workloads_by_worker={"worker-02": {live_wl}},
        )
        session = _MultiKueueReplaySession(
            fed,
            mk28_b,
            max_run_seconds=10.0,
            status_interval_sec=30.0,
            wait_for_completion=True,
            finite_initial_workload_keys=t0_state.finite_workload_keys,
            cached_snapshots={},
            offline_workers=set(),
            t0_state=t0_state,
        )
        self.addCleanup(session.close)
        self.assertEqual(session.progress["worker-02"].finite_init, set())

        # Direct unit test of _strip_post_t0_template_holds_on_worker (patches Running held pod, skips Succeeded/unheld).
        patched_pods: list[tuple[str, dict[str, Any]]] = []
        w2_pods = [
            {
                "metadata": {
                    "name": "js-hotswap-w2-w-0-0-repl",
                    "namespace": "mk-workloads",
                    "annotations": {T0_COMPLETION_HOLD_ANNOTATION: "true"},
                },
                "status": {"phase": "Running"},
            },
            {
                "metadata": {
                    "name": "js-hotswap-w2-w-0-1-done",
                    "namespace": "mk-workloads",
                    "annotations": {T0_COMPLETION_HOLD_ANNOTATION: "true"},
                },
                "status": {"phase": "Succeeded"},
            },
            {
                "metadata": {"name": "js-hotswap-w2-w-0-2-plain", "namespace": "mk-workloads", "annotations": {}},
                "status": {"phase": "Running"},
            },
        ]

        def _fake_api(method: str, path: str, **kw: Any) -> tuple[int, bytes]:
            if method == "PATCH":
                patched_pods.append((path, json.loads(kw["body"].decode("utf-8"))))
                return 200, b"{}"
            return 200, b"{}"

        with (
            mock.patch.object(workers_c["worker-02"], "list_items", return_value=w2_pods),
            mock.patch.object(workers_c["worker-02"], "api_request", side_effect=_fake_api),
        ):
            released = _strip_post_t0_template_holds_on_worker(workers_c["worker-02"], ["mk-workloads"])
        self.assertEqual(released, 1)
        with mock.patch.object(workers_c["worker-02"], "list_items", side_effect=RuntimeError("conn refused")):
            self.assertEqual(_strip_post_t0_template_holds_on_worker(workers_c["worker-02"], ["mk-workloads"]), 0)
        self.assertEqual(
            patched_pods,
            [
                (
                    "/api/v1/namespaces/mk-workloads/pods/js-hotswap-w2-w-0-0-repl",
                    {"metadata": {"annotations": {T0_COMPLETION_HOLD_ANNOTATION: None}}},
                )
            ],
        )

        # Exercise _observe_progress(): stripper MUST run while live_wl is unfinished on management,
        # and MUST stop once live_wl finishes on management.
        with (
            mock.patch.object(
                multikueue_replay,
                "_poll_workloads_detailed",
                return_value=(set(), {}, {live_wl}, set()),
            ),
            mock.patch.object(
                multikueue_replay, "_strip_post_t0_template_holds_on_worker", return_value=1
            ) as m_strip,
        ):
            session._observe_progress()
            self.assertEqual(m_strip.call_count, 1)
            self.assertIs(m_strip.call_args.args[0], workers_c["worker-02"])

        with (
            mock.patch.object(
                multikueue_replay,
                "_poll_workloads_detailed",
                return_value=({live_wl}, {}, {live_wl}, set()),
            ),
            mock.patch.object(
                multikueue_replay, "_strip_post_t0_template_holds_on_worker", return_value=0
            ) as m_strip_done,
        ):
            session._observe_progress()
            m_strip_done.assert_not_called()

    def test_synthetic_t0pg_resolution_unblocks_infra_delete_and_deletes_live_mgr_parent(self) -> None:
        """PR #28 R2 #2: synthetic t0pg-* maps to live management Workload + parent in infra defer and _execute_delete."""
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utt0pg", base_port=16720)
        synth_key = ("team", "t0pg-js-failover-w1")
        live_key = ("team", "jobset-js-failover-w1-a1b2c")
        synth_iwl = InitialWorkloadPodGroup(
            workload_name=synth_key[1],
            namespace=synth_key[0],
            local_queue_name="lq-main",
            cluster_queue_name="cq-main",
            owner_kind="JobSet",
            owner_name="js-failover-w1",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[],
            workload_manifest={},
            workload_status={},
        )
        mk_b.management.initial_workloads = [synth_iwl]
        mgr_c = ChamberManager(chamber_namespace="utt0pg-mgr", apiserver_port=16720)
        w1_c = ChamberManager(chamber_namespace="utt0pg-worker-01", apiserver_port=16721)
        w2_c = ChamberManager(chamber_namespace="utt0pg-worker-02", apiserver_port=16722)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        t0_state = FederationT0State(
            finite_workload_keys={MANAGEMENT_CLUSTER_KEY: {live_key}, "worker-01": set(), "worker-02": set()},
            mgr_t0_live_workload_by_synthetic={synth_key: live_key},
            mgr_t0_parent_by_synthetic={synth_key: ("JobSet", "js-failover-w1")},
        )
        session = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=10.0,
            status_interval_sec=30.0,
            wait_for_completion=True,
            finite_initial_workload_keys=t0_state.finite_workload_keys,
            cached_snapshots={},
            offline_workers=set(),
            t0_state=t0_state,
        )
        self.addCleanup(session.close)

        # 1. When live_key finishes on management, active_initial_wls passed to execute_scheduled_infra_event is empty.
        session.progress[MANAGEMENT_CLUSTER_KEY].finished.add(live_key)
        seen_active_init: list[Any] = []

        def _cap_infra(_c_mgr, _b, _ie, _we, **kw: Any) -> tuple[bool, str]:
            seen_active_init.append(kw["active_initial_wls"])
            return False, ""

        cq_del = ScheduledInfraEvent(
            target_wall_offset_sec=1.0,
            seq=1,
            raw_offset_sec=1.0,
            raw_offset_from_t0_sec=1.0,
            event_timestamp=_ts(1),
            event_type="Deleted",
            object_kind="ClusterQueue",
            name="cq-main",
            manifest={},
        )
        with mock.patch.object(multikueue_replay, "execute_scheduled_infra_event", side_effect=_cap_infra):
            resched = session._execute_infra_event(MANAGEMENT_CLUSTER_KEY, cq_del, 1.0)
        self.assertIsNone(resched)
        self.assertEqual(seen_active_init, [[]])

        # 2. _execute_delete on synthetic t0pg-* deletes the live management parent + live Workload and cancels live_key.
        session.progress[MANAGEMENT_CLUSTER_KEY].finished.clear()
        del_ev = ScheduledWorkflowDeletion(
            target_wall_offset_sec=2.0,
            seq=2,
            raw_offset_sec=2.0,
            raw_offset_from_t0_sec=2.0,
            event_timestamp=_ts(2),
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            namespace="team",
            name="js-failover-w1",
            applied_name="js-failover-w1",
            incarnation_index=0,
            delete_reason="cancelled",
            initial_workload_name=synth_key[1],
        )
        with (
            mock.patch.object(multikueue_replay, "delete_workflow_and_children") as m_del_wf,
            mock.patch.object(mgr_c, "api_delete") as m_api_del,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            session._execute_delete(MANAGEMENT_CLUSTER_KEY, del_ev, 2.0)

        m_del_wf.assert_called_once()
        del_arg = m_del_wf.call_args.args[1]
        self.assertEqual((del_arg.manifest_kind, del_arg.applied_name), ("JobSet", "js-failover-w1"))
        m_api_del.assert_called_once_with(
            f"/apis/kueue.x-k8s.io/v1beta2/namespaces/team/workloads/{live_key[1]}",
            ignore_not_found=True,
        )
        self.assertIn(live_key, session.progress[MANAGEMENT_CLUSTER_KEY].cancelled_init)
        self.assertTrue(session.progress[MANAGEMENT_CLUSTER_KEY].all_done())

    def test_create_delete_same_timestamp_cancel_and_multi_incarnation_batch_cutoff(self) -> None:
        """PR #28 R2 #3: strict < delete-behind-create & batch_cutoff across inc=0 -> delete -> inc=1 under wall lag."""
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utord", base_port=16730)

        def _make_item(name: str, off: float, seq: int, inc: int) -> ScheduledWorkflowItem:
            return ScheduledWorkflowItem(
                target_wall_offset_sec=off,
                seq=seq,
                raw_offset_sec=off,
                raw_offset_from_t0_sec=off,
                event_timestamp=_ts(int(off)),
                object_kind="Job",
                name=name,
                namespace="team",
                local_queue_name="lq-main",
                workload_state="NotAdmitted",
                trigger_reason="not_admitted",
                execution_duration_sec=1.0,
                compressed_duration_sec=1.0,
                indexed_from_execution_time=True,
                pod_count=1,
                manifest={
                    "apiVersion": "batch/v1",
                    "kind": "Job",
                    "metadata": {"name": name, "namespace": "team"},
                    "spec": {},
                },
                creation_epoch=100.0 + off,
                incarnation_index=inc,
            )

        def _make_del(name: str, off: float, seq: int, inc: int, reason: str) -> ScheduledWorkflowDeletion:
            return ScheduledWorkflowDeletion(
                target_wall_offset_sec=off,
                seq=seq,
                raw_offset_sec=off,
                raw_offset_from_t0_sec=off,
                event_timestamp=_ts(int(off)),
                object_kind="Job",
                manifest_kind="Job",
                manifest_api_version="batch/v1",
                namespace="team",
                name=name,
                applied_name=name,
                incarnation_index=inc,
                delete_reason=reason,
            )

        # Scenario:
        # - j-same: create at t=0.5 AND delete at t=0.5 -> must cancel unsubmitted without applying!
        # - j-recreate: create(inc=0, t=1.0) -> delete(inc=0, before_recreate, t=3.0) -> create(inc=1, t=3.5)
        #   under wall lag (clock starts at 5.0 right after t0): must run strictly create(0) -> delete(0) -> create(1)!
        mk_b.management.scheduled_workflows = [
            _make_item("j-same", 0.5, 1, 0),
            _make_item("j-recreate", 1.0, 2, 0),
            _make_item("j-recreate", 3.5, 4, 1),
        ]
        mk_b.management.scheduled_workflow_deletions = [
            _make_del("j-same", 0.5, 1, 0, "cancelled"),
            _make_del("j-recreate", 3.0, 3, 0, "before_recreate"),
        ]
        mgr_c = ChamberManager(chamber_namespace="utord-mgr", apiserver_port=16730)
        w1_c = ChamberManager(chamber_namespace="utord-worker-01", apiserver_port=16731)
        w2_c = ChamberManager(chamber_namespace="utord-worker-02", apiserver_port=16732)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        ops: list[tuple[str, str, int | None]] = []

        def _fake_apply(docs: list[dict[str, Any]], **_kw: Any) -> None:
            for d in docs:
                ops.append(("create", str(d["metadata"]["name"]), None))

        def _fake_del(_c_mgr: Any, del_ev: ScheduledWorkflowDeletion, *, wait_gone: bool = False) -> None:
            ops.append(("delete", del_ev.applied_name, del_ev.incarnation_index))
            self.assertTrue(wait_gone)

        # Clock jumps to 5.0s immediately after t0_mono=0.0 to simulate severe wall lag spanning all events.
        mono_calls = [0]

        def _fake_mono() -> float:
            mono_calls[0] += 1
            return 0.0 if mono_calls[0] == 1 else 5.0 + mono_calls[0] * 0.01

        with (
            mock.patch.object(mgr_c, "apply_manifests_parallel", side_effect=_fake_apply),
            mock.patch.object(multikueue_replay, "delete_workflow_and_children", side_effect=_fake_del),
            mock.patch.object(
                multikueue_replay,
                "_poll_workloads_detailed",
                return_value=({("team", "job-j-recreate-11111")}, {("team", "Job", "j-recreate"): "job-j-recreate-11111"}, set(), set()),
            ),
            mock.patch.object(multikueue_replay, "query_multikueue_status", side_effect=RuntimeError("skip")),
            mock.patch("runner.multikueue_replay.time.monotonic", side_effect=_fake_mono),
            mock.patch("runner.multikueue_replay.time.sleep"),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            session = _MultiKueueReplaySession(
                fed,
                mk_b,
                max_run_seconds=30.0,
                status_interval_sec=60.0,
                wait_for_completion=True,
                finite_initial_workload_keys={},
                cached_snapshots={},
                offline_workers=set(),
            )
            res = session.run()

        self.assertEqual(res.stop_reason, "completed")
        # j-same was cancelled unsubmitted (never applied); j-recreate ran strictly create(0) -> delete(0) -> create(1).
        self.assertEqual(
            ops,
            [
                ("create", "j-recreate", None),
                ("delete", "j-recreate", 0),
                ("create", "j-recreate", None),
            ],
        )

    def test_unmocked_execute_infra_event_preserves_not_ready_and_recovery_node_capacity(self) -> None:
        """PR #28 R2 #4: NotReady / taint-only updates never pop capacity; recovery never overwrites with KWOK defaults."""
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utcap", base_port=16740)
        tpu_node = {
            "apiVersion": "v1",
            "kind": "Node",
            "metadata": {"name": "w01-node-00"},
            "status": {"allocatable": {"cpu": "64", "memory": "256Gi", "google.com/tpu": "8", "pods": "110"}},
        }
        mk_b.workers["worker-01"].bundle.nodes = [tpu_node]
        mgr_c = ChamberManager(chamber_namespace="utcap-mgr", apiserver_port=16740)
        w1_c = ChamberManager(chamber_namespace="utcap-worker-01", apiserver_port=16741)
        w2_c = ChamberManager(chamber_namespace="utcap-worker-02", apiserver_port=16742)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        session = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=10.0,
            status_interval_sec=30.0,
            wait_for_completion=True,
            finite_initial_workload_keys={},
            cached_snapshots={},
            offline_workers=set(),
        )
        self.addCleanup(session.close)
        session._record_node_capacity_snapshot("worker-01", 100.0)
        self.assertEqual(len(w1_c._node_capacity_timeline), 1)
        self.assertEqual(w1_c._node_capacity_timeline[0]["capacity"]["google.com/tpu"], 8.0)

        # Stub w1_c HTTPS calls so execute_scheduled_infra_event runs unmocked end-to-end!
        def _fake_w1_api(method: str, path: str, **_kw: Any) -> tuple[int, bytes]:
            if method == "GET" and path.startswith("/api/v1/pods"):
                return 200, b'{"items":[]}'
            if method == "GET" and path == "/api/v1/nodes/w01-node-00":
                return 200, json.dumps(tpu_node).encode("utf-8")
            return 200, b"{}"

        # 1) NotReady node failure update (with KWOK defaults injected onto manifest, has_explicit_capacity=False)
        ie_not_ready = ScheduledInfraEvent(
            target_wall_offset_sec=1.0,
            seq=1,
            raw_offset_sec=1.0,
            raw_offset_from_t0_sec=1.0,
            event_timestamp=_ts(1),
            event_type="Update",
            object_kind="Node",
            name="w01-node-00",
            is_not_ready=True,
            ready_status="False",
            has_explicit_capacity=False,
            manifest={
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": {"name": "w01-node-00"},
                "spec": {"unschedulable": True},
                "status": {"allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"}},
            },
        )
        # 2) Taint-only NoExecute update (mk29)
        ie_taint = ScheduledInfraEvent(
            target_wall_offset_sec=2.0,
            seq=2,
            raw_offset_sec=2.0,
            raw_offset_from_t0_sec=2.0,
            event_timestamp=_ts(2),
            event_type="Update",
            object_kind="Node",
            name="w01-node-00",
            is_not_ready=False,
            has_no_execute_taint=True,
            ready_status="True",
            has_explicit_capacity=False,
            manifest={
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": {"name": "w01-node-00"},
                "spec": {"taints": [{"key": "node.kubernetes.io/unreachable", "effect": "NoExecute"}]},
                "status": {"allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"}},
            },
        )
        # 3) Recovery update omitting explicit capacity (manifest carries KWOK 4CPU/16Gi defaults!)
        ie_recover = ScheduledInfraEvent(
            target_wall_offset_sec=3.0,
            seq=3,
            raw_offset_sec=3.0,
            raw_offset_from_t0_sec=3.0,
            event_timestamp=_ts(3),
            event_type="Update",
            object_kind="Node",
            name="w01-node-00",
            is_not_ready=False,
            ready_status="True",
            has_explicit_capacity=False,
            manifest={
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": {"name": "w01-node-00"},
                "spec": {"unschedulable": False, "taints": []},
                "status": {"allocatable": {"cpu": "4", "memory": "16Gi", "pods": "110"}},
            },
        )
        # 4) Actual Node deletion
        ie_del = ScheduledInfraEvent(
            target_wall_offset_sec=4.0,
            seq=4,
            raw_offset_sec=4.0,
            raw_offset_from_t0_sec=4.0,
            event_timestamp=_ts(4),
            event_type="Deleted",
            object_kind="Node",
            name="w01-node-00",
            manifest={},
        )
        with (
            mock.patch.object(w1_c, "api_request", side_effect=_fake_w1_api),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            session._execute_infra_event("worker-01", ie_not_ready, 1.0)
            self.assertEqual(session.live_node_alloc_by_cluster["worker-01"]["w01-node-00"]["google.com/tpu"], 8.0)
            self.assertEqual(len(w1_c._node_capacity_timeline), 1, "NotReady must not record spurious snapshot")

            session._execute_infra_event("worker-01", ie_taint, 2.0)
            self.assertEqual(session.live_node_alloc_by_cluster["worker-01"]["w01-node-00"]["google.com/tpu"], 8.0)
            self.assertEqual(len(w1_c._node_capacity_timeline), 1, "Taint-only update must not record spurious snapshot")

            session._execute_infra_event("worker-01", ie_recover, 3.0)
            self.assertEqual(session.live_node_alloc_by_cluster["worker-01"]["w01-node-00"]["cpu"], 64.0)
            self.assertEqual(session.live_node_alloc_by_cluster["worker-01"]["w01-node-00"]["google.com/tpu"], 8.0)
            self.assertEqual(len(w1_c._node_capacity_timeline), 1)

            session._execute_infra_event("worker-01", ie_del, 4.0)
            self.assertNotIn("w01-node-00", session.live_node_alloc_by_cluster["worker-01"])
            self.assertEqual(len(w1_c._node_capacity_timeline), 2)
            self.assertEqual(w1_c._node_capacity_timeline[-1]["capacity"], {})

    def test_hot_swap_restore_outage_workers_intervals_prom_fail_and_vanished_404_probe(self) -> None:
        """PR #28 R2 #5: hot-swap ordering & strip, restore rc/finally, outage intervals, prom failure, -- stop, 404 probe."""
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="uthot", base_port=16750)
        mgr_c = ChamberManager(chamber_namespace="uthot-mgr", apiserver_port=16750, prometheus_port=19750)
        w1_c = ChamberManager(chamber_namespace="uthot-worker-01", apiserver_port=16751, prometheus_port=19751)
        w2_c = ChamberManager(chamber_namespace="uthot-worker-02", apiserver_port=16752, prometheus_port=19752)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        # 1. _hot_swap_reused_chambers_kueue_image restores scaled-to-0 worker apiservers BEFORE update_kueue_image,
        #    strips args.kueue_image, and ignores whitespace-only image.
        order: list[str] = []
        with (
            mock.patch.object(
                multikueue_replay,
                "ensure_worker_apiserver_running_if_scaled_down",
                side_effect=lambda wm: order.append(f"restore:{wm.chamber_namespace}"),
            ),
            mock.patch.object(
                mgr_c, "update_kueue_image", side_effect=lambda img, **_kw: order.append(f"swap:mgr:{img}")
            ),
            mock.patch.object(
                w1_c, "update_kueue_image", side_effect=lambda img, **_kw: order.append(f"swap:w1:{img}")
            ),
            mock.patch.object(
                w2_c, "update_kueue_image", side_effect=lambda img, **_kw: order.append(f"swap:w2:{img}")
            ),
        ):
            _hot_swap_reused_chambers_kueue_image(SimpleNamespace(kueue_build_dir="  ", kueue_image="  "), fed)
            self.assertEqual(order, [])
            _hot_swap_reused_chambers_kueue_image(SimpleNamespace(kueue_build_dir="", kueue_image="  my/kueue:v1  "), fed)

        restore_indices = [i for i, e in enumerate(order) if e.startswith("restore:")]
        swap_indices = [i for i, e in enumerate(order) if e.startswith("swap:")]
        self.assertEqual(len(restore_indices), 2)
        self.assertEqual(len(swap_indices), 3)
        self.assertLess(max(restore_indices), min(swap_indices))
        self.assertIn("swap:mgr:my/kueue:v1", order)

        # 2. _restore_simulated_outage_workers checks kubectl rc and warns on failure.
        fail_proc = subprocess.CompletedProcess(["kubectl"], 1, "", "RBAC denied")
        ok_proc = subprocess.CompletedProcess(["kubectl"], 0, "", "")
        err_buf, out_buf = io.StringIO(), io.StringIO()
        with (
            mock.patch.object(w1_c, "host_kubectl", return_value=fail_proc),
            mock.patch.object(w2_c, "host_kubectl", return_value=ok_proc),
            contextlib.redirect_stderr(err_buf),
            contextlib.redirect_stdout(out_buf),
        ):
            _restore_simulated_outage_workers(fed, {"worker-01", "worker-02"})
        self.assertIn("RBAC denied", err_buf.getvalue())
        self.assertIn("worker-02", out_buf.getvalue())
        self.assertNotIn("worker-01", out_buf.getvalue())

        # 2b. _execute_run runs _restore_simulated_outage_workers in finally: even if _report_metrics raises!
        parser = testrunner.build_arg_parser()
        argv_fin = ["--no-cleanup", "--namespace-prefix", "uthot", "--base-port", "16750", str(root)]
        args_fin = parser.parse_args(argv_fin)
        args_fin.scenario_dir = Path(args_fin.scenario_pos)
        plan_fin = multikueue_replay._plan_run(args_fin, parser, raw_argv=argv_fin)

        @contextlib.contextmanager
        def _fake_managed_fin(fed_obj: Any, **_kw: Any):
            yield fed_obj

        def _fake_replay_with_outage(_fed: Any, _mk_b: Any, **kw: Any) -> ReplayResult:
            kw["offline_workers"].add("worker-01")
            return ReplayResult(start_epoch=10.0, end_epoch=12.0, submitted_count=1, total_pods=1)

        with (
            mock.patch.object(multikueue_replay, "create_multikueue_federation", return_value=fed),
            mock.patch.object(multikueue_replay, "managed_multikueue_chambers", side_effect=_fake_managed_fin),
            mock.patch.object(multikueue_replay, "setup_and_activate_federation", return_value=FederationT0State()),
            mock.patch.object(multikueue_replay, "release_t0_pod_completion_hold"),
            mock.patch.object(multikueue_replay, "restore_pod_complete_stages"),
            mock.patch.object(
                multikueue_replay, "run_multikueue_scenario_replay", side_effect=_fake_replay_with_outage
            ),
            mock.patch.object(multikueue_replay, "_capture_end_snapshots", return_value={}),
            mock.patch.object(multikueue_replay, "_report_metrics", side_effect=RuntimeError("metrics boom")),
            mock.patch.object(multikueue_replay, "_restore_simulated_outage_workers") as m_restore_fin,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "metrics boom"):
                multikueue_replay._execute_run(args_fin, plan_fin, raw_argv=argv_fin)
        m_restore_fin.assert_called_once_with(fed, {"worker-01"})

        # 3. _simulate_worker_cluster_outage records closed worker_outage_intervals on recovery.
        intervals: dict[str, list[tuple[float, float | None]]] = {}
        outage_epochs: dict[str, float] = {}
        offline: set[str] = set()
        with (
            mock.patch.object(w1_c, "capture_cluster_saturation_snapshot", return_value=None),
            mock.patch.object(w1_c, "host_kubectl", return_value=ok_proc),
            mock.patch.object(w1_c, "ensure_kwok_connection"),
            mock.patch.object(multikueue_replay, "_run_interruptible_kubectl", return_value=ok_proc),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            _simulate_worker_cluster_outage(
                fed,
                "worker-01",
                down=True,
                wall_elapsed=1.0,
                cached_snapshots={},
                offline_workers=offline,
                worker_outage_epochs=outage_epochs,
                worker_outage_intervals=intervals,
            )
            self.assertEqual(len(intervals["worker-01"]), 1)
            self.assertIsNone(intervals["worker-01"][0][1])
            _simulate_worker_cluster_outage(
                fed,
                "worker-01",
                down=False,
                wall_elapsed=5.0,
                cached_snapshots={},
                offline_workers=offline,
                worker_outage_epochs=outage_epochs,
                worker_outage_intervals=intervals,
            )
            self.assertEqual(len(intervals["worker-01"]), 1)
            self.assertIsNotNone(intervals["worker-01"][0][1])
            self.assertGreaterEqual(intervals["worker-01"][0][1], intervals["worker-01"][0][0])

        # 4. Online-chamber Prometheus scrape failure preserves chamber_namespace and records prometheus_error.
        captured_targets: list[WorkerTarget] = []
        w1_c.wait_for_prometheus_scrape = mock.MagicMock(side_effect=RuntimeError("prom down"))  # type: ignore[method-assign]
        w2_c.wait_for_prometheus_scrape = mock.MagicMock(return_value=200.0)  # type: ignore[method-assign]
        mgr_c.wait_for_prometheus_scrape = mock.MagicMock(return_value=200.0)  # type: ignore[method-assign]

        def _cap_collect(**kw: Any) -> MultiKueueMetricsBundle:
            captured_targets.extend(kw["worker_targets"])
            return MultiKueueMetricsBundle(workers={}, start_epoch=100.0, end_epoch=200.0, query_end_epoch=200.0)

        with (
            mock.patch.object(multikueue_replay, "collect_multikueue_metrics", side_effect=_cap_collect),
            mock.patch.object(multikueue_replay, "compute_multikueue_report", return_value={}),
            mock.patch.object(multikueue_replay, "print_multikueue_report"),
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            _report_metrics(
                SimpleNamespace(metrics_json_out=""),  # type: ignore[arg-type]
                fed,
                mk_b,
                ReplayResult(start_epoch=100.0, end_epoch=200.0, submitted_count=0, total_pods=0),
                cached_snapshots={},
            )
        wt_by_name = {t.cluster_name: t for t in captured_targets}
        self.assertIsNone(wt_by_name["worker-01"].prometheus_url)
        self.assertEqual(wt_by_name["worker-01"].chamber_namespace, w1_c.chamber_namespace)
        self.assertIn("prom down", wt_by_name["worker-01"].prometheus_error)
        self.assertEqual(wt_by_name["worker-02"].chamber_namespace, "uthot-worker-02")
        self.assertEqual(wt_by_name["worker-02"].prometheus_error, "")

        # 5. _namespace_explicitly_set stops at "--".
        self.assertFalse(_namespace_explicitly_set(["--", "--namespace", "foo"]))
        self.assertTrue(_namespace_explicitly_set(["--namespace", "foo", "--", "bar"]))

        # 6. Vanished-unseen parent-404 probe marks ttlSecondsAfterFinished=0 workflow finished.
        session = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=10.0,
            status_interval_sec=30.0,
            wait_for_completion=True,
            finite_initial_workload_keys={},
            cached_snapshots={},
            offline_workers=set(),
        )
        self.addCleanup(session.close)
        prog = session.progress[MANAGEMENT_CLUSTER_KEY]
        owner = ("team", "Job", "fast-ttl-job", 0)
        prog.submitted.append(owner)
        prog.submitted_mono[owner] = 10.0
        prog.owner_api_version[owner] = "batch/v1"
        session.submitted_non_cancelled[MANAGEMENT_CLUSTER_KEY][("team", "fast-ttl-job")] = (
            "team",
            "lq-team",
            "fast-ttl-job",
        )
        self.assertFalse(prog.all_done())
        with mock.patch.object(mgr_c, "api_request", return_value=(404, b"{}")) as m_get:
            session._probe_vanished_unseen_workflows(MANAGEMENT_CLUSTER_KEY, prog, now=15.0, is_worker=False)
        m_get.assert_called_once()
        self.assertEqual(m_get.call_args.args[:2], ("GET", "/apis/batch/v1/namespaces/team/jobs/fast-ttl-job"))
        self.assertTrue(prog.all_done())
        self.assertNotIn(("team", "fast-ttl-job"), session.submitted_non_cancelled[MANAGEMENT_CLUSTER_KEY])

        # Sibling live incarnation sharing (ns, name) keeps submitted_non_cancelled intact after 404.
        owner_old = ("team", "Job", "shared-job", 0)
        owner_new = ("team", "Job", "shared-job", 1)
        prog.submitted.extend([owner_old, owner_new])
        prog.submitted_mono[owner_old] = 10.0
        prog.submitted_mono[owner_new] = 16.0
        prog.owner_api_version[owner_old] = "batch/v1"
        session.submitted_non_cancelled[MANAGEMENT_CLUSTER_KEY][("team", "shared-job")] = (
            "team",
            "lq-team",
            "shared-job",
        )
        with mock.patch.object(mgr_c, "api_request", return_value=(404, b"{}")):
            session._probe_vanished_unseen_workflows(MANAGEMENT_CLUSTER_KEY, prog, now=17.0, is_worker=False)
        self.assertIn(("team", "shared-job"), session.submitted_non_cancelled[MANAGEMENT_CLUSTER_KEY])

    def test_scraper_slow_watcher_barrier_salt_strip_and_open_error_cleanup(self) -> None:
        """PR #28 R2 #24: ready_file quiescence > 5s Go readyTimer, salt stripping, and ready_file cleanup on open error."""
        # 1. Whitespace-only salt replaced with random 64-hex; surrounding whitespace stripped.
        ws_env = shared_hash_salt_env({HASH_SALT_ENV: "   "})
        self.assertRegex(ws_env[HASH_SALT_ENV], r"^[0-9a-f]{64}$")
        self.assertEqual(shared_hash_salt_env({HASH_SALT_ENV: "  op-salt  "})[HASH_SALT_ENV], "op-salt")

        # 2. Slow-watcher wait_for_scraper_t0_barrier: infra.json satisfied at t=0, ready_file empty until t=5.5s ->
        #    MUST NOT return early at 1.0s..5.0s; returns immediately once ready_file is populated at t=5.5s!
        with tempfile.TemporaryDirectory() as tmp:
            scrape_dir = Path(tmp)
            ready_file = scrape_dir / "slow.ready"
            ready_file.write_text("", encoding="utf-8")
            (scrape_dir / "infra.json").write_text(
                '{"eventType":"New","payload":{"kind":"Node"}}\n'
                '{"eventType":"New","payload":{"kind":"ClusterQueue"}}\n',
                encoding="utf-8",
            )
            proc = mock.MagicMock()
            proc.poll.return_value = None
            fake_now = [0.0]

            def _fake_sleep(sec: float) -> None:
                fake_now[0] += max(sec, 0.5)
                if fake_now[0] >= 5.5 and ready_file.stat().st_size == 0:
                    ready_file.write_text("ready\n", encoding="utf-8")

            with (
                mock.patch("runner.scraper_proc.time.monotonic", side_effect=lambda: fake_now[0]),
                mock.patch("runner.scraper_proc.time.sleep", side_effect=_fake_sleep),
            ):
                wait_for_scraper_t0_barrier(
                    scrape_dir,
                    proc,
                    expected_nodes=1,
                    expected_cqs=1,
                    ready_file=ready_file,
                    timeout_sec=30.0,
                )
            self.assertGreaterEqual(fake_now[0], 5.5, "Must wait past Go's 5s readyTimer for ready_file")

            # 3. start_cluster_scraper unlinks ready_file when scraper.log open raises OSError.
            created_ready: list[Path] = []
            orig_mkstemp = tempfile.mkstemp

            def _track_mkstemp(*a: Any, **kw: Any) -> tuple[int, str]:
                fd, raw = orig_mkstemp(*a, **kw)
                created_ready.append(Path(raw))
                return fd, raw

            with (
                mock.patch("runner.scraper_proc.tempfile.mkstemp", side_effect=_track_mkstemp),
                mock.patch.object(Path, "open", side_effect=OSError("disk full")),
            ):
                with self.assertRaisesRegex(OSError, "disk full"):
                    start_cluster_scraper(
                        Path("/bin/true"),
                        Path("/tmp/kc"),
                        scrape_dir / "out",
                        interval_sec=10,
                        hash_names=False,
                    )
            self.assertEqual(len(created_ready), 1)
            self.assertFalse(created_ready[0].exists(), "ready_file must be unlinked on log open OSError")

    def test_bootstrap_podset_matching_3_outer_loops_and_iwl_is_finite_empty_pods(self) -> None:
        """PR #28 R2 #27: PodSet 0 deficit must not steal PodSet 1's exact pod; empty-pod finite Job stays finite."""
        pod_sets = [
            {
                "name": "gpu-workers",
                "count": 2,
                "template": {"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "4", "nvidia.com/gpu": "1"}}}]}},
            },
            {
                "name": "cpu-driver",
                "count": 1,
                "template": {"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "1"}}}]}},
            },
        ]
        pods = [
            InitialPodSpec(
                name="p-gpu",
                namespace="team",
                placement="gpu-0",
                remaining_duration_sec=10.0,
                is_infinite=False,
                resource_request={"cpu": "4", "nvidia.com/gpu": "1"},
                manifest={"metadata": {"name": "p-gpu"}},
            ),
            InitialPodSpec(
                name="p-cpu",
                namespace="team",
                placement="cpu-0",
                remaining_duration_sec=10.0,
                is_infinite=False,
                resource_request={"cpu": "1"},
                manifest={"metadata": {"name": "p-cpu"}},
            ),
        ]
        matched = _match_pod_placements_for_podsets(pod_sets, placements=["gpu-0", "cpu-0"], pods=pods)
        self.assertEqual(matched, [["gpu-0"], ["cpu-0"]])

        # _iwl_is_finite with empty pods + finite Job raw_parent_manifest returns True; infinite returns False.
        finite_iwl = InitialWorkloadPodGroup(
            workload_name="t0pg-empty-pods",
            namespace="team",
            local_queue_name="lq",
            cluster_queue_name="cq",
            owner_kind="Job",
            owner_name="j1",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[],
            workload_manifest={},
            workload_status={},
            raw_parent_manifest={
                "kind": "Job",
                "spec": {"template": {"metadata": {"annotations": {"kueue-optimizer.gke.io/pod-execution-time-seconds": "10"}}}},
            },
        )
        self.assertTrue(_iwl_is_finite(finite_iwl))
        inf_iwl = InitialWorkloadPodGroup(
            workload_name="t0pg-inf",
            namespace="team",
            local_queue_name="lq",
            cluster_queue_name="cq",
            owner_kind="Job",
            owner_name="j2",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[],
            workload_manifest={},
            workload_status={},
            raw_parent_manifest={
                "kind": "Job",
                "spec": {"template": {"metadata": {"annotations": {"kueue-optimizer.gke.io/infinite-duration": "true"}}}},
            },
        )
        self.assertFalse(_iwl_is_finite(inf_iwl))

    def test_offline_worker_delete_cancels_unsubmitted_and_defers_submitted_until_recovery(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utoffdel", base_port=16595)
        mgr_c = ChamberManager(chamber_namespace="utoffdel-mgr", apiserver_port=16595)
        w1_c = ChamberManager(chamber_namespace="utoffdel-worker-01", apiserver_port=16596)
        w2_c = ChamberManager(chamber_namespace="utoffdel-worker-02", apiserver_port=16597)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})
        offline = {"worker-01"}
        session = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=20.0,
            status_interval_sec=30.0,
            wait_for_completion=True,
            finite_initial_workload_keys={},
            cached_snapshots={},
            offline_workers=offline,
        )
        self.addCleanup(session.close)
        session.t0_mono = 1.0

        unsub_item = ScheduledWorkflowItem(
            target_wall_offset_sec=5.0,
            seq=10,
            raw_offset_sec=5.0,
            raw_offset_from_t0_sec=5.0,
            event_timestamp="2026-01-01T00:00:05Z",
            object_kind="Job",
            name="pending-offline-job",
            namespace="team",
            local_queue_name="lq",
            workload_state="pending",
            trigger_reason="created",
            execution_duration_sec=5.0,
            compressed_duration_sec=5.0,
            indexed_from_execution_time=False,
            pod_count=1,
            manifest={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "pending-offline-job", "namespace": "team"}},
            creation_epoch=1005.0,
            incarnation_index=0,
            has_explicit_pod_exec_annotation=True,
        )
        session.create_heaps["worker-01"].append((5.0, 10, unsub_item))
        session.total_planned += 1
        unsub_del = ScheduledWorkflowDeletion(
            target_wall_offset_sec=1.0,
            seq=11,
            raw_offset_sec=1.0,
            raw_offset_from_t0_sec=1.0,
            event_timestamp="2026-01-01T00:00:01Z",
            object_kind="Job",
            manifest_kind="Job",
            manifest_api_version="batch/v1",
            namespace="team",
            name="pending-offline-job",
            applied_name="pending-offline-job",
            incarnation_index=0,
            delete_reason="cancelled",
        )
        sub_del = ScheduledWorkflowDeletion(
            target_wall_offset_sec=1.5,
            seq=12,
            raw_offset_sec=1.5,
            raw_offset_from_t0_sec=1.5,
            event_timestamp="2026-01-01T00:00:01Z",
            object_kind="Job",
            manifest_kind="Job",
            manifest_api_version="batch/v1",
            namespace="team",
            name="already-running-job",
            applied_name="already-running-job",
            incarnation_index=0,
            delete_reason="cancelled",
        )
        session.progress["worker-01"].submitted.append(("team", "Job", "already-running-job", 0))

        with (
            mock.patch.object(multikueue_replay, "delete_workflow_and_children") as m_del,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            planned_before = session.total_planned
            session._execute_delete("worker-01", unsub_del, 1.0)
            self.assertIn(("team", "Job", "pending-offline-job", 0), session.cancelled_unsubmitted_keys["worker-01"])
            self.assertEqual(session.total_planned, planned_before - 1)
            session._execute_delete("worker-01", sub_del, 1.5)
            m_del.assert_not_called()

            # Simulate worker-01 recovering: _observe_progress drains deferred deletions once reachable.
            offline.discard("worker-01")
            with mock.patch.object(
                multikueue_replay,
                "_poll_workloads_detailed",
                return_value=(set(), {}, set(), set()),
            ):
                session._observe_progress()
            m_del.assert_called_once()
            self.assertEqual(m_del.call_args.args[1].applied_name, "already-running-job")
            self.assertIn(("team", "Job", "already-running-job", 0), session.progress["worker-01"].cancelled)

    def test_simulate_worker_cluster_outage_rolls_back_state_on_scale_failure(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utrollback", base_port=16598)
        mgr_c = ChamberManager(chamber_namespace="utrollback-mgr", apiserver_port=16598)
        w1_c = ChamberManager(chamber_namespace="utrollback-worker-01", apiserver_port=16599)
        for c in (mgr_c, w1_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c})

        offline: set[str] = set()
        outage_epochs: dict[str, float] = {}
        intervals: dict[str, list[tuple[float, float | None]]] = {}
        with (
            mock.patch.object(w1_c, "capture_cluster_saturation_snapshot", return_value=None),
            mock.patch.object(w1_c, "host_kubectl", side_effect=RuntimeError("kubectl scale boom")),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "kubectl scale boom"):
                _simulate_worker_cluster_outage(
                    fed,
                    "worker-01",
                    down=True,
                    wall_elapsed=1.0,
                    cached_snapshots={},
                    offline_workers=offline,
                    worker_outage_epochs=outage_epochs,
                    worker_outage_intervals=intervals,
                )

        self.assertNotIn("worker-01", offline)
        self.assertNotIn("worker-01", outage_epochs)
        self.assertNotIn("worker-01", intervals)

    def test_hot_swap_reused_chambers_builds_via_shared_helper_and_cleans_local_tag(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="uthotswap", base_port=16600)
        mgr_c = ChamberManager(chamber_namespace="uthotswap-mgr", apiserver_port=16600)
        w1_c = ChamberManager(chamber_namespace="uthotswap-worker-01", apiserver_port=16601)
        w2_c = ChamberManager(chamber_namespace="uthotswap-worker-02", apiserver_port=16602)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        cmds: list[list[str]] = []

        def _fake_run(cmd, **_kw):
            cmds.append(list(cmd))
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with tempfile.TemporaryDirectory() as src_dir:
            (Path(src_dir) / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
            with (
                mock.patch("chamber.multikueue.ensure_docker_available", create=True) as m_docker_ok,
                mock.patch("chamber.multikueue.subprocess.run", side_effect=_fake_run),
                mock.patch.object(multikueue_replay, "ensure_worker_apiserver_running_if_scaled_down"),
                mock.patch.object(mgr_c, "update_kueue_image"),
                mock.patch.object(w1_c, "update_kueue_image", side_effect=RuntimeError("push failed")),
                mock.patch.object(w2_c, "update_kueue_image"),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                with self.assertRaisesRegex(RuntimeError, "push failed"):
                    _hot_swap_reused_chambers_kueue_image(
                        SimpleNamespace(kueue_build_dir=src_dir, kueue_image=""),
                        fed,
                    )

        expected_tag = "kueue-optimizer-multikueue-local:uthotswap-mgr"
        m_docker_ok.assert_called_once()
        self.assertTrue(any(c[:4] == ["docker", "build", "-t", expected_tag] for c in cmds))
        self.assertTrue(any(c == ["docker", "rmi", expected_tag] for c in cmds))

    def test_replay_and_execute_run_guard_signals_off_main_thread_and_restore_sigint(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utsig", base_port=16603)
        mgr_c = ChamberManager(chamber_namespace="utsig-mgr", apiserver_port=16603)
        w1_c = ChamberManager(chamber_namespace="utsig-worker-01", apiserver_port=16604)
        w2_c = ChamberManager(chamber_namespace="utsig-worker-02", apiserver_port=16605)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        session = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=1.0,
            status_interval_sec=30.0,
            wait_for_completion=False,
            finite_initial_workload_keys={},
            cached_snapshots={},
            offline_workers=set(),
        )
        session.create_heaps = {k: [] for k in session.bundles}
        session.delete_heap = []
        session.infra_heap = []
        self.addCleanup(session.close)

        # 1. Running _MultiKueueReplaySession.run() off the main thread must not raise ValueError from signal.signal.
        thread_errors: list[BaseException] = []

        def _run_in_thread() -> None:
            try:
                with (
                    mock.patch.object(
                        multikueue_replay,
                        "_poll_workloads_detailed",
                        return_value=(set(), {}, set(), set()),
                    ),
                    mock.patch.object(multikueue_replay, "query_multikueue_status", side_effect=RuntimeError("skip")),
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    session.run()
            except BaseException as exc:
                thread_errors.append(exc)

        t = threading.Thread(target=_run_in_thread)
        t.start()
        t.join(timeout=10.0)
        self.assertFalse(t.is_alive())
        self.assertEqual(thread_errors, [])

        # 2. If installing SIGTERM fails after SIGINT is installed, SIGINT must be restored cleanly.
        orig_sigint = signal.getsignal(signal.SIGINT)
        fake_calls: list[tuple[int, Any]] = []

        def _flaky_signal(sig: int, handler: Any) -> Any:
            fake_calls.append((sig, handler))
            if sig == signal.SIGTERM:
                raise OSError("sigterm disallowed")
            return orig_sigint

        with mock.patch("runner.multikueue_replay.signal.signal", side_effect=_flaky_signal):
            with self.assertRaisesRegex(OSError, "sigterm disallowed"):
                session.run()
        self.assertEqual(fake_calls[0][0], signal.SIGINT)
        self.assertEqual(fake_calls[-1], (signal.SIGINT, orig_sigint))

        # 3. _execute_run off the main thread must also skip signal.signal(SIGTERM, ...).
        parser = testrunner.build_arg_parser()
        argv_t = ["--no-metrics-report", str(root)]
        args_t = parser.parse_args(argv_t)
        args_t.scenario_dir = Path(args_t.scenario_pos)
        plan_t = multikueue_replay._plan_run(args_t, parser, raw_argv=argv_t)
        exec_errors: list[BaseException] = []

        def _exec_in_thread() -> None:
            try:
                with (
                    mock.patch.object(multikueue_replay, "create_multikueue_federation", return_value=fed),
                    mock.patch.object(
                        multikueue_replay,
                        "managed_multikueue_chambers",
                        side_effect=RuntimeError("abort-early"),
                    ),
                ):
                    with self.assertRaisesRegex(RuntimeError, "abort-early"):
                        multikueue_replay._execute_run(args_t, plan_t, raw_argv=argv_t)
            except BaseException as exc:
                exec_errors.append(exc)

        t2 = threading.Thread(target=_exec_in_thread)
        t2.start()
        t2.join(timeout=10.0)
        self.assertFalse(t2.is_alive())
        self.assertEqual(exec_errors, [])

    def test_plan_run_preserves_zero_initial_window_and_rejects_zero_positive_durations(self) -> None:
        root = self._mk_dir()
        parser = testrunner.build_arg_parser()

        # 1. --initial-window 0s must be preserved as 0.0 (not coerced to default 1.0).
        seen_init_windows: list[float] = []
        orig_load = multikueue_replay.load_multikueue_scenario_bundle

        def _cap_load(*args: Any, **kwargs: Any) -> Any:
            seen_init_windows.append(kwargs["initial_window_sec"])
            return orig_load(*args, **kwargs)

        argv_zero = ["--initial-window", "0s", str(root)]
        args_zero = parser.parse_args(argv_zero)
        args_zero.scenario_dir = Path(args_zero.scenario_pos)
        with mock.patch.object(multikueue_replay, "load_multikueue_scenario_bundle", side_effect=_cap_load):
            multikueue_replay._plan_run(args_zero, parser, raw_argv=argv_zero)
        self.assertEqual(seen_init_windows, [0.0])

        # 2. Positive-only duration flags must reject 0s instead of coercing to defaults.
        for flag in (
            "--min-pod-duration",
            "--infinite-pod-duration",
            "--default-exec-seconds",
            "--status-interval",
        ):
            argv_bad = [flag, "0s", "--dry-run", str(root)]
            args_bad = parser.parse_args(argv_bad)
            args_bad.scenario_dir = Path(args_bad.scenario_pos)
            with self.subTest(flag=flag), self.assertRaises(ValueError):
                multikueue_replay._plan_run(args_bad, parser, raw_argv=argv_bad)

        # 3. Direct session construction rejects status_interval_sec <= 0.
        mk_b = orig_load(root, namespace_prefix="utdur", base_port=16606)
        mgr_c = ChamberManager(chamber_namespace="utdur-mgr", apiserver_port=16606)
        w1_c = ChamberManager(chamber_namespace="utdur-worker-01", apiserver_port=16607)
        self.addCleanup(mgr_c.close)
        self.addCleanup(w1_c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c})
        with self.assertRaises(ValueError):
            _MultiKueueReplaySession(
                fed,
                mk_b,
                max_run_seconds=1.0,
                status_interval_sec=0.0,
                wait_for_completion=False,
                finite_initial_workload_keys={},
                cached_snapshots={},
                offline_workers=set(),
            )

    def test_defensive_t0_parent_metadata_and_infra_none_manifest_guards(self) -> None:
        # 1. _build_worker_t0_parent fills missing/empty metadata.name and metadata.namespace from item.
        mgr_parent = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": "t0-job", "namespace": "team"},
            "spec": {"template": {"metadata": {"annotations": {}}, "spec": {"containers": [{"name": "c", "image": "pause"}]}}},
        }
        empty_meta_worker_raw = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": ""},
            "spec": {"template": {"metadata": {"annotations": {}}, "spec": {"containers": [{"name": "c", "image": "pause"}]}}},
        }
        m_iwl = SimpleNamespace(namespace="team", pods=[], local_queue_name="lq")
        w_iwl = SimpleNamespace(pods=[], raw_parent_manifest=empty_meta_worker_raw, local_queue_name="lq")
        link = InitialMultiKueueWorkloadLink(
            manager_iwl=m_iwl,  # type: ignore[arg-type]
            worker_cluster_name="worker-01",
            worker_iwl=w_iwl,  # type: ignore[arg-type]
            origin="mk-origin",
        )
        item = _T0Link(
            link=link,
            kind="Job",
            name="t0-job",
            mgr_parent=mgr_parent,
            age_offset_sec=0.0,
            mgr_workload={"metadata": {"name": "job-t0-job-abc12"}},
        )
        doc = _build_worker_t0_parent(item)
        self.assertEqual(doc["metadata"]["name"], "t0-job")
        self.assertEqual(doc["metadata"]["namespace"], "team")

        # 2. _execute_infra_event on MultiKueueCluster with manifest=None does not crash with AttributeError.
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utnone", base_port=16608)
        mgr_c = ChamberManager(chamber_namespace="utnone-mgr", apiserver_port=16608)
        w1_c = ChamberManager(chamber_namespace="utnone-worker-01", apiserver_port=16609)
        w2_c = ChamberManager(chamber_namespace="utnone-worker-02", apiserver_port=16610)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})
        session = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=1.0,
            status_interval_sec=30.0,
            wait_for_completion=False,
            finite_initial_workload_keys={},
            cached_snapshots={},
            offline_workers=set(),
        )
        self.addCleanup(session.close)
        ie_none = ScheduledInfraEvent(
            target_wall_offset_sec=0.5,
            seq=1,
            raw_offset_sec=0.5,
            raw_offset_from_t0_sec=0.5,
            event_timestamp="2026-01-01T00:00:00Z",
            event_type="New",
            object_kind="MultiKueueCluster",
            name="worker-01",
            manifest=None,  # type: ignore[arg-type]
        )
        with mock.patch.object(multikueue_replay, "execute_scheduled_infra_event", return_value=(False, "")):
            res = session._execute_infra_event(MANAGEMENT_CLUSTER_KEY, ie_none, 0.5)
        self.assertIsNone(res)

    def test_observe_progress_preserves_mid_drain_deferred_deletes_and_skips_offline_skipped(self) -> None:
        from contextlib import redirect_stdout
        import io
        import time
        from runner.loader import ScheduledWorkflowDeletion, ScheduledWorkflowItem

        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utdef", base_port=16612)
        mgr_c = ChamberManager(chamber_namespace="utdef-mgr", apiserver_port=16612)
        w1_c = ChamberManager(chamber_namespace="utdef-worker-01", apiserver_port=16613)
        w2_c = ChamberManager(chamber_namespace="utdef-worker-02", apiserver_port=16614)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})
        session = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=10.0,
            status_interval_sec=30.0,
            wait_for_completion=False,
            finite_initial_workload_keys={},
            cached_snapshots={},
            offline_workers=set(),
        )
        self.addCleanup(session.close)
        session.t0_mono = time.monotonic()

        # 1. Worker goes offline while draining d1 out of [d1, d2] -> BOTH d1 and d2 remain in order.
        def _del(name: str) -> ScheduledWorkflowDeletion:
            return ScheduledWorkflowDeletion(
                target_wall_offset_sec=1.0,
                seq=1,
                raw_offset_sec=1.0,
                raw_offset_from_t0_sec=1.0,
                event_timestamp="2026-01-01T00:00:01Z",
                object_kind="Job",
                manifest_kind="Job",
                manifest_api_version="batch/v1",
                name=name,
                applied_name=name,
                namespace="team",
                delete_reason="cancelled",
            )

        d1 = _del("job-1")
        d2 = _del("job-2")
        session.progress["worker-01"].submitted.append(("team", "Job", "job-1", 0))
        session.deferred_offline_deletes["worker-01"] = [d1, d2]
        orig_exec_del = session._execute_delete

        def _flap_on_d1(key: str, del_ev: ScheduledWorkflowDeletion, wall_elapsed: float) -> None:
            if key == "worker-01" and del_ev is d1:
                with session._state_lock:
                    session.offline_workers.add("worker-01")
            orig_exec_del(key, del_ev, wall_elapsed)

        with (
            mock.patch.object(
                multikueue_replay,
                "_poll_workloads_detailed",
                return_value=(set(), {}, set(), set()),
            ),
            mock.patch.object(session, "_execute_delete", side_effect=_flap_on_d1),
            redirect_stdout(io.StringIO()),
        ):
            session._observe_progress()

        self.assertEqual(session.deferred_offline_deletes["worker-01"], [d1, d2])

        # 2. Item skipped during _create_batch while worker is offline -> its deletion never defers,
        # never deletes on recovery, and never pollutes progress.cancelled.
        session.deferred_offline_deletes["worker-01"].clear()
        with session._state_lock:
            session.offline_workers.add("worker-01")
        skipped_item = ScheduledWorkflowItem(
            target_wall_offset_sec=1.0,
            seq=2,
            raw_offset_sec=1.0,
            raw_offset_from_t0_sec=1.0,
            event_timestamp="2026-01-01T00:00:01Z",
            object_kind="Job",
            name="job-skipped",
            namespace="team",
            local_queue_name="lq",
            workload_state="NotAdmitted",
            trigger_reason="initial_not_admitted",
            execution_duration_sec=1.0,
            compressed_duration_sec=1.0,
            indexed_from_execution_time=False,
            pod_count=1,
            manifest={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "job-skipped", "namespace": "team"}},
            creation_epoch=1.0,
            incarnation_index=0,
        )
        session._create_batch("worker-01", [skipped_item], 1.0)
        d_skipped = _del("job-skipped")
        with mock.patch.object(multikueue_replay, "delete_workflow_and_children") as m_del_wf:
            session._execute_delete("worker-01", d_skipped, 1.5)
            self.assertEqual(session.deferred_offline_deletes["worker-01"], [])
            self.assertEqual(session.progress["worker-01"].cancelled, set())
            with session._state_lock:
                session.offline_workers.discard("worker-01")
            session._execute_delete("worker-01", _del("job-skipped"), 2.0)
            m_del_wf.assert_called_once()  # First delete consumed the skipped entry; a fresh unskipped call would delete.
        self.assertNotIn(("team", "Job", "job-skipped", 0), session.skipped_offline_keys["worker-01"])

    def test_collect_and_report_multikueue_metrics_pads_truncated_scrape_epoch(self) -> None:
        from chamber.multikueue import collect_and_report_multikueue_metrics

        mgr_c = ChamberManager(chamber_namespace="utqend-mgr", apiserver_port=16620, prometheus_port=19020)
        w1_c = ChamberManager(chamber_namespace="utqend-worker-01", apiserver_port=16621, prometheus_port=19021)
        for c in (mgr_c, w1_c):
            self.addCleanup(c.close)
        mgr_c.wait_for_prometheus_scrape = mock.MagicMock(return_value=1700000101)  # type: ignore[method-assign]
        w1_c.wait_for_prometheus_scrape = mock.MagicMock(return_value=1700000103)  # type: ignore[method-assign]
        fed = SimpleNamespace(
            manager=mgr_c,
            ordered_workers=[(SimpleNamespace(cluster_name="worker-01"), w1_c)],
            topology=SimpleNamespace(manager_namespace="utqend-mgr"),
        )
        captured: dict[str, Any] = {}

        def _fake_collect(**kw: Any) -> str:
            captured.update(kw)
            return "bundle"

        with contextlib.redirect_stdout(io.StringIO()):
            collect_and_report_multikueue_metrics(
                federation=fed,
                start_epoch=1700000000.0,
                end_epoch=1700000100.2,
                workload_namespace="team",
                queueing_strategy="StrictFIFO",
                jobset_count=1,
                total_pods=1,
                offline_workers=set(),
                collect_fn=_fake_collect,
                compute_fn=lambda _b, **_kw: {},
                print_fn=lambda _r: None,
            )
        self.assertEqual(captured["query_end_epoch"], 1700000104.0)

    def test_run_drains_deferred_deletes_before_create_and_before_completion_exit(self) -> None:
        import dataclasses
        import heapq
        import time
        from runner.loader import ScheduledWorkflowDeletion, ScheduledWorkflowItem

        def _mk_session(port_base: int) -> _MultiKueueReplaySession:
            root = self._mk_dir()
            mk_b = load_multikueue_scenario_bundle(root, namespace_prefix=f"utrun{port_base}", base_port=port_base)
            mgr_c = ChamberManager(chamber_namespace=f"utrun{port_base}-mgr", apiserver_port=port_base)
            w1_c = ChamberManager(chamber_namespace=f"utrun{port_base}-w1", apiserver_port=port_base + 1)
            w2_c = ChamberManager(chamber_namespace=f"utrun{port_base}-w2", apiserver_port=port_base + 2)
            for c in (mgr_c, w1_c, w2_c):
                self.addCleanup(c.close)
            fed = MultiKueueFederation(
                topology=mk_b.topology,
                manager=mgr_c,
                workers={"worker-01": w1_c, "worker-02": w2_c},
            )
            sess = _MultiKueueReplaySession(
                fed,
                mk_b,
                max_run_seconds=5.0,
                status_interval_sec=30.0,
                wait_for_completion=False,
                finite_initial_workload_keys={},
                cached_snapshots={},
                offline_workers=set(),
            )
            sess.poll_interval_sec = 30.0
            for h in sess.create_heaps.values():
                h.clear()
            sess.delete_heap.clear()
            sess.infra_heap.clear()
            self.addCleanup(sess.close)
            return sess

        # 1. Post-recovery run() executes deferred before_recreate delete(inc=0) BEFORE due create(inc=1).
        sess1 = _mk_session(16630)
        d0 = ScheduledWorkflowDeletion(
            target_wall_offset_sec=0.0,
            seq=1,
            raw_offset_sec=0.0,
            raw_offset_from_t0_sec=0.0,
            event_timestamp="2026-01-01T00:00:00Z",
            object_kind="Job",
            manifest_kind="Job",
            manifest_api_version="batch/v1",
            name="wf-recreate",
            applied_name="wf-recreate",
            namespace="team",
            delete_reason="before_recreate",
            incarnation_index=0,
        )
        c1 = ScheduledWorkflowItem(
            target_wall_offset_sec=0.0,
            seq=2,
            raw_offset_sec=0.0,
            raw_offset_from_t0_sec=0.0,
            event_timestamp="2026-01-01T00:00:00Z",
            object_kind="Job",
            name="wf-recreate",
            namespace="team",
            local_queue_name="lq",
            workload_state="NotAdmitted",
            trigger_reason="initial_not_admitted",
            execution_duration_sec=1.0,
            compressed_duration_sec=1.0,
            indexed_from_execution_time=False,
            pod_count=1,
            manifest={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "wf-recreate", "namespace": "team"}},
            creation_epoch=1.0,
            incarnation_index=1,
        )
        sess1.deferred_offline_deletes["worker-01"] = [d0]
        sess1.create_heaps["worker-01"] = [(0.0, c1.seq, c1)]
        heapq.heapify(sess1.create_heaps["worker-01"])
        events_order: list[tuple[str, Any]] = []

        def _rec_del(del_ev: ScheduledWorkflowDeletion, wait_gone: bool) -> None:
            events_order.append(("delete", del_ev.incarnation_index, wait_gone))

        def _rec_apply(docs: list[dict[str, Any]], max_workers: int = 24) -> None:  # noqa: ARG001
            events_order.extend(("create", d["metadata"]["name"]) for d in docs)

        with (
            mock.patch.object(multikueue_replay, "delete_workflow_and_children", side_effect=lambda _mgr, de, wait_gone=False: _rec_del(de, wait_gone)),
            mock.patch.object(sess1.chambers["worker-01"], "apply_manifests_parallel", side_effect=_rec_apply),
            mock.patch.object(sess1, "_observe_progress"),
            mock.patch.object(sess1, "_print_status"),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res1 = sess1.run()
        self.assertEqual(res1.stop_reason, "completed")
        self.assertEqual(events_order, [("delete", 0, True), ("create", "wf-recreate")])

        # 2. Recovery finishing right as _observe_progress runs must NOT let run() exit with unexecuted deferred deletes.
        sess2 = _mk_session(16640)
        sess2.poll_interval_sec = 0.05
        d_tail = dataclasses.replace(d0, name="wf-tail", applied_name="wf-tail", delete_reason="cancelled")
        with sess2._state_lock:
            sess2.offline_workers.add("worker-01")
        sess2.deferred_offline_deletes["worker-01"] = [d_tail]
        deleted_tail: list[str] = []

        def _observe_then_recover() -> None:
            # Worker recovers just as _observe_progress finishes (after its offline snapshot).
            with sess2._state_lock:
                sess2.offline_workers.discard("worker-01")

        def _rec_tail(_mgr: Any, de: ScheduledWorkflowDeletion, **_kw: Any) -> None:
            deleted_tail.append(de.applied_name)

        t_start = time.monotonic()
        with (
            mock.patch.object(sess2, "_observe_progress", side_effect=_observe_then_recover),
            mock.patch.object(sess2, "_print_status"),
            mock.patch.object(multikueue_replay, "delete_workflow_and_children", side_effect=_rec_tail),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            res2 = sess2.run()
        self.assertEqual(res2.stop_reason, "completed")
        self.assertEqual(deleted_tail, ["wf-tail"])
        self.assertEqual(sess2.deferred_offline_deletes["worker-01"], [])
        self.assertLess(time.monotonic() - t_start, 2.0)

    def test_r4_outage_offline_before_snapshot_rollback_cached_snapshot_and_async_pending_down(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utr4out", base_port=16650)
        mgr_c = ChamberManager(chamber_namespace="utr4out-mgr", apiserver_port=16650)
        w1_c = ChamberManager(chamber_namespace="utr4out-worker-01", apiserver_port=16651)
        w2_c = ChamberManager(chamber_namespace="utr4out-worker-02", apiserver_port=16652)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        # 1. Offline is set BEFORE capture_cluster_saturation_snapshot, and cached_snapshots is reverted on scale failure.
        offline: set[str] = set()
        outage_epochs: dict[str, float] = {}
        intervals: dict[str, list[tuple[float, float | None]]] = {}
        cached: dict[str, dict[str, Any] | None] = {}
        offline_during_snap: list[bool] = []

        def _snap_check(**_kw: Any) -> dict[str, Any]:
            offline_during_snap.append("worker-01" in offline)
            return {"nodes": [], "workloads": [], "pods": []}

        with (
            mock.patch.object(w1_c, "capture_cluster_saturation_snapshot", side_effect=_snap_check),
            mock.patch.object(w1_c, "host_kubectl", side_effect=RuntimeError("scale failed")),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "scale failed"):
                _simulate_worker_cluster_outage(
                    fed,
                    "worker-01",
                    down=True,
                    wall_elapsed=1.0,
                    cached_snapshots=cached,
                    offline_workers=offline,
                    worker_outage_epochs=outage_epochs,
                    worker_outage_intervals=intervals,
                )

        self.assertEqual(offline_during_snap, [True])
        self.assertNotIn("worker-01", offline)
        self.assertNotIn("worker-01", outage_epochs)
        self.assertNotIn("worker-01", intervals)
        self.assertNotIn("worker-01", cached)

        # Also restores an earlier snapshot rather than leaving the aborted outage's snapshot behind.
        prior_snap = {"capturedAtEpoch": 10.0, "nodes": []}
        cached_prev: dict[str, dict[str, Any] | None] = {"worker-01": prior_snap}
        with (
            mock.patch.object(w1_c, "capture_cluster_saturation_snapshot", return_value={"nodes": [{"id": "new"}]}),
            mock.patch.object(w1_c, "host_kubectl", side_effect=RuntimeError("scale failed 2")),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "scale failed 2"):
                _simulate_worker_cluster_outage(
                    fed,
                    "worker-01",
                    down=True,
                    wall_elapsed=2.0,
                    cached_snapshots=cached_prev,
                    offline_workers=offline,
                    worker_outage_epochs=outage_epochs,
                    worker_outage_intervals=intervals,
                )
        self.assertIs(cached_prev["worker-01"], prior_snap)

        # 2. _launch_worker_outage_async(down=True) marks worker offline synchronously on main thread.
        gate = threading.Event()
        session = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=5.0,
            status_interval_sec=30.0,
            wait_for_completion=False,
            finite_initial_workload_keys={},
            cached_snapshots={},
            offline_workers=set(),
        )
        self.addCleanup(session.close)

        def _blocked_outage(*_a: Any, **_kw: Any) -> None:
            gate.wait(timeout=5.0)

        with mock.patch.object(multikueue_replay, "_simulate_worker_cluster_outage", side_effect=_blocked_outage):
            session._launch_worker_outage_async("worker-01", down=True, wall_elapsed=1.0)
            self.assertIn("worker-01", session._offline_snapshot())
            gate.set()
            for t in list(session._outage_threads):
                t.join(timeout=5.0)

    def test_r4_close_apiserver_pf_closes_main_thread_sockets_and_exit_join_deadline(self) -> None:
        cm = ChamberManager(chamber_namespace="utr4pf-w1", apiserver_port=16655)
        self.addCleanup(cm.close)
        fake_conn = mock.MagicMock()
        lock, conns = cm._get_https_conns_state()
        with lock:
            conns.add(fake_conn)
        cm._tls_local.conn = fake_conn

        fake_proc = mock.MagicMock()
        fake_proc.poll.return_value = None
        fake_proc.stdout = mock.MagicMock()
        fake_proc.stderr = mock.MagicMock()
        cm._apiserver_pf_proc = fake_proc

        # Call _close_apiserver_pf from a background outage thread (different from main thread!).
        err: list[BaseException] = []

        def _bg() -> None:
            try:
                multikueue_replay._close_apiserver_pf(cm)
            except BaseException as exc:
                err.append(exc)

        t = threading.Thread(target=_bg)
        t.start()
        t.join(timeout=5.0)
        self.assertEqual(err, [])
        fake_conn.close.assert_called_once()
        self.assertIsNone(getattr(cm._tls_local, "conn", None))
        fake_proc.stdout.close.assert_called_once()
        fake_proc.stderr.close.assert_called_once()
        self.assertIsNone(cm._apiserver_pf_proc)
        self.assertGreaterEqual(multikueue_replay._OUTAGE_EXIT_JOIN_TIMEOUT_SEC, 185.0)

    def test_r4_setup_and_activate_federation_releases_held_pods_on_partial_failure(self) -> None:
        from runner import multikueue_bootstrap as mkb

        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utr4hold", base_port=16660)

        def _fake_mgr(ns: str) -> ChamberManager:
            m = ChamberManager(chamber_namespace=ns, apiserver_port=16660)
            self.addCleanup(m.close)
            m.apply_manifests_parallel = mock.MagicMock()  # type: ignore[method-assign]
            m.wait_for_pods_running = mock.MagicMock()  # type: ignore[method-assign]
            return m

        mgr_c = _fake_mgr("utr4hold-mgr")
        w1_c = _fake_mgr("utr4hold-worker-01")
        w2_c = _fake_mgr("utr4hold-worker-02")
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})

        # Case A: worker-01 registers held finite pod, worker-02 fails -> restore_pod_complete_stages gets worker-01's pod.
        seen_restored: list[dict[str, list[tuple[str, str]]]] = []

        def _partial_local(_w_mgr: Any, wb: Any, *, now_dt: Any = None, on_held_pods: Any = None):  # noqa: ARG001
            if wb.cluster_name == "worker-01":
                if on_held_pods is not None:
                    on_held_pods([("team", "finite-pod-w1")])
                return [("team", "wl-w1")], [("team", "finite-pod-w1")]
            raise RuntimeError("worker-02 boom")

        def _rec_restore(_fed: Any, st: FederationT0State) -> None:
            seen_restored.append({k: list(v) for k, v in st.held_pods_by_worker.items()})

        with (
            mock.patch.object(mkb, "_init_chamber"),
            mock.patch.object(mkb, "_bootstrap_worker_local_initial_state", side_effect=_partial_local),
            mock.patch.object(mkb, "restore_pod_complete_stages", side_effect=_rec_restore),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "worker-02 boom"):
                setup_and_activate_federation(fed, mk_b)
        self.assertEqual(len(seen_restored), 1)
        self.assertEqual(seen_restored[0].get("worker-01"), [("team", "finite-pod-w1")])

        # Case B: Paired Step 2 registers worker held pods, Step 3 (_admit_mgr_t0_links) fails -> still released!
        seen_restored.clear()

        def _step2_then_step3_fail(
            _fed: Any, _mkb: Any, *, ref_epoch: Any = None, timeout_sec: float = 60.0, on_worker_held_pods: Any = None  # noqa: ARG001
        ):
            if on_worker_held_pods is not None:
                on_worker_held_pods("worker-01", [("team", "paired-pod-0")])
            raise RuntimeError("step 3 admit boom")

        with (
            mock.patch.object(mkb, "_init_chamber"),
            mock.patch.object(mkb, "_bootstrap_worker_local_initial_state", return_value=([], [])),
            mock.patch.object(mkb, "_bootstrap_multikueue_initial_workloads", side_effect=_step2_then_step3_fail),
            mock.patch.object(mkb, "restore_pod_complete_stages", side_effect=_rec_restore),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            with self.assertRaisesRegex(RuntimeError, "step 3 admit boom"):
                setup_and_activate_federation(fed, mk_b)
        self.assertEqual(len(seen_restored), 1)
        self.assertEqual(seen_restored[0].get("worker-01"), [("team", "paired-pod-0")])

        # Case C: _apply_held_t0_pods invokes on_held_pods BEFORE wait_for_pods_running raises.
        recorded_c: list[tuple[str, str]] = []
        w1_c.wait_for_pods_running = mock.MagicMock(side_effect=RuntimeError("pods wait timeout"))  # type: ignore[method-assign]
        finite_pod = InitialPodSpec(
            name="p-fin-0",
            namespace="team",
            placement="n0",
            resource_request={"cpu": "1"},
            remaining_duration_sec=10.0,
            is_infinite=False,
            manifest={"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "p-fin-0", "namespace": "team"}},
        )
        with self.assertRaisesRegex(RuntimeError, "pods wait timeout"):
            mkb._apply_held_t0_pods(w1_c, [finite_pod], on_held_pods=recorded_c.extend)
        self.assertEqual(recorded_c, [("team", "p-fin-0")])

        # Case D: _bootstrap_worker_t0_links best-effort lists T0_COMPLETION_HOLD_ANNOTATION pods when
        # _wait_for_worker_adoption raises after partial pod creation.
        recorded_d: list[tuple[str, str]] = []
        w1_c.apply_pre_admitted_workloads_parallel = mock.MagicMock()  # type: ignore[method-assign]
        w1_c.list_items = mock.MagicMock(  # type: ignore[method-assign]
            return_value=[
                {
                    "metadata": {
                        "name": "held-partial-0",
                        "namespace": "team",
                        "annotations": {mkb.T0_COMPLETION_HOLD_ANNOTATION: "true"},
                    }
                },
                {
                    "metadata": {
                        "name": "unheld-other-0",
                        "namespace": "team",
                        "annotations": {},
                    }
                },
            ]
        )
        link_item = mkb._T0Link(
            link=mock.MagicMock(
                source_iwl=mock.MagicMock(
                    pods=[],
                    scraped_pod_set_assignments=[],
                    local_queue_name="lq",
                    cluster_queue_name="cq",
                    priority_class_name="",
                    priority=None,
                    is_tas=False,
                    remaining_duration_sec=10.0,
                    original_age_sec=5.0,
                ),
                manager_iwl=mock.MagicMock(namespace="team", local_queue_name="lq"),
            ),
            kind="Job",
            name="job-partial",
            mgr_parent={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "job-partial", "namespace": "team"}},
            age_offset_sec=5.0,
            mgr_workload={"metadata": {"name": "job-job-partial-abc", "namespace": "team"}, "spec": {"podSets": []}},
            worker_parent_name="job-partial",
        )
        with (
            mock.patch.object(mkb, "_resolve_worker_cq", return_value=("cq", {})),
            mock.patch.object(mkb, "_build_pod_set_assignments", return_value=([], {})),
            mock.patch.object(mkb, "_build_worker_t0_parent", return_value={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "job-partial", "namespace": "team"}}),
            mock.patch.object(mkb, "_wait_for_worker_adoption", side_effect=RuntimeError("adoption timeout")),
        ):
            with self.assertRaisesRegex(RuntimeError, "adoption timeout"):
                mkb._bootstrap_worker_t0_links(
                    w1_c,
                    mk_b.workers["worker-01"],
                    [link_item],
                    ref_epoch=1000.0,
                    timeout_sec=1.0,
                    on_held_pods=recorded_d.extend,
                )
        self.assertEqual(recorded_d, [("team", "held-partial-0")])

    def test_r4_mgmt_local_t0_no_ghost_and_admit_mgr_resolves_lq_to_cq(self) -> None:
        from runner import multikueue_bootstrap as mkb

        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utr4ml", base_port=16670)
        local_iwl = InitialWorkloadPodGroup(
            workload_name="t0pg-local-job",
            namespace="team",
            local_queue_name="local-lq",
            cluster_queue_name="local-cq",
            owner_kind="Job",
            owner_name="local-job",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[],
            workload_manifest={},
            workload_status={},
        )
        mk_b.management.nodes = []
        mk_b.management.initial_workloads = [local_iwl]
        mgmt_local_out: list[InitialWorkloadPodGroup] = []
        links, _ = _match_initial_links(
            mk_b.management,
            {w: mk_b.workers[w].bundle for w in mk_b.worker_order},
            mk_b.worker_order,
            default_origin="multikueue",
            mgmt_local_out=mgmt_local_out,
        )
        self.assertEqual(links, [])
        self.assertEqual([w.workload_name for w in mgmt_local_out], ["t0pg-local-job"])
        mk_b.management_local_initial_workloads = mgmt_local_out

        mgr_c = ChamberManager(chamber_namespace="utr4ml-mgr", apiserver_port=16670)
        w1_c = ChamberManager(chamber_namespace="utr4ml-worker-01", apiserver_port=16671)
        w2_c = ChamberManager(chamber_namespace="utr4ml-worker-02", apiserver_port=16672)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})
        sess = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=5.0,
            status_interval_sec=30.0,
            wait_for_completion=False,
            finite_initial_workload_keys={},
            cached_snapshots={},
            offline_workers=set(),
        )
        self.addCleanup(sess.close)
        # Dropped management-local t0 workload on 0-node manager must NOT linger in active_initial_wls.
        self.assertEqual(sess.active_initial_wls[MANAGEMENT_CLUSTER_KEY], [])

        # _admit_mgr_t0_links resolves catalog.lq_to_cq on multi-CQ managers when m_iwl.cluster_queue_name == "".
        mk_b.management.prereq_and_queue_docs = [
            {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "ResourceFlavor",
                "metadata": {"name": "rf-a"},
            },
            {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "ClusterQueue",
                "metadata": {"name": "cq-a"},
                "spec": {
                    "admissionChecks": ["ac-a"],
                    "resourceGroups": [{"coveredResources": ["cpu"], "flavors": [{"name": "rf-a", "resources": [{"name": "cpu", "nominalQuota": "8"}]}]}],
                },
            },
            {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "ClusterQueue",
                "metadata": {"name": "cq-b"},
                "spec": {
                    "admissionCheckStrategy": {"admissionChecks": [{"name": "ac-b"}]},
                    "resourceGroups": [{"coveredResources": ["cpu"], "flavors": [{"name": "rf-a", "resources": [{"name": "cpu", "nominalQuota": "8"}]}]}],
                },
            },
            {
                "apiVersion": "kueue.x-k8s.io/v1beta2",
                "kind": "LocalQueue",
                "metadata": {"name": "lq-b", "namespace": "team"},
                "spec": {"clusterQueue": "cq-b"},
            },
        ]
        m_iwl_no_cq = InitialWorkloadPodGroup(
            workload_name="t0pg-job-b",
            namespace="team",
            local_queue_name="lq-b",
            cluster_queue_name="",
            owner_kind="Job",
            owner_name="job-b",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[],
            workload_manifest={},
            workload_status={},
        )
        t0_item = _T0Link(
            link=InitialMultiKueueWorkloadLink(manager_iwl=m_iwl_no_cq, worker_cluster_name="worker-01"),
            kind="Job",
            name="job-b",
            mgr_parent={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "job-b", "namespace": "team"}},
            age_offset_sec=0.0,
            mgr_workload={
                "metadata": {"name": "job-job-b-12345", "namespace": "team"},
                "spec": {"queueName": "lq-b", "podSets": [{"name": "main", "count": 1, "template": {"spec": {"containers": [{"name": "c", "resources": {"requests": {"cpu": "1"}}}]}}}]},
            },
        )
        applied_statuses: list[dict[str, Any]] = []
        mgr_c.ssa_apply_workload_status = mock.MagicMock(  # type: ignore[method-assign]
            side_effect=lambda **_kw: applied_statuses.append(_kw["status_body"])
        )
        with mock.patch.object(mkb, "checked_api_request", return_value=(200, b"{}")):
            mkb._admit_mgr_t0_links(mgr_c, mk_b, [t0_item], ref_epoch=1000.0)
        admitted_status = next(s for s in applied_statuses if "admission" in s)
        self.assertEqual(admitted_status["admission"]["clusterQueue"], "cq-b")
        self.assertEqual([c["name"] for c in admitted_status["admissionChecks"]], ["ac-b"])

    def test_r4_multichunk_t0_delete_cancels_all_chunks_and_p2_replay_fixes(self) -> None:
        root = self._mk_dir()
        mk_b = load_multikueue_scenario_bundle(root, namespace_prefix="utr4p2", base_port=16680)

        def _pod_spec(name: str) -> InitialPodSpec:
            return InitialPodSpec(
                name=name,
                namespace="team",
                placement="n0",
                resource_request={"cpu": "1"},
                remaining_duration_sec=10.0,
                is_infinite=False,
                manifest={"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "team"}},
            )

        c0 = InitialWorkloadPodGroup(
            workload_name="t0pg-big-c0",
            namespace="team",
            local_queue_name="lq",
            cluster_queue_name="cq",
            owner_kind="JobSet",
            owner_name="big-js",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[_pod_spec("big-p0")],
            workload_manifest={},
            workload_status={},
            scraped_workload_name="jobset-big-js-abc",
            chunk_index=0,
            chunk_count=2,
        )
        c1 = InitialWorkloadPodGroup(
            workload_name="t0pg-big-c1",
            namespace="team",
            local_queue_name="lq",
            cluster_queue_name="cq",
            owner_kind="JobSet",
            owner_name="big-js",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[_pod_spec("big-p1")],
            workload_manifest={},
            workload_status={},
            scraped_workload_name="jobset-big-js-abc",
            chunk_index=1,
            chunk_count=2,
        )
        mk_b.workers["worker-01"].bundle.initial_workloads = [c0, c1]
        mgr_c = ChamberManager(chamber_namespace="utr4p2-mgr", apiserver_port=16680)
        w1_c = ChamberManager(chamber_namespace="utr4p2-worker-01", apiserver_port=16681)
        w2_c = ChamberManager(chamber_namespace="utr4p2-worker-02", apiserver_port=16682)
        for c in (mgr_c, w1_c, w2_c):
            self.addCleanup(c.close)
        fed = MultiKueueFederation(topology=mk_b.topology, manager=mgr_c, workers={"worker-01": w1_c, "worker-02": w2_c})
        sess = _MultiKueueReplaySession(
            fed,
            mk_b,
            max_run_seconds=10.0,
            status_interval_sec=30.0,
            wait_for_completion=True,
            finite_initial_workload_keys={"worker-01": {("team", "t0pg-big-c0"), ("team", "t0pg-big-c1")}},
            cached_snapshots={},
            offline_workers=set(),
        )
        self.addCleanup(sess.close)

        # 1. Deleting chunk 0 deletes BOTH chunks' pods & workloads, clears active_initial_wls, and marks all_done().
        del_chunk = ScheduledWorkflowDeletion(
            target_wall_offset_sec=1.0,
            seq=1,
            raw_offset_sec=1.0,
            raw_offset_from_t0_sec=1.0,
            event_timestamp="2026-01-01T00:00:01Z",
            object_kind="JobSet",
            manifest_kind="JobSet",
            manifest_api_version="jobset.x-k8s.io/v1alpha2",
            namespace="team",
            name="big-js",
            applied_name="big-js",
            incarnation_index=0,
            delete_reason="cancelled",
            initial_workload_name="t0pg-big-c0",
        )
        deleted_pods: list[str] = []
        deleted_wls: list[str] = []
        with (
            mock.patch.object(
                multikueue_replay,
                "checked_api_request",
                side_effect=lambda _m, _meth, path, **_kw: deleted_pods.append(path) or (200, b"{}"),
            ),
            mock.patch.object(w1_c, "api_delete", side_effect=lambda path, **_kw: deleted_wls.append(path)),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            sess._execute_delete("worker-01", del_chunk, 1.0)
        self.assertEqual(len(deleted_pods), 2)
        self.assertTrue(any("big-p0" in p for p in deleted_pods))
        self.assertTrue(any("big-p1" in p for p in deleted_pods))
        self.assertEqual(len(deleted_wls), 2)
        self.assertTrue(sess.progress["worker-01"].all_done())
        self.assertEqual(sess.active_initial_wls["worker-01"], [])

        # 2. _has_online_deferred_deletes & _drain_deferred_offline_deletes honor unreachable_workers.
        d_unreach = ScheduledWorkflowDeletion(
            target_wall_offset_sec=2.0,
            seq=2,
            raw_offset_sec=2.0,
            raw_offset_from_t0_sec=2.0,
            event_timestamp="2026-01-01T00:00:02Z",
            object_kind="Job",
            manifest_kind="Job",
            manifest_api_version="batch/v1",
            namespace="team",
            name="job-u",
            applied_name="job-u",
            delete_reason="cancelled",
        )
        sess.deferred_offline_deletes["worker-01"] = [d_unreach]
        with sess._state_lock:
            sess.unreachable_workers.add("worker-01")
        self.assertFalse(sess._has_online_deferred_deletes())
        with mock.patch.object(multikueue_replay, "delete_workflow_and_children") as m_del_u:
            self.assertFalse(sess._drain_deferred_offline_deletes(2.0))
            m_del_u.assert_not_called()
        with sess._state_lock:
            sess.unreachable_workers.discard("worker-01")
        self.assertTrue(sess._has_online_deferred_deletes())
        with (
            mock.patch.object(multikueue_replay, "delete_workflow_and_children") as m_del_u_ok,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            self.assertTrue(sess._drain_deferred_offline_deletes(2.5))
            m_del_u_ok.assert_called_once()
        self.assertEqual(sess.deferred_offline_deletes["worker-01"], [])

        # 3. _ClusterProgress.observe binds recreated workload matching cancelled_init,
        # clearing stale finished/vanished_assumed_finished entries so all_done() stays False until it finishes.
        prog = _ClusterProgress(namespaces=["team"], finite_init={("team", "pod-shared-group")})
        prog.observe(
            finished_now={("team", "pod-shared-group")},
            workload_by_owner={},
            present={("team", "pod-shared-group")},
            now=5.0,
        )
        prog.cancelled_init.add(("team", "pod-shared-group"))
        recreated_owner = ("team", "PodGroup", "shared-group", 0)
        prog.submitted.append(recreated_owner)
        prog.observe(
            finished_now=set(),
            workload_by_owner={("team", "PodGroup", "shared-group"): "pod-shared-group"},
            present={("team", "pod-shared-group")},
            now=10.0,
        )
        self.assertEqual(prog.workload_of.get(recreated_owner), "pod-shared-group")
        self.assertFalse(prog.all_done())
        prog.observe(
            finished_now={("team", "pod-shared-group")},
            workload_by_owner={("team", "PodGroup", "shared-group"): "pod-shared-group"},
            present={("team", "pod-shared-group")},
            now=11.0,
        )
        self.assertTrue(prog.all_done())

        # 3b. _execute_delete for initial_workload_name clears finished/vanished_assumed_finished/seen/absent_since
        # when a finite t0 workload finished before its before_recreate deletion, so the recreated incarnation
        # keeps all_done() == False until it finishes.
        recreate_key = ("team", "t0pg-recreate")
        recreate_iwl = InitialWorkloadPodGroup(
            workload_name="t0pg-recreate",
            namespace="team",
            local_queue_name="lq",
            cluster_queue_name="cq",
            owner_kind="Job",
            owner_name="recreate-job",
            priority_class_name="",
            priority=None,
            is_tas=False,
            pods=[_pod_spec("rec-p0")],
            workload_manifest={},
            workload_status={},
        )
        sess.initial_wl_by_key["worker-01"][recreate_key] = recreate_iwl
        sess.initial_wl_siblings_by_key["worker-01"][recreate_key] = [recreate_key]
        sess.active_initial_wls["worker-01"].append(recreate_iwl)
        w1_prog = sess.progress["worker-01"]
        w1_prog.finite_init.add(recreate_key)
        w1_prog.seen.add(recreate_key)
        w1_prog.finished.add(recreate_key)
        w1_prog.vanished_assumed_finished.add(recreate_key)
        w1_prog.absent_since[recreate_key] = 1.0
        del_recreate = ScheduledWorkflowDeletion(
            target_wall_offset_sec=2.0,
            seq=9,
            raw_offset_sec=2.0,
            raw_offset_from_t0_sec=2.0,
            event_timestamp="2026-01-01T00:00:02Z",
            object_kind="Job",
            manifest_kind="Job",
            manifest_api_version="batch/v1",
            namespace="team",
            name="recreate-job",
            applied_name="recreate-job",
            incarnation_index=0,
            delete_reason="before_recreate",
            initial_workload_name="t0pg-recreate",
        )
        with (
            mock.patch.object(multikueue_replay, "checked_api_request", return_value=(200, b"{}")),
            mock.patch.object(w1_c, "api_delete"),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            sess._execute_delete("worker-01", del_recreate, 2.0)
        self.assertNotIn(recreate_key, w1_prog.finished)
        self.assertNotIn(recreate_key, w1_prog.vanished_assumed_finished)
        self.assertNotIn(recreate_key, w1_prog.seen)
        self.assertNotIn(recreate_key, w1_prog.absent_since)
        rec_owner = ("team", "Job", "recreate-job", 1)
        w1_prog.submitted.append(rec_owner)
        w1_prog.observe(
            finished_now=set(),
            workload_by_owner={("team", "Job", "recreate-job"): "t0pg-recreate"},
            present={recreate_key},
            now=3.0,
        )
        self.assertEqual(w1_prog.workload_of.get(rec_owner), "t0pg-recreate")
        self.assertFalse(w1_prog.all_done())
        w1_prog.observe(
            finished_now={recreate_key},
            workload_by_owner={("team", "Job", "recreate-job"): "t0pg-recreate"},
            present={recreate_key},
            now=4.0,
        )
        self.assertTrue(w1_prog.all_done())

        # 4. Duplicate unsubmitted delete decrements total_planned only once.
        unsub_item = ScheduledWorkflowItem(
            target_wall_offset_sec=5.0,
            seq=10,
            raw_offset_sec=5.0,
            raw_offset_from_t0_sec=5.0,
            event_timestamp="2026-01-01T00:00:05Z",
            object_kind="Job",
            name="dup-unsub",
            namespace="team",
            local_queue_name="lq",
            workload_state="NotAdmitted",
            trigger_reason="initial_not_admitted",
            execution_duration_sec=1.0,
            compressed_duration_sec=1.0,
            indexed_from_execution_time=False,
            pod_count=1,
            manifest={"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "dup-unsub", "namespace": "team"}},
            creation_epoch=5.0,
            incarnation_index=0,
        )
        sess.create_heaps["worker-02"] = [(5.0, 10, unsub_item)]
        sess.total_planned = 5
        d_dup = ScheduledWorkflowDeletion(
            target_wall_offset_sec=2.0,
            seq=11,
            raw_offset_sec=2.0,
            raw_offset_from_t0_sec=2.0,
            event_timestamp="2026-01-01T00:00:02Z",
            object_kind="Job",
            manifest_kind="Job",
            manifest_api_version="batch/v1",
            namespace="team",
            name="dup-unsub",
            applied_name="dup-unsub",
            incarnation_index=0,
            delete_reason="cancelled",
        )
        with contextlib.redirect_stdout(io.StringIO()):
            sess._execute_delete("worker-02", d_dup, 2.0)
            sess._execute_delete("worker-02", d_dup, 2.1)
        self.assertEqual(sess.total_planned, 4)

        # 5. _observe_progress caches raw workloads and _print_status uses lightweight query + shared executor.
        raw_mgr_wl = [{"metadata": {"name": "wl-m", "namespace": "team"}, "status": {"conditions": []}}]
        sess.t0_mono = 0.0
        with (
            mock.patch.object(mgr_c, "list_items", return_value=raw_mgr_wl),
            mock.patch.object(w1_c, "list_items", return_value=[]),
            mock.patch.object(w2_c, "list_items", return_value=[]),
            mock.patch.object(multikueue_replay, "query_multikueue_status") as m_qms,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            m_qms.return_value = SimpleNamespace(
                manager_status=SimpleNamespace(workloads_admitted=0, workloads_pending=1, workloads_finished=0),
                worker_statuses={},
                dispatched_by_worker={},
            )
            sess._observe_progress()
            sess._print_status()
        m_qms.assert_called_once()
        kw = m_qms.call_args.kwargs
        self.assertFalse(kw["include_clusterqueues"])
        self.assertFalse(kw["include_jobsets"])
        self.assertEqual(kw["preloaded_manager_workloads"], raw_mgr_wl)
        self.assertIs(kw["executor"], sess._get_poll_pool())

        # 6. _execute_run uses termination_signal_handlers (SIGTERM -> SystemExit(143), SIGHUP -> SystemExit(129)).
        parser = testrunner.build_arg_parser()
        argv_s = ["--no-metrics-report", str(root)]
        args_s = parser.parse_args(argv_s)
        args_s.scenario_dir = Path(args_s.scenario_pos)
        plan_s = multikueue_replay._plan_run(args_s, parser, raw_argv=argv_s)
        for sig_num in (signal.SIGTERM, getattr(signal, "SIGHUP", None)):
            if sig_num is None:
                continue
            orig_h = signal.getsignal(sig_num)
            signal.signal(sig_num, signal.SIG_DFL)
            try:
                with (
                    mock.patch.object(multikueue_replay, "create_multikueue_federation", return_value=fed),
                    mock.patch.object(
                        multikueue_replay,
                        "managed_multikueue_chambers",
                        side_effect=lambda *_a, _s=sig_num, **_kw: os.kill(os.getpid(), _s),
                    ),
                ):
                    with self.assertRaises(SystemExit) as cm_exit:
                        multikueue_replay._execute_run(args_s, plan_s, raw_argv=argv_s)
                self.assertEqual(cm_exit.exception.code, 128 + int(sig_num))
            finally:
                signal.signal(sig_num, orig_h)


if __name__ == "__main__":
    unittest.main()
