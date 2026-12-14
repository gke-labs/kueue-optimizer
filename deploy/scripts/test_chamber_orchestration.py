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

"""Unit tests for chamber orchestration fixes (C1-C10): recovery, Prometheus, flags, PKI, YAML, signals, Docker."""

from __future__ import annotations

import base64
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber import lifecycle as lc
from chamber.cli import managed_chamber
from chamber.constants import DEFAULT_APISERVER_PORT, PKI_REQUIRED_KEYS
from chamber.extensions import ChamberExtensionSpec
from chamber.k8s_client import wait_for_kubectl_port_forward
from chamber.lifecycle import (
    ChamberManager,
    _handle_termination_signal,
    install_termination_signal_handlers,
    restore_termination_signal_handlers,
    termination_signal_handlers,
)
from chamber.manifests import (
    resolve_admission_fair_sharing_config,
    resolve_multikueue_config,
    resolve_wait_for_pods_ready_config,
)
from chamber.parsers import (
    DockerUnavailableError,
    compute_prometheus_port,
    compute_registry_port,
    docker_image_exists_locally,
    parse_duration_seconds,
)
from chamber.pki import ensure_pki_dir, fetch_pki_from_cluster
from chamber.yaml_utils import _yaml_string, docs_to_pretty_yaml, to_clean_yaml
import chamber_common
import chamber_registry
import demo
from metrics.prometheus import PrometheusClient
import testrunner


def _make_fake_pf_proc(
    *,
    stdout: bytes = b"",
    stderr: bytes = b"",
    poll_return: int | None = None,
    poll_side_effect: list[int | None] | None = None,
) -> mock.Mock:
    """Create a mock kubectl port-forward Popen with realistic byte streams."""
    proc = mock.Mock()
    proc.stdout = io.BytesIO(stdout)
    proc.stderr = io.BytesIO(stderr)
    if poll_side_effect is not None:
        proc.poll.side_effect = poll_side_effect
    else:
        proc.poll.return_value = poll_return
    return proc


class FakeClock:
    def __init__(self, start: float = 1_000_000.0) -> None:
        self.t = start

    def time(self) -> float:
        return self.t

    def monotonic(self) -> float:
        return self.t

    def sleep(self, sec: float) -> None:
        self.t += sec


class KueueFeatureGateRecoverySelectorTests(unittest.TestCase):
    """C1: feature-gate crash recovery selects actual Kueue pod labels from deploy/base/kueue.yaml."""

    def test_fg_recovery_selector_matches_kueue_deployment_and_recovers(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c1-") as tmp_str:
            tmp_dir = Path(tmp_str)
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-c1",
                kubeconfig_out=tmp_dir / "kc",
                kueue_feature_gates="UnknownNewGate=true",
                kueue_image="us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main",
            )
            try:
                base_dst = mgr.prepare_tmp_deploy_dir(prefer_cluster_pki=False, check_cluster_ports=False)
                rendered = subprocess.run(
                    ["kubectl", "--kubeconfig=/dev/null", "kustomize", str(base_dst)],
                    check=True,
                    text=True,
                    capture_output=True,
                ).stdout

                # Parse rendered Deployment manifests offline via kubectl --local (no third-party YAML lib).
                dep_docs = [
                    doc
                    for doc in rendered.split("\n---\n")
                    if "\nkind: Deployment\n" in f"\n{doc}\n"
                ]
                self.assertTrue(dep_docs, "Expected at least one Deployment in rendered chamber manifests")
                deployments_file = tmp_dir / "deployments.yaml"
                deployments_file.write_text("\n---\n".join(dep_docs) + "\n", encoding="utf-8")
                dep_json = subprocess.run(
                    [
                        "kubectl",
                        "--kubeconfig=/dev/null",
                        "annotate",
                        "--local",
                        "-f",
                        str(deployments_file),
                        "test=1",
                        "-o",
                        "json",
                    ],
                    check=True,
                    text=True,
                    capture_output=True,
                ).stdout
                decoder = json.JSONDecoder()
                deployments: list[dict[str, object]] = []
                idx = 0
                raw_len = len(dep_json)
                while idx < raw_len:
                    while idx < raw_len and dep_json[idx].isspace():
                        idx += 1
                    if idx >= raw_len:
                        break
                    obj, idx = decoder.raw_decode(dep_json, idx)
                    if isinstance(obj, dict):
                        if obj.get("kind") == "List":
                            deployments.extend(obj.get("items") or [])
                        else:
                            deployments.append(obj)

                seen_selector: list[str] = []
                get_dep_calls = 0
                applied_cmds: list[list[str]] = []

                def fake_host_kubectl(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                    nonlocal get_dep_calls
                    if args[2:5] == ["get", "deployment", "kueue-controller-manager"]:
                        get_dep_calls += 1
                        if get_dep_calls == 1:
                            dep_body = {
                                "metadata": {"generation": 2},
                                "spec": {"replicas": 1},
                                "status": {"observedGeneration": 2, "updatedReplicas": 1, "availableReplicas": 0, "readyReplicas": 0},
                            }
                        else:
                            dep_body = {
                                "metadata": {"generation": 3},
                                "spec": {"replicas": 1},
                                "status": {"observedGeneration": 3, "updatedReplicas": 1, "availableReplicas": 1, "readyReplicas": 1},
                            }
                        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(dep_body), stderr="")
                    if args[2:4] == ["get", "pods"] and "-l" in args:
                        sel = args[args.index("-l") + 1]
                        seen_selector.append(sel)
                        pod_list = {
                            "items": [
                                {
                                    "metadata": {"name": "kueue-controller-manager-abc"},
                                    "status": {
                                        "containerStatuses": [
                                            {
                                                "state": {"waiting": {"reason": "CrashLoopBackOff"}},
                                                "lastState": {"terminated": {"exitCode": 1}},
                                            }
                                        ]
                                    },
                                }
                            ]
                        }
                        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(pod_list), stderr="")
                    if args[2:4] == ["logs", "kueue-controller-manager-abc"]:
                        return subprocess.CompletedProcess(
                            args,
                            0,
                            stdout="ERROR setup failed: unrecognized feature gate: UnknownNewGate\n",
                            stderr="",
                        )
                    applied_cmds.append(list(args))
                    return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

                with (
                    mock.patch.object(mgr, "host_kubectl", side_effect=fake_host_kubectl),
                    mock.patch.object(lc.time, "sleep"),
                    redirect_stdout(io.StringIO()),
                ):
                    mgr._wait_for_kueue_rollout_with_fg_recovery(base_dst, {"UnknownNewGate": True})

                self.assertEqual(len(seen_selector), 1)
                sel_k, sel_v = seen_selector[0].split("=", 1)
                matching_deps = [
                    d["metadata"]["name"]
                    for d in deployments
                    if (((d.get("spec") or {}).get("template") or {}).get("metadata") or {})
                    .get("labels", {})
                    .get(sel_k)
                    == sel_v
                ]
                self.assertEqual(matching_deps, ["kueue-controller-manager"])
                # Must have patched ConfigMap/kueue-manager-config (or re-applied manifests) and issued rollout restart.
                self.assertTrue(
                    any(
                        cmd[0] == "apply" or cmd[2:5] == ["patch", "configmap", "kueue-manager-config"]
                        for cmd in applied_cmds
                    )
                )
                self.assertTrue(any("restart" in cmd for cmd in applied_cmds))
                cfg_text = (base_dst / "config" / "controller_manager_config.yaml").read_text(encoding="utf-8")
                self.assertNotIn("UnknownNewGate", cfg_text)
            finally:
                mgr.close()


class PrometheusScrapeWaitAndIsolationTests(unittest.TestCase):
    """C2 & C3: duration parsing in wait_for_prometheus_scrape + port isolation & env precedence."""

    def test_wait_for_prometheus_scrape_respects_duration_units(self) -> None:
        self.assertAlmostEqual(parse_duration_seconds("500ms") or 0.0, 0.5)
        self.assertAlmostEqual(parse_duration_seconds("1m") or 0.0, 60.0)
        self.assertAlmostEqual(parse_duration_seconds("1m30s") or 0.0, 90.0)

        cases = [
            ("10s", 15.0),
            ("30s", 35.0),
            ("1m", 65.0),
            ("2m", 125.0),
            ("500ms", 5.5),
            ("0.5s", 5.5),
            ("1m30s", 95.0),
        ]
        for interval, expected_wait in cases:
            with self.subTest(interval=interval):
                with tempfile.TemporaryDirectory(prefix="kueue-opt-c2-") as tmp_str:
                    mgr = ChamberManager(
                        chamber_namespace="kueue-optimizer-chamber-c2",
                        scrape_interval=interval,
                        kubeconfig_out=Path(tmp_str) / "kc",
                    )
                    clock = FakeClock()
                    fake_opener = mock.Mock()
                    fake_opener.open.side_effect = OSError("no local prometheus")
                    stale = subprocess.CompletedProcess(
                        [], 0, stdout='{"data":{"result":[{"value":[0,"999000"]}]}}', stderr=""
                    )
                    try:
                        with (
                            mock.patch.object(mgr, "ensure_prometheus_connection"),
                            mock.patch.object(mgr, "host_kubectl", return_value=stale),
                            mock.patch.object(lc.urllib.request, "build_opener", return_value=fake_opener),
                            mock.patch.object(lc.time, "time", clock.time),
                            mock.patch.object(lc.time, "monotonic", clock.monotonic),
                            mock.patch.object(lc.time, "sleep", clock.sleep),
                        ):
                            t0 = clock.t
                            mgr.wait_for_prometheus_scrape(target_epoch=t0)
                            self.assertAlmostEqual(clock.t - t0, expected_wait, places=3)
                    finally:
                        mgr.close()

    def test_env_port_overrides_do_not_clobber_per_chamber_derived_ports(self) -> None:
        with mock.patch.dict(
            os.environ,
            {"LOCAL_PROMETHEUS_PORT": "9090", "LOCAL_REGISTRY_PORT": "30500"},
            clear=False,
        ):
            # Default apiserver port still respects legacy env overrides.
            self.assertEqual(compute_prometheus_port(DEFAULT_APISERVER_PORT), 9090)
            self.assertEqual(compute_registry_port(DEFAULT_APISERVER_PORT), 30500)

            # Distinct per-chamber --port values derive isolated ports instead of colliding.
            p_a = compute_prometheus_port(16451)
            p_b = compute_prometheus_port(16452)
            self.assertEqual(p_a, 19098)
            self.assertEqual(p_b, 19099)
            self.assertNotEqual(p_a, p_b)

            r_a = compute_registry_port(16451)
            r_b = compute_registry_port(16452)
            self.assertEqual(r_a, 30508)
            self.assertEqual(r_b, 30509)
            self.assertNotEqual(r_a, r_b)

            # Explicit port arguments always take precedence.
            self.assertEqual(compute_prometheus_port(16451, explicit_prom_port=19555), 19555)
            self.assertEqual(compute_registry_port(16451, explicit_registry_port=31111), 31111)

        # High apiserver ports stay within valid TCP port bounds.
        wrapped_prom = compute_prometheus_port(63000)
        self.assertGreaterEqual(wrapped_prom, 1024)
        self.assertLessEqual(wrapped_prom, 65535)

    def test_ensure_prometheus_connection_does_not_adopt_foreign_listener(self) -> None:
        # 1. Explicit --prometheus-port occupied by another listener -> must refuse instead of silently adopting.
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c3a-") as tmp_str:
            mgr_explicit = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-arm-b",
                apiserver_port=16452,
                prometheus_port=19099,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            try:
                with (
                    mock.patch.object(mgr_explicit, "_pkill_chamber_port_forward", return_value=False),
                    mock.patch.object(mgr_explicit, "_is_local_tcp_port_listening", return_value=False),
                    mock.patch.object(mgr_explicit, "_probe_prometheus_ready", return_value=True),
                    mock.patch.object(lc.subprocess, "Popen") as m_popen,
                ):
                    with self.assertRaisesRegex(RuntimeError, "already in use by another process"):
                        mgr_explicit.ensure_prometheus_connection()
                    m_popen.assert_not_called()
            finally:
                mgr_explicit.close()

        # 2. Derived port occupied by another listener -> passes 0:9090 so kubectl atomically binds a free port.
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c3b-") as tmp_str:
            mgr_derived = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-arm-b",
                apiserver_port=16452,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            orig_port = mgr_derived.prometheus_port
            fake_proc = _make_fake_pf_proc(
                stdout=b"Forwarding from 127.0.0.1:45123 -> 9090\nForwarding from [::1]:45123 -> 9090\n",
                poll_return=None,
            )
            try:
                with (
                    mock.patch.object(mgr_derived, "_pkill_chamber_port_forward", return_value=False),
                    mock.patch.object(
                        mgr_derived,
                        "_is_local_tcp_port_listening",
                        side_effect=lambda p: p == orig_port,
                    ),
                    mock.patch.object(
                        mgr_derived,
                        "_probe_prometheus_ready",
                        side_effect=lambda p, timeout=1.5: p == 45123,
                    ),
                    mock.patch.object(lc.subprocess, "Popen", return_value=fake_proc) as m_popen,
                    redirect_stdout(io.StringIO()),
                ):
                    mgr_derived.ensure_prometheus_connection()
                    self.assertEqual(mgr_derived.prometheus_port, 45123)
                    m_popen.assert_called_once()
                    cmd = m_popen.call_args[0][0]
                    self.assertIn("0:9090", cmd)
                    self.assertIn("kueue-optimizer-chamber-arm-b", cmd)
                    self.assertEqual(m_popen.call_args[1].get("stdout"), subprocess.PIPE)
                    self.assertEqual(m_popen.call_args[1].get("stderr"), subprocess.PIPE)

                    # Second call reuses our own live port-forward without spawning a second process.
                    mgr_derived.ensure_prometheus_connection()
                    m_popen.assert_called_once()
            finally:
                mgr_derived._prom_pf_proc = None
                mgr_derived.close()

    def test_ensure_prometheus_connection_waits_for_pkill_teardown_on_explicit_port(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c3-pkill-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-c3-pkill",
                apiserver_port=16452,
                prometheus_port=19099,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            fake_proc = _make_fake_pf_proc(
                stdout=b"Forwarding from 127.0.0.1:19099 -> 9090\n",
                poll_return=None,
            )
            # Port stays listening for 2 teardown checks after pkill, then clears before occupation check.
            listening_seq = iter([True, True, False, False])
            probe_seq = iter([False, True])
            try:
                with (
                    mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=True),
                    mock.patch.object(mgr, "_is_local_tcp_port_listening", side_effect=lambda _p: next(listening_seq)),
                    mock.patch.object(mgr, "_probe_prometheus_ready", side_effect=lambda _p, timeout=1.5: next(probe_seq)),
                    mock.patch.object(lc.subprocess, "Popen", return_value=fake_proc) as m_popen,
                    mock.patch.object(lc.time, "sleep") as m_sleep,
                ):
                    mgr.ensure_prometheus_connection()
                    self.assertEqual(mgr.prometheus_port, 19099)
                    m_popen.assert_called_once()
                    self.assertGreaterEqual(m_sleep.call_count, 2)
            finally:
                mgr._prom_pf_proc = None
                mgr.close()

    def test_ensure_prometheus_connection_retries_early_exit_and_raises_on_exhaustion(self) -> None:
        # 1. Derived port early exit on attempt 1 -> reaps dead proc and succeeds via 0:9090 on attempt 2.
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c3-retry-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-c3-retry",
                apiserver_port=16453,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            dead_proc = _make_fake_pf_proc(
                stdout=b"",
                stderr=b"Unable to listen on port 19100: address already in use\n",
                poll_return=1,
            )
            live_proc = _make_fake_pf_proc(
                stdout=b"Forwarding from 127.0.0.1:45201 -> 9090\n",
                poll_return=None,
            )
            try:
                with (
                    mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                    mock.patch.object(mgr, "_is_local_tcp_port_listening", return_value=False),
                    mock.patch.object(
                        mgr,
                        "_probe_prometheus_ready",
                        side_effect=lambda p, timeout=1.5: p == 45201,
                    ),
                    mock.patch.object(lc.subprocess, "Popen", side_effect=[dead_proc, live_proc]) as m_popen,
                    mock.patch.object(lc.time, "sleep"),
                    redirect_stdout(io.StringIO()),
                ):
                    mgr.ensure_prometheus_connection()
                    self.assertEqual(mgr.prometheus_port, 45201)
                    self.assertEqual(m_popen.call_count, 2)
                    self.assertIn("0:9090", m_popen.call_args_list[1][0][0])
                    dead_proc.wait.assert_called_once()
                    self.assertIs(mgr._prom_pf_proc, live_proc)
            finally:
                mgr._prom_pf_proc = None
                mgr.close()

        # 2. Startup TOCTOU race: foreign Prometheus answers 200 OK on explicit port while kubectl fails to bind
        #    and never emits "Forwarding from" -> must NOT probe or adopt foreign listener, and surfaces stderr.
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c3-toctou-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-c3-toctou",
                apiserver_port=16454,
                prometheus_port=19101,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            bind_err = b"Unable to listen on port 19101: bind: address already in use\n"
            # kubectl is initially alive (poll=None) during startup before failing without "Forwarding from".
            toctou_proc = _make_fake_pf_proc(stdout=b"", stderr=bind_err, poll_return=None)
            probe_calls: list[int] = []

            def spy_probe(port: int, timeout: float = 1.5) -> bool:
                probe_calls.append(port)
                # Initial pre-check (timeout=0.5) returns False; later foreign listener would return True.
                return timeout != 0.5

            try:
                with (
                    mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                    mock.patch.object(mgr, "_is_local_tcp_port_listening", return_value=False),
                    mock.patch.object(mgr, "_probe_prometheus_ready", side_effect=spy_probe),
                    mock.patch.object(lc.subprocess, "Popen", return_value=toctou_proc) as m_popen,
                ):
                    with self.assertRaisesRegex(RuntimeError, "address already in use"):
                        mgr.ensure_prometheus_connection()
                    m_popen.assert_called_once()
                    # Only the pre-spawn occupation probe ran; never probed after Popen without Forwarding from.
                    self.assertEqual(probe_calls, [19101])
                    toctou_proc.terminate.assert_called_once()
                    self.assertIsNone(mgr._prom_pf_proc)
            finally:
                mgr.close()

        # 3. Derived port: kubectl dies right after printing Forwarding from on all 3 attempts -> raises with stderr.
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c3-race-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-c3-race",
                apiserver_port=16454,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            race_procs: list[mock.Mock] = []
            for p_num in (mgr.prometheus_port, 45301, 45302):
                p = _make_fake_pf_proc(
                    stdout=f"Forwarding from 127.0.0.1:{p_num} -> 9090\n".encode("utf-8"),
                    stderr=b'Error from server (Forbidden): pods "prometheus-0" is forbidden\n',
                    # Alive during bind check + before probe, exited right after probe, exited during reap.
                    poll_side_effect=[None, None, 1, 1],
                )
                race_procs.append(p)
            try:
                with (
                    mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                    mock.patch.object(mgr, "_is_local_tcp_port_listening", return_value=False),
                    mock.patch.object(mgr, "_probe_prometheus_ready", side_effect=[False, True, True, True]),
                    mock.patch.object(lc.subprocess, "Popen", side_effect=race_procs) as m_popen,
                    mock.patch.object(lc.time, "sleep"),
                    redirect_stdout(io.StringIO()),
                ):
                    with self.assertRaisesRegex(RuntimeError, r"after 3 attempt.*Forbidden"):
                        mgr.ensure_prometheus_connection()
                    self.assertEqual(m_popen.call_count, 3)
                    self.assertIsNone(mgr._prom_pf_proc)
                    for p in race_procs:
                        p.wait.assert_called_once()
            finally:
                mgr.close()

        # 4. Explicit --prometheus-port timing out without readiness -> terminates, reaps, and raises RuntimeError.
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c3-timeout-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-c3-timeout",
                apiserver_port=16455,
                prometheus_port=19155,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            hung_proc = _make_fake_pf_proc(
                stdout=b"Forwarding from 127.0.0.1:19155 -> 9090\n",
                stderr=b"E0101 error forwarding port 9090 to pod: connection refused\n",
                poll_return=None,
            )
            try:
                with (
                    mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                    mock.patch.object(mgr, "_is_local_tcp_port_listening", return_value=False),
                    mock.patch.object(mgr, "_probe_prometheus_ready", return_value=False),
                    mock.patch.object(lc.subprocess, "Popen", return_value=hung_proc) as m_popen,
                    mock.patch.object(lc.time, "sleep"),
                ):
                    with self.assertRaisesRegex(RuntimeError, r"after 1 attempt.*connection refused"):
                        mgr.ensure_prometheus_connection()
                    m_popen.assert_called_once()
                    hung_proc.terminate.assert_called_once()
                    hung_proc.wait.assert_called_once()
                    self.assertIsNone(mgr._prom_pf_proc)
                    self.assertEqual(mgr.prometheus_port, 19155)
            finally:
                mgr.close()

    def test_wait_for_kubectl_port_forward_drains_large_stdout_without_deadlock(self) -> None:
        # Emit >128KB after Forwarding from to ensure background drainer prevents OS pipe-buffer stalls.
        script = (
            "import sys\n"
            "sys.stdout.write('Forwarding from 127.0.0.1:46123 -> 9090\\n')\n"
            "sys.stdout.flush()\n"
            "for _ in range(4000):\n"
            "    sys.stdout.write('Handling connection for 9090 ' + ('x' * 40) + '\\n')\n"
            "sys.stdout.flush()\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", script],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            monitor = wait_for_kubectl_port_forward(proc, timeout_sec=5.0)
            self.assertEqual(monitor.bound_port, 46123)
            self.assertEqual(proc.wait(timeout=5.0), 0)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2.0)

    def test_prometheus_client_never_adopts_foreign_default_ports(self) -> None:
        probed_urls: list[str] = []
        fake_proc = _make_fake_pf_proc(
            stdout=b"Forwarding from 127.0.0.1:46789 -> 9090\n",
            poll_return=None,
        )

        def fake_is_ready(_self: PrometheusClient, base_url: str, timeout: float = 1.5) -> bool:
            probed_urls.append(base_url)
            return True

        with (
            mock.patch.object(PrometheusClient, "_is_url_ready", autospec=True, side_effect=fake_is_ready),
            mock.patch("metrics.prometheus.subprocess.Popen", return_value=fake_proc) as m_popen,
            mock.patch("metrics.prometheus.atexit.register"),
        ):
            client = PrometheusClient(prometheus_url=None, namespace="kueue-optimizer-chamber-arm-b")
            try:
                m_popen.assert_called_once()
                cmd = m_popen.call_args[0][0]
                self.assertEqual(
                    cmd,
                    [
                        "kubectl",
                        "-n",
                        "kueue-optimizer-chamber-arm-b",
                        "port-forward",
                        "--address",
                        "127.0.0.1",
                        "svc/prometheus",
                        "0:9090",
                    ],
                )
                self.assertEqual(m_popen.call_args[1].get("stdout"), subprocess.PIPE)
                self.assertEqual(m_popen.call_args[1].get("stderr"), subprocess.PIPE)
                self.assertEqual(probed_urls, ["http://127.0.0.1:46789"])
                self.assertEqual(client.prometheus_url, "http://127.0.0.1:46789")
            finally:
                client.close()

        # Startup TOCTOU: if kubectl exits without emitting Forwarding from, _is_url_ready is NEVER probed,
        # _url_ready stays False (forcing namespaced kubectl proxy fallback), and proc is reaped.
        dead_proc = _make_fake_pf_proc(
            stdout=b"",
            stderr=b'Error from server (NotFound): services "prometheus" not found\n',
            poll_return=1,
        )
        with (
            mock.patch.object(PrometheusClient, "_is_url_ready", return_value=False) as m_ready,
            mock.patch("metrics.prometheus.subprocess.Popen", return_value=dead_proc),
            mock.patch("metrics.prometheus.atexit.register"),
        ):
            client_dead = PrometheusClient(
                prometheus_url="http://127.0.0.1:19999",
                namespace="kueue-optimizer-chamber-arm-b",
            )
            self.assertFalse(client_dead._url_ready)
            self.assertIsNone(client_dead._pf_proc)
            # Only the initial probe of the caller-supplied prometheus_url ran; never probed after Popen failed.
            m_ready.assert_called_once_with("http://127.0.0.1:19999")
            dead_proc.wait.assert_called_once()
            proxy_ok = subprocess.CompletedProcess(
                ["kubectl"],
                returncode=0,
                stdout='{"status": "success", "data": {"result": []}}',
                stderr="",
            )
            with (
                mock.patch.object(client_dead._opener, "open") as m_open,
                mock.patch("metrics.prometheus.subprocess.run", return_value=proxy_ok) as m_run,
            ):
                self.assertEqual(client_dead.query_instant("up", 100.0), [])
                m_open.assert_not_called()
                m_run.assert_called_once()
                self.assertIn(
                    "/api/v1/namespaces/kueue-optimizer-chamber-arm-b/services/http:prometheus:9090/proxy",
                    m_run.call_args[0][0][-1],
                )


class DemoFlagForwardingTests(unittest.TestCase):
    """C4: demo.py forwards fair-sharing strategies, AFS flags, and feature gates to ChamberManager."""

    def test_demo_main_forwards_controller_config_flags(self) -> None:
        captured: dict[str, object] = {}
        real_cm = demo.ChamberManager

        def spy(*args: object, **kwargs: object) -> ChamberManager:
            captured.update(kwargs)
            return real_cm(*args, **kwargs)  # type: ignore[arg-type]

        argv = [
            "--dry-run",
            "--namespace",
            "kueue-optimizer-chamber-demo-c4",
            "--fair-sharing-strategies",
            "LessThanInitialShare",
            "--admission-fair-sharing",
            "--afs-usage-half-life",
            "20s",
            "--afs-sampling-interval",
            "2s",
            "--afs-resource-weights",
            "cpu=1,memory=0",
            "--kueue-feature-gates",
            "TASBalancedPlacement=true",
        ]
        with mock.patch.object(demo, "ChamberManager", side_effect=spy), redirect_stdout(io.StringIO()):
            rc = demo.main(argv)

        self.assertEqual(rc, 0)
        self.assertEqual(captured.get("fair_sharing_strategies"), ("LessThanInitialShare",))
        self.assertEqual(captured.get("kueue_feature_gates"), {"TASBalancedPlacement": True})
        afs = captured.get("admission_fair_sharing")
        self.assertIsNotNone(afs)
        self.assertTrue(afs.enabled)  # type: ignore[union-attr]
        self.assertAlmostEqual(afs.raw_usage_half_life_sec, 20.0)  # type: ignore[union-attr]
        self.assertAlmostEqual(afs.effective_usage_half_life_sec, 20.0)  # type: ignore[union-attr]
        self.assertAlmostEqual(afs.raw_usage_sampling_interval_sec, 2.0)  # type: ignore[union-attr]
        self.assertAlmostEqual(afs.effective_usage_sampling_interval_sec, 2.0)  # type: ignore[union-attr]
        self.assertEqual(afs.resource_weights, {"cpu": 1.0, "memory": 0.0})  # type: ignore[union-attr]

    def test_demo_rejects_controller_flags_with_skip_chamber_deploy(self) -> None:
        err = io.StringIO()
        with redirect_stderr(err), redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                demo.main(
                    [
                        "--skip-chamber-deploy",
                        "--kueue-feature-gates",
                        "TASBalancedPlacement=true",
                    ]
                )
        self.assertEqual(ctx.exception.code, 2)
        self.assertIn("--skip-chamber-deploy", err.getvalue())


class MetricsReportExitCodeTests(unittest.TestCase):
    """C5: run_kueue_metrics_report propagates non-zero exit codes from kueue_metrics_report.py."""

    def test_run_kueue_metrics_report_raises_on_failure_and_cleans_snapshot(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c5-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-c5",
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            seen_snap_paths: list[Path] = []

            def fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                if "--cluster-snapshot-json" in cmd:
                    seen_snap_paths.append(Path(cmd[cmd.index("--cluster-snapshot-json") + 1]))
                return subprocess.CompletedProcess(cmd, returncode=2)

            try:
                with (
                    mock.patch.object(mgr, "capture_cluster_saturation_snapshot", return_value={"nodes": []}),
                    mock.patch.object(mgr, "ensure_prometheus_connection"),
                    mock.patch.object(lc.subprocess, "run", side_effect=fake_run),
                ):
                    with self.assertRaisesRegex(RuntimeError, "exit code 2"):
                        mgr.run_kueue_metrics_report(
                            queueing_strategy="StrictFIFO",
                            start_epoch=100.0,
                            end_epoch=200.0,
                            jobset_count=1,
                            total_pods=4,
                            wait_for_scrape=False,
                        )
                self.assertEqual(len(seen_snap_paths), 1)
                self.assertFalse(seen_snap_paths[0].exists())
            finally:
                mgr.close()


class PkiErrorHandlingTests(unittest.TestCase):
    """C6: Secret/kwok-pki only falls back to ad-hoc generation on genuine NotFound."""

    def test_not_found_returns_false_and_allows_adhoc_fallback(self) -> None:
        not_found = subprocess.CompletedProcess(
            ["kubectl"],
            returncode=1,
            stdout="",
            stderr='Error from server (NotFound): secrets "kwok-pki" not found\n',
        )
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c6-nf-") as tmp_str:
            pki_dir = Path(tmp_str) / "pki"
            with mock.patch("chamber.pki.subprocess.run", return_value=not_found):
                self.assertFalse(fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir))

            with (
                mock.patch("chamber.pki.fetch_pki_from_cluster", return_value=False),
                mock.patch("chamber.pki.generate_adhoc_pki") as m_gen,
            ):
                _, source = ensure_pki_dir("kueue-optimizer-chamber-c6", pki_dir, prefer_cluster=True)
                self.assertEqual(source, "adhoc")
                m_gen.assert_called_once()

    def test_transient_timeout_rbac_and_corrupt_secret_raise(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c6-err-") as tmp_str:
            pki_dir = Path(tmp_str) / "pki"

            timeout_proc = subprocess.CompletedProcess(
                ["kubectl"],
                returncode=1,
                stdout="",
                stderr="Unable to connect to the server: dial tcp 10.1.2.3:443: i/o timeout\n",
            )
            with mock.patch("chamber.pki.subprocess.run", return_value=timeout_proc):
                with self.assertRaisesRegex(RuntimeError, "i/o timeout"):
                    fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir)

            rbac_proc = subprocess.CompletedProcess(
                ["kubectl"],
                returncode=1,
                stdout="",
                stderr='Error from server (Forbidden): secrets "kwok-pki" is forbidden\n',
            )
            with mock.patch("chamber.pki.subprocess.run", return_value=rbac_proc):
                with self.assertRaisesRegex(RuntimeError, "Forbidden"):
                    fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir)

            with mock.patch(
                "chamber.pki.subprocess.run",
                side_effect=subprocess.TimeoutExpired(["kubectl"], 15.0),
            ):
                with self.assertRaisesRegex(RuntimeError, "Secret/kwok-pki"):
                    fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir)

            bad_json_proc = subprocess.CompletedProcess(["kubectl"], returncode=0, stdout="{not-json", stderr="")
            with mock.patch("chamber.pki.subprocess.run", return_value=bad_json_proc):
                with self.assertRaisesRegex(RuntimeError, "parse Secret/kwok-pki JSON"):
                    fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir)

            incomplete_proc = subprocess.CompletedProcess(
                ["kubectl"],
                returncode=0,
                stdout=json.dumps({"data": {"ca.crt": base64.b64encode(b"x").decode("ascii")}}),
                stderr="",
            )
            with mock.patch("chamber.pki.subprocess.run", return_value=incomplete_proc):
                with self.assertRaisesRegex(RuntimeError, "missing required keys"):
                    fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir)

    def test_valid_cluster_secret_succeeds(self) -> None:
        secret_data = {k: base64.b64encode(f"val-{k}".encode("utf-8")).decode("ascii") for k in PKI_REQUIRED_KEYS}
        ok_proc = subprocess.CompletedProcess(
            ["kubectl"],
            returncode=0,
            stdout=json.dumps({"data": secret_data}),
            stderr="",
        )
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c6-ok-") as tmp_str:
            pki_dir = Path(tmp_str) / "pki"
            with mock.patch("chamber.pki.subprocess.run", return_value=ok_proc):
                self.assertTrue(fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir))
            for k in PKI_REQUIRED_KEYS:
                self.assertEqual((pki_dir / k).read_text(encoding="utf-8"), f"val-{k}")
            self.assertTrue((pki_dir / "token.csv").is_file())

    def test_non_dict_empty_values_corrupt_base64_and_atomic_no_partial_write(self) -> None:
        valid_data = {k: base64.b64encode(f"val-{k}".encode("utf-8")).decode("ascii") for k in PKI_REQUIRED_KEYS}

        bad_cases: list[tuple[str, str, str]] = [
            ("non_dict_root", "[]", "must be an object"),
            ("non_dict_data", json.dumps({"data": ["not", "a", "dict"]}), "missing or non-object 'data'"),
            ("null_data", json.dumps({"data": None}), "missing or non-object 'data'"),
            ("empty_required_key", json.dumps({"data": {**valid_data, "ca.crt": ""}}), "empty or non-string"),
            ("whitespace_required_key", json.dumps({"data": {**valid_data, "admin.key": "   "}}), "empty or non-string"),
            ("non_string_required_key", json.dumps({"data": {**valid_data, "ca.key": 123}}), "empty or non-string"),
            ("corrupt_required_b64", json.dumps({"data": {**valid_data, "admin.crt": "not!valid@base64"}}), "base64-decode"),
            (
                "corrupt_token_csv_b64",
                json.dumps({"data": {**valid_data, "token.csv": "not!valid@base64"}}),
                "base64-decode key 'token.csv'",
            ),
            (
                "non_string_token_csv",
                json.dumps({"data": {**valid_data, "token.csv": 42}}),
                "non-string value for key 'token.csv'",
            ),
        ]
        for label, payload, err_regex in bad_cases:
            with self.subTest(case=label):
                with tempfile.TemporaryDirectory(prefix=f"kueue-opt-c6-{label}-") as tmp_str:
                    pki_dir = Path(tmp_str) / "pki"
                    proc = subprocess.CompletedProcess(["kubectl"], returncode=0, stdout=payload, stderr="")
                    with mock.patch("chamber.pki.subprocess.run", return_value=proc):
                        with self.assertRaisesRegex(RuntimeError, err_regex):
                            fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir)
                    # Atomic decode-before-write guarantee: no partial PKI files may poison cached retries.
                    if pki_dir.exists():
                        self.assertEqual(list(pki_dir.iterdir()), [])
                    self.assertFalse(any((pki_dir / k).exists() for k in PKI_REQUIRED_KEYS))

    def test_staging_write_or_chmod_failure_leaves_no_temp_files(self) -> None:
        valid_data = {k: base64.b64encode(f"val-{k}".encode("utf-8")).decode("ascii") for k in PKI_REQUIRED_KEYS}
        ok_proc = subprocess.CompletedProcess(
            ["kubectl"],
            returncode=0,
            stdout=json.dumps({"data": valid_data}),
            stderr="",
        )

        # 1. Failure inside write() after staging file is created -> must unlink the partial temp file.
        real_ntf = tempfile.NamedTemporaryFile
        write_calls = 0

        class _FailingTmpFile:
            def __init__(self, inner: object, fail: bool) -> None:
                self._inner = inner
                self._fail = fail
                self.name = inner.name  # type: ignore[attr-defined]

            def __enter__(self) -> _FailingTmpFile:
                self._inner.__enter__()  # type: ignore[attr-defined]
                return self

            def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
                self._inner.__exit__(exc_type, exc, tb)  # type: ignore[attr-defined]

            def write(self, data: bytes) -> int:
                if self._fail:
                    self._inner.write(data[:2])  # type: ignore[attr-defined]
                    raise OSError("No space left on device")
                return self._inner.write(data)  # type: ignore[attr-defined]

        def failing_ntf(*args: object, **kwargs: object) -> _FailingTmpFile:
            nonlocal write_calls
            write_calls += 1
            return _FailingTmpFile(real_ntf(*args, **kwargs), fail=(write_calls == 2))  # type: ignore[arg-type]

        with tempfile.TemporaryDirectory(prefix="kueue-opt-c6-enospc-") as tmp_str:
            pki_dir = Path(tmp_str) / "pki"
            with (
                mock.patch("chamber.pki.subprocess.run", return_value=ok_proc),
                mock.patch("chamber.pki.tempfile.NamedTemporaryFile", side_effect=failing_ntf),
            ):
                with self.assertRaisesRegex(RuntimeError, "No space left on device"):
                    fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir)
            self.assertEqual(list(pki_dir.iterdir()), [])

        # 2. Failure in chmod() -> must unlink staged temp files as well.
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c6-chmod-") as tmp_str:
            pki_dir = Path(tmp_str) / "pki"
            with (
                mock.patch("chamber.pki.subprocess.run", return_value=ok_proc),
                mock.patch.object(Path, "chmod", side_effect=PermissionError("chmod denied")),
            ):
                with self.assertRaisesRegex(RuntimeError, "chmod denied"):
                    fetch_pki_from_cluster("kueue-optimizer-chamber-c6", pki_dir)
            self.assertEqual(list(pki_dir.iterdir()), [])


class YamlEmitterRoundTripTests(unittest.TestCase):
    """C7: YAML 1.1/1.2 scalar/key quoting and non-BMP escaping."""

    TRICKY_SCALARS = [
        "y",
        "n",
        "Y",
        "N",
        "yes",
        "No",
        "on",
        "OFF",
        "true",
        "false",
        "NULL",
        "~",
        "",
        "0x10",
        "0_x1",
        "0__x1",
        "0x_1",
        "+0_x1",
        "0o17",
        "0_o7",
        "0b101",
        "0_b1",
        "1e3",
        "1_e_+2",
        "1e+_2",
        "1e_+2",
        "010",
        "1_000",
        "1_",
        "1_0_",
        "1__0",
        "1.0",
        "1.0_",
        "1_.0",
        "1._0",
        "1.2__3",
        "1_000.0_",
        "0.0_",
        ".5",
        ".5_",
        "0.",
        "+1",
        "-1",
        "+1_e2",
        "1_0e+1_",
        "-1_0e-1_",
        "1_.0e+2_",
        ".inf",
        ".NaN",
        "-.inf",
        "2024-01-01",
        "2001-12-14t21:59:43.10-05:00",
        "1:30",
        "190:20:30",
        "a: b",
        "a #b",
        "#x",
        "multi\nline",
        " lead",
        "trail ",
        "=",
        "<<",
        "!!str",
        "-",
        "---",
        "...",
        "a\tb",
        "@x",
        "%x",
        "`x`",
        "é",
        "\U0001F600",
        "1.30.5-gke.1014001",
        "n2-standard-4",
        "us-central1-a",
    ]

    def test_non_bmp_uses_8_hex_escape_and_kubectl_round_trips_labels_and_annotations(self) -> None:
        emitted_emoji = to_clean_yaml({"k": "\U0001F600"})
        self.assertIn("\\U0001f600", emitted_emoji)
        self.assertNotIn("\\ud83d", emitted_emoji.lower())

        # Plain safe identifiers remain unquoted.
        self.assertEqual(to_clean_yaml({"zone": "us-central1-a"}), "zone: us-central1-a")
        self.assertEqual(to_clean_yaml({"machine": "n2-standard-4"}), "machine: n2-standard-4")
        self.assertEqual(to_clean_yaml({"ver": "1.30.5-gke.1014001"}), "ver: 1.30.5-gke.1014001")

        # YAML 1.1 & Go yaml.v3 underscore-bearing integers, radix literals, and floats must always be quoted.
        underscore_nums = (
            "0_x1",
            "0__x1",
            "0x_1",
            "+0_x1",
            "0_o7",
            "0_b1",
            "1_",
            "1_0_",
            "1__0",
            "1.0_",
            "1_.0",
            "1._0",
            "1.2__3",
            "1_000.0_",
            "0.0_",
            ".5_",
            "+1_e2",
            "1_0e+1_",
            "-1_0e-1_",
            "1_.0e+2_",
            "1_e_+2",
            "1e+_2",
            "1e_+2",
        )
        for num_str in underscore_nums:
            quoted = _yaml_string(num_str)
            self.assertTrue(
                quoted.startswith('"') and quoted.endswith('"'),
                f"Expected YAML 1.1/yaml.v3 underscore numeric string {num_str!r} to be quoted, got {quoted!r}",
            )

        # Mixed int/str keys at top-level and inside metadata sort deterministically without TypeError.
        mixed_top = to_clean_yaml({1: "int-one", "1": "str-one", "kind": "Node", "apiVersion": "v1"})
        self.assertIn("apiVersion: v1", mixed_top)
        self.assertIn("kind: Node", mixed_top)
        self.assertIn("1: int-one", mixed_top)
        self.assertIn('"1": str-one', mixed_top)
        mixed_meta = to_clean_yaml({"metadata": {2: "two", "name": "n1", 1: "one"}})
        self.assertIn("  name: n1", mixed_meta)
        self.assertIn("  1: one", mixed_meta)
        self.assertIn("  2: two", mixed_meta)

        # Float formatting for YAML 1.1 compatibility.
        self.assertEqual(to_clean_yaml({"big": 1e16}), "big: 1.0e+16")
        self.assertEqual(to_clean_yaml({"small": 1e-07}), "small: 1.0e-07")
        self.assertEqual(
            to_clean_yaml({"neg_inf": float("-inf"), "not_a_num": float("nan"), "pos_inf": float("inf")}),
            "neg_inf: -.inf\nnot_a_num: .nan\npos_inf: .inf",
        )
        # Keys that look like floats ("inf", "nan") are quoted so YAML parsers keep them as strings.
        self.assertEqual(
            to_clean_yaml({"inf": float("inf"), "nan": float("nan")}),
            '"inf": .inf\n"nan": .nan',
        )

        # Verify through kubectl's goyaml.v2 decoder for both values and keys!
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c7-") as tmp_str:
            tmp_dir = Path(tmp_str)
            # Test tricky values in labels and annotations.
            label_vals = ["y", "N", "0x10", "0o17", "0b101", "yes", "1e3", "010", "2024-01-01"]
            ann_vals = [
                ".inf",
                "-.inf",
                ".NaN",
                "\U0001F600",
                "on",
                "off",
                "null",
                "~",
                "1:30",
                "---",
                "...",
                "1_",
                "1_0_",
                "1__0",
                "1.0_",
                "1_.0",
                "1._0",
                "1.2__3",
                "1_000.0_",
                "0.0_",
                "+1_e2",
                "1_0e+1_",
                "0_x1",
                "0__x1",
                "0_o7",
                "0_b1",
                "1_e_+2",
                "1e+_2",
            ]
            node = {
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": {
                    "name": "n1",
                    "labels": {f"example.com/l{i}": v for i, v in enumerate(label_vals)},
                    "annotations": {
                        **{f"example.com/a{i}": v for i, v in enumerate(ann_vals)},
                        # Also test tricky map keys directly!
                        "on": "v-on",
                        "no": "v-no",
                        "y": "v-y",
                        "010": "v-010",
                        "1.10": "v-110",
                        "0x10": "v-0x10",
                        "null": "v-null",
                        "~": "v-tilde",
                        "2024-01-01": "v-date",
                    },
                },
            }
            node_file = tmp_dir / "node.yaml"
            node_file.write_text(docs_to_pretty_yaml([node]), encoding="utf-8")
            proc = subprocess.run(
                ["kubectl", "--kubeconfig=/dev/null", "annotate", "--local", "-f", str(node_file), "zz=1", "-o", "json"],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, msg=f"kubectl rejected YAML: {proc.stderr}")
            parsed = json.loads(proc.stdout)
            for i, v in enumerate(label_vals):
                self.assertEqual(parsed["metadata"]["labels"][f"example.com/l{i}"], v)
            for i, v in enumerate(ann_vals):
                self.assertEqual(parsed["metadata"]["annotations"][f"example.com/a{i}"], v)
            for key, expected in (
                ("on", "v-on"),
                ("no", "v-no"),
                ("y", "v-y"),
                ("010", "v-010"),
                ("1.10", "v-110"),
                ("0x10", "v-0x10"),
                ("null", "v-null"),
                ("~", "v-tilde"),
                ("2024-01-01", "v-date"),
            ):
                self.assertEqual(parsed["metadata"]["annotations"].get(key), expected)

            # Also verify via kubectl kustomize (Go yaml.v3) that 0_x1/0_o7/0_b1/1_e_+2 stay strings.
            kustomize_cm = {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "c7-yamlv3"},
                "data": {
                    "hex1": "0_x1",
                    "hex2": "0__x1",
                    "oct": "0_o7",
                    "bin": "0_b1",
                    "exp1": "1_e_+2",
                    "exp2": "1e+_2",
                },
            }
            (tmp_dir / "cm.yaml").write_text(docs_to_pretty_yaml([kustomize_cm]), encoding="utf-8")
            (tmp_dir / "kustomization.yaml").write_text("resources:\n- cm.yaml\n", encoding="utf-8")
            kproc = subprocess.run(
                ["kubectl", "--kubeconfig=/dev/null", "kustomize", str(tmp_dir)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(kproc.returncode, 0, msg=f"kubectl kustomize failed: {kproc.stderr}")
            for k_name, expected_str in kustomize_cm["data"].items():
                self.assertIn(f'{k_name}: "{expected_str}"', kproc.stdout)

    def test_pyyaml_round_trip_if_available(self) -> None:
        try:
            import yaml  # type: ignore
        except ImportError:
            self.skipTest("PyYAML not installed in stdlib-only environment")

        for val in self.TRICKY_SCALARS:
            loaded = yaml.safe_load(to_clean_yaml({"k": val}))
            self.assertEqual(loaded["k"], val)
            self.assertIs(type(loaded["k"]), str)

            if val != "":
                loaded_key = yaml.safe_load(to_clean_yaml({"outer": {val: "x"}}))
                self.assertEqual(list(loaded_key["outer"].keys()), [val])
                self.assertIs(type(next(iter(loaded_key["outer"].keys()))), str)

        loaded_floats = yaml.safe_load(to_clean_yaml({"big": 1e16, "small": 1e-07, "inf": float("inf"), "nan": float("nan")}))
        self.assertEqual(loaded_floats["big"], 1e16)
        self.assertEqual(loaded_floats["small"], 1e-07)
        self.assertTrue(math.isinf(loaded_floats["inf"]) and loaded_floats["inf"] > 0)
        self.assertTrue(math.isnan(loaded_floats["nan"]))


class ChamberCommonDynamicRegistryPortTests(unittest.TestCase):
    """C8: chamber_common.py render/apply resolves dynamic per-chamber registry NodePorts."""

    def test_cli_render_respects_port_flag(self) -> None:
        out = io.StringIO()
        with redirect_stdout(out):
            rc = chamber_common._cli_main(
                [
                    "render",
                    "--namespace",
                    "kueue-optimizer-chamber-c8",
                    "--port",
                    "16445",
                    "--adhoc-only",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertIn("nodePort: 30502", out.getvalue())

    def test_cli_render_collision_keeps_stdout_pure_yaml(self) -> None:
        fake_svcs = {
            "items": [
                {
                    "metadata": {"namespace": "kueue-optimizer-chamber-01", "name": "kwok-registry"},
                    "spec": {"ports": [{"port": 5000, "nodePort": 30500}]},
                }
            ]
        }

        def fake_host_kubectl(self_mgr: ChamberManager, args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            if args[:3] == ["get", "svc", "-A"]:
                return subprocess.CompletedProcess(args, 0, stdout=json.dumps(fake_svcs), stderr="")
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

        out = io.StringIO()
        err = io.StringIO()
        with (
            mock.patch.object(ChamberManager, "host_kubectl", autospec=True, side_effect=fake_host_kubectl),
            mock.patch("chamber.pki.fetch_pki_from_cluster", return_value=False),
            redirect_stdout(out),
            redirect_stderr(err),
        ):
            rc = chamber_common._cli_main(
                [
                    "render",
                    "--namespace",
                    "kueue-optimizer-chamber-02",
                ]
            )
        self.assertEqual(rc, 0)
        rendered_stdout = out.getvalue()
        rendered_stderr = err.getvalue()
        self.assertNotIn("Note:", rendered_stdout)
        self.assertIn("Note: NodePort 30500 is in use", rendered_stderr)
        self.assertIn("nodePort: 30501", rendered_stdout)
        self.assertNotIn("nodePort: 30500", rendered_stdout)
        try:
            import yaml  # type: ignore

            docs = [d for d in yaml.safe_load_all(rendered_stdout) if d is not None]
            self.assertTrue(docs, "Expected rendered YAML documents on stdout")
            for doc in docs:
                self.assertIsInstance(doc, dict)
            reg_svcs = [
                d
                for d in docs
                if d.get("kind") == "Service" and (d.get("metadata") or {}).get("name") == "kwok-registry"
            ]
            self.assertEqual(len(reg_svcs), 1)
            self.assertEqual(reg_svcs[0]["spec"]["ports"][0]["nodePort"], 30501)
        except ImportError:
            self.assertTrue(rendered_stdout.lstrip().startswith("apiVersion:"))

    def test_cli_apply_resolves_cluster_registry_port_collision(self) -> None:
        fake_svcs = {
            "items": [
                {
                    "metadata": {"namespace": "kueue-optimizer-chamber-01", "name": "kwok-registry"},
                    "spec": {"ports": [{"port": 5000, "nodePort": 30500}]},
                }
            ]
        }
        applied_reg_texts: list[str] = []

        def fake_host_kubectl(self_mgr: ChamberManager, args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            if args[:2] == ["get", "namespace"]:
                return subprocess.CompletedProcess(
                    args, 1, stdout="", stderr='Error from server (NotFound): namespaces "kueue-optimizer-chamber-02" not found'
                )
            if args[:3] == ["get", "svc", "-A"]:
                return subprocess.CompletedProcess(args, 0, stdout=json.dumps(fake_svcs), stderr="")
            if args[0] == "apply" and "-k" in args:
                k_dir = Path(args[args.index("-k") + 1])
                reg_file = k_dir / "registry.yaml"
                if not reg_file.exists():
                    reg_file = k_dir / "base" / "registry.yaml"
                applied_reg_texts.append(reg_file.read_text(encoding="utf-8"))
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

        with (
            mock.patch.object(ChamberManager, "host_kubectl", autospec=True, side_effect=fake_host_kubectl),
            redirect_stdout(io.StringIO()),
            redirect_stderr(io.StringIO()),
        ):
            rc = chamber_common._cli_main(
                [
                    "apply",
                    "--namespace",
                    "kueue-optimizer-chamber-02",
                    "--adhoc-only",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertEqual(len(applied_reg_texts), 1)
        self.assertIn("nodePort: 30501", applied_reg_texts[0])
        self.assertNotIn("nodePort: 30500", applied_reg_texts[0])


class SignalAndTempPkiCleanupTests(unittest.TestCase):
    """C9: SIGTERM/SIGHUP terminates port-forward children and cleans up temporary PKI dirs."""

    def _assert_signal_cleans_up(self, sig: signal.Signals) -> None:
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c9-") as tmp_str:
            work = Path(tmp_str)
            stub_bin = work / "bin"
            stub_bin.mkdir()
            (stub_bin / "kubectl").write_text("#!/bin/sh\nexec sleep 45\n", encoding="utf-8")
            (stub_bin / "pkill").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            for name in ("kubectl", "pkill"):
                (stub_bin / name).chmod(0o755)

            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                free_port = sock.getsockname()[1]

            marker_file = work / "ready.json"
            tmp_marker_file = work / "ready.json.tmp"
            child_code = (
                "import json, os, signal, sys, tempfile, time\n"
                "from pathlib import Path\n"
                f"signal.signal(signal.{sig.name}, signal.SIG_DFL)\n"
                f"sys.path.insert(0, {str(SCRIPT_DIR)!r})\n"
                "from chamber.lifecycle import ChamberManager, termination_signal_handlers\n"
                f"work = Path({str(work)!r})\n"
                "with termination_signal_handlers():\n"
                f"    mgr = ChamberManager(chamber_namespace='review-sig', prometheus_port={free_port}, kubeconfig_out=work / 'kc')\n"
                "    mgr._tmp_pki_dir = Path(tempfile.mkdtemp(prefix='kueue-optimizer-pki-', dir=str(work)))\n"
                "    mgr._prom_pf_proc = __import__('subprocess').Popen(['kubectl', 'port-forward'], stdout=-3, stderr=-3)\n"
                f"    Path({str(tmp_marker_file)!r}).write_text(json.dumps({{'pki': str(mgr._tmp_pki_dir), 'pf_pid': mgr._prom_pf_proc.pid}}), encoding='utf-8')\n"
                f"    os.replace({str(tmp_marker_file)!r}, {str(marker_file)!r})\n"
                "    time.sleep(60)\n"
            )
            env = dict(os.environ, PATH=f"{stub_bin}:{os.environ.get('PATH', '')}", KUBECONFIG="/dev/null")
            child = subprocess.Popen(
                [sys.executable, "-c", child_code],
                env=env,
                start_new_session=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            pf_pid: int | None = None
            try:
                deadline = time.monotonic() + 10.0
                while not marker_file.exists() and time.monotonic() < deadline:
                    if child.poll() is not None:
                        err_out = child.stderr.read() if child.stderr else b""
                        self.fail(f"child exited early (rc={child.returncode}): {err_out!r}")
                    time.sleep(0.05)
                self.assertTrue(marker_file.exists(), "child did not reach ready state")
                info = json.loads(marker_file.read_text(encoding="utf-8"))
                pki_dir = Path(info["pki"])
                pf_pid = int(info["pf_pid"])
                self.assertTrue(pki_dir.exists())

                child.send_signal(sig)
                rc = child.wait(timeout=10.0)
                self.assertEqual(rc, 128 + int(sig))

                # Portably wait for terminated port-forward process to disappear via os.kill(pid, 0).
                def _pid_alive(pid: int) -> bool:
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        return False
                    except PermissionError:
                        return True
                    return True

                reap_deadline = time.monotonic() + 3.0
                while _pid_alive(pf_pid) and time.monotonic() < reap_deadline:
                    time.sleep(0.05)
                with self.assertRaises(ProcessLookupError, msg=f"port-forward pid {pf_pid} survived {sig.name}"):
                    os.kill(pf_pid, 0)
                self.assertFalse(pki_dir.exists(), f"temp PKI dir {pki_dir} survived {sig.name}")
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)
                if pf_pid is not None:
                    try:
                        os.kill(pf_pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                if child.stderr:
                    child.stderr.close()

    def test_sigterm_terminates_children_and_removes_tmp_pki(self) -> None:
        self._assert_signal_cleans_up(signal.SIGTERM)

    def test_sighup_terminates_children_and_removes_tmp_pki(self) -> None:
        if hasattr(signal, "SIGHUP"):
            self._assert_signal_cleans_up(signal.SIGHUP)

    def test_signal_handler_restoration_and_preservation(self) -> None:
        orig_term = signal.getsignal(signal.SIGTERM)
        orig_hup = signal.getsignal(signal.SIGHUP) if hasattr(signal, "SIGHUP") else None
        try:
            # 1. Instantiating ChamberManager must NOT mutate process-global signal handlers.
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-c9-init", apiserver_port=16487)
            try:
                self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)
            finally:
                mgr.close()

            # 2. termination_signal_handlers installs on SIG_DFL and restores SIG_DFL on exit (normal and error).
            with termination_signal_handlers() as prev:
                self.assertEqual(prev.get(signal.SIGTERM), signal.SIG_DFL)
                self.assertIs(signal.getsignal(signal.SIGTERM), _handle_termination_signal)
                # Nested context manager must not overwrite or prematurely restore outer handler.
                with termination_signal_handlers() as inner_prev:
                    self.assertNotIn(signal.SIGTERM, inner_prev)
                self.assertIs(signal.getsignal(signal.SIGTERM), _handle_termination_signal)
            self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)

            # 3. SIG_IGN (e.g. nohup) is preserved untouched.
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            with termination_signal_handlers() as prev_ign:
                self.assertNotIn(signal.SIGTERM, prev_ign)
                self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_IGN)
            self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_IGN)

            # 4. Custom caller-installed handlers are preserved untouched.
            def custom_handler(_signum: int, _frame: object) -> None:
                pass

            signal.signal(signal.SIGTERM, custom_handler)
            with termination_signal_handlers() as prev_custom:
                self.assertNotIn(signal.SIGTERM, prev_custom)
                self.assertIs(signal.getsignal(signal.SIGTERM), custom_handler)
            self.assertIs(signal.getsignal(signal.SIGTERM), custom_handler)

            # 5. Manual install/restore API returns previous handlers and restores cleanly.
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            prev_manual = install_termination_signal_handlers()
            self.assertEqual(prev_manual.get(signal.SIGTERM), signal.SIG_DFL)
            self.assertIs(signal.getsignal(signal.SIGTERM), _handle_termination_signal)
            restore_termination_signal_handlers(prev_manual)
            self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)
        finally:
            signal.signal(signal.SIGTERM, orig_term)
            if orig_hup is not None:
                signal.signal(signal.SIGHUP, orig_hup)

    def test_managed_chamber_runs_cleanup_on_signal_system_exit(self) -> None:
        orig_term = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-c9-mc", apiserver_port=16488)
        try:
            def _deploy(initial_nodes: object = None) -> None:
                mgr._created_namespace_in_this_run = True

            with (
                mock.patch.object(mgr, "deploy_chamber", side_effect=_deploy),
                mock.patch.object(mgr, "cleanup_chamber") as m_cleanup,
                redirect_stdout(io.StringIO()),
            ):
                with self.assertRaises(SystemExit) as ctx:
                    with managed_chamber(mgr, skip_deploy=False, should_cleanup=True):
                        self.assertIs(signal.getsignal(signal.SIGTERM), _handle_termination_signal)
                        raise SystemExit(128 + int(signal.SIGTERM))
                self.assertEqual(ctx.exception.code, 128 + int(signal.SIGTERM))
                m_cleanup.assert_called_once()
            self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)
        finally:
            mgr.close()
            signal.signal(signal.SIGTERM, orig_term)

    def test_testrunner_cleanup_and_chamber_registry_install_signal_handlers_and_close(self) -> None:
        orig_term = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        try:
            # 1. testrunner --cleanup wraps cleanup_chamber in termination_signal_handlers and closes mgr on SystemExit.
            fake_mgr = mock.Mock()
            seen_handlers: list[object] = []

            def cleanup_and_exit() -> None:
                seen_handlers.append(signal.getsignal(signal.SIGTERM))
                raise SystemExit(128 + int(signal.SIGTERM))

            fake_mgr.cleanup_chamber.side_effect = cleanup_and_exit
            with mock.patch.object(testrunner, "ChamberManager", return_value=fake_mgr):
                with self.assertRaises(SystemExit) as ctx:
                    testrunner.main(["--cleanup", "--namespace", "kueue-optimizer-chamber-c9-tr"])
            self.assertEqual(ctx.exception.code, 128 + int(signal.SIGTERM))
            self.assertEqual(seen_handlers, [_handle_termination_signal])
            fake_mgr.close.assert_called_once()
            self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)

            # 2. testrunner --cleanup-workloads wraps cleanup_scenario_workloads in termination_signal_handlers.
            fake_mgr_wl = mock.Mock()
            seen_wl_handlers: list[object] = []

            def cleanup_wl_and_exit(_mgr: object, _bundle: object) -> None:
                seen_wl_handlers.append(signal.getsignal(signal.SIGTERM))
                raise SystemExit(128 + int(signal.SIGTERM))

            fake_bundle = mock.Mock()
            fake_bundle.kueue_configuration = None
            fake_bundle.primary_workload_namespace = "default"
            fake_bundle.workload_namespaces = ["default"]
            fake_bundle.t_end_epoch = 100.0
            fake_bundle.effective_start_epoch = 0.0
            fake_bundle.exec_index.last_event_epoch = None
            fake_bundle.scheduled_workflows = []
            fake_bundle.scheduled_infra_events = []
            fake_bundle.scheduled_workflow_updates = []
            fake_bundle.scheduled_workflow_deletions = []
            fake_bundle.initial_workloads = []
            fake_bundle.initial_deployments = []
            fake_bundle.initial_pods = []
            with (
                mock.patch.object(testrunner, "load_scenario_bundle", return_value=fake_bundle),
                mock.patch.object(testrunner, "ChamberManager", return_value=fake_mgr_wl),
                mock.patch.object(testrunner, "cleanup_scenario_workloads", side_effect=cleanup_wl_and_exit),
            ):
                with self.assertRaises(SystemExit) as ctx:
                    testrunner.main(["--cleanup-workloads", "--namespace", "kueue-optimizer-chamber-c9-wl"])
            self.assertEqual(ctx.exception.code, 128 + int(signal.SIGTERM))
            self.assertEqual(seen_wl_handlers, [_handle_termination_signal])
            fake_mgr_wl.close.assert_called_once()
            self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)

            # 3. chamber_registry.py main() wraps execution in termination_signal_handlers and closes mgr on SystemExit.
            fake_mgr_reg = mock.Mock()
            seen_reg_handlers: list[object] = []

            def push_and_exit(**_kwargs: object) -> tuple[str, str]:
                seen_reg_handlers.append(signal.getsignal(signal.SIGTERM))
                raise SystemExit(128 + int(signal.SIGTERM))

            fake_mgr_reg.push_image_to_chamber_registry.side_effect = push_and_exit
            with mock.patch.object(chamber_registry, "ChamberManager", return_value=fake_mgr_reg):
                with self.assertRaises(SystemExit) as ctx:
                    chamber_registry.main(["push", "--namespace", "kueue-optimizer-chamber-c9-reg", "kueue:dev"])
            self.assertEqual(ctx.exception.code, 128 + int(signal.SIGTERM))
            self.assertEqual(seen_reg_handlers, [_handle_termination_signal])
            fake_mgr_reg.close.assert_called_once()
            self.assertIs(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)
        finally:
            signal.signal(signal.SIGTERM, orig_term)


class DockerLocalImageDistinctionTests(unittest.TestCase):
    """C10: Distinguish missing Docker binary / daemon error from a genuinely remote registry image."""

    def test_docker_image_exists_locally_distinguishes_errors(self) -> None:
        with mock.patch("chamber.parsers.subprocess.run", side_effect=FileNotFoundError("docker")):
            with self.assertRaises(DockerUnavailableError):
                docker_image_exists_locally("my-kueue:dev")

        daemon_down = subprocess.CompletedProcess(
            ["docker"],
            returncode=1,
            stdout="",
            stderr="Cannot connect to the Docker daemon at unix:///var/run/docker.sock. Is the docker daemon running?\n",
        )
        with mock.patch("chamber.parsers.subprocess.run", return_value=daemon_down):
            with self.assertRaises(DockerUnavailableError):
                docker_image_exists_locally("my-kueue:dev")

        # Broken DOCKER_CONTEXT emits "context not found" — must raise DockerUnavailableError, NOT return False!
        for ctx_err in (
            'context "nonexistent-ctx": context not found\n',
            'failed to initialize: context "nonexistent-ctx": context not found\n',
            "unable to resolve docker endpoint: dial unix /bad.sock\n",
            "failed to connect to the docker API at unix:///bad.sock\n",
            "Cannot connect to Podman. Please verify your connection to the Linux system using `podman system connection list`\n",
        ):
            bad_ctx = subprocess.CompletedProcess(["docker"], returncode=1, stdout="", stderr=ctx_err)
            with mock.patch("chamber.parsers.subprocess.run", return_value=bad_ctx):
                with self.assertRaises(DockerUnavailableError, msg=f"Failed to raise for stderr: {ctx_err!r}"):
                    docker_image_exists_locally("my-kueue:dev")

        for nf_err in (
            "Error: No such image: us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main\n",
            "Error: my-kueue:dev: image not known\n",
            "Error: image not found\n",
            "Error: reference not found\n",
        ):
            not_found = subprocess.CompletedProcess(["docker"], returncode=1, stdout="", stderr=nf_err)
            with mock.patch("chamber.parsers.subprocess.run", return_value=not_found):
                self.assertFalse(
                    docker_image_exists_locally("us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main")
                )

        found = subprocess.CompletedProcess(["docker"], returncode=0, stdout="", stderr="")
        with mock.patch("chamber.parsers.subprocess.run", return_value=found):
            self.assertTrue(docker_image_exists_locally("my-kueue:dev"))

    def test_prepare_adhoc_kueue_image_fails_on_local_ref_when_docker_missing_but_allows_remote(self) -> None:
        # Unqualified local image without Docker -> fail fast with actionable RuntimeError + docker.io/ hint.
        mgr_local = ChamberManager(
            chamber_namespace="kueue-optimizer-chamber-c10a",
            kueue_image="myorg/kueue:v1",
        )
        try:
            with mock.patch(
                "chamber.registry.docker_image_exists_locally",
                side_effect=DockerUnavailableError("Docker CLI ('docker') was not found on PATH."),
            ):
                with self.assertRaises(RuntimeError) as ctx:
                    mgr_local._prepare_adhoc_kueue_image_before_deploy()
                self.assertIn("Cannot inspect or push local Kueue image 'myorg/kueue:v1'", str(ctx.exception))
                self.assertIn("docker.io/myorg/kueue:v1", str(ctx.exception))
        finally:
            mgr_local.close()

        # Remote registry image without Docker -> warn and keep remote reference.
        remote_ref = "us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main"
        mgr_remote = ChamberManager(
            chamber_namespace="kueue-optimizer-chamber-c10b",
            kueue_image=remote_ref,
        )
        err_buf = io.StringIO()
        try:
            with (
                mock.patch(
                    "chamber.registry.docker_image_exists_locally",
                    side_effect=DockerUnavailableError("Docker CLI ('docker') was not found on PATH."),
                ),
                redirect_stderr(err_buf),
            ):
                mgr_remote._prepare_adhoc_kueue_image_before_deploy()
            self.assertEqual(mgr_remote._resolved_kueue_image, remote_ref)
            self.assertIn("Skipping local Docker check", err_buf.getvalue())
        finally:
            mgr_remote.close()

        # --kueue-build-dir & push_image_to_chamber_registry preflight Docker BEFORE staging kwok-registry.
        with tempfile.TemporaryDirectory(prefix="kueue-opt-c10-build-") as tmp_str:
            src_dir = Path(tmp_str)
            (src_dir / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
            mgr_build = ChamberManager(
                chamber_namespace="kueue-optimizer-chamber-c10c",
                kueue_build_dir=src_dir,
            )
            daemon_err = subprocess.CompletedProcess(
                ["docker", "info"],
                returncode=1,
                stdout="",
                stderr="Cannot connect to the Docker daemon\n",
            )
            try:
                for mock_kw in (
                    {"side_effect": FileNotFoundError("docker")},
                    {"return_value": daemon_err},
                ):
                    with (
                        mock.patch.object(mgr_build, "_ensure_registry_staged_or_connected") as m_stage,
                        mock.patch.object(mgr_build, "host_kubectl") as m_kubectl,
                        mock.patch("chamber.parsers.subprocess.run", **mock_kw),
                        redirect_stdout(io.StringIO()),
                    ):
                        with self.assertRaises(DockerUnavailableError):
                            mgr_build._prepare_adhoc_kueue_image_before_deploy()
                        m_stage.assert_not_called()
                        m_kubectl.assert_not_called()

                    with (
                        mock.patch.object(mgr_build, "_ensure_registry_staged_or_connected") as m_stage,
                        mock.patch.object(mgr_build, "host_kubectl") as m_kubectl,
                        mock.patch("chamber.parsers.subprocess.run", **mock_kw),
                        redirect_stdout(io.StringIO()),
                    ):
                        with self.assertRaises(DockerUnavailableError):
                            mgr_build.push_image_to_chamber_registry("my-kueue:dev", stage_if_needed=True)
                        m_stage.assert_not_called()
                        m_kubectl.assert_not_called()

                # Missing local image fails fast BEFORE staging kwok-registry in the host cluster.
                docker_ok = subprocess.CompletedProcess(["docker", "info"], returncode=0, stdout="", stderr="")
                not_found = subprocess.CompletedProcess(
                    ["docker", "image", "inspect", "typo-image:dev"],
                    returncode=1,
                    stdout="",
                    stderr="Error: No such image: typo-image:dev\n",
                )
                with (
                    mock.patch.object(mgr_build, "_ensure_registry_staged_or_connected") as m_stage,
                    mock.patch.object(mgr_build, "host_kubectl") as m_kubectl,
                    mock.patch("chamber.parsers.subprocess.run", side_effect=[docker_ok, not_found]),
                ):
                    with self.assertRaisesRegex(RuntimeError, "typo-image:dev"):
                        mgr_build.push_image_to_chamber_registry("typo-image:dev", stage_if_needed=True)
                    m_stage.assert_not_called()
                    m_kubectl.assert_not_called()
            finally:
                mgr_build.close()


class ManifestConfigAndYamlRefactorTests(unittest.TestCase):
    def test_config_to_kueue_dict_active_and_inactive_modes(self) -> None:
        self.assertIsNone(resolve_wait_for_pods_ready_config().to_kueue_dict())
        self.assertIsNone(resolve_wait_for_pods_ready_config(enabled=False).to_kueue_dict())
        wfpr = resolve_wait_for_pods_ready_config(
            raw_timeout="120s",
            raw_recovery_timeout="60s",
            raw_unscheduled_timeout="30s",
            block_admission=True,
            requeuing_timestamp="Creation",
            backoff_limit_count=3,
            speedup=10.0,
        )
        self.assertEqual(
            wfpr.to_kueue_dict(),
            {
                "timeout": "12s",
                "recoveryTimeout": "6s",
                "unscheduledTimeout": "3s",
                "blockAdmission": True,
                "requeuingStrategy": {
                    "timestamp": "Creation",
                    "backoffLimitCount": 3,
                    "backoffBaseSeconds": 6,
                    "backoffMaxSeconds": 360,
                },
            },
        )

        self.assertIsNone(resolve_admission_fair_sharing_config().to_kueue_dict())
        afs = resolve_admission_fair_sharing_config(
            raw_usage_half_life="100s",
            raw_usage_sampling_interval="20s",
            resource_weights={"cpu": 1.0, "memory": 0.5},
            speedup=10.0,
        )
        self.assertEqual(
            afs.to_kueue_dict(),
            {
                "usageHalfLifeTime": "10s",
                "usageSamplingInterval": "2s",
                "resourceWeights": {"cpu": 1, "memory": 0.5},
            },
        )

        self.assertIsNone(resolve_multikueue_config().to_kueue_dict())
        mk = resolve_multikueue_config(
            raw_worker_lost_timeout="60s",
            raw_gc_interval="20s",
            origin="mk-origin",
            speedup=10.0,
        )
        self.assertEqual(
            mk.to_kueue_dict(),
            {
                "gcInterval": "2s",
                "origin": "mk-origin",
                "workerLostTimeout": "6s",
            },
        )

    def test_duration_resolvers_reject_booleans_and_non_finite_values(self) -> None:
        with self.assertRaisesRegex(ValueError, "boolean"):
            resolve_wait_for_pods_ready_config(raw_timeout=True)  # type: ignore[arg-type]
        with self.assertRaisesRegex(ValueError, "finite duration"):
            resolve_wait_for_pods_ready_config(raw_timeout=float("nan"))
        with self.assertRaisesRegex(ValueError, "boolean"):
            resolve_admission_fair_sharing_config(raw_usage_sampling_interval=False)  # type: ignore[arg-type]
        with self.assertRaisesRegex(ValueError, "finite duration"):
            resolve_multikueue_config(raw_gc_interval=float("inf"))

    def test_to_clean_yaml_nested_list_of_dicts_and_empty_containers(self) -> None:
        doc = {
            "apiVersion": "v1",
            "kind": "List",
            "items": [
                {"emptyMap": {}, "emptyList": [], "nested": {"k": "v"}, "arr": ["a", "b"]},
                {},
            ],
        }
        rendered = to_clean_yaml(doc)
        self.assertEqual(
            rendered,
            "\n".join(
                [
                    "apiVersion: v1",
                    "kind: List",
                    "items:",
                    "- emptyMap: {}",
                    "  emptyList: []",
                    "  nested:",
                    "    k: v",
                    "  arr:",
                    "  - a",
                    "  - b",
                    "- {}",
                ]
            ),
        )


class ResourceProfileTests(unittest.TestCase):
    """Tests for --resource-profile ('default' vs 'small') request scaling and CLI wiring."""

    def test_normalize_resource_profile(self) -> None:
        from chamber.parsers import normalize_resource_profile

        self.assertEqual(normalize_resource_profile(None), "default")
        self.assertEqual(normalize_resource_profile(""), "default")
        self.assertEqual(normalize_resource_profile("default"), "default")
        self.assertEqual(normalize_resource_profile("  SMALL "), "small")
        with self.assertRaisesRegex(ValueError, "Invalid chamber resource profile"):
            normalize_resource_profile("tiny")

    def test_small_resource_profile_scales_all_chamber_deployments_and_renders_valid_kustomize(self) -> None:
        import yaml

        from chamber.constants import SMALL_CHAMBER_RESOURCE_REQUESTS
        from chamber.parsers import parse_k8s_quantity

        mgr_small = ChamberManager(
            chamber_namespace="kueue-optimizer-chamber-small-ut",
            apiserver_port=16491,
            resource_profile="small",
        )
        mgr_default = ChamberManager(
            chamber_namespace="kueue-optimizer-chamber-def-ut",
            apiserver_port=16492,
            resource_profile="default",
        )
        try:
            small_dir = mgr_small.prepare_tmp_deploy_dir(prefer_cluster_pki=False)
            def_dir = mgr_default.prepare_tmp_deploy_dir(prefer_cluster_pki=False)

            proc_small = subprocess.run(
                ["kubectl", "--kubeconfig=/dev/null", "kustomize", str(small_dir)],
                capture_output=True,
                text=True,
                check=True,
            )
            proc_def = subprocess.run(
                ["kubectl", "--kubeconfig=/dev/null", "kustomize", str(def_dir)],
                capture_output=True,
                text=True,
                check=True,
            )

            small_deps: dict[str, dict[str, object]] = {}
            for doc in yaml.safe_load_all(proc_small.stdout):
                if isinstance(doc, dict) and doc.get("kind") == "Deployment":
                    small_deps[doc["metadata"]["name"]] = doc
            def_deps: dict[str, dict[str, object]] = {}
            for doc in yaml.safe_load_all(proc_def.stdout):
                if isinstance(doc, dict) and doc.get("kind") == "Deployment":
                    def_deps[doc["metadata"]["name"]] = doc

            self.assertEqual(set(small_deps.keys()), set(SMALL_CHAMBER_RESOURCE_REQUESTS.keys()))
            total_small_cpu = 0.0
            total_small_mem_gib = 0.0
            for dep_name, expected_req in SMALL_CHAMBER_RESOURCE_REQUESTS.items():
                small_c = small_deps[dep_name]["spec"]["template"]["spec"]["containers"][0]  # type: ignore[index]
                def_c = def_deps[dep_name]["spec"]["template"]["spec"]["containers"][0]  # type: ignore[index]
                self.assertEqual(small_c["resources"]["requests"], expected_req, dep_name)
                # Existing limits must stay intact so Go binaries can burst without OOMKill.
                self.assertEqual(small_c["resources"]["limits"], def_c["resources"]["limits"], dep_name)
                total_small_cpu += parse_k8s_quantity(expected_req["cpu"], "cpu")
                total_small_mem_gib += parse_k8s_quantity(expected_req["memory"], "memory")

            # Verify GOMEMLIMIT scales down with small profile on kwok-kube-apiserver.
            small_api_env = {
                e["name"]: e["value"]
                for e in small_deps["kwok-kube-apiserver"]["spec"]["template"]["spec"]["containers"][0]["env"]  # type: ignore[index]
            }
            def_api_env = {
                e["name"]: e["value"]
                for e in def_deps["kwok-kube-apiserver"]["spec"]["template"]["spec"]["containers"][0]["env"]  # type: ignore[index]
            }
            self.assertEqual(def_api_env["GOMEMLIMIT"], "7GiB")
            self.assertEqual(small_api_env["GOMEMLIMIT"], "205MiB")

            self.assertAlmostEqual(total_small_cpu, 0.75, places=6)
            self.assertAlmostEqual(total_small_mem_gib, 1216.0 / 1024.0, places=6)
        finally:
            mgr_small.close()
            mgr_default.close()

    def test_small_resource_profile_clamps_registry_request_to_smaller_memory_limit(self) -> None:
        import yaml

        mgr = ChamberManager(
            chamber_namespace="kueue-optimizer-chamber-clamp-ut",
            apiserver_port=16493,
            registry_memory_limit="32Mi",
            resource_profile="small",
        )
        try:
            base_dst = mgr.prepare_tmp_deploy_dir(prefer_cluster_pki=False)
            docs = [d for d in yaml.safe_load_all((base_dst / "registry.yaml").read_text(encoding="utf-8")) if d]
            dep = next(d for d in docs if d.get("kind") == "Deployment")
            res = dep["spec"]["template"]["spec"]["containers"][0]["resources"]
            self.assertEqual(res["limits"]["memory"], "32Mi")
            self.assertEqual(res["requests"]["memory"], "32Mi")
            self.assertEqual(res["requests"]["cpu"], "25m")
        finally:
            mgr.close()

    def test_multikueue_federation_and_cli_parsers_propagate_resource_profile(self) -> None:
        import chamber_registry
        from chamber.multikueue import build_multikueue_topology, create_multikueue_federation
        import demo
        import multikueue_demo
        import testrunner

        topo = build_multikueue_topology(worker_count=2, namespace_prefix="ut-rp", base_port=16550)
        fed = create_multikueue_federation(topo, resource_profile="small")
        try:
            for mgr in fed.all_managers:
                self.assertEqual(mgr.resource_profile, "small")
        finally:
            fed.close()

        with mock.patch.dict(os.environ, {"CHAMBER_RESOURCE_PROFILE": "  SMALL  "}, clear=False):
            self.assertEqual(testrunner.build_arg_parser().parse_args([]).resource_profile, "small")
            self.assertEqual(demo.build_arg_parser().parse_args([]).resource_profile, "small")
            self.assertEqual(multikueue_demo.build_arg_parser().parse_args([]).resource_profile, "small")
            self.assertEqual(chamber_registry.build_parser().parse_args(["status"]).resource_profile, "small")

        self.assertEqual(
            testrunner.build_arg_parser().parse_args(["--resource-profile", "SMALL"]).resource_profile,
            "small",
        )

    def test_chamber_common_render_supports_resource_profile_small(self) -> None:
        import yaml

        out = io.StringIO()
        with redirect_stdout(out):
            rc = chamber_common._cli_main(
                [
                    "render",
                    "--namespace",
                    "kueue-optimizer-chamber-rp-cli",
                    "--port",
                    "16494",
                    "--resource-profile",
                    "small",
                    "--adhoc-only",
                ]
            )
        self.assertEqual(rc, 0)
        docs = [d for d in yaml.safe_load_all(out.getvalue()) if isinstance(d, dict) and d.get("kind") == "Deployment"]
        by_name = {d["metadata"]["name"]: d for d in docs}
        self.assertEqual(
            by_name["kwok-kube-apiserver"]["spec"]["template"]["spec"]["containers"][0]["resources"]["requests"],
            {"cpu": "150m", "memory": "256Mi"},
        )


class ApiserverPortForwardHardeningTests(unittest.TestCase):
    """F1: _start_or_restart_apiserver_pf_locked verifies bind handshake, reaps exited procs, and surfaces stderr."""

    def test_apiserver_pf_rejects_toctou_foreign_listener_and_surfaces_stderr(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-api-toctou", apiserver_port=16558)
        try:
            toctou_proc = _make_fake_pf_proc(
                stdout=b"",
                stderr=b"Unable to listen on port 16558: bind: address already in use\n",
                poll_return=None,
            )
            probe_calls: list[int] = []

            def spy_probe(timeout: float = 2.0) -> bool:
                probe_calls.append(1)
                # Initial pre-check returns False; later foreign listener would return True.
                return len(probe_calls) > 1

            mono_vals = iter([0.0, 0.1, 2.0])
            with (
                mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                mock.patch("chamber.k8s_client._wait_localhost_port_free", return_value=True),
                mock.patch.object(mgr, "_probe_apiserver_ready", side_effect=spy_probe),
                mock.patch("chamber.k8s_client.subprocess.Popen", return_value=toctou_proc) as m_popen,
                mock.patch("chamber.k8s_client.time.monotonic", side_effect=lambda: next(mono_vals, 5.0)),
                mock.patch("chamber.k8s_client.time.sleep"),
            ):
                with self.assertRaisesRegex(RuntimeError, "address already in use"):
                    mgr._start_or_restart_apiserver_pf_locked(timeout_sec=1.0)
            m_popen.assert_called_once()
            self.assertEqual(len(probe_calls), 1)
            toctou_proc.terminate.assert_called_once()
            toctou_proc.wait.assert_called()
            self.assertIsNone(mgr._apiserver_pf_proc)
        finally:
            mgr.close()

    def test_apiserver_pf_reaps_early_exit_proc_before_retry(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-api-reap", apiserver_port=16559)
        try:
            dead_proc = _make_fake_pf_proc(stdout=b"", stderr=b"transient bind error\n", poll_return=1)
            live_proc = _make_fake_pf_proc(
                stdout=b"Forwarding from 127.0.0.1:16559 -> 6443\n",
                poll_return=None,
            )
            with (
                mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                mock.patch("chamber.k8s_client._wait_localhost_port_free", return_value=True),
                mock.patch.object(mgr, "_probe_apiserver_ready", side_effect=[False, True]),
                mock.patch("chamber.k8s_client.subprocess.Popen", side_effect=[dead_proc, live_proc]) as m_popen,
                mock.patch("chamber.k8s_client.time.sleep"),
            ):
                mgr._start_or_restart_apiserver_pf_locked(timeout_sec=5.0)
            self.assertEqual(m_popen.call_count, 2)
            dead_proc.wait.assert_called_once()
            self.assertIs(mgr._apiserver_pf_proc, live_proc)
        finally:
            mgr._apiserver_pf_proc = None
            mgr.close()

    def test_spawn_and_probe_reaps_proc_on_unexpected_exception_and_passes_probe_deadline(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-api-exc", apiserver_port=16560)
        try:
            proc = _make_fake_pf_proc(
                stdout=b"Forwarding from 127.0.0.1:16560 -> 6443\n",
                poll_return=None,
            )
            with mock.patch("chamber.k8s_client.wait_for_kubectl_port_forward", side_effect=RuntimeError("boom")):
                with self.assertRaisesRegex(RuntimeError, "boom"):
                    mgr._spawn_and_probe_port_forward(
                        service="kwok-kube-apiserver",
                        requested_port=16560,
                        target_port=6443,
                        probe_fn=lambda _p: True,
                        popen_fn=lambda *_a, **_kw: proc,
                    )
            proc.terminate.assert_called_once()
            proc.wait.assert_called()

            seen_kwargs: list[dict[str, object]] = []

            def fake_spawn(**kwargs: object) -> tuple[object, int, str]:
                seen_kwargs.append(kwargs)
                return None, None, "err"

            mono_vals = iter([10.0, 10.1, 10.1, 11.5])
            with (
                mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                mock.patch("chamber.k8s_client._wait_localhost_port_free", return_value=True),
                mock.patch.object(mgr, "_probe_apiserver_ready", return_value=False),
                mock.patch.object(mgr, "_spawn_and_probe_port_forward", side_effect=fake_spawn),
                mock.patch("chamber.k8s_client.time.monotonic", side_effect=lambda: next(mono_vals, 20.0)),
                mock.patch("chamber.k8s_client.time.sleep"),
            ):
                with self.assertRaises(RuntimeError):
                    mgr._start_or_restart_apiserver_pf_locked(timeout_sec=1.2)
            self.assertEqual(len(seen_kwargs), 1)
            self.assertAlmostEqual(float(seen_kwargs[0]["probe_deadline"]), 11.2, places=6)  # type: ignore[arg-type]
            self.assertAlmostEqual(float(seen_kwargs[0]["bind_timeout_sec"]), 1.1, places=6)  # type: ignore[arg-type]
        finally:
            mgr.close()

    def test_patch_kustomization_namespace_preserves_block_scalars(self) -> None:
        import shutil
        import yaml
        from chamber.constants import DEPLOY_DIR
        from chamber.manifests import patch_kustomization_namespace
        from chamber.lifecycle import _CompositeCancelEvent

        self.assertFalse(_CompositeCancelEvent().wait(0.0))
        with tempfile.TemporaryDirectory(prefix="kueue-opt-kust-") as td:
            kust = Path(td) / "kustomization.yaml"
            shutil.copy2(DEPLOY_DIR / "base" / "kustomization.yaml", kust)
            patch_kustomization_namespace(kust, "kueue-optimizer-block-test")
            rendered = kust.read_text(encoding="utf-8")
            self.assertIn("patch: |-", rendered)
            self.assertNotIn("\\nkind: Deployment\\n", rendered)
            parsed = yaml.safe_load(rendered)
            self.assertEqual(parsed["namespace"], "kueue-optimizer-block-test")
            self.assertGreaterEqual(len(parsed["patches"]), 2)

    def test_base_manifests_startup_readiness_dedup_jobset_crds_security_context_and_limits(self) -> None:
        import yaml

        out = io.StringIO()
        with redirect_stdout(out):
            rc = chamber_common._cli_main(
                [
                    "render",
                    "--namespace",
                    "kueue-optimizer-chamber-r4-base",
                    "--port",
                    "16495",
                    "--with-sample-queues",
                    "--adhoc-only",
                ]
            )
        self.assertEqual(rc, 0)
        docs = [d for d in yaml.safe_load_all(out.getvalue()) if isinstance(d, dict)]
        deps = {d["metadata"]["name"]: d for d in docs if d.get("kind") == "Deployment"}
        jobs = {d["metadata"]["name"]: d for d in docs if d.get("kind") == "Job"}

        # Every Deployment and Job must declare pod securityContext, container securityContext, and limits.
        for kind_map in (deps, jobs):
            for name, obj in kind_map.items():
                pod_spec = obj["spec"]["template"]["spec"]
                pod_sc = pod_spec.get("securityContext") or {}
                self.assertTrue(pod_sc.get("runAsNonRoot"), f"{name} missing runAsNonRoot")
                self.assertEqual((pod_sc.get("seccompProfile") or {}).get("type"), "RuntimeDefault", name)
                for ctr in pod_spec.get("containers", []):
                    c_sc = ctr.get("securityContext") or {}
                    self.assertIs(c_sc.get("allowPrivilegeEscalation"), False, name)
                    self.assertIs(c_sc.get("readOnlyRootFilesystem"), True, name)
                    self.assertIn("ALL", (c_sc.get("capabilities") or {}).get("drop", []), name)
                    res = ctr.get("resources") or {}
                    self.assertIn("requests", res, name)
                    self.assertIn("limits", res, name)
                for init_c in pod_spec.get("initContainers", []):
                    i_sc = init_c.get("securityContext") or {}
                    self.assertIs(i_sc.get("allowPrivilegeEscalation"), False, f"{name}/{init_c['name']}")
                    self.assertIs(i_sc.get("readOnlyRootFilesystem"), True, f"{name}/{init_c['name']}")
                    res = init_c.get("resources") or {}
                    self.assertIn("requests", res, f"{name}/{init_c['name']}")
                    self.assertIn("limits", res, f"{name}/{init_c['name']}")

        # kube-apiserver keeps NET_BIND_SERVICE for binary file capabilities and waits for etcd first.
        api_spec = deps["kwok-kube-apiserver"]["spec"]["template"]["spec"]
        self.assertEqual([c["name"] for c in api_spec["initContainers"]], ["wait-etcd"])
        self.assertEqual(api_spec["initContainers"][0]["image"], "mirror.gcr.io/library/registry:2")
        self.assertIn("NET_BIND_SERVICE", api_spec["containers"][0]["securityContext"]["capabilities"]["add"])

        # Control-plane apiserver consumers wait for kwok-kube-apiserver:6443 before starting/applying CRDs.
        for dep_name in ("kwok-kube-controller-manager", "kwok-kube-scheduler"):
            inits = [c["name"] for c in deps[dep_name]["spec"]["template"]["spec"]["initContainers"]]
            self.assertEqual(inits, ["wait-apiserver"], dep_name)
        for dep_name in ("kwok-controller", "jobset-controller-manager"):
            inits = [c["name"] for c in deps[dep_name]["spec"]["template"]["spec"]["initContainers"]]
            self.assertEqual(inits, ["wait-apiserver", "apply-crds", "wait-crds", "apply-bootstrap"], dep_name)

        # Kueue does not concurrently SSA-apply jobset-crds; it waits for jobsets CRD after its own bootstrap.
        kueue_spec = deps["kueue-controller-manager"]["spec"]["template"]["spec"]
        self.assertEqual(
            [c["name"] for c in kueue_spec["initContainers"]],
            ["wait-apiserver", "apply-crds", "wait-crds", "apply-bootstrap", "wait-jobset-crd"],
        )
        kueue_crds_vol = next(v for v in kueue_spec["volumes"] if v["name"] == "crds")
        kueue_crd_cms = [s["configMap"]["name"] for s in kueue_crds_vol["projected"]["sources"]]
        self.assertNotIn("jobset-crds", kueue_crd_cms)
        self.assertIn("--for=create", kueue_spec["initContainers"][-1]["args"])
        self.assertIn("crd/jobsets.jobset.x-k8s.io", kueue_spec["initContainers"][-1]["args"])

        # Prometheus memory emptyDir has an explicit sizeLimit.
        prom_storage = next(
            v for v in deps["prometheus"]["spec"]["template"]["spec"]["volumes"] if v["name"] == "storage"
        )
        self.assertEqual(prom_storage["emptyDir"]["medium"], "Memory")
        self.assertEqual(prom_storage["emptyDir"]["sizeLimit"], "2Gi")

    def test_wait_for_prometheus_scrape_requires_up_eq_1_uses_monotonic_and_ceils_fractional_ts(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kueue-opt-r4-prom-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-r4-prom",
                scrape_interval="2s",
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            try:
                seen_urls: list[str] = []

                class _FakeResp:
                    def __init__(self, payload: bytes) -> None:
                        self._payload = payload

                    def read(self) -> bytes:
                        return self._payload

                    def __enter__(self) -> _FakeResp:
                        return self

                    def __exit__(self, *_a: object) -> bool:
                        return False

                def fake_open(url: str, timeout: float = 3.0) -> _FakeResp:
                    seen_urls.append(url)
                    return _FakeResp(b'{"data":{"result":[{"value":[1700000010.9,"1700000010.85"]}]}}')

                fake_opener = mock.Mock()
                fake_opener.open.side_effect = fake_open
                with (
                    mock.patch.object(mgr, "ensure_prometheus_connection"),
                    mock.patch.object(lc.urllib.request, "build_opener", return_value=fake_opener),
                    mock.patch.object(lc.time, "time", return_value=1700000010.90),
                    mock.patch.object(lc.time, "monotonic", side_effect=[100.0, 100.1]),
                ):
                    q_end = mgr.wait_for_prometheus_scrape(target_epoch=1700000010.20)
                self.assertEqual(q_end, 1700000011)
                self.assertGreaterEqual(q_end, 1700000010.85)
                self.assertEqual(len(seen_urls), 1)
                self.assertIn("up%7Bjob%3D%22kueue-metrics%22%7D%3D%3D1", seen_urls[0])

                # Verify run_kueue_metrics_report preserves ceiled query_end_epoch for wait_for_scrape=False too.
                seen_cmds: list[list[str]] = []
                with (
                    mock.patch.object(mgr, "capture_cluster_saturation_snapshot", return_value=None),
                    mock.patch.object(mgr, "ensure_prometheus_connection"),
                    mock.patch.object(
                        lc.subprocess,
                        "run",
                        side_effect=lambda cmd, **_kw: (
                            seen_cmds.append(list(cmd)) or subprocess.CompletedProcess(cmd, 0)
                        ),
                    ),
                ):
                    mgr.run_kueue_metrics_report(
                        queueing_strategy="StrictFIFO",
                        start_epoch=1700000000.0,
                        end_epoch=1700000010.25,
                        jobset_count=1,
                        total_pods=1,
                        wait_for_scrape=False,
                    )
                self.assertEqual(len(seen_cmds), 1)
                qe_idx = seen_cmds[0].index("--query-end-epoch") + 1
                self.assertGreaterEqual(float(seen_cmds[0][qe_idx]), 1700000011.0)
            finally:
                mgr.close()

    def test_wait_for_prometheus_scrape_takes_max_across_overlapping_series(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kueue-opt-r4-prom-max-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-r4-prom-max",
                scrape_interval="2s",
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            clock = FakeClock(start=1.0)
            seen_urls: list[str] = []

            class _FakeResp:
                def __init__(self, payload: bytes) -> None:
                    self._payload = payload

                def read(self) -> bytes:
                    return self._payload

                def __enter__(self) -> _FakeResp:
                    return self

                def __exit__(self, *_a: object) -> bool:
                    return False

            def fake_open(url: str, timeout: float = 3.0) -> _FakeResp:
                seen_urls.append(url)
                return _FakeResp(b'{"data":{"result":[{"value":[1.0,"0"]},{"value":[1.0,"1"]}]}}')

            fake_opener = mock.Mock()
            fake_opener.open.side_effect = fake_open
            try:
                t0 = clock.t
                with (
                    mock.patch.object(mgr, "ensure_prometheus_connection"),
                    mock.patch.object(lc.urllib.request, "build_opener", return_value=fake_opener),
                    mock.patch.object(lc.time, "time", clock.time),
                    mock.patch.object(lc.time, "monotonic", clock.monotonic),
                    mock.patch.object(lc.time, "sleep", clock.sleep),
                ):
                    q_end = mgr.wait_for_prometheus_scrape(target_epoch=1.0)
                self.assertEqual(q_end, 1)
                self.assertEqual(len(seen_urls), 1)
                self.assertAlmostEqual(clock.t, t0, places=6)
            finally:
                mgr.close()

    def test_deploy_chamber_polls_all_deployments_in_single_batched_call(self) -> None:
        from chamber.constants import CHAMBER_DEPLOYMENTS

        with tempfile.TemporaryDirectory(prefix="kueue-opt-r4-batch-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-r4-batch",
                apiserver_port=16565,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            dep_names = [d.split("/", 1)[1] for d in CHAMBER_DEPLOYMENTS]
            list_calls = 0
            single_dep_calls = 0

            def fake_host_kubectl(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                nonlocal list_calls, single_dep_calls
                if args[:2] == ["get", "namespace"]:
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr="NotFound")
                if args[:3] == ["get", "svc", "-A"]:
                    return subprocess.CompletedProcess(args, 0, stdout='{"items":[]}', stderr="")
                if args[0] == "apply":
                    return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
                if args[2:4] == ["get", "deployment"]:
                    single_dep_calls += 1
                    return subprocess.CompletedProcess(args, 0, stdout="{}", stderr="")
                if args[2:4] == ["get", "deployments"]:
                    list_calls += 1
                    ready = 1 if list_calls >= 2 else 0
                    items = [
                        {
                            "metadata": {"name": name, "generation": 1},
                            "spec": {"replicas": 1},
                            "status": {
                                "observedGeneration": 1,
                                "replicas": 1,
                                "updatedReplicas": 1,
                                "availableReplicas": ready,
                                "readyReplicas": ready,
                            },
                        }
                        for name in dep_names
                    ]
                    return subprocess.CompletedProcess(args, 0, stdout=json.dumps({"items": items}), stderr="")
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            try:
                with (
                    mock.patch.object(mgr, "ensure_pki", return_value=Path(tmp_str)),
                    mock.patch.object(mgr, "prepare_tmp_deploy_dir", return_value=Path(tmp_str)),
                    mock.patch.object(mgr, "host_kubectl", side_effect=fake_host_kubectl),
                    mock.patch.object(lc.time, "sleep"),
                    redirect_stdout(io.StringIO()),
                ):
                    mgr.deploy_chamber()
                self.assertEqual(list_calls, 2)
                self.assertEqual(single_dep_calls, 0)
            finally:
                mgr.close()

    def test_wait_for_all_chamber_deployments_fallback_checks_all_unready_and_raises(self) -> None:
        from chamber.constants import CHAMBER_DEPLOYMENTS

        with tempfile.TemporaryDirectory(prefix="kueue-opt-r4-fb-multi-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-r4-fb-multi",
                apiserver_port=16566,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            clock = FakeClock()
            expected_names = [d.split("/", 1)[1] for d in CHAMBER_DEPLOYMENTS]
            unready_pair = ["jobset-controller-manager", "kueue-controller-manager"]
            by_name = {
                name: {
                    "metadata": {"name": name, "generation": 1},
                    "spec": {"replicas": 1},
                    "status": {
                        "observedGeneration": 1,
                        "replicas": 1,
                        "updatedReplicas": 1,
                        "availableReplicas": 0 if name in unready_pair else 1,
                        "readyReplicas": 0 if name in unready_pair else 1,
                    },
                }
                for name in expected_names
            }
            rollout_calls: list[tuple[str, float]] = []

            def fake_rollout_status(dep: str, *, timeout_sec: float = 30.0, **_kw: object) -> None:
                rollout_calls.append((dep, timeout_sec))
                if dep == "deployment/kueue-controller-manager":
                    raise RuntimeError("rollout failed for kueue-controller-manager")

            try:
                with (
                    mock.patch.object(mgr, "_list_host_deployments_by_name", return_value=by_name),
                    mock.patch.object(mgr, "_maybe_recover_kueue_feature_gates"),
                    mock.patch.object(mgr, "_wait_rollout_status", side_effect=fake_rollout_status),
                    mock.patch.object(lc.time, "monotonic", clock.monotonic),
                    mock.patch.object(lc.time, "sleep", clock.sleep),
                    self.assertRaisesRegex(RuntimeError, "rollout failed for kueue-controller-manager"),
                ):
                    mgr._wait_for_all_chamber_deployments(Path(tmp_str), {}, timeout_sec=4.0)
                self.assertEqual(
                    [dep for dep, _ in rollout_calls],
                    ["deployment/jobset-controller-manager", "deployment/kueue-controller-manager"],
                )
                for _, rem in rollout_calls:
                    self.assertGreaterEqual(rem, 1.0)
                    self.assertLessEqual(rem, 30.0)
            finally:
                mgr.close()

    def test_wait_for_all_chamber_deployments_fallback_checks_all_expected_when_list_none(self) -> None:
        from chamber.constants import CHAMBER_DEPLOYMENTS

        with tempfile.TemporaryDirectory(prefix="kueue-opt-r4-fb-none-") as tmp_str:
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-r4-fb-none",
                apiserver_port=16567,
                kubeconfig_out=Path(tmp_str) / "kc",
            )
            clock = FakeClock()
            expected_names = [d.split("/", 1)[1] for d in CHAMBER_DEPLOYMENTS]
            rollout_calls: list[tuple[str, float]] = []

            def fake_rollout_status(dep: str, *, timeout_sec: float = 30.0, **_kw: object) -> None:
                rollout_calls.append((dep, timeout_sec))
                clock.sleep(1.0)

            try:
                with (
                    mock.patch.object(mgr, "_list_host_deployments_by_name", return_value=None),
                    mock.patch.object(mgr, "_wait_rollout_status", side_effect=fake_rollout_status),
                    mock.patch.object(lc.time, "monotonic", clock.monotonic),
                    mock.patch.object(lc.time, "sleep", clock.sleep),
                ):
                    mgr._wait_for_all_chamber_deployments(Path(tmp_str), {}, timeout_sec=4.0)
                self.assertEqual(len(expected_names), 9)
                self.assertEqual(
                    [dep for dep, _ in rollout_calls],
                    [f"deployment/{name}" for name in expected_names],
                )
                for _, rem in rollout_calls:
                    self.assertGreaterEqual(rem, 1.0)
                    self.assertLessEqual(rem, 30.0)
            finally:
                mgr.close()

    def test_wait_for_all_chamber_deployments_waits_for_extension_deployments(self) -> None:
        from chamber.constants import CHAMBER_DEPLOYMENTS

        def _dep_obj(name: str, *, ready: bool) -> dict[str, object]:
            replicas = 1 if ready else 0
            return {
                "metadata": {"name": name, "generation": 1},
                "spec": {"replicas": 1},
                "status": {
                    "observedGeneration": 1,
                    "replicas": 1,
                    "updatedReplicas": 1,
                    "availableReplicas": replicas,
                    "readyReplicas": replicas,
                },
            }

        with tempfile.TemporaryDirectory(prefix="kueue-opt-r4-ext-wait-") as tmp_str:
            ext = ChamberExtensionSpec(
                name="mock-ext",
                source_path=Path(tmp_str) / "extension.yaml",
                deployment_names=("mock-ext-controller",),
            )
            mgr = ChamberManager(
                chamber_namespace="kueue-optimizer-r4-ext-wait",
                apiserver_port=16568,
                kubeconfig_out=Path(tmp_str) / "kc",
                extensions=[ext],
            )
            core_names = [d.split("/", 1)[1] for d in CHAMBER_DEPLOYMENTS]
            try:
                # 1. All core deployments ready immediately, extension Deployment becomes ready on poll #3.
                clock = FakeClock()
                poll_calls = 0

                def fake_list_until_ready() -> dict[str, dict[str, object]]:
                    nonlocal poll_calls
                    poll_calls += 1
                    by_name = {name: _dep_obj(name, ready=True) for name in core_names}
                    by_name["mock-ext-controller"] = _dep_obj(
                        "mock-ext-controller",
                        ready=poll_calls >= 3,
                    )
                    return by_name

                rollout_calls: list[str] = []
                with (
                    mock.patch.object(mgr, "_list_host_deployments_by_name", side_effect=fake_list_until_ready),
                    mock.patch.object(mgr, "_maybe_recover_kueue_feature_gates"),
                    mock.patch.object(
                        mgr,
                        "_wait_rollout_status",
                        side_effect=lambda dep, **_kw: rollout_calls.append(dep),
                    ),
                    mock.patch.object(lc.time, "monotonic", clock.monotonic),
                    mock.patch.object(lc.time, "sleep", clock.sleep),
                ):
                    mgr._wait_for_all_chamber_deployments(Path(tmp_str), {}, timeout_sec=10.0)
                self.assertEqual(poll_calls, 3)
                self.assertEqual(rollout_calls, [])

                # 2. If extension Deployment stays unready until timeout, fallback checks it.
                timeout_clock = FakeClock()
                always_unready_ext = {name: _dep_obj(name, ready=True) for name in core_names}
                always_unready_ext["mock-ext-controller"] = _dep_obj("mock-ext-controller", ready=False)
                fallback_calls: list[tuple[str, float]] = []

                def fake_rollout_status(dep: str, *, timeout_sec: float = 30.0, **_kw: object) -> None:
                    fallback_calls.append((dep, timeout_sec))

                with (
                    mock.patch.object(mgr, "_list_host_deployments_by_name", return_value=always_unready_ext),
                    mock.patch.object(mgr, "_maybe_recover_kueue_feature_gates"),
                    mock.patch.object(mgr, "_wait_rollout_status", side_effect=fake_rollout_status),
                    mock.patch.object(lc.time, "monotonic", timeout_clock.monotonic),
                    mock.patch.object(lc.time, "sleep", timeout_clock.sleep),
                ):
                    mgr._wait_for_all_chamber_deployments(Path(tmp_str), {}, timeout_sec=4.0)
                self.assertEqual([dep for dep, _ in fallback_calls], ["deployment/mock-ext-controller"])
            finally:
                mgr.close()

    def test_ensure_pki_dir_backfills_token_csv_and_local_kubeconfig_forbids_adhoc_fallback(self) -> None:
        with tempfile.TemporaryDirectory(prefix="kueue-opt-r4-pki-") as tmp_str:
            pki_dir = Path(tmp_str) / "pki"
            pki_dir.mkdir()
            for key in PKI_REQUIRED_KEYS:
                (pki_dir / key).write_text("dummy", encoding="utf-8")
            self.assertFalse((pki_dir / "token.csv").exists())

            _, source = ensure_pki_dir("kueue-optimizer-r4-pki", pki_dir, prefer_cluster=False)
            self.assertEqual(source, "cached")
            self.assertTrue((pki_dir / "token.csv").is_file())
            self.assertIn("kwok-metrics-reader-token", (pki_dir / "token.csv").read_text(encoding="utf-8"))

            # chamber_common.py local-kubeconfig must refuse ad-hoc fallback when chamber secret is missing.
            not_found = subprocess.CompletedProcess(
                ["kubectl"],
                1,
                stdout="",
                stderr='Error from server (NotFound): secrets "kwok-pki" not found',
            )
            with (
                mock.patch("chamber.pki.subprocess.run", return_value=not_found),
                self.assertRaisesRegex(RuntimeError, "refusing to substitute untrusted ad-hoc PKI"),
            ):
                chamber_common._cli_main(
                    [
                        "local-kubeconfig",
                        "--namespace",
                        "kueue-optimizer-missing",
                        "--out",
                        str(Path(tmp_str) / "missing.kubeconfig"),
                    ]
                )

    def test_chamber_manager_atexit_uses_weakref_and_allows_gc(self) -> None:
        import gc
        import weakref

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-r4-gc")
        ref = weakref.ref(mgr)
        del mgr
        gc.collect()
        self.assertIsNone(ref())


class DeployChamberFastCancelTests(unittest.TestCase):
    """F2: deploy_chamber cancels sibling rollout waits immediately when any deployment fails."""

    def test_deploy_chamber_cancels_siblings_on_early_failure_with_and_without_cancel_event(self) -> None:
        import threading

        for use_external_cancel in (False, True):
            with self.subTest(use_external_cancel=use_external_cancel):
                with tempfile.TemporaryDirectory(prefix="kueue-opt-f2-") as tmp_str:
                    mgr = ChamberManager(
                        chamber_namespace="kueue-optimizer-f2",
                        apiserver_port=16560,
                        kubeconfig_out=Path(tmp_str) / "kc",
                    )
                    release_siblings = threading.Event()
                    sibling_polls = 0
                    poll_lock = threading.Lock()
                    seen_blocking_rollout = False

                    def fake_host_kubectl(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                        nonlocal sibling_polls, seen_blocking_rollout
                        if args[:2] == ["get", "namespace"]:
                            return subprocess.CompletedProcess(args, 1, stdout="", stderr="NotFound")
                        if args[:3] == ["get", "svc", "-A"]:
                            return subprocess.CompletedProcess(args, 0, stdout='{"items":[]}', stderr="")
                        if args[0] == "apply":
                            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
                        if args[2:4] == ["rollout", "status"] and "--timeout=300s" in args:
                            seen_blocking_rollout = True
                            if args[-1] == "deployment/kwok-etcd":
                                raise RuntimeError("etcd failed fast")
                            release_siblings.wait(timeout=0.5)
                            return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
                        if args[2:4] == ["get", "deployments"]:
                            with poll_lock:
                                sibling_polls += 1
                            raise RuntimeError("etcd failed fast")
                        if args[2:4] == ["get", "deployment"]:
                            dep_name = args[4]
                            if dep_name == "kwok-etcd":
                                raise RuntimeError("etcd failed fast")
                            with poll_lock:
                                sibling_polls += 1
                            not_ready = json.dumps(
                                {"metadata": {"generation": 1}, "spec": {"replicas": 1}, "status": {"readyReplicas": 0}}
                            )
                            return subprocess.CompletedProcess(args, 0, stdout=not_ready, stderr="")
                        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

                    ext_cancel = threading.Event() if use_external_cancel else None
                    safety_timer = threading.Timer(0.5, ext_cancel.set) if ext_cancel is not None else None
                    if safety_timer is not None:
                        safety_timer.start()
                    try:
                        with (
                            mock.patch.object(mgr, "ensure_pki", return_value=Path(tmp_str)),
                            mock.patch.object(mgr, "prepare_tmp_deploy_dir", return_value=Path(tmp_str)),
                            mock.patch.object(mgr, "host_kubectl", side_effect=fake_host_kubectl),
                            redirect_stdout(io.StringIO()),
                        ):
                            t0 = time.monotonic()
                            with self.assertRaisesRegex(RuntimeError, "etcd failed fast"):
                                mgr.deploy_chamber(cancel_event=ext_cancel)
                            elapsed = time.monotonic() - t0
                        self.assertFalse(seen_blocking_rollout, "deploy_chamber used non-cancellable rollout status")
                        self.assertLess(elapsed, 0.4, f"sibling waits did not cancel promptly ({elapsed:.2f}s)")
                        if ext_cancel is not None:
                            self.assertFalse(ext_cancel.is_set())
                    finally:
                        if safety_timer is not None:
                            safety_timer.cancel()
                        release_siblings.set()
                        mgr.close()


class HttpsConnectionCleanupTests(unittest.TestCase):
    """F3: ChamberManager.close() closes cached keep-alive HTTPSConnection sockets across threads."""

    def test_close_closes_cached_https_connections_across_threads(self) -> None:
        import http.client
        import threading

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-conn-close", apiserver_port=16561)
        orig_https_cls = http.client.HTTPSConnection
        created_conns: list[mock.Mock] = []

        def _fake_https_conn(*_args: object, **_kwargs: object) -> mock.Mock:
            c = mock.Mock(spec=orig_https_cls)
            c.sock = None
            created_conns.append(c)
            return c

        try:
            with (
                mock.patch.object(mgr, "_get_ssl_ctx", return_value=mock.Mock()),
                mock.patch("chamber.k8s_client.http.client.HTTPSConnection", side_effect=_fake_https_conn),
            ):
                c_main = mgr._get_https_conn()
                worker_conns: list[object] = []

                def _worker() -> None:
                    worker_conns.append(mgr._get_https_conn())

                t = threading.Thread(target=_worker)
                t.start()
                t.join(timeout=2.0)

            self.assertEqual(len(created_conns), 2)
            self.assertIs(c_main, created_conns[0])
            self.assertEqual(len(worker_conns), 1)
            mgr.close()
            for conn in created_conns:
                conn.close.assert_called_once()
        finally:
            mgr.close()


class ChamberPackageReexportTests(unittest.TestCase):
    """F9: chamber/__init__.py and chamber_common.__all__ re-export all public chamber submodule symbols."""

    def test_chamber_init_and_chamber_common_reexport_all_public_symbols(self) -> None:
        import ast
        import chamber

        pkg_dir = SCRIPT_DIR / "chamber"
        expected_symbols: set[str] = set()
        for py in sorted(pkg_dir.glob("*.py")):
            if py.name in ("__init__.py", "upstream_manifests.py"):
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"))
            for node in tree.body:
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    if not node.name.startswith("_"):
                        expected_symbols.add(node.name)
                elif isinstance(node, ast.Assign):
                    for t in node.targets:
                        if isinstance(t, ast.Name) and not t.id.startswith("_"):
                            expected_symbols.add(t.id)
                elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                    if not node.target.id.startswith("_"):
                        expected_symbols.add(node.target.id)

        init_all = set(chamber.__all__)
        self.assertEqual(sorted(expected_symbols - init_all), [], "chamber.__init__ is missing public exports")
        self.assertEqual(sorted(init_all - expected_symbols), [], "chamber.__all__ has unexpected/stale exports")
        for sym in expected_symbols:
            self.assertTrue(hasattr(chamber, sym), f"chamber missing attribute {sym}")
            self.assertTrue(hasattr(chamber_common, sym), f"chamber_common missing attribute {sym}")
        self.assertEqual(set(chamber_common.__all__), init_all)


if __name__ == "__main__":
    unittest.main()
