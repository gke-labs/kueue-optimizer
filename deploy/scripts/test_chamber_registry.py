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

"""Unit tests for per-chamber in-memory OCI registry plumbing in chamber_common.py & chamber_registry.py."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber_common import (
    DEFAULT_APISERVER_PORT,
    DEFAULT_REGISTRY_BASE_PORT,
    NODEPORT_MAX,
    NODEPORT_MIN,
    ChamberManager,
    compute_registry_port,
    parse_image_ref,
)


class PerChamberRegistryUnitTests(unittest.TestCase):
    def test_compute_registry_port_defaults_and_offsets(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("LOCAL_REGISTRY_PORT", None)
            self.assertEqual(compute_registry_port(DEFAULT_APISERVER_PORT), DEFAULT_REGISTRY_BASE_PORT)
            self.assertEqual(compute_registry_port(16401), 30458)
            self.assertEqual(compute_registry_port(16430), 30487)
            self.assertEqual(compute_registry_port(16499), 30556)
            wrapped = compute_registry_port(60000)
            self.assertGreaterEqual(wrapped, NODEPORT_MIN)
            self.assertLessEqual(wrapped, NODEPORT_MAX)

    def test_compute_registry_port_explicit_and_validation(self) -> None:
        self.assertEqual(compute_registry_port(16443, explicit_registry_port=31234), 31234)
        with self.assertRaises(ValueError):
            compute_registry_port(16443, explicit_registry_port=29999)
        with self.assertRaises(ValueError):
            compute_registry_port(16443, explicit_registry_port=32768)

    def test_parse_image_ref_variants(self) -> None:
        self.assertEqual(parse_image_ref("kueue-dev"), ("", "kueue-dev", "latest"))
        self.assertEqual(parse_image_ref("my-local-kueue:v2"), ("", "my-local-kueue", "v2"))
        self.assertEqual(
            parse_image_ref("localhost:30500/kueue:adhoc"),
            ("localhost:30500", "kueue", "adhoc"),
        )
        self.assertEqual(
            parse_image_ref("localhost:30556/kueue:eval@sha256:abcdef012345"),
            ("localhost:30556", "kueue", "sha256:abcdef012345"),
        )
        self.assertEqual(
            parse_image_ref("us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main"),
            ("us-central1-docker.pkg.dev", "k8s-staging-images/kueue/kueue", "main"),
        )

    def test_resolve_cluster_registry_port_avoids_collisions_and_reuses_own(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-b", apiserver_port=16443)
        try:
            fake_svcs = {
                "items": [
                    {
                        "metadata": {"namespace": "kueue-optimizer-chamber-a", "name": "kwok-registry"},
                        "spec": {"ports": [{"port": 5000, "nodePort": 30500}]},
                    }
                ]
            }
            fake_proc = subprocess.CompletedProcess(
                args=["kubectl"], returncode=0, stdout=json.dumps(fake_svcs), stderr=""
            )
            with mock.patch.object(mgr, "host_kubectl", return_value=fake_proc):
                chosen = mgr._resolve_cluster_registry_port(check_cluster=True)
                self.assertEqual(chosen, 30501)
                self.assertEqual(mgr.registry_port, 30501)

            # Now simulate kueue-optimizer-chamber-b already owning NodePort 30555 -> idempotent reuse
            fake_svcs["items"].append(
                {
                    "metadata": {"namespace": "kueue-optimizer-chamber-b", "name": "kwok-registry"},
                    "spec": {"ports": [{"port": 5000, "nodePort": 30555}]},
                }
            )
            fake_proc_own = subprocess.CompletedProcess(
                args=["kubectl"], returncode=0, stdout=json.dumps(fake_svcs), stderr=""
            )
            with mock.patch.object(mgr, "host_kubectl", return_value=fake_proc_own):
                reused = mgr._resolve_cluster_registry_port(check_cluster=True)
                self.assertEqual(reused, 30555)
        finally:
            mgr.close()

    def test_kustomize_renders_custom_registry_port_memory_and_kueue_image(self) -> None:
        custom_img = "localhost:30612/kueue:jit-test@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        mgr = ChamberManager(
            chamber_namespace="kueue-optimizer-chamber-unit",
            apiserver_port=16555,
            registry_port=30612,
            registry_memory_limit="8Gi",
            kueue_image=custom_img,
        )
        try:
            base_dst = mgr.prepare_tmp_deploy_dir(prefer_cluster_pki=False, check_cluster_ports=False)
            res = subprocess.run(
                ["kubectl", "--kubeconfig=/dev/null", "kustomize", str(base_dst)],
                check=True,
                text=True,
                capture_output=True,
            )
            rendered = res.stdout
            reg_patched = (base_dst / "registry.yaml").read_text(encoding="utf-8")
            self.assertIn("nodePort: 30612", rendered)
            self.assertIn("sizeLimit: 8Gi", rendered)
            self.assertIn("memory: 8Gi", rendered)
            self.assertIn("memory: 691Mi", reg_patched)
            self.assertNotIn("11059Mi", reg_patched)
            self.assertIn(f"image: {custom_img}", rendered)
            self.assertIn("imagePullPolicy: Always", rendered)
        finally:
            mgr.close()

    def test_ensure_registry_connection_rejects_toctou_foreign_listener_and_surfaces_stderr(self) -> None:
        import io

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-reg-toctou", apiserver_port=16556)
        mgr._registry_port_resolved = True
        try:
            # Foreign registry answers 200 OK on localhost while kubectl port-forward fails to bind
            # and never emits "Forwarding from" -> must NOT probe or adopt foreign registry, and must surface stderr.
            toctou_proc = mock.Mock()
            toctou_proc.poll.return_value = None
            toctou_proc.stdout = io.BytesIO(b"")
            toctou_proc.stderr = io.BytesIO(b"Unable to listen on port 30613: bind: address already in use\n")
            probe_calls: list[int] = []

            def spy_probe(port: int | None = None, timeout: float = 1.5) -> bool:
                probe_calls.append(int(port or mgr.registry_port))
                return True

            mono_vals = iter([0.0, 0.1, 2.0])
            with (
                mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                mock.patch("chamber.registry._wait_localhost_port_free", return_value=True),
                mock.patch.object(mgr, "_probe_registry_ready", side_effect=spy_probe),
                mock.patch("chamber.registry.subprocess.Popen", return_value=toctou_proc) as m_popen,
                mock.patch("chamber.registry.time.monotonic", side_effect=lambda: next(mono_vals, 5.0)),
                mock.patch("chamber.registry.time.sleep"),
            ):
                with self.assertRaisesRegex(RuntimeError, "address already in use"):
                    mgr.ensure_registry_connection(timeout_sec=1.0)
            m_popen.assert_called_once()
            self.assertEqual(probe_calls, [])
            toctou_proc.terminate.assert_called_once()
            toctou_proc.wait.assert_called()
            self.assertIsNone(mgr._registry_pf_proc)
        finally:
            mgr.close()

    def test_ensure_registry_connection_reaps_early_exit_proc_before_retry(self) -> None:
        import io

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-chamber-reg-reap", apiserver_port=16557)
        mgr._registry_port_resolved = True
        try:
            dead_proc = mock.Mock()
            dead_proc.poll.return_value = 1
            dead_proc.stdout = io.BytesIO(b"")
            dead_proc.stderr = io.BytesIO(b"transient error\n")
            live_proc = mock.Mock()
            live_proc.poll.return_value = None
            live_proc.stdout = io.BytesIO(f"Forwarding from 127.0.0.1:{mgr.registry_port} -> 5000\n".encode("utf-8"))
            live_proc.stderr = io.BytesIO(b"")
            with (
                mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                mock.patch("chamber.registry._wait_localhost_port_free", return_value=True),
                mock.patch.object(mgr, "_probe_registry_ready", return_value=True),
                mock.patch("chamber.registry.subprocess.Popen", side_effect=[dead_proc, live_proc]) as m_popen,
                mock.patch("chamber.registry.time.sleep"),
            ):
                endpoint = mgr.ensure_registry_connection(timeout_sec=5.0)
            self.assertEqual(endpoint, f"localhost:{mgr.registry_port}")
            self.assertEqual(m_popen.call_count, 2)
            dead_proc.wait.assert_called_once()
            self.assertIs(mgr._registry_pf_proc, live_proc)
        finally:
            mgr._registry_pf_proc = None
            mgr.close()

    def test_ensure_registry_connection_passes_probe_deadline_and_clamps_bind_timeout(self) -> None:
        mgr = ChamberManager(chamber_namespace="kueue-optimizer-reg-deadline", registry_port=30560)
        mgr._registry_port_resolved = True
        seen_kwargs: list[dict[str, object]] = []

        def fake_spawn(**kwargs: object) -> tuple[object, int | None, str]:
            seen_kwargs.append(kwargs)
            return None, None, "err"

        mono_vals = iter([10.0, 10.1, 10.1, 11.5])
        try:
            with (
                mock.patch.object(mgr, "_pkill_chamber_port_forward", return_value=False),
                mock.patch("chamber.registry._wait_localhost_port_free", return_value=True),
                mock.patch.object(mgr, "_probe_registry_ready", return_value=False),
                mock.patch.object(mgr, "_spawn_and_probe_port_forward", side_effect=fake_spawn),
                mock.patch("chamber.registry.time.monotonic", side_effect=lambda: next(mono_vals, 20.0)),
                mock.patch("chamber.registry.time.sleep"),
            ):
                with self.assertRaises(RuntimeError):
                    mgr.ensure_registry_connection(timeout_sec=1.2)
            self.assertEqual(len(seen_kwargs), 1)
            self.assertAlmostEqual(float(seen_kwargs[0]["probe_deadline"]), 11.2, places=6)  # type: ignore[arg-type]
            self.assertAlmostEqual(float(seen_kwargs[0]["bind_timeout_sec"]), 1.1, places=6)  # type: ignore[arg-type]
        finally:
            mgr.close()

    def test_patch_kustomize_kueue_image_handles_reordered_fields_and_images_override(self) -> None:
        import tempfile
        import yaml
        from chamber.manifests import patch_kustomize_kueue_image

        with tempfile.TemporaryDirectory(prefix="kueue-opt-f4-") as td:
            base_dst = Path(td)
            (base_dst / "kueue.yaml").write_text(
                "apiVersion: apps/v1\n"
                "kind: Deployment\n"
                "metadata:\n"
                "  name: kueue-controller-manager\n"
                "spec:\n"
                "  template:\n"
                "    spec:\n"
                "      containers:\n"
                "      - name: manager\n"
                "        image: us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue:main\n"
                "        command: ['/manager']\n",
                encoding="utf-8",
            )
            (base_dst / "kustomization.yaml").write_text(
                "apiVersion: kustomize.config.k8s.io/v1beta1\n"
                "kind: Kustomization\n"
                "resources:\n"
                "- kueue.yaml\n"
                "images:\n"
                "- name: us-central1-docker.pkg.dev/k8s-staging-images/kueue/kueue\n"
                "  digest: sha256:deadbeef\n"
                "  newName: example.io/other/kueue\n",
                encoding="utf-8",
            )
            custom = "localhost:30500/kueue:custom@sha256:0123456789abcdef"
            patch_kustomize_kueue_image(base_dst, custom)

            dep = yaml.safe_load((base_dst / "kueue.yaml").read_text(encoding="utf-8"))
            mgr_c = dep["spec"]["template"]["spec"]["containers"][0]
            self.assertEqual(mgr_c["image"], custom)
            self.assertEqual(mgr_c["imagePullPolicy"], "Always")

            kust = yaml.safe_load((base_dst / "kustomization.yaml").read_text(encoding="utf-8"))
            self.assertNotIn("images", kust)

    def test_patch_registry_manifest_sets_missing_sizelimit_and_limits_structurally(self) -> None:
        import tempfile
        import yaml
        from chamber.manifests import patch_registry_manifest

        with tempfile.TemporaryDirectory(prefix="kueue-opt-f6-") as td:
            base_dst = Path(td)
            (base_dst / "registry.yaml").write_text(
                "apiVersion: v1\n"
                "kind: Service\n"
                "metadata:\n"
                "  name: kwok-registry\n"
                "spec:\n"
                "  type: NodePort\n"
                "  ports:\n"
                "  - name: http\n"
                "    port: 5000\n"
                "    nodePort: 30500\n"
                "---\n"
                "apiVersion: apps/v1\n"
                "kind: Deployment\n"
                "metadata:\n"
                "  name: kwok-registry\n"
                "spec:\n"
                "  template:\n"
                "    spec:\n"
                "      containers:\n"
                "      - name: registry\n"
                "        resources:\n"
                "          requests:\n"
                "            cpu: 270m\n"
                "            memory: 691Mi\n"
                "          limits:\n"
                "            cpu: 2700m\n"
                "      volumes:\n"
                "      - name: storage\n"
                "        emptyDir:\n"
                "          medium: Memory\n",
                encoding="utf-8",
            )
            patch_registry_manifest(base_dst, 30619, "256Mi")
            docs = [d for d in yaml.safe_load_all((base_dst / "registry.yaml").read_text(encoding="utf-8")) if d]
            svc, dep = docs
            self.assertEqual(svc["spec"]["ports"][0]["nodePort"], 30619)
            pod_spec = dep["spec"]["template"]["spec"]
            res = pod_spec["containers"][0]["resources"]
            self.assertEqual(res["limits"]["memory"], "256Mi")
            self.assertEqual(res["requests"]["memory"], "256Mi")
            self.assertEqual(pod_spec["volumes"][0]["emptyDir"]["sizeLimit"], "256Mi")

    def test_stage_registry_only_applies_small_resource_profile_and_clamps_memory_limit(self) -> None:
        import io
        from contextlib import redirect_stdout
        import yaml

        mgr = ChamberManager(
            chamber_namespace="kueue-optimizer-stage-small",
            apiserver_port=16558,
            registry_memory_limit="32Mi",
            resource_profile="small",
        )
        applied_docs: list[dict[str, object]] = []
        try:
            def fake_host_kubectl(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                if args[:2] == ["get", "namespace"]:
                    return subprocess.CompletedProcess(args, 1, stdout="", stderr="NotFound")
                if args[:3] == ["get", "svc", "-A"]:
                    return subprocess.CompletedProcess(args, 0, stdout='{"items":[]}', stderr="")
                if args[0] == "apply" and "-k" in args:
                    k_dir = Path(args[args.index("-k") + 1])
                    reg_docs = [
                        d for d in yaml.safe_load_all((k_dir / "registry.yaml").read_text(encoding="utf-8")) if d
                    ]
                    applied_docs.extend(reg_docs)
                return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

            with (
                mock.patch.object(mgr, "host_kubectl", side_effect=fake_host_kubectl),
                mock.patch.object(mgr, "ensure_registry_connection", return_value=f"localhost:{mgr.registry_port}"),
                redirect_stdout(io.StringIO()),
            ):
                endpoint = mgr.stage_registry_only()
            self.assertEqual(endpoint, f"localhost:{mgr.registry_port}")
            dep = next(d for d in applied_docs if d.get("kind") == "Deployment")
            res = dep["spec"]["template"]["spec"]["containers"][0]["resources"]  # type: ignore[index]
            self.assertEqual(res["requests"], {"cpu": "25m", "memory": "32Mi"})
            self.assertEqual(res["limits"]["memory"], "32Mi")
        finally:
            mgr.close()

    def test_cmd_delete_by_digest_connects_registry_and_resolves_port_first(self) -> None:
        import io
        from contextlib import redirect_stdout
        import chamber_registry

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-del-digest", apiserver_port=16443)
        seen_urls: list[tuple[str, str]] = []
        try:
            def _connect(timeout_sec: float = 45.0) -> str:
                mgr.registry_port = 31234
                return "localhost:31234"

            class _FakeResp:
                def read(self) -> bytes:
                    return b""

                def __enter__(self) -> _FakeResp:
                    return self

                def __exit__(self, *_a: object) -> bool:
                    return False

            fake_opener = mock.Mock()
            fake_opener.open.side_effect = lambda req, timeout=15.0: (
                seen_urls.append((req.get_method(), req.full_url)) or _FakeResp()
            )
            with (
                mock.patch.object(mgr, "ensure_registry_connection", side_effect=_connect) as m_conn,
                mock.patch.object(chamber_registry.urllib.request, "build_opener", return_value=fake_opener),
                redirect_stdout(io.StringIO()),
            ):
                rc = chamber_registry._cmd_delete(
                    mgr,
                    "kueue@sha256:abcdef0123456789",
                    run_gc=False,
                )
            self.assertEqual(rc, 0)
            m_conn.assert_called_once_with(timeout_sec=30.0)
            self.assertEqual(
                seen_urls,
                [("DELETE", "http://127.0.0.1:31234/v2/kueue/manifests/sha256:abcdef0123456789")],
            )
        finally:
            mgr.close()

    def test_registry_port_forward_binds_loopback_address(self) -> None:
        import io
        from contextlib import redirect_stdout
        import chamber_registry

        seen_cmds: list[list[str]] = []
        with (
            mock.patch.object(ChamberManager, "_resolve_cluster_registry_port", return_value=30512),
            mock.patch.object(
                chamber_registry.subprocess,
                "run",
                side_effect=lambda cmd, **_kw: (
                    seen_cmds.append(list(cmd)) or subprocess.CompletedProcess(cmd, 0)
                ),
            ),
            redirect_stdout(io.StringIO()),
        ):
            rc = chamber_registry.main(
                ["port-forward", "--namespace", "kueue-optimizer-pf-test", "--registry-port", "30512"]
            )
        self.assertEqual(rc, 0)
        self.assertEqual(len(seen_cmds), 1)
        self.assertIn("--address", seen_cmds[0])
        self.assertIn("127.0.0.1", seen_cmds[0])

    def test_push_and_build_clean_up_ephemeral_local_docker_tags_on_success_and_error(self) -> None:
        import io
        import tempfile
        from contextlib import redirect_stdout

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-tag-clean", registry_port=30621)
        mgr._registry_port_resolved = True
        try:
            # 1. push_image_to_chamber_registry removes ephemeral tag even when docker push fails.
            cmds_err: list[list[str]] = []

            def _fail_push(cmd: list[str], **_kw: object) -> subprocess.CompletedProcess[str]:
                cmds_err.append(list(cmd))
                if cmd[:2] == ["docker", "push"]:
                    raise subprocess.CalledProcessError(1, cmd)
                return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

            with (
                mock.patch("chamber.registry.ensure_docker_available"),
                mock.patch("chamber.registry.docker_image_exists_locally", return_value=True),
                mock.patch.object(mgr, "_ensure_registry_staged_or_connected"),
                mock.patch("chamber.registry.subprocess.run", side_effect=_fail_push),
                redirect_stdout(io.StringIO()),
            ):
                with self.assertRaises(subprocess.CalledProcessError):
                    mgr.push_image_to_chamber_registry("my-kueue:dev", repo="kueue", tag="adhoc")
            self.assertIn(["docker", "tag", "my-kueue:dev", "localhost:30621/kueue:adhoc"], cmds_err)
            self.assertIn(["docker", "rmi", "localhost:30621/kueue:adhoc"], cmds_err)

            # 2. build_and_push_kueue_image removes ephemeral local build tag after push.
            cmds_build: list[list[str]] = []
            with tempfile.TemporaryDirectory() as td:
                (Path(td) / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
                with (
                    mock.patch("chamber.registry.ensure_docker_available"),
                    mock.patch.object(mgr, "_ensure_registry_staged_or_connected"),
                    mock.patch.object(
                        mgr,
                        "push_image_to_chamber_registry",
                        return_value=("localhost:30621/kueue:adhoc", "sha256:abc"),
                    ),
                    mock.patch(
                        "chamber.registry.subprocess.run",
                        side_effect=lambda cmd, **_kw: (
                            cmds_build.append(list(cmd)) or subprocess.CompletedProcess(cmd, 0)
                        ),
                    ),
                    redirect_stdout(io.StringIO()),
                ):
                    ref, dig = mgr.build_and_push_kueue_image(td, tag="adhoc")
                self.assertEqual((ref, dig), ("localhost:30621/kueue:adhoc", "sha256:abc"))
            self.assertIn(["docker", "rmi", "localhost:30621/kueue:adhoc"], cmds_build)
        finally:
            mgr.close()

    def test_resolve_cluster_registry_port_warns_on_kubectl_error(self) -> None:
        import io
        from contextlib import redirect_stderr

        mgr = ChamberManager(chamber_namespace="kueue-optimizer-rbac-warn", registry_port=30622)
        try:
            err_proc = subprocess.CompletedProcess(["kubectl"], 1, stdout="", stderr="Error from server (Forbidden)\n")
            err_buf = io.StringIO()
            with (
                mock.patch.object(mgr, "host_kubectl", return_value=err_proc),
                redirect_stderr(err_buf),
            ):
                port = mgr._resolve_cluster_registry_port(check_cluster=True)
            self.assertEqual(port, 30622)
            self.assertIn("WARN:", err_buf.getvalue())
            self.assertIn("Forbidden", err_buf.getvalue())
        finally:
            mgr.close()


if __name__ == "__main__":
    unittest.main()
