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

"""Unit tests for ChamberExtension loading, AdmissionCheck policy, PKI/Prometheus injection, and dry-run."""

from __future__ import annotations

import base64
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from chamber_common import (
    ROOT_DIR,
    AdmissionCheckAttachRule,
    ChamberManager,
    ExtensionAdmissionCheckPolicy,
    collect_extension_pki_sans,
    docs_to_pretty_yaml,
    ensure_pki_dir,
    load_chamber_extension,
    load_chamber_extensions,
    merge_admission_check_policies,
    parse_extension_image_override,
    patch_prometheus_extension_scrapes,
    render_extension_bootstrap_yaml,
    render_extension_host_manifests,
    substitute_ca_bundle_in_docs,
)
from runner.loader import load_scenario_bundle
from runner.replay import _cq_applicable_admission_checks, _stamp_initial_workloads_for_bootstrap
from runner.validation import _prepare_kueue_or_ns_doc, attach_cq_admission_checks
import testrunner


def _write_yaml(path: Path, docs: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(docs_to_pretty_yaml(docs), encoding="utf-8")
    return path


def _make_sample_extension_dir(
    root: Path,
    *,
    name: str = "demo-ext",
    dep_name: str = "demo-controller",
    ac_name: str = "demo-ac",
    with_webhook: bool = False,
) -> Path:
    ext_dir = root / name
    _write_yaml(
        ext_dir / "crds" / "crd.yaml",
        [
            {
                "apiVersion": "apiextensions.k8s.io/v1",
                "kind": "CustomResourceDefinition",
                "metadata": {"name": "tickets.example.io"},
                "spec": {
                    "group": "example.io",
                    "names": {"kind": "Ticket", "plural": "tickets"},
                    "scope": "Namespaced",
                    "versions": [{"name": "v1alpha1", "served": True, "storage": True}],
                },
            }
        ],
    )
    virt_docs: list[dict[str, object]] = [
        {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "AdmissionCheck",
            "metadata": {"name": ac_name},
            "spec": {"controllerName": "example.io/ac-controller"},
        }
    ]
    if with_webhook:
        virt_docs.append(
            {
                "apiVersion": "admissionregistration.k8s.io/v1",
                "kind": "ValidatingWebhookConfiguration",
                "metadata": {"name": "demo-ext-webhook"},
                "webhooks": [
                    {
                        "name": "vdemo.example.io",
                        "clientConfig": {
                            "service": {
                                "name": "ext-webhook-svc",
                                "namespace": "ext-system",
                                "path": "/validate",
                                "port": 9443,
                            },
                            "caBundle": "__KWOK_CA_BUNDLE__",
                        },
                    }
                ],
            }
        )
    _write_yaml(ext_dir / "manifests" / "ac.yaml", virt_docs)
    _write_yaml(
        ext_dir / "deploy" / "manager.yaml",
        [
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": f"{dep_name}-metrics", "namespace": "original-ns"},
                "spec": {"ports": [{"name": "metrics", "port": 8080, "targetPort": 8080}]},
            },
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": dep_name, "namespace": "original-ns"},
                "spec": {
                    "replicas": 1,
                    "selector": {"matchLabels": {"app": dep_name}},
                    "template": {
                        "metadata": {"labels": {"app": dep_name}},
                        "spec": {
                            "serviceAccountName": "should-be-stripped",
                            "containers": [
                                {
                                    "name": "manager",
                                    "image": "ghcr.io/example/controller:v1",
                                }
                            ],
                        },
                    },
                },
            },
        ],
    )
    _write_yaml(
        ext_dir / "extension.yaml",
        [
            {
                "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                "kind": "ChamberExtension",
                "metadata": {"name": name},
                "spec": {
                    "crds": ["crds/crd.yaml"],
                    "manifests": ["manifests/ac.yaml"],
                    "deployments": ["deploy/manager.yaml"],
                    "admissionChecks": {
                        "preserveControllers": ["example.io/ac-controller"],
                        "attachToClusterQueues": [{"name": ac_name}],
                    },
                    "metrics": [
                        {
                            "service": f"{dep_name}-metrics",
                            "port": 8080,
                            "scheme": "https",
                            "authToken": True,
                        }
                    ],
                },
            }
        ],
    )
    return ext_dir


class ChamberExtensionLoadingAndValidationTests(unittest.TestCase):
    def test_load_mock_example_extension_directory(self) -> None:
        ext_dir = ROOT_DIR / "examples" / "extensions" / "mock-admission-check"
        ext = load_chamber_extension(ext_dir)
        self.assertEqual(ext.name, "mock-admission-check")
        self.assertEqual(ext.crd_names, ("mocktickets.mock.kueue-optimizer.gke.io",))
        self.assertEqual(ext.admission_check_names, ("mock-admission-check",))
        self.assertEqual(ext.deployment_names, ("mock-admission-check-controller",))
        self.assertEqual(ext.service_names, ("mock-admission-check-metrics",))
        self.assertEqual(
            ext.admission_check_policy.preserve_controllers,
            frozenset({"mock-ac.kueue-optimizer.gke.io/controller"}),
        )
        self.assertEqual(len(ext.admission_check_policy.attach_rules), 1)
        self.assertEqual(ext.admission_check_policy.attach_rules[0].name, "mock-admission-check")

    def test_rejects_unknown_keys_and_disallowed_host_rbac_kinds(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            _write_yaml(
                tmp_dir / "bad_unknown.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "bad-ext"},
                        "spec": {"unknownField": 123},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "unknown spec key"):
                load_chamber_extension(tmp_dir / "bad_unknown.yaml")

            _write_yaml(
                tmp_dir / "rbac.yaml",
                [
                    {
                        "apiVersion": "rbac.authorization.k8s.io/v1",
                        "kind": "ClusterRoleBinding",
                        "metadata": {"name": "bad-crb"},
                        "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "x"},
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "bad_rbac_ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "bad-rbac"},
                        "spec": {"deployments": ["rbac.yaml"]},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "Secret/kwok-pki"):
                load_chamber_extension(tmp_dir / "bad_rbac_ext.yaml")

    def test_rejects_core_and_cross_extension_resource_collisions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            _write_yaml(
                tmp_dir / "core_dep.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "kueue-controller-manager"},
                        "spec": {"template": {"spec": {"containers": [{"name": "m", "image": "img:v1"}]}}},
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "core_ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "core-collide"},
                        "spec": {"deployments": ["core_dep.yaml"]},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "collides with core chamber resource name"):
                load_chamber_extension(tmp_dir / "core_ext.yaml")

            ext_a = _make_sample_extension_dir(tmp_dir, name="ext-a", dep_name="shared-dep")
            ext_b = _make_sample_extension_dir(tmp_dir, name="ext-b", dep_name="shared-dep")
            with self.assertRaisesRegex(ValueError, "collides with extension"):
                load_chamber_extensions([ext_a, ext_b])

    def test_extension_image_override_parsing_matching_and_disambiguation(self) -> None:
        ov = parse_extension_image_override("ext-a:dep-a/sidecar=localhost/sidecar:dev")
        self.assertEqual(ov.extension_name, "ext-a")
        self.assertEqual(ov.deployment_name, "dep-a")
        self.assertEqual(ov.container_name, "sidecar")
        self.assertEqual(ov.image, "localhost/sidecar:dev")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            ext_a = _make_sample_extension_dir(tmp_dir, name="ext-a", dep_name="ctrl-a")
            exts = load_chamber_extensions([ext_a], image_overrides=["ctrl-a=my-local:dev"])
            ctr = next(d for d in exts[0].host_docs if d["kind"] == "Deployment")["spec"]["template"]["spec"][
                "containers"
            ][0]
            self.assertEqual(ctr["image"], "my-local:dev")
            self.assertEqual(exts[0].overridden_containers, frozenset({("ctrl-a", "manager")}))

            with self.assertRaisesRegex(ValueError, "matched no extension container"):
                load_chamber_extensions([ext_a], image_overrides=["missing-dep=img:v2"])

            _write_yaml(
                tmp_dir / "multi_ctr.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "multi-dep"},
                        "spec": {
                            "template": {
                                "spec": {
                                    "containers": [
                                        {"name": "c1", "image": "a:1"},
                                        {"name": "c2", "image": "b:1"},
                                    ]
                                }
                            }
                        },
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "multi_ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "multi-ext"},
                        "spec": {"deployments": ["multi_ctr.yaml"]},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "ambiguous"):
                load_chamber_extensions([tmp_dir / "multi_ext.yaml"], image_overrides=["multi-dep=new:1"])

            resolved = load_chamber_extensions(
                [tmp_dir / "multi_ext.yaml"],
                image_overrides=["multi-dep/c2=new:1"],
            )
            ctrs = resolved[0].host_docs[0]["spec"]["template"]["spec"]["containers"]
            self.assertEqual(ctrs[0]["image"], "a:1")
            self.assertEqual(ctrs[1]["image"], "new:1")


class ChamberExtensionManifestPkiPrometheusAndRegistryTests(unittest.TestCase):
    def test_host_manifest_rendering_prometheus_pki_and_ca_substitution(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            ext_dir = _make_sample_extension_dir(tmp_dir, with_webhook=True)
            ext = load_chamber_extension(ext_dir)

            sans = collect_extension_pki_sans([ext], "kueue-optimizer-chamber-99")
            self.assertIn("demo-controller-metrics.kueue-optimizer-chamber-99.svc", sans)
            self.assertIn("ext-webhook-svc.ext-system.svc.cluster.local", sans)

            pki_dir = tmp_dir / "pki"
            with mock.patch("chamber.pki.fetch_pki_from_cluster", return_value=False):
                ensure_pki_dir("kueue-optimizer-chamber-99", pki_dir, prefer_cluster=False, extra_sans=sans)
            cert_txt = subprocess.run(
                ["openssl", "x509", "-in", str(pki_dir / "admin.crt"), "-noout", "-text"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            self.assertIn("DNS:demo-controller-metrics.kueue-optimizer-chamber-99.svc", cert_txt)
            self.assertIn("DNS:ext-webhook-svc.ext-system.svc.cluster.local", cert_txt)

            ca_pem = (pki_dir / "ca.crt").read_bytes()
            patched_virt = substitute_ca_bundle_in_docs(ext.manifest_docs, ca_pem)
            ca_b64 = base64.b64encode(ca_pem).decode("ascii")
            self.assertEqual(patched_virt[1]["webhooks"][0]["clientConfig"]["caBundle"], ca_b64)

            rendered_host = render_extension_host_manifests(
                ext,
                resolved_images={"ghcr.io/example/controller:v1": "localhost:30500/controller:adhoc@sha256:abc"},
            )
            dep = next(d for d in rendered_host if d["kind"] == "Deployment")
            pod_spec = dep["spec"]["template"]["spec"]
            self.assertFalse(pod_spec["automountServiceAccountToken"])
            self.assertNotIn("serviceAccountName", pod_spec)
            self.assertEqual(
                [c["name"] for c in pod_spec["initContainers"]],
                ["apply-ext-crds", "wait-ext-crds"],
            )
            for ic in pod_spec["initContainers"]:
                self.assertEqual(ic["securityContext"]["runAsUser"], 65532)
                self.assertEqual(ic["securityContext"]["runAsGroup"], 65532)
                self.assertEqual(ic["securityContext"]["seccompProfile"], {"type": "RuntimeDefault"})
            ctr = pod_spec["containers"][0]
            self.assertEqual(ctr["image"], "localhost:30500/controller:adhoc@sha256:abc")
            self.assertEqual(ctr["imagePullPolicy"], "Always")
            self.assertIn({"name": "KUBECONFIG", "value": "/etc/kubernetes/pki/kubeconfig"}, ctr["env"])
            mount_paths = {m["mountPath"] for m in ctr["volumeMounts"]}
            self.assertIn("/etc/kubernetes/pki", mount_paths)
            self.assertIn("/tmp/k8s-webhook-server/serving-certs", mount_paths)

            prom_file = tmp_dir / "prometheus.yaml"
            prom_file.write_text(
                (ROOT_DIR / "deploy" / "base" / "config" / "prometheus.yaml").read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            patch_prometheus_extension_scrapes(prom_file, [ext])
            prom_cfg = yaml.safe_load(prom_file.read_text(encoding="utf-8"))
            ext_job = next(j for j in prom_cfg["scrape_configs"] if j["job_name"] == "ext-demo-ext-demo-controller-metrics")
            self.assertEqual(ext_job["scheme"], "https")
            self.assertEqual(ext_job["tls_config"]["server_name"], "demo-controller-metrics")
            self.assertEqual(ext_job["authorization"]["credentials"], "kwok-metrics-reader-token")

    def test_prepare_tmp_deploy_dir_renders_valid_kustomize_with_mock_extension(self) -> None:
        ext = load_chamber_extension(ROOT_DIR / "examples" / "extensions" / "mock-admission-check")
        mgr = ChamberManager(
            chamber_namespace="kueue-optimizer-ext-test",
            apiserver_port=16501,
            extensions=[ext],
        )
        try:
            with mock.patch("chamber.pki.fetch_pki_from_cluster", return_value=False):
                base_dst = mgr.prepare_tmp_deploy_dir(prefer_cluster_pki=False, check_cluster_ports=False)
            self.assertIn("mock-admission-check-controller", mgr.health_components)
            rendered = subprocess.run(
                ["kubectl", "--kubeconfig=/dev/null", "kustomize", str(base_dst)],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            docs = [d for d in yaml.safe_load_all(rendered) if isinstance(d, dict)]
            dep_docs = [
                d
                for d in docs
                if d.get("kind") == "Deployment"
                and (d.get("metadata") or {}).get("name") == "mock-admission-check-controller"
            ]
            self.assertEqual(len(dep_docs), 1)
            self.assertEqual(dep_docs[0]["metadata"]["namespace"], "kueue-optimizer-ext-test")
            cm_docs = [
                d
                for d in docs
                if d.get("kind") == "ConfigMap"
                and (d.get("metadata") or {}).get("name") == "ext-mock-admission-check-crds"
            ]
            self.assertEqual(len(cm_docs), 1)
        finally:
            mgr.close()

    def test_extension_image_staging_checks_local_vs_remote_correctly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            _write_yaml(
                tmp_dir / "deps.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "c-remote"},
                        "spec": {"template": {"spec": {"containers": [{"name": "m", "image": "mirror.gcr.io/library/python:3.12-slim"}]}}},
                    },
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "c-local"},
                        "spec": {"template": {"spec": {"containers": [{"name": "m", "image": "my-local-ctrl:dev"}]}}},
                    },
                ],
            )
            _write_yaml(
                tmp_dir / "ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "stage-test"},
                        "spec": {"deployments": ["deps.yaml"]},
                    }
                ],
            )
            ext = load_chamber_extension(tmp_dir / "ext.yaml")
            mgr = ChamberManager(chamber_namespace="kueue-optimizer-ext-stage", extensions=[ext])
            try:
                with (
                    mock.patch.object(mgr, "_check_if_kueue_image_is_local", return_value=True) as m_local,
                    mock.patch.object(
                        mgr,
                        "push_image_to_chamber_registry",
                        return_value=("localhost:30500/my-local-ctrl:dev", "sha256:deadbeef"),
                    ) as m_push,
                ):
                    resolved = mgr._prepare_extension_images_before_deploy()
                m_local.assert_called_once_with("my-local-ctrl:dev", "")
                m_push.assert_called_once()
                self.assertEqual(resolved, {"my-local-ctrl:dev": "localhost:30500/my-local-ctrl:dev@sha256:deadbeef"})
            finally:
                mgr.close()

    def test_bootstrap_manifests_ordering_ca_bundle_init_container_and_kustomize(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            _write_yaml(
                tmp_dir / "bootstrap.yaml",
                [
                    {
                        "apiVersion": "admissionregistration.k8s.io/v1",
                        "kind": "MutatingWebhookConfiguration",
                        "metadata": {"name": "slice-controller-mutating-webhook-configuration"},
                        "webhooks": [
                            {
                                "name": "mslice.kb.io",
                                "clientConfig": {
                                    "service": {
                                        "name": "slice-controller-webhook-service",
                                        "namespace": "slice-controller-system",
                                        "path": "/mutate",
                                    },
                                    "caBundle": "__KWOK_CA_BUNDLE__",
                                },
                            }
                        ],
                    },
                    {
                        "apiVersion": "v1",
                        "kind": "Secret",
                        "metadata": {
                            "name": "slice-controller-webhook-server-cert",
                            "namespace": "slice-controller-system",
                        },
                        "type": "Opaque",
                    },
                    {
                        "apiVersion": "v1",
                        "kind": "Namespace",
                        "metadata": {"name": "slice-controller-system"},
                    },
                ],
            )
            _write_yaml(
                tmp_dir / "virt.yaml",
                [
                    {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "AdmissionCheck",
                        "metadata": {"name": "tpu-slice-ac"},
                        "spec": {"controllerName": "accelerator.gke.io/slice"},
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "dep.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "slice-ctrl"},
                        "spec": {"template": {"spec": {"containers": [{"name": "manager", "image": "img:v1"}]}}},
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "tpu-ac"},
                        "spec": {
                            "bootstrapManifests": ["bootstrap.yaml"],
                            "manifests": ["virt.yaml"],
                            "deployments": ["dep.yaml"],
                        },
                    }
                ],
            )
            ext = load_chamber_extension(tmp_dir / "ext.yaml")
            self.assertEqual(len(ext.bootstrap_manifest_docs), 3)
            sans = collect_extension_pki_sans([ext], "kueue-optimizer-ext-tpu")
            self.assertIn("slice-controller-webhook-service.slice-controller-system.svc", sans)

            rendered_yaml = render_extension_bootstrap_yaml(ext.bootstrap_manifest_docs, b"test-ca-pem")
            boot_docs = [d for d in yaml.safe_load_all(rendered_yaml) if isinstance(d, dict)]
            self.assertEqual([d["kind"] for d in boot_docs], ["Namespace", "MutatingWebhookConfiguration", "Secret"])
            self.assertEqual(
                boot_docs[1]["webhooks"][0]["clientConfig"]["caBundle"],
                base64.b64encode(b"test-ca-pem").decode("ascii"),
            )

            # Reject ConfigMap colliding with generated ext-<name>-bootstrap.
            _write_yaml(
                tmp_dir / "collide_cm.yaml",
                [{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "ext-tpu-ac-bootstrap"}}],
            )
            _write_yaml(
                tmp_dir / "bad_ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "tpu-ac"},
                        "spec": {
                            "bootstrapManifests": ["bootstrap.yaml"],
                            "deployments": ["collide_cm.yaml"],
                        },
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "ext-tpu-ac-bootstrap"):
                load_chamber_extension(tmp_dir / "bad_ext.yaml")

            # Verify initContainer + volume injection and full Kustomize build without CRDs.
            mgr = ChamberManager(chamber_namespace="kueue-optimizer-ext-tpu", extensions=[ext])
            try:
                with mock.patch("chamber.pki.fetch_pki_from_cluster", return_value=False):
                    base_dst = mgr.prepare_tmp_deploy_dir(prefer_cluster_pki=False, check_cluster_ports=False)
                rendered = subprocess.run(
                    ["kubectl", "--kubeconfig=/dev/null", "kustomize", str(base_dst)],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout
                docs = [d for d in yaml.safe_load_all(rendered) if isinstance(d, dict)]
                dep_doc = next(
                    d
                    for d in docs
                    if d.get("kind") == "Deployment" and (d.get("metadata") or {}).get("name") == "slice-ctrl"
                )
                pod_spec = dep_doc["spec"]["template"]["spec"]
                self.assertEqual([c["name"] for c in pod_spec["initContainers"]], ["apply-ext-bootstrap"])
                boot_ic = pod_spec["initContainers"][0]
                self.assertEqual(boot_ic["securityContext"]["runAsUser"], 65532)
                self.assertEqual(boot_ic["securityContext"]["runAsGroup"], 65532)
                self.assertEqual(boot_ic["securityContext"]["seccompProfile"], {"type": "RuntimeDefault"})
                vol_names = {v["name"] for v in pod_spec["volumes"]}
                self.assertIn("ext-bootstrap", vol_names)
                self.assertIn("tmp", vol_names)
                boot_cm = next(
                    d
                    for d in docs
                    if d.get("kind") == "ConfigMap" and (d.get("metadata") or {}).get("name") == "ext-tpu-ac-bootstrap"
                )
                self.assertIn("ext-tpu-ac-bootstrap.yaml", boot_cm["data"])
            finally:
                mgr.close()

    def test_init_container_name_collision_and_63_char_extension_name(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            _write_yaml(
                tmp_dir / "crd.yaml",
                [
                    {
                        "apiVersion": "apiextensions.k8s.io/v1",
                        "kind": "CustomResourceDefinition",
                        "metadata": {"name": "widgets.example.io"},
                        "spec": {
                            "group": "example.io",
                            "names": {"kind": "Widget", "plural": "widgets"},
                            "scope": "Namespaced",
                            "versions": [{"name": "v1alpha1", "served": True, "storage": True}],
                        },
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "boot.yaml",
                [{"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "ext-ns"}}],
            )
            _write_yaml(
                tmp_dir / "dep_crd_collide.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "ctrl-a"},
                        "spec": {
                            "template": {
                                "spec": {
                                    "initContainers": [{"name": "apply-ext-crds", "image": "busybox:1"}],
                                    "containers": [{"name": "manager", "image": "img:v1"}],
                                }
                            }
                        },
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "ext_crd_collide.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "collide-crd"},
                        "spec": {"crds": ["crd.yaml"], "deployments": ["dep_crd_collide.yaml"]},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "apply-ext-crds"):
                load_chamber_extension(tmp_dir / "ext_crd_collide.yaml")

            _write_yaml(
                tmp_dir / "dep_boot_collide.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "ctrl-b"},
                        "spec": {
                            "template": {
                                "spec": {
                                    "containers": [{"name": "apply-ext-bootstrap", "image": "img:v1"}],
                                }
                            }
                        },
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "ext_boot_collide.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "collide-boot"},
                        "spec": {"bootstrapManifests": ["boot.yaml"], "deployments": ["dep_boot_collide.yaml"]},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "apply-ext-bootstrap"):
                load_chamber_extension(tmp_dir / "ext_boot_collide.yaml")

            long_name = "e" * 63
            _write_yaml(
                tmp_dir / "dep_ok.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "ctrl-long"},
                        "spec": {"template": {"spec": {"containers": [{"name": "manager", "image": "img:v1"}]}}},
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "ext_long.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": long_name},
                        "spec": {
                            "crds": ["crd.yaml"],
                            "bootstrapManifests": ["boot.yaml"],
                            "deployments": ["dep_ok.yaml"],
                        },
                    }
                ],
            )
            ext_long = load_chamber_extension(tmp_dir / "ext_long.yaml")
            rendered = render_extension_host_manifests(ext_long)
            dep = next(d for d in rendered if d["kind"] == "Deployment")
            pod_spec = dep["spec"]["template"]["spec"]
            all_ctr_names = [c["name"] for c in pod_spec["initContainers"]] + [
                c["name"] for c in pod_spec["containers"]
            ]
            self.assertEqual(
                [c["name"] for c in pod_spec["initContainers"]],
                ["apply-ext-crds", "wait-ext-crds", "apply-ext-bootstrap"],
            )
            for cname in all_ctr_names:
                self.assertLessEqual(len(cname), 63)

    def test_webhook_service_validation_and_pki_extra_sans_injection_rejection(self) -> None:
        from chamber import pki as chamber_pki

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            _write_yaml(
                tmp_dir / "bad_wh.yaml",
                [
                    {
                        "apiVersion": "admissionregistration.k8s.io/v1",
                        "kind": "ValidatingWebhookConfiguration",
                        "metadata": {"name": "bad-wh"},
                        "webhooks": [
                            {
                                "name": "vbad.example.io",
                                "clientConfig": {
                                    "service": {
                                        "name": "bad\nIP.1 = 1.2.3.4",
                                        "namespace": "ext-system",
                                    }
                                },
                            }
                        ],
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "bad_ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "bad-wh-ext"},
                        "spec": {"manifests": ["bad_wh.yaml"]},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "bad-wh-ext"):
                load_chamber_extension(tmp_dir / "bad_ext.yaml")

            with mock.patch("chamber.pki.subprocess.run") as m_sub:
                with self.assertRaises(ValueError):
                    chamber_pki.generate_adhoc_pki(
                        "kueue-optimizer-chamber-99",
                        tmp_dir / "pki",
                        extra_sans=["ok.svc", "bad\nIP.1 = 1.2.3.4"],
                    )
            m_sub.assert_not_called()

    def test_health_attribution_unlabeled_prefix_deployments_and_core_name_collisions(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            _write_yaml(
                tmp_dir / "deps.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "cd-ctrl"},
                        "spec": {
                            "selector": {"matchLabels": {"app": "cd-ctrl"}},
                            "template": {
                                "metadata": {"labels": {"app": "cd-ctrl"}},
                                "spec": {"containers": [{"name": "m", "image": "img:v1"}]},
                            },
                        },
                    },
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "cd-ctrl-stub"},
                        "spec": {
                            "selector": {"matchLabels": {"app": "cd-ctrl-stub"}},
                            "template": {
                                "metadata": {"labels": {"app": "cd-ctrl-stub"}},
                                "spec": {"containers": [{"name": "m", "image": "img:v1"}]},
                            },
                        },
                    },
                ],
            )
            _write_yaml(
                tmp_dir / "ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "cd-ext"},
                        "spec": {"deployments": ["deps.yaml"]},
                    }
                ],
            )
            ext = load_chamber_extension(tmp_dir / "ext.yaml")
            rendered = render_extension_host_manifests(ext)
            for d in rendered:
                if d["kind"] == "Deployment":
                    dep_name = d["metadata"]["name"]
                    self.assertNotIn("kueue-optimizer.gke.io/deployment", d["spec"]["selector"]["matchLabels"])
                    self.assertEqual(
                        d["spec"]["template"]["metadata"]["labels"].get("kueue-optimizer.gke.io/deployment"),
                        dep_name,
                    )

            mgr = ChamberManager(chamber_namespace="kueue-optimizer-health-test", extensions=[ext])
            try:
                fake_pods = {
                    "items": [
                        {
                            "metadata": {"name": "cd-ctrl-7f8d-aaaa1", "uid": "u1"},
                            "status": {
                                "phase": "Running",
                                "conditions": [{"type": "Ready", "status": "True"}],
                            },
                        },
                        {
                            "metadata": {"name": "cd-ctrl-stub-6b5c-bbbb2", "uid": "u2"},
                            "status": {
                                "phase": "Running",
                                "conditions": [{"type": "Ready", "status": "True"}],
                            },
                        },
                    ]
                }
                proc = subprocess.CompletedProcess(args=[], returncode=0, stdout=json.dumps(fake_pods), stderr="")
                with mock.patch.object(mgr, "host_kubectl", return_value=proc):
                    snap = mgr.check_chamber_health_snapshot(
                        components={"cd-ctrl": "cd-ctrl", "cd-ctrl-stub": "cd-ctrl-stub"}
                    )
                self.assertTrue(snap.query_ok)
                self.assertEqual(snap.components["cd-ctrl"].ready_pods, 1)
                self.assertEqual(snap.components["cd-ctrl"].total_pods, 1)
                self.assertEqual(snap.components["cd-ctrl-stub"].ready_pods, 1)
                self.assertEqual(snap.components["cd-ctrl-stub"].total_pods, 1)
            finally:
                mgr.close()

            _write_yaml(
                tmp_dir / "etcd_dep.yaml",
                [
                    {
                        "apiVersion": "apps/v1",
                        "kind": "Deployment",
                        "metadata": {"name": "etcd"},
                        "spec": {"template": {"spec": {"containers": [{"name": "m", "image": "img:v1"}]}}},
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "etcd_ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "etcd-collide"},
                        "spec": {"deployments": ["etcd_dep.yaml"]},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "collides with core chamber resource name"):
                load_chamber_extension(tmp_dir / "etcd_ext.yaml")

            _write_yaml(
                tmp_dir / "reg_svc.yaml",
                [
                    {
                        "apiVersion": "v1",
                        "kind": "Service",
                        "metadata": {"name": "registry"},
                        "spec": {"ports": [{"port": 5000}]},
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "reg_ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "reg-collide"},
                        "spec": {"deployments": ["reg_svc.yaml"]},
                    }
                ],
            )
            with self.assertRaisesRegex(ValueError, "collides with core chamber resource name"):
                load_chamber_extension(tmp_dir / "reg_ext.yaml")

    def test_apply_extension_virtual_resources_orders_namespaces_first(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            _write_yaml(
                tmp_dir / "manifests.yaml",
                [
                    {
                        "apiVersion": "v1",
                        "kind": "ConfigMap",
                        "metadata": {"name": "ext-cfg", "namespace": "ext-ns"},
                        "data": {"k": "v"},
                    },
                    {
                        "apiVersion": "v1",
                        "kind": "Namespace",
                        "metadata": {"name": "ext-ns"},
                    },
                ],
            )
            _write_yaml(
                tmp_dir / "ext.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "virt-ns-order"},
                        "spec": {"manifests": ["manifests.yaml"]},
                    }
                ],
            )
            ext = load_chamber_extension(tmp_dir / "ext.yaml")
            pki_dir = tmp_dir / "pki"
            pki_dir.mkdir()
            (pki_dir / "ca.crt").write_bytes(b"test-ca-pem")
            captured_inputs: list[str] = []

            def _fake_kwok_kubectl(args: list[str], *, input_text: str | None = None, **kwargs: object) -> object:
                if input_text is not None:
                    captured_inputs.append(input_text)
                return subprocess.CompletedProcess(args=args, returncode=0, stdout="", stderr="")

            mgr = ChamberManager(chamber_namespace="kueue-optimizer-virt-order", extensions=[ext])
            try:
                with (
                    mock.patch.object(mgr, "ensure_kwok_connection"),
                    mock.patch.object(mgr, "ensure_pki", return_value=pki_dir),
                    mock.patch.object(mgr, "kwok_kubectl", side_effect=_fake_kwok_kubectl),
                ):
                    mgr.apply_extension_virtual_resources()
            finally:
                mgr.close()

            self.assertEqual(len(captured_inputs), 1)
            applied_docs = [d for d in yaml.safe_load_all(captured_inputs[0]) if isinstance(d, dict)]
            self.assertEqual([d["kind"] for d in applied_docs], ["Namespace", "ConfigMap"])


class ChamberExtensionAdmissionCheckLoaderAndReplayTests(unittest.TestCase):
    def test_attach_cq_admission_checks_filters_flavors_and_migrates_legacy(self) -> None:
        cq_doc = {
            "apiVersion": "kueue.x-k8s.io/v1beta2",
            "kind": "ClusterQueue",
            "metadata": {"name": "cq-a"},
            "spec": {
                "resourceGroups": [
                    {"coveredResources": ["cpu"], "flavors": [{"name": "gpu-flv", "resources": []}]}
                ],
                "admissionChecks": ["existing-ac"],
            },
        }
        rules = [
            AdmissionCheckAttachRule(name="ac-all"),
            AdmissionCheckAttachRule(name="ac-gpu", on_flavors=("gpu-flv", "tpu-flv")),
            AdmissionCheckAttachRule(name="ac-other-cq", cluster_queues=("cq-other",)),
        ]
        attached = attach_cq_admission_checks(cq_doc, rules)
        self.assertEqual(attached, ["ac-all", "ac-gpu"])
        self.assertNotIn("admissionChecks", cq_doc["spec"])
        entries = cq_doc["spec"]["admissionChecksStrategy"]["admissionChecks"]
        self.assertEqual(
            entries,
            [
                {"name": "existing-ac"},
                {"name": "ac-all"},
                {"name": "ac-gpu", "onFlavors": ["gpu-flv"]},
            ],
        )

        # Single-chamber `_prepare_kueue_or_ns_doc` keeps checks when allowed_admission_checks is given.
        filtered = _prepare_kueue_or_ns_doc(
            cq_doc,
            preserve_multikueue=False,
            allowed_admission_checks={"ac-all", "ac-gpu"},
        )
        kept = [e["name"] for e in filtered["spec"]["admissionChecksStrategy"]["admissionChecks"]]
        self.assertEqual(kept, ["ac-all", "ac-gpu"])

    def test_loader_preserves_and_attaches_admission_checks_on_scenario_bundle(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sc_dir = Path(tmp) / "sc"
            sc_dir.mkdir(parents=True)
            infra_events = [
                {
                    "timestamp": "2026-01-01T00:00:00Z",
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "ResourceFlavor",
                        "metadata": {"name": "flv-1"},
                    },
                },
                {
                    "timestamp": "2026-01-01T00:00:00Z",
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "AdmissionCheck",
                        "metadata": {"name": "preserved-ac"},
                        "spec": {"controllerName": "example.io/preserved"},
                    },
                },
                {
                    "timestamp": "2026-01-01T00:00:00Z",
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "AdmissionCheck",
                        "metadata": {"name": "unwanted-ac"},
                        "spec": {"controllerName": "example.io/other"},
                    },
                },
                {
                    "timestamp": "2026-01-01T00:00:00Z",
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "ClusterQueue",
                        "metadata": {"name": "cq-main"},
                        "spec": {
                            "admissionChecksStrategy": {
                                "admissionChecks": [{"name": "preserved-ac"}, {"name": "unwanted-ac"}]
                            },
                            "resourceGroups": [
                                {"coveredResources": ["cpu"], "flavors": [{"name": "flv-1", "resources": []}]}
                            ],
                        },
                    },
                },
            ]
            (sc_dir / "infra.json").write_text(
                "\n".join(json.dumps(e) for e in infra_events) + "\n",
                encoding="utf-8",
            )
            (sc_dir / "workflows.json").write_text("", encoding="utf-8")
            (sc_dir / "execution-time.json").write_text("", encoding="utf-8")

            policy = merge_admission_check_policies(
                [load_chamber_extension(ROOT_DIR / "examples" / "extensions" / "mock-admission-check")]
            )
            combined_policy = ExtensionAdmissionCheckPolicy(
                preserve_controllers=policy.preserve_controllers | frozenset({"example.io/preserved"}),
                preserve_names=policy.preserve_names,
                attach_rules=policy.attach_rules,
            )
            bundle = load_scenario_bundle(sc_dir, admission_check_policy=combined_policy)
            self.assertEqual(set(bundle.admission_checks.keys()), {"preserved-ac"})
            cq_doc = next(d for d in bundle.prereq_and_queue_docs if d.get("kind") == "ClusterQueue")
            names = [e["name"] for e in cq_doc["spec"]["admissionChecksStrategy"]["admissionChecks"]]
            self.assertEqual(names, ["preserved-ac", "mock-admission-check"])

    def test_loader_preserves_extension_defined_admission_checks_by_name_and_controller(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            sc_dir = tmp_dir / "sc"
            sc_dir.mkdir(parents=True)
            infra_events = [
                {
                    "timestamp": "2026-01-01T00:00:00Z",
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "ResourceFlavor",
                        "metadata": {"name": "flv-1"},
                    },
                },
                {
                    "timestamp": "2026-01-01T00:00:00Z",
                    "eventType": "New",
                    "payload": {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "ClusterQueue",
                        "metadata": {"name": "cq-tpu"},
                        "spec": {
                            "admissionChecksStrategy": {
                                "admissionChecks": [{"name": "tpu-slice"}, {"name": "other-ac"}]
                            },
                            "resourceGroups": [
                                {"coveredResources": ["cpu"], "flavors": [{"name": "flv-1", "resources": []}]}
                            ],
                        },
                    },
                },
            ]
            (sc_dir / "infra.json").write_text(
                "\n".join(json.dumps(e) for e in infra_events) + "\n",
                encoding="utf-8",
            )
            (sc_dir / "workflows.json").write_text("", encoding="utf-8")
            (sc_dir / "execution-time.json").write_text("", encoding="utf-8")

            _write_yaml(
                tmp_dir / "ac.yaml",
                [
                    {
                        "apiVersion": "kueue.x-k8s.io/v1beta2",
                        "kind": "AdmissionCheck",
                        "metadata": {"name": "tpu-slice"},
                        "spec": {"controllerName": "accelerator.gke.io/slice"},
                    }
                ],
            )
            _write_yaml(
                tmp_dir / "ext_by_name.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "ext-by-name"},
                        "spec": {
                            "manifests": ["ac.yaml"],
                            "admissionChecks": {"preserveNames": ["tpu-slice"]},
                        },
                    }
                ],
            )
            pol_name = merge_admission_check_policies([load_chamber_extension(tmp_dir / "ext_by_name.yaml")])
            bundle_name = load_scenario_bundle(sc_dir, admission_check_policy=pol_name)
            cq_name_doc = next(d for d in bundle_name.prereq_and_queue_docs if d.get("kind") == "ClusterQueue")
            self.assertEqual(
                [e["name"] for e in cq_name_doc["spec"]["admissionChecksStrategy"]["admissionChecks"]],
                ["tpu-slice"],
            )

            _write_yaml(
                tmp_dir / "ext_by_ctrl.yaml",
                [
                    {
                        "apiVersion": "kueue-optimizer.gke.io/v1alpha1",
                        "kind": "ChamberExtension",
                        "metadata": {"name": "ext-by-ctrl"},
                        "spec": {
                            "manifests": ["ac.yaml"],
                            "admissionChecks": {"preserveControllers": ["accelerator.gke.io/slice"]},
                        },
                    }
                ],
            )
            pol_ctrl = merge_admission_check_policies([load_chamber_extension(tmp_dir / "ext_by_ctrl.yaml")])
            bundle_ctrl = load_scenario_bundle(sc_dir, admission_check_policy=pol_ctrl)
            cq_ctrl_doc = next(d for d in bundle_ctrl.prereq_and_queue_docs if d.get("kind") == "ClusterQueue")
            self.assertEqual(
                [e["name"] for e in cq_ctrl_doc["spec"]["admissionChecksStrategy"]["admissionChecks"]],
                ["tpu-slice"],
            )

    def test_cq_applicable_admission_checks_and_t0_pre_admission_stamp(self) -> None:
        cq_doc = {
            "spec": {
                "admissionChecksStrategy": {
                    "admissionChecks": [
                        {"name": "global-ac"},
                        {"name": "gpu-ac", "onFlavors": ["gpu"]},
                        {"name": "tpu-ac", "onFlavors": ["tpu"]},
                    ]
                }
            }
        }
        self.assertEqual(_cq_applicable_admission_checks(cq_doc, {"gpu"}), ["global-ac", "gpu-ac"])

        st96 = ROOT_DIR / "testscenarios" / "self-tests" / "st96-full-anonymization-cohort-reclaim"
        ext = load_chamber_extension(ROOT_DIR / "examples" / "extensions" / "mock-admission-check")
        bundle = load_scenario_bundle(st96, admission_check_policy=ext.admission_check_policy)
        # Synthesize a matching t0 InitialWorkloadPodGroup shape to verify _stamp_initial_workloads_for_bootstrap
        from runner.loader import InitialWorkloadPodGroup

        sample_cq = next(d for d in bundle.prereq_and_queue_docs if d.get("kind") == "ClusterQueue")
        iwl = InitialWorkloadPodGroup(
            workload_name="pg-init-0",
            namespace="ns-a",
            local_queue_name="lq-a",
            cluster_queue_name=sample_cq["metadata"]["name"],
            owner_kind="Job",
            owner_name="job-init",
            priority_class_name="",
            priority=0,
            is_tas=False,
            pods=[],
            workload_manifest={"metadata": {"name": "pg-init-0", "namespace": "ns-a"}},
            workload_status={
                "admission": {
                    "clusterQueue": sample_cq["metadata"]["name"],
                    "podSetAssignments": [{"name": "main", "flavors": {"cpu": "rf-v7x-shared"}}],
                },
                "conditions": [{"type": "Admitted", "status": "True", "lastTransitionTime": "2026-01-01T00:00:00Z"}],
            },
            cq_doc=sample_cq,
        )
        stamped = _stamp_initial_workloads_for_bootstrap([iwl])
        ac_entries = stamped[0][1].get("admissionChecks") or []
        self.assertEqual([e["name"] for e in ac_entries], ["mock-admission-check"])
        self.assertEqual(ac_entries[0]["state"], "Ready")

    def test_testrunner_cli_rejections_and_dry_run_with_mock_extension(self) -> None:
        buf = io.StringIO()
        with mock.patch("sys.stderr", buf):
            with self.assertRaises(SystemExit) as ctx:
                testrunner.main(
                    ["testscenarios/demo", "--extension-image", "mock-admission-check-controller=img:v1"]
                )
        self.assertEqual(ctx.exception.code, 2)
        self.assertIn("--extension-image requires at least one --extension", buf.getvalue())

        buf_skip = io.StringIO()
        with mock.patch("sys.stderr", buf_skip):
            with self.assertRaises(SystemExit) as ctx_skip:
                testrunner.main(
                    [
                        str(ROOT_DIR / "testscenarios" / "demo"),
                        "--skip-chamber-deploy",
                        "--extension",
                        str(ROOT_DIR / "examples" / "extensions" / "mock-admission-check"),
                        "--extension-image",
                        "mock-admission-check-controller=img:v2",
                    ]
                )
        self.assertEqual(ctx_skip.exception.code, 2)
        self.assertIn("reused chamber keeps the extension images it was deployed with", buf_skip.getvalue())

        mk_dir = ROOT_DIR / "testscenarios" / "self-test-multikueue" / "mk01-greenfield-2w-symmetric-baseline"
        buf2 = io.StringIO()
        with mock.patch("sys.stderr", buf2):
            with self.assertRaises(SystemExit) as ctx2:
                testrunner.main(
                    [
                        str(mk_dir),
                        "--extension",
                        str(ROOT_DIR / "examples" / "extensions" / "mock-admission-check"),
                    ]
                )
        self.assertEqual(ctx2.exception.code, 2)
        self.assertIn("single-cluster chambers only", buf2.getvalue())

        out = io.StringIO()
        with redirect_stdout(out):
            rc = testrunner.main(
                [
                    str(ROOT_DIR / "testscenarios" / "demo"),
                    "--extension",
                    str(ROOT_DIR / "examples" / "extensions" / "mock-admission-check"),
                    "--dry-run",
                ]
            )
        self.assertEqual(rc, 0)
        text = out.getvalue()
        self.assertIn("Chamber Extensions        : mock-admission-check", text)
        self.assertIn("# === Chamber Extensions ===", text)
        self.assertIn("admissionChecksStrategy:", text)
        self.assertIn("mock-admission-check", text)


if __name__ == "__main__":
    unittest.main()
