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

"""Upstream KWOK, Kueue, and JobSet manifest transforms and Kustomize namespace patching."""

from __future__ import annotations

import argparse
from collections.abc import Callable
import json
from pathlib import Path
import re
import sys
from typing import Any

import yaml

from chamber.constants import validate_dns_label
from chamber.parsers import normalize_scrape_interval

APACHE_HEADER = (
    "# Copyright 2026 Google LLC\n"
    "#\n"
    '# Licensed under the Apache License, Version 2.0 (the "License");\n'
    "# you may not use this file except in compliance with the License.\n"
    "# You may obtain a copy of the License at\n"
    "#\n"
    "#     http://www.apache.org/licenses/LICENSE-2.0\n"
    "#\n"
    "# Unless required by applicable law or agreed to in writing, software\n"
    '# distributed under the License is distributed on an "AS IS" BASIS,\n'
    "# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.\n"
    "# See the License for the specific language governing permissions and\n"
    "# limitations under the License.\n\n"
)

NODE_FAILED_SELECTOR_KEY = '.metadata.annotations["kueue-optimizer.gke.io/node-failed"]'
INITIAL_POD_LABEL_KEY = "kueue-optimizer.gke.io/initial-pod"


class _LiteralBlockDumper(yaml.SafeDumper):
    """PyYAML SafeDumper that renders multiline strings as literal '|' block scalars."""


def _represent_multiline_str(dumper: yaml.SafeDumper, data: str) -> yaml.ScalarNode:
    style = "|" if "\n" in data else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", data, style=style)


_LiteralBlockDumper.add_representer(str, _represent_multiline_str)


def strip_descriptions(obj: Any) -> None:
    """Recursively remove OpenAPI 'description' keys from CRD schema objects."""
    if isinstance(obj, dict):
        obj.pop("description", None)
        for v in obj.values():
            strip_descriptions(v)
    elif isinstance(obj, list):
        for item in obj:
            strip_descriptions(item)


def rewrite_webhook_client_config(
    wh_cfg: dict[str, Any],
    ca_bundle: str,
    port: int = 9443,
) -> None:
    """Inject the CA bundle placeholder or PEM and webhook service port into a clientConfig."""
    wh_cfg["caBundle"] = ca_bundle
    wh_cfg.setdefault("service", {})["port"] = port


def rewrite_external_name_service(doc: dict[str, Any], external_name: str) -> None:
    """Rewrite a cluster-internal Service into an ExternalName targeting the chamber controller."""
    spec = doc.setdefault("spec", {})
    spec.pop("ports", None)
    spec.pop("selector", None)
    spec["type"] = "ExternalName"
    spec["externalName"] = external_name


def patch_namespace_and_scrape_interval(
    deploy_dir: Path,
    namespace: str,
    scrape_interval: str | None = None,
) -> None:
    """Portably update target namespace across Kustomize manifests and optional Prometheus scrape interval."""
    deploy_dir = Path(deploy_dir)
    ns = validate_dns_label(namespace, "namespace")
    edits: list[tuple[Path, str, Callable[[re.Match[str]], str]]] = [
        (deploy_dir / "base" / "namespace.yaml", r"(?m)^  name: .*", lambda _m: f"  name: {ns}"),
        (deploy_dir / "base" / "kustomization.yaml", r"(?m)^namespace: .*", lambda _m: f"namespace: {ns}"),
        (
            deploy_dir / "overlays" / "with-sample-queues" / "kustomization.yaml",
            r"(?m)^namespace: .*",
            lambda _m: f"namespace: {ns}",
        ),
        (deploy_dir / "kustomization.yaml", r"(?m)^namespace: .*", lambda _m: f"namespace: {ns}"),
    ]
    if scrape_interval is not None and str(scrape_interval).strip():
        interval = normalize_scrape_interval(scrape_interval)
        edits.append(
            (
                deploy_dir / "base" / "config" / "prometheus.yaml",
                r"(?m)^([ \t]*(?:scrape|evaluation)_interval:).*",
                lambda m, iv=interval: f"{m.group(1)} {iv}",
            )
        )
    for path, pattern, repl in edits:
        raw = path.read_text(encoding="utf-8")
        updated, count = re.subn(pattern, repl, raw)
        if count == 0:
            raise ValueError(f"Pattern {pattern!r} matched 0 lines in {path}")
        path.write_text(updated, encoding="utf-8")


def patch_kwok_config(config_path: Path) -> None:
    """Apply high-throughput KWOK controller parallelism settings in place."""
    config_path = Path(config_path)
    cfg = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    if not isinstance(cfg, dict):
        raise ValueError(f"Expected a YAML mapping in {config_path}, got {type(cfg).__name__}")
    opts = cfg.setdefault("options", {})
    opts["nodeLeaseParallelism"] = 32
    opts["podPlayStageParallelism"] = 64
    opts["nodePlayStageParallelism"] = 32
    config_path.write_text(APACHE_HEADER + yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")


def render_kwok_nodes_yaml(node_count: int, node_cpu: int, node_memory_gb: int) -> str:
    """Render simulated KWOK Node manifests matching deploy/base/manifests/kwok-nodes.yaml."""
    if node_count < 0 or node_count > 256:
        raise ValueError(f"node_count must be between 0 and 256 (got {node_count})")
    if node_cpu <= 0:
        raise ValueError(f"node_cpu must be > 0 (got {node_cpu})")
    if node_memory_gb <= 0:
        raise ValueError(f"node_memory_gb must be > 0 (got {node_memory_gb})")

    docs: list[dict[str, Any]] = []
    for i in range(node_count):
        name = f"kwok-node-{i}"
        cidr = f"10.244.{i}.0/24"
        resources = {
            "cpu": str(node_cpu),
            "memory": f"{node_memory_gb}Gi",
            "pods": "110",
        }
        docs.append(
            {
                "apiVersion": "v1",
                "kind": "Node",
                "metadata": {
                    "annotations": {
                        "kwok.x-k8s.io/node": "fake",
                        "node.alpha.kubernetes.io/ttl": "0",
                    },
                    "labels": {
                        "beta.kubernetes.io/arch": "amd64",
                        "beta.kubernetes.io/os": "linux",
                        "kubernetes.io/arch": "amd64",
                        "kubernetes.io/hostname": name,
                        "kubernetes.io/os": "linux",
                        "kubernetes.io/role": "agent",
                        "node-role.kubernetes.io/agent": "",
                        "type": "kwok",
                    },
                    "name": name,
                },
                "spec": {
                    "podCIDR": cidr,
                    "podCIDRs": [cidr],
                },
                "status": {
                    "allocatable": dict(resources),
                    "capacity": dict(resources),
                    "nodeInfo": {
                        "architecture": "amd64",
                        "kubeProxyVersion": "fake",
                        "kubeletVersion": "fake",
                        "operatingSystem": "linux",
                    },
                },
            }
        )
    if not docs:
        return APACHE_HEADER
    return APACHE_HEADER + yaml.safe_dump_all(docs, sort_keys=False)


def _is_heartbeat_stage_doc(doc: Any) -> bool:
    return (
        isinstance(doc, dict)
        and doc.get("kind") == "Stage"
        and (doc.get("metadata") or {}).get("name") == "node-heartbeat-with-lease"
    )


def patch_kwok_heartbeat_stage_docs(raw_yaml: str) -> list[dict[str, Any]]:
    """Parse upstream KWOK heartbeat Stage YAML and exclude intentionally failed nodes."""
    docs = [d for d in yaml.safe_load_all(raw_yaml) if isinstance(d, dict)]
    for doc in docs:
        if _is_heartbeat_stage_doc(doc):
            exprs = doc.setdefault("spec", {}).setdefault("selector", {}).setdefault("matchExpressions", [])
            if not any(
                isinstance(e, dict)
                and e.get("key") == NODE_FAILED_SELECTOR_KEY
                and e.get("operator") == "NotIn"
                and "true" in (e.get("values") or [])
                for e in exprs
            ):
                exprs.append(
                    {
                        "key": NODE_FAILED_SELECTOR_KEY,
                        "operator": "NotIn",
                        "values": ["true"],
                    }
                )
    return docs


def _leading_comment_prefix(chunk: str) -> str:
    """Return leading comment/blank lines before the first YAML content line."""
    prefix_lines: list[str] = []
    for line in chunk.splitlines(keepends=True):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            prefix_lines.append(line)
        else:
            break
    return "".join(prefix_lines)


def update_kwok_stages_heartbeat(stages_path: Path, upstream_heartbeat_yaml: str) -> None:
    """Replace only Stage/node-heartbeat-with-lease in kwok-stages.yaml, preserving all custom stages."""
    stages_path = Path(stages_path)
    patched_hb_docs = patch_kwok_heartbeat_stage_docs(upstream_heartbeat_yaml)
    if not any(_is_heartbeat_stage_doc(d) for d in patched_hb_docs):
        raise ValueError("No Stage/node-heartbeat-with-lease document found in upstream heartbeat YAML")

    rendered_hb_chunks = [
        yaml.dump(d, Dumper=_LiteralBlockDumper, sort_keys=False).rstrip("\n")
        for d in patched_hb_docs
    ]

    raw_stages = stages_path.read_text(encoding="utf-8")
    raw_chunks = re.split(r"(?m)^---[ \t]*(?:\r?\n|$)", raw_stages)

    out_chunks: list[str] = []
    replaced = False
    for idx, chunk in enumerate(raw_chunks):
        parsed = yaml.safe_load(chunk)
        if _is_heartbeat_stage_doc(parsed):
            if not replaced:
                prefix = _leading_comment_prefix(chunk)
                first = prefix + rendered_hb_chunks[0] if prefix else rendered_hb_chunks[0]
                out_chunks.append(first)
                out_chunks.extend(rendered_hb_chunks[1:])
                replaced = True
            continue
        stripped = chunk.strip("\r\n")
        if not stripped and idx == 0 and len(raw_chunks) > 1:
            continue
        if stripped:
            out_chunks.append(chunk.rstrip("\r\n"))

    if not replaced:
        insert_idx = len(out_chunks)
        for i, chunk in enumerate(out_chunks):
            parsed = yaml.safe_load(chunk)
            if (
                isinstance(parsed, dict)
                and parsed.get("kind") == "Stage"
                and (parsed.get("metadata") or {}).get("name") == "node-initialize"
            ):
                insert_idx = i + 1
                break
        out_chunks[insert_idx:insert_idx] = rendered_hb_chunks

    stages_path.write_text("\n---\n".join(out_chunks) + "\n", encoding="utf-8")


def _transform_crd(doc: dict[str, Any], ca_bundle: str) -> None:
    meta = doc.get("metadata") or {}
    annotations = meta.get("annotations")
    if isinstance(annotations, dict):
        annotations.pop("cert-manager.io/inject-ca-from", None)
    spec = doc.get("spec") or {}
    conv = spec.get("conversion") or {}
    if conv.get("strategy") == "Webhook":
        wh_cfg = conv.setdefault("webhook", {}).setdefault("clientConfig", {})
        rewrite_webhook_client_config(wh_cfg, ca_bundle)
    # Strip OpenAPI schema descriptions so ConfigMaps stay well under the 256KiB client-side apply limit.
    strip_descriptions(spec.get("versions", []))


def _transform_webhook_configuration(
    doc: dict[str, Any],
    ca_bundle: str,
    *,
    add_initial_pod_selector: bool = False,
) -> None:
    kind = doc.get("kind")
    meta = doc.get("metadata") or {}
    annotations = meta.get("annotations")
    if isinstance(annotations, dict):
        annotations.pop("cert-manager.io/inject-ca-from", None)
    for wh in doc.get("webhooks") or []:
        cc = wh.setdefault("clientConfig", {})
        rewrite_webhook_client_config(cc, ca_bundle)
        if add_initial_pod_selector and kind == "MutatingWebhookConfiguration" and wh.get("name") == "mpod.kb.io":
            obj_sel = wh.setdefault("objectSelector", {})
            obj_exprs = obj_sel.setdefault("matchExpressions", [])
            if not any(
                ex.get("key") == INITIAL_POD_LABEL_KEY and ex.get("operator") == "NotIn"
                for ex in obj_exprs
            ):
                obj_exprs.append(
                    {
                        "key": INITIAL_POD_LABEL_KEY,
                        "operator": "NotIn",
                        "values": ["true"],
                    }
                )


def _kueue_metrics_reader_rbac_docs() -> list[dict[str, Any]]:
    return [
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "ClusterRole",
            "metadata": {
                "labels": {
                    "app.kubernetes.io/component": "metrics-reader",
                    "app.kubernetes.io/name": "kueue",
                    "app.kubernetes.io/part-of": "kueue-optimizer",
                },
                "name": "kueue-metrics-reader",
            },
            "rules": [
                {
                    "nonResourceURLs": ["/metrics"],
                    "verbs": ["get"],
                }
            ],
        },
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "ClusterRoleBinding",
            "metadata": {
                "labels": {
                    "app.kubernetes.io/component": "metrics-reader",
                    "app.kubernetes.io/name": "kueue",
                    "app.kubernetes.io/part-of": "kueue-optimizer",
                },
                "name": "kueue-metrics-reader-binding",
            },
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "ClusterRole",
                "name": "kueue-metrics-reader",
            },
            "subjects": [
                {
                    "apiGroup": "rbac.authorization.k8s.io",
                    "kind": "User",
                    "name": "kwok-metrics-reader",
                }
            ],
        },
    ]


def transform_kueue_manifests(
    raw_manifest_path: Path,
    *,
    ca_bundle: str,
    external_name: str,
    out_config_path: Path,
    out_crds_path: Path,
    out_workloads_crd_path: Path,
    out_bootstrap_path: Path,
) -> None:
    """Transform upstream Kueue kustomize output into chamber config, CRDs, and bootstrap manifests."""
    raw_manifest_path = Path(raw_manifest_path)
    with raw_manifest_path.open("r", encoding="utf-8") as f:
        docs = list(yaml.safe_load_all(f))

    other_crds: list[dict[str, Any]] = []
    workloads_crd: dict[str, Any] | None = None
    bootstrap_docs: list[dict[str, Any]] = []
    manager_config_str: str | None = None

    for doc in docs:
        if not doc:
            continue
        kind = doc.get("kind")
        api_version = doc.get("apiVersion")
        meta = doc.get("metadata") or {}
        name = meta.get("name", "")

        if kind == "ConfigMap" and name == "kueue-manager-config":
            raw_cfg = (doc.get("data") or {}).get("controller_manager_config.yaml", "")
            cfg_obj = yaml.safe_load(raw_cfg) or {}
            cfg_obj["namespace"] = "kueue-system"
            cfg_obj.setdefault("metrics", {})["enableClusterQueueResources"] = True
            cfg_obj.setdefault("leaderElection", {})["leaderElect"] = False
            cfg_obj.setdefault("internalCertManagement", {})["enable"] = False
            cfg_obj.setdefault("fairSharing", {})["preemptionStrategies"] = [
                "LessThanOrEqualToFinalShare",
                "LessThanInitialShare",
            ]
            gk_conc = cfg_obj.setdefault("controller", {}).setdefault("groupKindConcurrency", {})
            gk_conc["Job.batch"] = 20
            gk_conc["Pod"] = 20
            gk_conc["Workload.kueue.x-k8s.io"] = 20
            gk_conc["JobSet.jobset.x-k8s.io"] = 20
            cfg_obj["clientConnection"] = {"qps": 1000, "burst": 2000}
            cfg_obj["managedJobsNamespaceSelector"] = {
                "matchExpressions": [
                    {
                        "key": "kubernetes.io/metadata.name",
                        "operator": "NotIn",
                        "values": ["kube-system", "kueue-system", "infra-pods"],
                    },
                    {
                        "key": "kueue.x-k8s.io/exclude",
                        "operator": "NotIn",
                        "values": ["true"],
                    },
                ]
            }
            manager_config_str = APACHE_HEADER + yaml.safe_dump(cfg_obj, sort_keys=False)
            continue

        if kind == "CustomResourceDefinition" and api_version == "apiextensions.k8s.io/v1":
            _transform_crd(doc, ca_bundle)
            if name == "workloads.kueue.x-k8s.io":
                workloads_crd = doc
            else:
                other_crds.append(doc)
            continue

        if kind == "Namespace" and api_version == "v1":
            bootstrap_docs.append(doc)
            continue

        if kind == "Service" and api_version == "v1":
            rewrite_external_name_service(doc, external_name)
            bootstrap_docs.append(doc)
            continue

        if kind == "APIService" and api_version == "apiregistration.k8s.io/v1":
            annotations = meta.get("annotations")
            if isinstance(annotations, dict):
                annotations.pop("cert-manager.io/inject-ca-from", None)
            spec = doc.setdefault("spec", {})
            group = spec.get("group", "")
            port = 8082 if group == "visibility.kueue.x-k8s.io" else 9443
            spec.setdefault("service", {})["port"] = port
            bootstrap_docs.append(doc)
            continue

        if (
            kind in ("MutatingWebhookConfiguration", "ValidatingWebhookConfiguration")
            and api_version == "admissionregistration.k8s.io/v1"
        ):
            _transform_webhook_configuration(doc, ca_bundle, add_initial_pod_selector=True)
            bootstrap_docs.append(doc)
            continue

    if not manager_config_str:
        raise RuntimeError("kueue-manager-config ConfigMap not found in kustomize output")
    if not workloads_crd:
        raise RuntimeError("workloads.kueue.x-k8s.io CRD not found in kustomize output")

    bootstrap_docs.extend(_kueue_metrics_reader_rbac_docs())

    Path(out_config_path).write_text(manager_config_str, encoding="utf-8")
    with Path(out_crds_path).open("w", encoding="utf-8") as f:
        yaml.safe_dump_all(other_crds, f, sort_keys=False)
    with Path(out_workloads_crd_path).open("w", encoding="utf-8") as f:
        json.dump(workloads_crd, f, separators=(",", ":"))
    with Path(out_bootstrap_path).open("w", encoding="utf-8") as f:
        yaml.safe_dump_all(bootstrap_docs, f, sort_keys=False)


def transform_jobset_manifests(
    raw_manifest_path: Path,
    *,
    ca_bundle: str,
    external_name: str,
    out_config_path: Path,
    out_crds_path: Path,
    out_bootstrap_path: Path,
) -> None:
    """Transform upstream JobSet kustomize output into chamber config, CRDs, and bootstrap manifests."""
    raw_manifest_path = Path(raw_manifest_path)
    with raw_manifest_path.open("r", encoding="utf-8") as f:
        docs = list(yaml.safe_load_all(f))

    jobsets_crd: dict[str, Any] | None = None
    bootstrap_docs: list[dict[str, Any]] = []
    manager_config_str: str | None = None

    for doc in docs:
        if not doc:
            continue
        kind = doc.get("kind")
        api_version = doc.get("apiVersion")
        meta = doc.get("metadata") or {}
        name = meta.get("name", "")

        if kind == "ConfigMap" and name == "jobset-manager-config":
            raw_cfg = (doc.get("data") or {}).get("controller_manager_config.yaml", "")
            cfg_obj = yaml.safe_load(raw_cfg) or {}
            cfg_obj.setdefault("health", {})["healthProbeBindAddress"] = ":8081"
            cfg_obj.setdefault("metrics", {})["bindAddress"] = ":8443"
            cfg_obj.setdefault("webhook", {})["port"] = 9443
            cfg_obj.setdefault("leaderElection", {})["leaderElect"] = False
            cfg_obj["leaderElection"].setdefault("resourceName", "6d4f6a47.jobset.x-k8s.io")
            cfg_obj["clientConnection"] = {"qps": 1000, "burst": 2000}
            cfg_obj.setdefault("internalCertManagement", {})["enable"] = False
            manager_config_str = APACHE_HEADER + yaml.safe_dump(cfg_obj, sort_keys=False)
            continue

        if kind == "CustomResourceDefinition" and api_version == "apiextensions.k8s.io/v1":
            _transform_crd(doc, ca_bundle)
            jobsets_crd = doc
            continue

        if kind == "Namespace" and api_version == "v1":
            bootstrap_docs.append(doc)
            continue

        if kind == "Service" and api_version == "v1":
            rewrite_external_name_service(doc, external_name)
            bootstrap_docs.append(doc)
            continue

        if (
            kind in ("MutatingWebhookConfiguration", "ValidatingWebhookConfiguration")
            and api_version == "admissionregistration.k8s.io/v1"
        ):
            _transform_webhook_configuration(doc, ca_bundle, add_initial_pod_selector=False)
            bootstrap_docs.append(doc)
            continue

    if not manager_config_str:
        raise RuntimeError("jobset-manager-config ConfigMap not found in kustomize output")
    if not jobsets_crd:
        raise RuntimeError("jobsets.jobset.x-k8s.io CRD not found in kustomize output")

    Path(out_config_path).write_text(manager_config_str, encoding="utf-8")
    with Path(out_crds_path).open("w", encoding="utf-8") as f:
        json.dump(jobsets_crd, f, separators=(",", ":"))
    with Path(out_bootstrap_path).open("w", encoding="utf-8") as f:
        yaml.safe_dump_all(bootstrap_docs, f, sort_keys=False)


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m chamber.upstream_manifests",
        description="Upstream KWOK/Kueue/JobSet manifest transforms and Kustomize namespace patching.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_ns = sub.add_parser("set-namespace", help="Update namespace and optional Prometheus scrape interval")
    p_ns.add_argument("--deploy-dir", type=Path, required=True)
    p_ns.add_argument("--namespace", required=True)
    p_ns.add_argument("--scrape-interval", default=None)

    p_kwok_cfg = sub.add_parser("patch-kwok-config", help="Patch KWOK controller parallelism options in place")
    p_kwok_cfg.add_argument("--config-path", type=Path, required=True)

    p_nodes = sub.add_parser("render-kwok-nodes", help="Render simulated KWOK Node manifests")
    p_nodes.add_argument("--node-count", type=int, required=True)
    p_nodes.add_argument("--node-cpu", type=int, required=True)
    p_nodes.add_argument("--node-memory-gb", type=int, required=True)
    p_nodes.add_argument("--out", type=Path, default=None)

    p_hb = sub.add_parser(
        "update-kwok-heartbeat",
        help="Replace Stage/node-heartbeat-with-lease in kwok-stages.yaml from upstream YAML",
    )
    p_hb.add_argument("--stages-path", type=Path, required=True)
    p_hb.add_argument(
        "--heartbeat-path",
        type=Path,
        default=None,
        help="Optional path to upstream heartbeat-with-lease YAML (defaults to stdin)",
    )

    p_kueue = sub.add_parser("transform-kueue", help="Transform upstream Kueue kustomize output")
    p_kueue.add_argument("--raw-manifest", type=Path, required=True)
    p_kueue.add_argument("--ca-bundle", required=True)
    p_kueue.add_argument("--external-name", required=True)
    p_kueue.add_argument("--out-config", type=Path, required=True)
    p_kueue.add_argument("--out-crds", type=Path, required=True)
    p_kueue.add_argument("--out-workloads-crd", type=Path, required=True)
    p_kueue.add_argument("--out-bootstrap", type=Path, required=True)

    p_jobset = sub.add_parser("transform-jobset", help="Transform upstream JobSet kustomize output")
    p_jobset.add_argument("--raw-manifest", type=Path, required=True)
    p_jobset.add_argument("--ca-bundle", required=True)
    p_jobset.add_argument("--external-name", required=True)
    p_jobset.add_argument("--out-config", type=Path, required=True)
    p_jobset.add_argument("--out-crds", type=Path, required=True)
    p_jobset.add_argument("--out-bootstrap", type=Path, required=True)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.command == "set-namespace":
        patch_namespace_and_scrape_interval(
            deploy_dir=args.deploy_dir,
            namespace=args.namespace,
            scrape_interval=args.scrape_interval,
        )
        return 0

    if args.command == "patch-kwok-config":
        patch_kwok_config(args.config_path)
        return 0

    if args.command == "render-kwok-nodes":
        rendered = render_kwok_nodes_yaml(
            node_count=args.node_count,
            node_cpu=args.node_cpu,
            node_memory_gb=args.node_memory_gb,
        )
        if args.out is not None:
            args.out.write_text(rendered, encoding="utf-8")
        else:
            sys.stdout.write(rendered)
        return 0

    if args.command == "update-kwok-heartbeat":
        if args.heartbeat_path is None or str(args.heartbeat_path) == "-":
            upstream_yaml = sys.stdin.read()
        else:
            upstream_yaml = args.heartbeat_path.read_text(encoding="utf-8")
        update_kwok_stages_heartbeat(args.stages_path, upstream_yaml)
        return 0

    if args.command == "transform-kueue":
        transform_kueue_manifests(
            raw_manifest_path=args.raw_manifest,
            ca_bundle=args.ca_bundle,
            external_name=args.external_name,
            out_config_path=args.out_config,
            out_crds_path=args.out_crds,
            out_workloads_crd_path=args.out_workloads_crd,
            out_bootstrap_path=args.out_bootstrap,
        )
        return 0

    if args.command == "transform-jobset":
        transform_jobset_manifests(
            raw_manifest_path=args.raw_manifest,
            ca_bundle=args.ca_bundle,
            external_name=args.external_name,
            out_config_path=args.out_config,
            out_crds_path=args.out_crds,
            out_bootstrap_path=args.out_bootstrap,
        )
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
