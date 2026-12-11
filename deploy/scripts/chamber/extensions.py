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

"""ChamberExtension loader, validator, host-manifest injector, and Prometheus/PKI helpers."""

from __future__ import annotations

from collections.abc import Sequence
import copy
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from chamber.constants import (
    CHAMBER_CORE_HEALTH_COMPONENTS,
    CHAMBER_PART_OF_LABEL_VALUE,
    DEFAULT_CHAMBER_NAMESPACE,
    validate_dns_label,
    validate_dns_subdomain,
)
from chamber.manifests import _dump_yaml_docs, _leading_yaml_header
from chamber.pki import inject_ca_bundle_text

EXTENSION_API_VERSION = "kueue-optimizer.gke.io/v1alpha1"
EXTENSION_KIND = "ChamberExtension"
EXTENSION_KUBECTL_IMAGE = "registry.k8s.io/kubectl:v1.36.4"
DEFAULT_EXTENSION_TLS_CERT_MOUNT_PATH = "/tmp/k8s-webhook-server/serving-certs"
CHAMBER_KUBECONFIG_PATH = "/etc/kubernetes/pki/kubeconfig"
_EXT_CRD_APPLY_INIT_CONTAINER = "apply-ext-crds"
_EXT_CRD_WAIT_INIT_CONTAINER = "wait-ext-crds"
_EXT_BOOTSTRAP_INIT_CONTAINER = "apply-ext-bootstrap"

_ALLOWED_TOP_KEYS: frozenset[str] = frozenset({"apiVersion", "kind", "metadata", "spec"})
_ALLOWED_SPEC_KEYS: frozenset[str] = frozenset(
    {"crds", "bootstrapManifests", "manifests", "deployments", "admissionChecks", "metrics", "tlsCertMountPath"}
)
_ALLOWED_AC_POLICY_KEYS: frozenset[str] = frozenset(
    {"preserveControllers", "preserveNames", "attachToClusterQueues"}
)
_ALLOWED_ATTACH_RULE_KEYS: frozenset[str] = frozenset({"name", "clusterQueues", "onFlavors"})
_ALLOWED_METRICS_KEYS: frozenset[str] = frozenset({"service", "port", "scheme", "path", "jobName", "authToken"})

ALLOWED_HOST_KINDS: frozenset[str] = frozenset({"Deployment", "Service", "ConfigMap", "Secret"})
DISALLOWED_HOST_RBAC_KINDS: frozenset[str] = frozenset(
    {
        "ClusterRole",
        "ClusterRoleBinding",
        "Role",
        "RoleBinding",
        "ServiceAccount",
        "Namespace",
        "CustomResourceDefinition",
    }
)

CORE_CHAMBER_RESOURCE_NAMES: frozenset[str] = frozenset(
    {
        *CHAMBER_CORE_HEALTH_COMPONENTS.keys(),
        *CHAMBER_CORE_HEALTH_COMPONENTS.values(),
        "kwok-prometheus",
        "registry",
        "kwok-registry",
        "kwok-pki",
        "kwok-kueue",
        "kwok-jobset",
        "kwok-config",
        "kwok-crds",
        "kwok-bootstrap",
        "kueue-manager-config",
        "kueue-crds",
        "kueue-workloads-crd",
        "kueue-bootstrap",
        "jobset-manager-config",
        "jobset-crds",
        "jobset-bootstrap",
        "prometheus-config",
        DEFAULT_CHAMBER_NAMESPACE,
    }
)

_MANIFEST_EXTENSIONS: tuple[str, ...] = (".yaml", ".yml", ".json")


@dataclass(frozen=True)
class AdmissionCheckAttachRule:
    """Rule describing an AdmissionCheck to attach to scenario ClusterQueues."""

    name: str
    cluster_queues: tuple[str, ...] = ()
    on_flavors: tuple[str, ...] = ()


@dataclass(frozen=True)
class ExtensionAdmissionCheckPolicy:
    """Combined AdmissionCheck preservation and CQ-attachment policy across active extensions."""

    preserve_controllers: frozenset[str] = frozenset()
    preserve_names: frozenset[str] = frozenset()
    attach_rules: tuple[AdmissionCheckAttachRule, ...] = ()
    defined_checks: frozenset[tuple[str, str]] = frozenset()

    @property
    def is_active(self) -> bool:
        return bool(self.preserve_controllers or self.preserve_names or self.attach_rules)

    @property
    def attached_check_names(self) -> frozenset[str]:
        return frozenset(r.name for r in self.attach_rules)

    @property
    def preserved_defined_check_names(self) -> frozenset[str]:
        return frozenset(
            name
            for name, ctrl_name in self.defined_checks
            if name in self.preserve_names or (bool(ctrl_name) and ctrl_name in self.preserve_controllers)
        )


@dataclass(frozen=True)
class ExtensionMetricsTarget:
    """Prometheus scrape endpoint exposed by an extension Service in the host chamber namespace."""

    service: str
    port: int
    scheme: str = "http"
    path: str = "/metrics"
    job_name: str = ""
    auth_token: bool = False


@dataclass(frozen=True)
class ExtensionImageOverride:
    """Parsed `--extension-image TARGET=IMAGE` override specification."""

    extension_name: str | None
    deployment_name: str
    container_name: str | None
    image: str


@dataclass(frozen=True)
class ChamberExtensionSpec:
    """Validated ChamberExtension bundle loaded from disk."""

    name: str
    source_path: Path
    crd_docs: tuple[dict[str, Any], ...] = ()
    crd_names: tuple[str, ...] = ()
    bootstrap_manifest_docs: tuple[dict[str, Any], ...] = ()
    manifest_docs: tuple[dict[str, Any], ...] = ()
    admission_check_names: tuple[str, ...] = ()
    virtual_webhook_services: tuple[tuple[str, str], ...] = ()
    host_docs: tuple[dict[str, Any], ...] = ()
    deployment_names: tuple[str, ...] = ()
    service_names: tuple[str, ...] = ()
    admission_check_policy: ExtensionAdmissionCheckPolicy = field(default_factory=ExtensionAdmissionCheckPolicy)
    metrics_targets: tuple[ExtensionMetricsTarget, ...] = ()
    tls_cert_mount_path: str = DEFAULT_EXTENSION_TLS_CERT_MOUNT_PATH
    overridden_containers: frozenset[tuple[str, str]] = frozenset()


def _resolve_extension_file(raw_path: str | Path) -> Path:
    path = Path(raw_path).expanduser().resolve()
    if path.is_dir():
        for cand_name in ("extension.yaml", "extension.yml"):
            cand = path / cand_name
            if cand.is_file():
                return cand
        raise ValueError(
            f"Extension directory '{path}' does not contain 'extension.yaml' or 'extension.yml'."
        )
    if not path.is_file():
        raise ValueError(f"ChamberExtension file not found: '{path}'")
    return path


def _load_manifest_path(base_dir: Path, rel_entry: Any, *, field_name: str) -> list[dict[str, Any]]:
    if not isinstance(rel_entry, str) or not rel_entry.strip():
        raise ValueError(f"{field_name} entries must be non-empty relative file or directory paths.")
    target = (base_dir / rel_entry.strip()).resolve()
    if target.is_dir():
        files = sorted(
            p for p in target.rglob("*") if p.is_file() and p.suffix.lower() in _MANIFEST_EXTENSIONS
        )
        if not files:
            raise ValueError(f"{field_name} directory '{target}' contains no .yaml/.yml/.json files.")
    elif target.is_file():
        files = [target]
    else:
        raise ValueError(f"{field_name} path not found: '{target}'")

    docs: list[dict[str, Any]] = []
    for fpath in files:
        raw_text = fpath.read_text(encoding="utf-8")
        try:
            parsed = [d for d in yaml.safe_load_all(raw_text) if d is not None]
        except yaml.YAMLError as exc:
            raise ValueError(f"Failed to parse YAML/JSON in '{fpath}': {exc}") from exc
        for idx, doc in enumerate(parsed):
            if not isinstance(doc, dict):
                raise ValueError(
                    f"{fpath} document #{idx}: expected Kubernetes resource mapping, got {type(doc).__name__}."
                )
            if not str(doc.get("kind") or "").strip() or not str(doc.get("apiVersion") or "").strip():
                raise ValueError(f"{fpath} document #{idx}: missing 'apiVersion' or 'kind'.")
            docs.append(doc)
    return docs


def _load_manifest_list(base_dir: Path, raw_entries: Any, *, field_name: str) -> list[dict[str, Any]]:
    if raw_entries is None:
        return []
    if not isinstance(raw_entries, list):
        raise ValueError(f"{field_name} must be a list of file/directory paths.")
    out: list[dict[str, Any]] = []
    for entry in raw_entries:
        out.extend(_load_manifest_path(base_dir, entry, field_name=field_name))
    return out


def _parse_str_list(raw: Any, *, field_name: str, validator: Any = None) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ValueError(f"{field_name} must be a list of strings.")
    seen: set[str] = set()
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{field_name} entries must be non-empty strings.")
        val = item.strip()
        if validator is not None:
            val = validator(val, field_name)
        if val not in seen:
            seen.add(val)
            out.append(val)
    return tuple(out)


def _parse_admission_check_policy(
    ext_name: str,
    raw_ac: Any,
    *,
    defined_checks: frozenset[tuple[str, str]] = frozenset(),
) -> ExtensionAdmissionCheckPolicy:
    if raw_ac is None:
        return ExtensionAdmissionCheckPolicy(defined_checks=defined_checks)
    if not isinstance(raw_ac, dict):
        raise ValueError(f"Extension '{ext_name}': spec.admissionChecks must be a mapping.")
    unknown_keys = sorted(set(raw_ac.keys()) - _ALLOWED_AC_POLICY_KEYS)
    if unknown_keys:
        raise ValueError(
            f"Extension '{ext_name}': unknown spec.admissionChecks key(s): {', '.join(unknown_keys)}"
        )
    preserve_controllers = frozenset(
        _parse_str_list(raw_ac.get("preserveControllers"), field_name="spec.admissionChecks.preserveControllers")
    )
    preserve_names = frozenset(
        _parse_str_list(
            raw_ac.get("preserveNames"),
            field_name="spec.admissionChecks.preserveNames",
            validator=validate_dns_subdomain,
        )
    )
    raw_attach = raw_ac.get("attachToClusterQueues")
    attach_rules: list[AdmissionCheckAttachRule] = []
    if raw_attach is not None:
        if not isinstance(raw_attach, list):
            raise ValueError(
                f"Extension '{ext_name}': spec.admissionChecks.attachToClusterQueues must be a list."
            )
        for idx, item in enumerate(raw_attach):
            if not isinstance(item, dict):
                raise ValueError(
                    f"Extension '{ext_name}': spec.admissionChecks.attachToClusterQueues[{idx}] must be a mapping."
                )
            bad_item_keys = sorted(set(item.keys()) - _ALLOWED_ATTACH_RULE_KEYS)
            if bad_item_keys:
                raise ValueError(
                    f"Extension '{ext_name}': unknown key(s) in attachToClusterQueues[{idx}]: "
                    f"{', '.join(bad_item_keys)}"
                )
            ac_name = validate_dns_subdomain(
                item.get("name"),
                f"spec.admissionChecks.attachToClusterQueues[{idx}].name",
            )
            cq_filters = _parse_str_list(
                item.get("clusterQueues"),
                field_name=f"spec.admissionChecks.attachToClusterQueues[{idx}].clusterQueues",
                validator=validate_dns_subdomain,
            )
            flavor_filters = _parse_str_list(
                item.get("onFlavors"),
                field_name=f"spec.admissionChecks.attachToClusterQueues[{idx}].onFlavors",
                validator=validate_dns_subdomain,
            )
            attach_rules.append(
                AdmissionCheckAttachRule(
                    name=ac_name,
                    cluster_queues=cq_filters,
                    on_flavors=flavor_filters,
                )
            )
    return ExtensionAdmissionCheckPolicy(
        preserve_controllers=preserve_controllers,
        preserve_names=preserve_names,
        attach_rules=tuple(attach_rules),
        defined_checks=defined_checks,
    )


def _parse_metrics_targets(ext_name: str, raw_metrics: Any) -> tuple[ExtensionMetricsTarget, ...]:
    if raw_metrics is None:
        return ()
    if not isinstance(raw_metrics, list):
        raise ValueError(f"Extension '{ext_name}': spec.metrics must be a list.")
    targets: list[ExtensionMetricsTarget] = []
    seen_jobs: set[str] = set()
    for idx, item in enumerate(raw_metrics):
        if not isinstance(item, dict):
            raise ValueError(f"Extension '{ext_name}': spec.metrics[{idx}] must be a mapping.")
        bad_keys = sorted(set(item.keys()) - _ALLOWED_METRICS_KEYS)
        if bad_keys:
            raise ValueError(
                f"Extension '{ext_name}': unknown key(s) in spec.metrics[{idx}]: {', '.join(bad_keys)}"
            )
        svc = validate_dns_label(item.get("service"), f"spec.metrics[{idx}].service")
        raw_port = item.get("port")
        if isinstance(raw_port, bool) or not isinstance(raw_port, int) or not (1 <= raw_port <= 65535):
            raise ValueError(
                f"Extension '{ext_name}': spec.metrics[{idx}].port must be an integer in 1..65535."
            )
        scheme = str(item.get("scheme") or "http").strip().lower()
        if scheme not in ("http", "https"):
            raise ValueError(
                f"Extension '{ext_name}': spec.metrics[{idx}].scheme must be 'http' or 'https' (got {scheme!r})."
            )
        path = str(item.get("path") or "/metrics").strip() or "/metrics"
        if not path.startswith("/"):
            path = f"/{path}"
        job_name = str(item.get("jobName") or f"ext-{ext_name}-{svc}").strip()
        if job_name in ("kubernetes-apiserver", "kueue-metrics"):
            raise ValueError(
                f"Extension '{ext_name}': spec.metrics[{idx}].jobName '{job_name}' collides with core job."
            )
        if job_name in seen_jobs:
            raise ValueError(
                f"Extension '{ext_name}': duplicate metrics jobName '{job_name}' in spec.metrics."
            )
        seen_jobs.add(job_name)
        auth_token = item.get("authToken", False)
        if not isinstance(auth_token, bool):
            raise ValueError(f"Extension '{ext_name}': spec.metrics[{idx}].authToken must be a boolean.")
        targets.append(
            ExtensionMetricsTarget(
                service=svc,
                port=raw_port,
                scheme=scheme,
                path=path,
                job_name=job_name,
                auth_token=auth_token,
            )
        )
    return tuple(targets)


def _extract_virtual_webhook_services(
    manifest_docs: Sequence[dict[str, Any]],
    *,
    ext_name: str,
) -> tuple[tuple[str, str], ...]:
    services: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for doc in manifest_docs:
        kind = str(doc.get("kind") or "")
        if kind not in ("ValidatingWebhookConfiguration", "MutatingWebhookConfiguration"):
            continue
        wh_cfg_name = str((doc.get("metadata") or {}).get("name") or "<unnamed>")
        for wh in doc.get("webhooks") or []:
            if not isinstance(wh, dict):
                continue
            svc_cfg = (wh.get("clientConfig") or {}).get("service")
            if not isinstance(svc_cfg, dict):
                continue
            ns = validate_dns_label(
                svc_cfg.get("namespace"),
                f"extension '{ext_name}' {kind}/{wh_cfg_name} clientConfig.service.namespace",
            )
            name = validate_dns_label(
                svc_cfg.get("name"),
                f"extension '{ext_name}' {kind}/{wh_cfg_name} clientConfig.service.name",
            )
            if (ns, name) not in seen:
                seen.add((ns, name))
                services.append((ns, name))
    return tuple(services)


def _validate_and_normalize_host_docs(
    ext_name: str,
    host_docs: Sequence[dict[str, Any]],
    *,
    has_crds: bool = False,
    has_bootstrap: bool = False,
) -> tuple[tuple[dict[str, Any], ...], tuple[str, ...], tuple[str, ...]]:
    normalized: list[dict[str, Any]] = []
    dep_names: list[str] = []
    svc_names: list[str] = []
    reserved_ctr_names: set[str] = set()
    if has_crds:
        reserved_ctr_names.update({_EXT_CRD_APPLY_INIT_CONTAINER, _EXT_CRD_WAIT_INIT_CONTAINER})
    if has_bootstrap:
        reserved_ctr_names.add(_EXT_BOOTSTRAP_INIT_CONTAINER)
    for doc in host_docs:
        cp = copy.deepcopy(doc)
        kind = str(cp.get("kind") or "")
        meta = cp.get("metadata") or {}
        if not isinstance(meta, dict):
            raise ValueError(f"Extension '{ext_name}': host {kind} metadata must be a mapping.")
        obj_name = validate_dns_subdomain(meta.get("name"), f"extension '{ext_name}' host {kind} metadata.name")
        if kind in DISALLOWED_HOST_RBAC_KINDS:
            raise ValueError(
                f"Extension '{ext_name}': host resource {kind}/{obj_name} is disallowed in spec.deployments. "
                "Chamber controllers run against the virtual kwok-kube-apiserver using injected Secret/kwok-pki "
                "(KUBECONFIG=/etc/kubernetes/pki/kubeconfig) with automountServiceAccountToken=false and need no host RBAC."
            )
        if kind not in ALLOWED_HOST_KINDS:
            raise ValueError(
                f"Extension '{ext_name}': unsupported host resource kind {kind!r} in spec.deployments; "
                f"allowed: {sorted(ALLOWED_HOST_KINDS)}."
            )
        if obj_name in CORE_CHAMBER_RESOURCE_NAMES:
            raise ValueError(
                f"Extension '{ext_name}': host {kind}/{obj_name} collides with core chamber resource name '{obj_name}'."
            )
        if kind == "ConfigMap" and has_crds and obj_name == f"ext-{ext_name}-crds":
            raise ValueError(
                f"Extension '{ext_name}': host ConfigMap/{obj_name} collides with generated CRD ConfigMap '{obj_name}'."
            )
        if kind == "ConfigMap" and has_bootstrap and obj_name == f"ext-{ext_name}-bootstrap":
            raise ValueError(
                f"Extension '{ext_name}': host ConfigMap/{obj_name} collides with generated bootstrap ConfigMap '{obj_name}'."
            )
        meta.pop("namespace", None)
        cp["metadata"] = meta

        if kind == "Deployment":
            dep_name = validate_dns_label(obj_name, f"extension '{ext_name}' Deployment metadata.name")
            spec = cp.get("spec")
            if not isinstance(spec, dict):
                raise ValueError(f"Extension '{ext_name}': Deployment/{dep_name} is missing spec.")
            tpl = spec.get("template")
            if not isinstance(tpl, dict):
                raise ValueError(f"Extension '{ext_name}': Deployment/{dep_name} is missing spec.template.")
            pod_spec = tpl.get("spec")
            if not isinstance(pod_spec, dict):
                raise ValueError(f"Extension '{ext_name}': Deployment/{dep_name} is missing spec.template.spec.")
            pod_spec.pop("serviceAccountName", None)
            pod_spec.pop("serviceAccount", None)
            pod_spec["automountServiceAccountToken"] = False
            containers = pod_spec.get("containers")
            if not isinstance(containers, list) or not containers:
                raise ValueError(
                    f"Extension '{ext_name}': Deployment/{dep_name} must define at least one container."
                )
            if reserved_ctr_names:
                for ctr_key in ("containers", "initContainers"):
                    for ctr in pod_spec.get(ctr_key) or []:
                        if not isinstance(ctr, dict):
                            continue
                        ctr_name = str(ctr.get("name") or "").strip()
                        if ctr_name in reserved_ctr_names:
                            raise ValueError(
                                f"Extension '{ext_name}': Deployment/{dep_name} {ctr_key} entry '{ctr_name}' "
                                f"collides with generated extension initContainer name '{ctr_name}'."
                            )
            dep_names.append(dep_name)
        elif kind == "Service":
            svc_name = validate_dns_label(obj_name, f"extension '{ext_name}' Service metadata.name")
            svc_names.append(svc_name)

        normalized.append(cp)

    return tuple(normalized), tuple(dep_names), tuple(svc_names)


def parse_extension_image_override(raw: str) -> ExtensionImageOverride:
    """Parse `TARGET=IMAGE` where TARGET is `[EXT:]DEPLOYMENT[/CONTAINER]`."""
    text = str(raw or "").strip()
    if "=" not in text:
        raise ValueError(
            f"Invalid --extension-image value {raw!r}; expected TARGET=IMAGE "
            "(e.g. 'my-controller=localhost/my-controller:dev' or 'my-ext:my-dep/manager=my-img:dev')."
        )
    target, image = text.split("=", 1)
    target = target.strip()
    image = image.strip()
    if not target or not image:
        raise ValueError(f"Invalid --extension-image value {raw!r}; TARGET and IMAGE must be non-empty.")

    ext_name: str | None = None
    rem = target
    if ":" in rem:
        ext_part, dep_part = rem.split(":", 1)
        if not ext_part or not dep_part:
            raise ValueError(f"Invalid --extension-image target {target!r}; empty extension or deployment name.")
        ext_name = validate_dns_label(ext_part, "--extension-image extension name")
        rem = dep_part

    container_name: str | None = None
    if "/" in rem:
        dep_part, c_part = rem.split("/", 1)
        if not dep_part or not c_part or "/" in c_part:
            raise ValueError(
                f"Invalid --extension-image target {target!r}; expected DEPLOYMENT/CONTAINER."
            )
        dep_name = validate_dns_label(dep_part, "--extension-image deployment name")
        container_name = validate_dns_label(c_part, "--extension-image container name")
    else:
        dep_name = validate_dns_label(rem, "--extension-image deployment name")

    return ExtensionImageOverride(
        extension_name=ext_name,
        deployment_name=dep_name,
        container_name=container_name,
        image=image,
    )


def apply_extension_image_overrides(
    extensions: Sequence[ChamberExtensionSpec],
    raw_overrides: Sequence[str],
) -> tuple[ChamberExtensionSpec, ...]:
    """Apply `--extension-image TARGET=IMAGE` overrides to loaded extension Deployments."""
    if not raw_overrides:
        return tuple(extensions)
    parsed = [parse_extension_image_override(raw) for raw in raw_overrides]

    mutable_docs: dict[str, list[dict[str, Any]]] = {
        ext.name: [copy.deepcopy(d) for d in ext.host_docs] for ext in extensions
    }
    overridden_by_ext: dict[str, set[tuple[str, str]]] = {
        ext.name: set(ext.overridden_containers) for ext in extensions
    }

    available_targets: list[str] = []
    for ext in extensions:
        for doc in ext.host_docs:
            if doc.get("kind") != "Deployment":
                continue
            dep_name = str((doc.get("metadata") or {}).get("name") or "")
            pod_spec = ((doc.get("spec") or {}).get("template") or {}).get("spec") or {}
            for key in ("containers", "initContainers"):
                for ctr in pod_spec.get(key) or []:
                    c_name = str((ctr or {}).get("name") or "")
                    if c_name:
                        available_targets.append(f"{ext.name}:{dep_name}/{c_name}")

    for ov in parsed:
        matches: list[tuple[str, str, dict[str, Any]]] = []
        for ext in extensions:
            if ov.extension_name is not None and ext.name != ov.extension_name:
                continue
            for doc in mutable_docs[ext.name]:
                if doc.get("kind") != "Deployment":
                    continue
                dep_name = str((doc.get("metadata") or {}).get("name") or "")
                if dep_name != ov.deployment_name:
                    continue
                pod_spec = ((doc.get("spec") or {}).get("template") or {}).get("spec") or {}
                for key in ("containers", "initContainers"):
                    for ctr in pod_spec.get(key) or []:
                        if not isinstance(ctr, dict):
                            continue
                        c_name = str(ctr.get("name") or "")
                        if ov.container_name is not None and c_name != ov.container_name:
                            continue
                        matches.append((ext.name, dep_name, ctr))

        if not matches:
            avail_note = f" Available targets: {', '.join(available_targets)}." if available_targets else ""
            raise ValueError(
                f"--extension-image target for deployment '{ov.deployment_name}' matched no extension container.{avail_note}"
            )
        if len(matches) > 1:
            cand_list = ", ".join(f"{e}:{d}/{c.get('name', '')}" for e, d, c in matches)
            raise ValueError(
                f"--extension-image target for deployment '{ov.deployment_name}' is ambiguous; "
                f"disambiguate with EXT:DEPLOYMENT/CONTAINER ({cand_list})."
            )
        m_ext, m_dep, m_ctr = matches[0]
        m_ctr["image"] = ov.image
        overridden_by_ext[m_ext].add((m_dep, str(m_ctr.get("name") or "")))

    updated: list[ChamberExtensionSpec] = []
    for ext in extensions:
        updated.append(
            ChamberExtensionSpec(
                name=ext.name,
                source_path=ext.source_path,
                crd_docs=ext.crd_docs,
                crd_names=ext.crd_names,
                bootstrap_manifest_docs=ext.bootstrap_manifest_docs,
                manifest_docs=ext.manifest_docs,
                admission_check_names=ext.admission_check_names,
                virtual_webhook_services=ext.virtual_webhook_services,
                host_docs=tuple(mutable_docs[ext.name]),
                deployment_names=ext.deployment_names,
                service_names=ext.service_names,
                admission_check_policy=ext.admission_check_policy,
                metrics_targets=ext.metrics_targets,
                tls_cert_mount_path=ext.tls_cert_mount_path,
                overridden_containers=frozenset(overridden_by_ext[ext.name]),
            )
        )
    return tuple(updated)


def load_chamber_extension(raw_path: str | Path) -> ChamberExtensionSpec:
    """Load and validate a single `ChamberExtension` YAML bundle."""
    ext_file = _resolve_extension_file(raw_path)
    base_dir = ext_file.parent
    raw_text = ext_file.read_text(encoding="utf-8")
    try:
        docs = [d for d in yaml.safe_load_all(raw_text) if d is not None]
    except yaml.YAMLError as exc:
        raise ValueError(f"Failed to parse ChamberExtension file '{ext_file}': {exc}") from exc
    if len(docs) != 1 or not isinstance(docs[0], dict):
        raise ValueError(f"ChamberExtension file '{ext_file}' must contain exactly one YAML mapping document.")
    root = docs[0]
    unknown_top = sorted(set(root.keys()) - _ALLOWED_TOP_KEYS)
    if unknown_top:
        raise ValueError(f"ChamberExtension '{ext_file}': unknown top-level key(s): {', '.join(unknown_top)}")
    if str(root.get("apiVersion") or "") != EXTENSION_API_VERSION:
        raise ValueError(
            f"ChamberExtension '{ext_file}': apiVersion must be {EXTENSION_API_VERSION!r} "
            f"(got {root.get('apiVersion')!r})."
        )
    if str(root.get("kind") or "") != EXTENSION_KIND:
        raise ValueError(
            f"ChamberExtension '{ext_file}': kind must be {EXTENSION_KIND!r} (got {root.get('kind')!r})."
        )
    meta = root.get("metadata") or {}
    if not isinstance(meta, dict):
        raise ValueError(f"ChamberExtension '{ext_file}': metadata must be a mapping.")
    ext_name = validate_dns_label(meta.get("name"), f"ChamberExtension '{ext_file}' metadata.name")
    spec = root.get("spec")
    if not isinstance(spec, dict):
        raise ValueError(f"ChamberExtension '{ext_file}': spec must be a mapping.")
    unknown_spec = sorted(set(spec.keys()) - _ALLOWED_SPEC_KEYS)
    if unknown_spec:
        raise ValueError(
            f"ChamberExtension '{ext_name}': unknown spec key(s): {', '.join(unknown_spec)}"
        )

    tls_cert_mount_path = str(spec.get("tlsCertMountPath") or DEFAULT_EXTENSION_TLS_CERT_MOUNT_PATH).strip()
    if not tls_cert_mount_path.startswith("/"):
        raise ValueError(
            f"Extension '{ext_name}': spec.tlsCertMountPath must be an absolute container path."
        )

    crd_docs = _load_manifest_list(base_dir, spec.get("crds"), field_name="spec.crds")
    crd_names: list[str] = []
    for doc in crd_docs:
        if doc.get("kind") != "CustomResourceDefinition":
            raise ValueError(
                f"Extension '{ext_name}': spec.crds must contain only CustomResourceDefinition objects "
                f"(got {doc.get('kind')!r})."
            )
        crd_name = validate_dns_subdomain(
            (doc.get("metadata") or {}).get("name"),
            f"extension '{ext_name}' CRD metadata.name",
        )
        crd_names.append(crd_name)

    bootstrap_manifest_docs = _load_manifest_list(
        base_dir,
        spec.get("bootstrapManifests"),
        field_name="spec.bootstrapManifests",
    )
    manifest_docs = _load_manifest_list(base_dir, spec.get("manifests"), field_name="spec.manifests")
    ac_names: list[str] = []
    defined_checks: set[tuple[str, str]] = set()
    for doc in (*bootstrap_manifest_docs, *manifest_docs):
        if doc.get("kind") == "AdmissionCheck":
            ac_n = validate_dns_subdomain(
                (doc.get("metadata") or {}).get("name"),
                f"extension '{ext_name}' AdmissionCheck metadata.name",
            )
            ctrl_name = str(((doc.get("spec") or {}).get("controllerName")) or "").strip()
            defined_checks.add((ac_n, ctrl_name))
            if ac_n not in ac_names:
                ac_names.append(ac_n)
    virtual_webhook_services = _extract_virtual_webhook_services(
        (*bootstrap_manifest_docs, *manifest_docs),
        ext_name=ext_name,
    )

    raw_host_docs = _load_manifest_list(base_dir, spec.get("deployments"), field_name="spec.deployments")
    host_docs, dep_names, svc_names = _validate_and_normalize_host_docs(
        ext_name,
        raw_host_docs,
        has_crds=bool(crd_docs),
        has_bootstrap=bool(bootstrap_manifest_docs),
    )

    ac_policy = _parse_admission_check_policy(
        ext_name,
        spec.get("admissionChecks"),
        defined_checks=frozenset(defined_checks),
    )
    metrics_targets = _parse_metrics_targets(ext_name, spec.get("metrics"))
    for mt in metrics_targets:
        if mt.service not in svc_names:
            raise ValueError(
                f"Extension '{ext_name}': spec.metrics service '{mt.service}' does not match any host Service "
                f"in spec.deployments ({', '.join(svc_names) or 'none'})."
            )

    return ChamberExtensionSpec(
        name=ext_name,
        source_path=ext_file,
        crd_docs=tuple(crd_docs),
        crd_names=tuple(crd_names),
        bootstrap_manifest_docs=tuple(bootstrap_manifest_docs),
        manifest_docs=tuple(manifest_docs),
        admission_check_names=tuple(ac_names),
        virtual_webhook_services=virtual_webhook_services,
        host_docs=host_docs,
        deployment_names=dep_names,
        service_names=svc_names,
        admission_check_policy=ac_policy,
        metrics_targets=metrics_targets,
        tls_cert_mount_path=tls_cert_mount_path,
    )


def load_chamber_extensions(
    paths: Sequence[str | Path],
    *,
    image_overrides: Sequence[str] = (),
) -> tuple[ChamberExtensionSpec, ...]:
    """Load multiple ChamberExtensions, enforce cross-extension uniqueness, and apply image overrides."""
    if not paths:
        if image_overrides:
            raise ValueError("--extension-image requires at least one --extension to be specified.")
        return ()

    loaded: list[ChamberExtensionSpec] = []
    seen_ext_names: set[str] = set()
    seen_host_resources: dict[tuple[str, str], str] = {}
    for raw_p in paths:
        ext = load_chamber_extension(raw_p)
        if ext.name in seen_ext_names:
            raise ValueError(f"Duplicate ChamberExtension name '{ext.name}' loaded from '{ext.source_path}'.")
        seen_ext_names.add(ext.name)
        for doc in ext.host_docs:
            kind = str(doc.get("kind") or "")
            obj_name = str((doc.get("metadata") or {}).get("name") or "")
            key = (kind, obj_name)
            if key in seen_host_resources:
                raise ValueError(
                    f"Host resource {kind}/{obj_name} in extension '{ext.name}' collides with "
                    f"extension '{seen_host_resources[key]}'."
                )
            seen_host_resources[key] = ext.name
        loaded.append(ext)

    return apply_extension_image_overrides(loaded, image_overrides)


def merge_admission_check_policies(
    extensions: Sequence[ChamberExtensionSpec],
) -> ExtensionAdmissionCheckPolicy:
    """Merge AdmissionCheck preservation and attachment policies across extensions."""
    if not extensions:
        return ExtensionAdmissionCheckPolicy()
    preserve_controllers: set[str] = set()
    preserve_names: set[str] = set()
    attach_rules: list[AdmissionCheckAttachRule] = []
    defined_checks: set[tuple[str, str]] = set()
    for ext in extensions:
        pol = ext.admission_check_policy
        preserve_controllers.update(pol.preserve_controllers)
        preserve_names.update(pol.preserve_names)
        attach_rules.extend(pol.attach_rules)
        defined_checks.update(pol.defined_checks)
    return ExtensionAdmissionCheckPolicy(
        preserve_controllers=frozenset(preserve_controllers),
        preserve_names=frozenset(preserve_names),
        attach_rules=tuple(attach_rules),
        defined_checks=frozenset(defined_checks),
    )


def collect_extension_pki_sans(
    extensions: Sequence[ChamberExtensionSpec],
    chamber_namespace: str,
) -> tuple[str, ...]:
    """Collect extra DNS SANs for extension host Services and virtual-cluster webhook Services."""
    ns_chamber = validate_dns_label(chamber_namespace, "chamber namespace")
    sans: list[str] = []
    seen: set[str] = set()

    def _add_svc(svc: str, ns: str) -> None:
        for entry in (
            svc,
            f"{svc}.{ns}",
            f"{svc}.{ns}.svc",
            f"{svc}.{ns}.svc.cluster.local",
        ):
            if entry not in seen:
                seen.add(entry)
                sans.append(entry)

    for ext in extensions:
        for svc in ext.service_names:
            _add_svc(svc, ns_chamber)
        for v_ns, v_svc in ext.virtual_webhook_services:
            _add_svc(v_svc, v_ns)
    return tuple(sans)


def _inject_extension_container_wiring(
    container: dict[str, Any],
    *,
    tls_cert_mount_path: str,
    resolved_images: dict[str, str],
) -> None:
    raw_img = str(container.get("image") or "").strip()
    if raw_img and raw_img in resolved_images:
        container["image"] = resolved_images[raw_img]
        if resolved_images[raw_img].startswith("localhost:"):
            container["imagePullPolicy"] = "Always"

    env_list = container.get("env")
    if not isinstance(env_list, list):
        env_list = []
        container["env"] = env_list
    if not any(isinstance(e, dict) and e.get("name") == "KUBECONFIG" for e in env_list):
        env_list.append({"name": "KUBECONFIG", "value": CHAMBER_KUBECONFIG_PATH})

    mounts = container.get("volumeMounts")
    if not isinstance(mounts, list):
        mounts = []
        container["volumeMounts"] = mounts
    existing_paths = {str(m.get("mountPath") or "") for m in mounts if isinstance(m, dict)}
    if "/etc/kubernetes/pki" not in existing_paths:
        mounts.append(
            {
                "name": "kwok-pki",
                "mountPath": "/etc/kubernetes/pki",
                "readOnly": True,
            }
        )
    if tls_cert_mount_path and tls_cert_mount_path not in existing_paths:
        mounts.append(
            {
                "name": "kwok-tls-certs",
                "mountPath": tls_cert_mount_path,
                "readOnly": True,
            }
        )


def _kubectl_init_container(
    name: str,
    kubectl_args: list[str],
    *,
    manifest_volume_name: str,
    manifest_mount_path: str,
) -> dict[str, Any]:
    return {
        "name": name,
        "image": EXTENSION_KUBECTL_IMAGE,
        "imagePullPolicy": "IfNotPresent",
        "args": [
            f"--kubeconfig={CHAMBER_KUBECONFIG_PATH}",
            "--cache-dir=/tmp/kube-cache",
            *kubectl_args,
        ],
        "securityContext": {
            "runAsNonRoot": True,
            "runAsUser": 65532,
            "runAsGroup": 65532,
            "allowPrivilegeEscalation": False,
            "readOnlyRootFilesystem": True,
            "capabilities": {"drop": ["ALL"]},
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "resources": {"requests": {"cpu": "50m", "memory": "64Mi"}},
        "volumeMounts": [
            {"name": "kwok-pki", "mountPath": "/etc/kubernetes/pki", "readOnly": True},
            {"name": manifest_volume_name, "mountPath": manifest_mount_path, "readOnly": True},
            {"name": "tmp", "mountPath": "/tmp"},
        ],
    }


def _build_ext_crd_init_containers() -> list[dict[str, Any]]:
    return [
        _kubectl_init_container(
            _EXT_CRD_APPLY_INIT_CONTAINER,
            ["apply", "--server-side", "--force-conflicts", "-f", "/etc/manifests/ext-crds/"],
            manifest_volume_name="ext-crds",
            manifest_mount_path="/etc/manifests/ext-crds",
        ),
        _kubectl_init_container(
            _EXT_CRD_WAIT_INIT_CONTAINER,
            ["wait", "--for=condition=Established", "--timeout=120s", "-f", "/etc/manifests/ext-crds/"],
            manifest_volume_name="ext-crds",
            manifest_mount_path="/etc/manifests/ext-crds",
        ),
    ]


def _build_ext_bootstrap_init_container() -> dict[str, Any]:
    return _kubectl_init_container(
        _EXT_BOOTSTRAP_INIT_CONTAINER,
        ["apply", "--server-side", "--force-conflicts", "-f", "/etc/manifests/ext-bootstrap/"],
        manifest_volume_name="ext-bootstrap",
        manifest_mount_path="/etc/manifests/ext-bootstrap",
    )


def render_extension_host_manifests(
    ext: ChamberExtensionSpec,
    *,
    resolved_images: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Return host-cluster resource dicts wired with chamber PKI, KUBECONFIG, image rewrites, and bootstrap initContainers."""
    img_map = resolved_images or {}
    rendered: list[dict[str, Any]] = []
    has_crds = bool(ext.crd_docs)
    has_bootstrap = bool(ext.bootstrap_manifest_docs)
    crd_cm_name = f"ext-{ext.name}-crds"
    bootstrap_cm_name = f"ext-{ext.name}-bootstrap"

    for doc in ext.host_docs:
        cp = copy.deepcopy(doc)
        meta = cp.setdefault("metadata", {})
        labels = dict(meta.get("labels") or {})
        labels["app.kubernetes.io/part-of"] = CHAMBER_PART_OF_LABEL_VALUE
        labels["kueue-optimizer.gke.io/extension"] = ext.name
        meta["labels"] = labels

        if cp.get("kind") == "Deployment":
            dep_name = str(meta.get("name") or "")
            tpl = cp.setdefault("spec", {}).setdefault("template", {})
            t_meta = tpl.setdefault("metadata", {})
            t_labels = dict(t_meta.get("labels") or {})
            t_labels["app.kubernetes.io/part-of"] = CHAMBER_PART_OF_LABEL_VALUE
            t_labels["kueue-optimizer.gke.io/extension"] = ext.name
            if dep_name:
                t_labels["kueue-optimizer.gke.io/deployment"] = dep_name
            t_meta["labels"] = t_labels

            pod_spec = tpl.setdefault("spec", {})
            pod_spec.pop("serviceAccountName", None)
            pod_spec.pop("serviceAccount", None)
            pod_spec["automountServiceAccountToken"] = False

            volumes = pod_spec.get("volumes")
            if not isinstance(volumes, list):
                volumes = []
                pod_spec["volumes"] = volumes
            existing_vols = {str(v.get("name") or "") for v in volumes if isinstance(v, dict)}
            if "kwok-pki" not in existing_vols:
                volumes.append({"name": "kwok-pki", "secret": {"secretName": "kwok-pki", "defaultMode": 0o444}})
            if "kwok-tls-certs" not in existing_vols:
                volumes.append(
                    {
                        "name": "kwok-tls-certs",
                        "secret": {
                            "secretName": "kwok-pki",
                            "defaultMode": 0o444,
                            "items": [
                                {"key": "ca.crt", "path": "ca.crt"},
                                {"key": "admin.crt", "path": "tls.crt"},
                                {"key": "admin.key", "path": "tls.key"},
                            ],
                        },
                    }
                )
            if has_crds and "ext-crds" not in existing_vols:
                volumes.append({"name": "ext-crds", "configMap": {"name": crd_cm_name}})
            if has_bootstrap and "ext-bootstrap" not in existing_vols:
                volumes.append({"name": "ext-bootstrap", "configMap": {"name": bootstrap_cm_name}})
            if (has_crds or has_bootstrap) and "tmp" not in existing_vols:
                volumes.append({"name": "tmp", "emptyDir": {}})

            for ctr in pod_spec.get("containers") or []:
                if isinstance(ctr, dict):
                    _inject_extension_container_wiring(
                        ctr,
                        tls_cert_mount_path=ext.tls_cert_mount_path,
                        resolved_images=img_map,
                    )
            user_inits = [c for c in (pod_spec.get("initContainers") or []) if isinstance(c, dict)]
            for ictr in user_inits:
                _inject_extension_container_wiring(
                    ictr,
                    tls_cert_mount_path=ext.tls_cert_mount_path,
                    resolved_images=img_map,
                )
            prepend_inits: list[dict[str, Any]] = []
            if has_crds:
                prepend_inits.extend(_build_ext_crd_init_containers())
            if has_bootstrap:
                prepend_inits.append(_build_ext_bootstrap_init_container())
            if prepend_inits or user_inits:
                pod_spec["initContainers"] = prepend_inits + user_inits

        rendered.append(cp)
    return rendered


def patch_prometheus_extension_scrapes(
    prom_path: Path,
    extensions: Sequence[ChamberExtensionSpec],
) -> None:
    """Append extension Service scrape_configs to chamber Prometheus config YAML."""
    targets = [(ext.name, tgt) for ext in extensions for tgt in ext.metrics_targets]
    if not targets:
        return
    raw_text = prom_path.read_text(encoding="utf-8")
    header = _leading_yaml_header(raw_text)
    cfg = yaml.safe_load(raw_text)
    if not isinstance(cfg, dict):
        raise ValueError(f"Expected YAML mapping in {prom_path}, got {type(cfg).__name__}")
    global_blk = cfg.get("global") if isinstance(cfg.get("global"), dict) else {}
    interval = str(global_blk.get("scrape_interval") or "10s")
    scrape_cfgs = cfg.get("scrape_configs")
    if not isinstance(scrape_cfgs, list):
        scrape_cfgs = []
        cfg["scrape_configs"] = scrape_cfgs
    existing_jobs = {str(sc.get("job_name") or "") for sc in scrape_cfgs if isinstance(sc, dict)}
    for ext_name, tgt in targets:
        if tgt.job_name in existing_jobs:
            raise ValueError(f"Duplicate Prometheus job_name '{tgt.job_name}' in {prom_path}")
        existing_jobs.add(tgt.job_name)
        job_entry: dict[str, Any] = {
            "job_name": tgt.job_name,
            "scrape_interval": interval,
            "metrics_path": tgt.path,
            "scheme": tgt.scheme,
            "static_configs": [
                {
                    "targets": [f"{tgt.service}:{tgt.port}"],
                    "labels": {
                        "component": f"extension-{ext_name}",
                        "extension": ext_name,
                    },
                }
            ],
        }
        if tgt.scheme == "https":
            job_entry["tls_config"] = {
                "ca_file": "/etc/kubernetes/pki/ca.crt",
                "server_name": tgt.service,
            }
        if tgt.auth_token:
            job_entry["authorization"] = {
                "type": "Bearer",
                "credentials": "kwok-metrics-reader-token",
            }
        scrape_cfgs.append(job_entry)
    prom_path.write_text(header + _dump_yaml_docs([cfg]), encoding="utf-8")


def patch_kustomization_extensions(
    kust_path: Path,
    extension_resource_files: Sequence[str],
    crd_configmaps: Sequence[tuple[str, str]],
) -> None:
    """Register extension host manifest YAML files and CRD ConfigMaps in base/kustomization.yaml."""
    if not extension_resource_files and not crd_configmaps:
        return
    raw_text = kust_path.read_text(encoding="utf-8")
    header = _leading_yaml_header(raw_text)
    doc = yaml.safe_load(raw_text)
    if not isinstance(doc, dict):
        raise ValueError(f"Expected YAML mapping in {kust_path}, got {type(doc).__name__}")
    resources = doc.get("resources")
    if not isinstance(resources, list):
        resources = []
        doc["resources"] = resources
    for rf in extension_resource_files:
        if rf not in resources:
            resources.append(rf)
    cm_gens = doc.get("configMapGenerator")
    if not isinstance(cm_gens, list):
        cm_gens = []
        doc["configMapGenerator"] = cm_gens
    existing_cm_names = {str(cm.get("name") or "") for cm in cm_gens if isinstance(cm, dict)}
    for cm_name, rel_file in crd_configmaps:
        if cm_name not in existing_cm_names:
            cm_gens.append({"name": cm_name, "files": [rel_file]})
            existing_cm_names.add(cm_name)
    kust_path.write_text(header + _dump_yaml_docs([doc]), encoding="utf-8")


def substitute_ca_bundle_in_docs(docs: Sequence[dict[str, Any]], ca_pem: bytes) -> list[dict[str, Any]]:
    """Substitute `__KWOK_CA_BUNDLE__` inside virtual manifest dicts without writing intermediate files."""
    if not docs:
        return []
    raw_yaml = _dump_yaml_docs(list(docs))
    replaced, _ = inject_ca_bundle_text(raw_yaml, ca_pem)
    return [d for d in yaml.safe_load_all(replaced) if isinstance(d, dict)]


def order_namespaces_first(docs: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return manifest dicts with Namespace objects first, preserving relative order otherwise."""
    ns_docs = [d for d in docs if str(d.get("kind") or "") == "Namespace"]
    other_docs = [d for d in docs if str(d.get("kind") or "") != "Namespace"]
    return ns_docs + other_docs


def render_extension_bootstrap_yaml(docs: Sequence[dict[str, Any]], ca_pem: bytes) -> str:
    """Order Namespace manifests first, substitute `__KWOK_CA_BUNDLE__`, and serialize for ext-bootstrap."""
    if not docs:
        return ""
    raw_yaml = _dump_yaml_docs(order_namespaces_first(docs))
    replaced, _ = inject_ca_bundle_text(raw_yaml, ca_pem)
    return replaced
